#!/usr/bin/env python3
"""Pass a new file from one machine to its neighbours, with the main system far away.

    python3 examples/handover/check.py --chorusdb target/release/chorusdb

Three nodes sit next to each other. The serving side (origin and
coordinator) is far away: 50 megabits a second each way, and a tenth of a
second for a question and its answer. What is sent there goes through a
small program that holds it up; what comes back is slowed by the origin
itself (`chorusdb serve --origin-mbit`). One machine makes a file that the
other two want. The script checks, with real DuckDB, that they get it right
in three ways, and says how long each took:

* published, and read from the origin (as if no node ran where it was made);
* published, with the node next to the writer given the new blocks too;
* handed over by name, without publishing.

It then kills nodes and checks what is left. `--mb 60` makes the file larger,
which is how the numbers in docs/BENCHMARKS.md were taken. Needs the
`duckdb` Python package.
"""
import argparse, os, queue, socket, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "python"))
import chorusdb  # noqa: E402
import duckdb  # noqa: E402

MBIT, DELAY = 50, 0.100


class Line:
    """The way to the far side: so many bytes a second for all connections together, and a delay."""

    def __init__(self):
        self.lock, self.free_at, self.bytes = threading.Lock(), 0.0, 0

    def arrival(self, size):
        """Take `size` bytes in; return when they come out at the far end."""
        with self.lock:
            self.free_at = max(self.free_at, time.monotonic()) + size * 8 / (MBIT * 1e6)
            self.bytes += size
            free_at = self.free_at
        time.sleep(max(0.0, free_at - time.monotonic() - 0.05))   # as much as a small buffer holds, no more
        return free_at + DELAY


def carry(source, sink, line):
    """Carry bytes from one socket to the other over `line` (none: at once) until the source ends."""
    under_way = queue.Queue()

    def deliver():
        while (item := under_way.get()) is not None:
            when, data = item
            time.sleep(max(0.0, when - time.monotonic()))
            try:
                sink.sendall(data)
            except OSError:
                return
        try:
            sink.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    threading.Thread(target=deliver, daemon=True).start()
    try:
        while data := source.recv(64 * 1024):
            under_way.put((line.arrival(len(data)) if line else 0.0, data))
    except OSError:
        pass
    under_way.put(None)


def far_link(port, there):
    """Whoever connects to 127.0.0.1:port reaches 127.0.0.2:port over the line `there`.

    Little comes back this way (where a node listens, for one): the origin
    and the coordinator open connections of their own to answer.
    """
    door = socket.create_server(("127.0.0.1", port), backlog=64)

    def accept():
        while True:
            near, _ = door.accept()
            far = socket.create_connection(("127.0.0.2", port))
            for s in (near, far):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=carry, args=(near, far, there), daemon=True).start()
            threading.Thread(target=carry, args=(far, near, None), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--port", type=int, default=7750, help="port of the coordinator; the origin takes the next")
    ap.add_argument("--mb", type=int, default=8, help="size of the file that is passed on")
    args = ap.parse_args()
    program, bad = args.chorusdb, []

    def check(what, got, want=True):
        print(f"  {'ok ' if got == want else 'WRONG'} {what}" + ("" if got == want else f": got {got!r}, wanted {want!r}"))
        if got != want:
            bad.append(what)

    def answer_of(url):
        """Status and text of a request that is expected to fail, and how long it took."""
        began = time.monotonic()
        try:
            with urllib.request.urlopen(url, timeout=60) as answer:
                return answer.status, "", time.monotonic() - began
        except urllib.error.HTTPError as answer:
            return answer.code, answer.read().decode(), time.monotonic() - began

    make = duckdb.connect()
    ask = duckdb.connect()
    ask.execute("INSTALL httpfs; LOAD httpfs; SET enable_http_metadata_cache=false")
    # The answer needs every column of every row, so the reader fetches the whole file.
    question = "SELECT count(*), sum(id), sum(hash(a)::HUGEINT), sum(hash(b)::HUGEINT) FROM '{}'"

    def result_file(path, seed):
        """What an agent has just worked out: `--mb` megabytes of numbers that do not compress."""
        rows = args.mb * 1_000_000 // 20
        make.execute(f"COPY (SELECT i::INTEGER AS id, hash(i, {seed}) AS a, hash(i, {seed}, 1) AS b FROM range({rows}) t(i)) "
                     f"TO '{path}' (FORMAT parquet, COMPRESSION uncompressed)")
        return make.execute(question.format(path)).fetchall()

    there = Line()
    with tempfile.TemporaryDirectory() as tmp:
        folder = f"{tmp}/data"
        os.makedirs(folder)
        make.execute(f"COPY (SELECT 1 AS one) TO '{folder}/first.parquet' (FORMAT parquet)")
        serving, facts, _ = chorusdb._start([program, "serve", folder, "--store", f"{tmp}/store", "--open",
                                            "--listen", f"127.0.0.2:{args.port}", "--origin-mbit", str(MBIT)])
        far_link(args.port, there)
        far_link(args.port + 1, there)
        swarm = ["--join", f"127.0.0.1:{args.port}", "--key", facts["key"]]
        nodes = []
        try:
            nodes += [chorusdb.join(swarm[1], swarm[3], program=program) for _ in range(3)]
            writer, one, two = nodes
            for node in nodes:
                node.files()

            def passed_on(what, pass_on, seed):
                """Make a file, pass it on, have both neighbours read it. Returns what crossed the far link."""
                path = f"{tmp}/result{seed}.parquet"
                right = result_file(path, seed)
                from_origin = lambda: sum(node.counters()["bytes fetched from the origin"] for node in nodes)
                sent, came = there.bytes, from_origin()
                began = time.monotonic()
                url_at = pass_on(path)
                passed = time.monotonic() - began
                first = ask.execute(question.format(url_at(one))).fetchall()
                first_has_it = time.monotonic() - began
                second = ask.execute(question.format(url_at(two))).fetchall()
                both_have_it = time.monotonic() - began
                check(f"{what}: both neighbours get the right answer", (first, second), (right, right))
                size = os.path.getsize(path)
                print(f"      a file of {size / 1e6:.0f} MB: passed on after {passed:.1f} s, the first neighbour has "
                      f"its answer after {first_has_it:.1f} s, the second after {both_have_it:.1f} s; "
                      f"over the far link: {(there.bytes - sent) / 1e6:.1f} MB there, {(from_origin() - came) / 1e6:.1f} MB back")
                return (there.bytes - sent) / size, (from_origin() - came) / size, url_at

            def publishing(*how):
                def pass_on(path):
                    done = subprocess.run([program, "add", path, "--as", "results/", *swarm, *how],
                                          capture_output=True, text=True)
                    if done.returncode:
                        raise SystemExit(done.stdout + done.stderr)
                    return lambda node: node.url("results/" + os.path.basename(path))
                return pass_on

            def handing(path):
                address = writer.hand(path)
                return lambda node: node.handed(address)

            print(f"{MBIT} Mbit/s each way to the main system, {DELAY * 1000:.0f} ms for a question and its answer")
            up, down, _ = passed_on("published, read from the origin", publishing("--no-node"), 1)
            check("  the file crossed the far link twice", up > 1 and down > 1)
            up, down, _ = passed_on("published, the writer's node has it too", publishing("--node", writer.http), 2)
            check("  the file crossed the far link once", up > 1 and down < 0.2)
            up, down, url_at = passed_on("handed over by name", handing, 3)
            check("  the file did not cross the far link", up < 0.1 and down < 0.1)
            check("  it is in no version", [path for path, _ in one.files() if "result3" in path], [])
            check("no block failed its check", [node.counters()["blocks that failed their check"] for node in nodes], [0] * 3)

            print("when nodes go away")
            writer.close()
            late = chorusdb.join(swarm[1], swarm[3], program=program)
            nodes.append(late)
            check("the writer's node is gone: a new node reads the file from the neighbours",
                  ask.execute(question.format(url_at(late))).fetchall(),
                  make.execute(question.format(f"{tmp}/result3.parquet")).fetchall())
            for node in nodes:
                node.close()
            last = chorusdb.join(swarm[1], swarm[3], program=program)
            nodes.append(last)
            status, said, took = answer_of(url_at(last))
            check("every node that had it is gone: the answer says so", (status, "no node" in said), (404, True))
            check("  and does not take long", took < 15)
            print(f"      after {took:.1f} s: {said.strip()}")
            status, _, _ = answer_of(last.url("results/result2.parquet"))
            check("  what was published is still there", status, 200)
        finally:
            for node in nodes:
                node.close()
            serving.terminate()
            serving.wait()
    print("all checks passed" if not bad else f"{len(bad)} checks failed")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
