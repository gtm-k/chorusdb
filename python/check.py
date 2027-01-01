#!/usr/bin/env python3
"""Try the Python helper end to end, on made-up data.

    python3 python/check.py --chorusdb target/release/chorusdb

Makes a small folder, serves it with `chorusdb serve`, joins it twice with
`chorusdb.join`, and checks DuckDB, Polars, the file list, the counters,
that a pinned version stays put when a new one is published, and that a
file handed to one node is read through the other.
Needs the `duckdb` and `polars` Python packages.
"""
import argparse, http.client, http.server, os, socket, subprocess, sys, tempfile, threading, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import chorusdb  # noqa: E402
import duckdb  # noqa: E402


def what_is_handed_over(tmp, program):
    """Try to hand over what must not be, and one file that may be, from Python and with `chorusdb hand`.

    Returns what became of each, as (what, from Python, by the program), and the bodies that were sent.
    """
    sent = []

    class Door(http.server.BaseHTTPRequestHandler):
        """Answers like a node that takes everything."""
        protocol_version = "HTTP/1.1"

        def say(self, code, text):
            self.send_response(code)
            self.send_header("Content-Length", str(len(text)))
            self.end_headers()
            self.wfile.write(text.encode())

        def do_GET(self):
            self.say(200, f"swarm: {'ab' * 32}\ntakes: 1000000\n")

        def do_PUT(self):
            sent.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.say(201, "/file/taken\n")

        def log_message(self, *_):
            pass

    def write(path, text=""):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(text)

    write(f"{tmp}/kept/.chorusdb-store")
    for part in ("key", "head", "blocks/ab/block"):   # a store from before there was a marker
        write(f"{tmp}/old/{part}")
    tries = ["kept", "old/key", "pipe", "nothing"]
    for store in ("kept", "old"):
        write(f"{tmp}/{store}/in/it/data", "not for others")
        os.symlink(f"{tmp}/{store}/in/it/data", f"{tmp}/link to a file in {store}")
        os.symlink(f"{tmp}/{store}/in", f"{tmp}/link into {store}")
        tries += [f"{store}/in/it/data", f"link to a file in {store}", f"link into {store}/it/data"]
    os.mkfifo(f"{tmp}/pipe")
    write(f"{tmp}/beside/key", "an ordinary file")    # only the name of one that a store has
    tries.append("beside/key")

    door = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Door)
    threading.Thread(target=door.serve_forever, daemon=True).start()
    at, became = f"127.0.0.1:{door.server_port}", []

    def run(*command):   # as a program of its own, because whoever opens the pipe waits for ever
        done = subprocess.run(command, cwd=HERE, capture_output=True, text=True, timeout=20)
        return done.stdout.strip() if done.returncode == 0 else "refused"

    in_python = "import sys, chorusdb; print(chorusdb.Swarm(sys.argv[1]).hand(sys.argv[2]))"
    program = os.path.abspath(program)
    for name in tries:
        file = f"{tmp}/{name}"
        became.append((name, run(sys.executable, "-c", in_python, at, file), run(program, "hand", file, "--node", at)))
    door.shutdown()
    return became, sent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--port", type=int, default=7700, help="port of the coordinator; the origin takes the next")
    args = ap.parse_args()
    bad = []

    def refused(what, call, why):
        try:
            got = f"no error, but {call()!r}"
        except chorusdb.ChorusError as e:
            got = why if why in str(e) else str(e)
        check(what, got, why)

    def check(what, got, want):
        print(f"  {'ok ' if got == want else 'WRONG'} {what}" + ("" if got == want else f": got {got!r}, wanted {want!r}"))
        if got != want:
            bad.append(what)

    with tempfile.TemporaryDirectory() as tmp:
        folder, store, home = f"{tmp}/data", f"{tmp}/store", f"{tmp}/home"
        os.makedirs(f"{folder}/orders")
        make = duckdb.connect()
        make.execute("CREATE TABLE orders AS SELECT i AS id, 2020 + i % 3 AS year, i * 1.5 AS amount FROM range(30000) t(i)")
        make.execute(f"COPY orders TO '{folder}/orders' (FORMAT parquet, PARTITION_BY (year), OVERWRITE_OR_IGNORE)")
        make.execute(f"COPY (SELECT * FROM range(5) t(n)) TO '{folder}/five.parquet' (FORMAT parquet)")
        by_year = make.execute("SELECT year, count(*) FROM orders GROUP BY 1 ORDER BY 1").fetchall()

        os.makedirs(f"{tmp}/hand")
        became, sent = what_is_handed_over(f"{tmp}/hand", args.chorusdb)
        for name, python, program in became[:-1]:
            check(f"not handed over, from Python or by the program: {name}", (python, program), ("refused", "refused"))
        check("an ordinary file is, by both", became[-1][1:], ("/file/taken", "/file/taken"))
        check("and nothing else was sent", sent, [b"an ordinary file"] * 2)

        env = dict(os.environ, HOME=home)
        os.makedirs(home)
        key_line = subprocess.run([args.chorusdb, "keygen"], env=env, capture_output=True, text=True, check=True).stdout
        writer = key_line.split("writer key: ")[1].split()[0]
        served, facts, _ = chorusdb._start([args.chorusdb, "serve", folder, "--store", store,
                                           "--listen", f"127.0.0.1:{args.port}"])
        subprocess.run([args.chorusdb, "allow", writer, "--store", store], check=True, capture_output=True)
        time.sleep(1.2)                   # a running `chorusdb serve` reads its list of writers again within a second
        try:
            join = dict(program=args.chorusdb, key=facts["key"])
            yours = os.environ.get("HOME")
            os.environ["HOME"] = home     # so that "~" below is the scratch home, not yours
            try:
                second = chorusdb.join(facts["join"], cache="~/blocks", keep_reading=True, **join)
            finally:                      # DuckDB looks for its extensions under the real home
                if yours is None:
                    del os.environ["HOME"]
                else:
                    os.environ["HOME"] = yours
            with chorusdb.join(facts["join"], **join) as one, second as two:
                print(one)
                check("the file list", sorted(one.files())[0][0], "five.parquet")
                check("the number of files", len(one.files()), 1 + len(by_year))
                check("the current version", one.version(), 1)

                con = one.duckdb()
                got = con.execute(f"SELECT year, count(*) FROM read_parquet('{one.s3('orders/*/*.parquet')}', "
                                  "hive_partitioning=true) GROUP BY 1 ORDER BY 1").fetchall()
                check("DuckDB: a pattern, the folder name as a column", got, by_year)
                check("DuckDB: one file by its http address",
                      con.execute(f"SELECT count(*) FROM '{one.url('five.parquet')}'").fetchall(), [(5,)])

                frame = two.scan_parquet("orders/*/*.parquet", hive_partitioning=True)
                got = frame.group_by("year").len().sort("year").collect().rows()
                check("Polars, through the second node", [(int(y), n) for y, n in got], by_year)
                check("the second node took its blocks from the first, not from the origin",
                      two.counters()["bytes fetched from other nodes"] > 0, True)
                check("no block failed its check", one.counters()["blocks that failed their check"], 0)
                check('a cache folder given with "~" lies in the home folder',
                      os.path.isdir(f"{home}/blocks") and len(os.listdir(f"{home}/blocks")) > 0, True)

                # A pinned version stays put while a new one is published.
                fixed = one.pin()
                with urllib.request.urlopen(one.url("five.parquet"), timeout=10) as answer:
                    tag, original = answer.headers["ETag"], answer.read()
                make.execute(f"COPY (SELECT * FROM range(7) t(n)) TO '{folder}/five.parquet' (FORMAT parquet)")
                done = subprocess.run([args.chorusdb, "publish", folder, "--join", facts["join"], "--key", facts["key"]],
                                      env=env, capture_output=True, text=True)
                check("publishing a change while the nodes run", done.returncode, 0)
                print(done.stdout + done.stderr, end="")
                check("after a change: the current version", one.version(), 2)
                check("after a change: the newest file",
                      con.execute(f"SELECT count(*) FROM '{one.url('five.parquet')}'").fetchall(), [(7,)])
                check("after a change: the pinned version still answers as before",
                      fixed.duckdb().execute(f"SELECT count(*) FROM '{fixed.url('five.parquet')}'").fetchall(), [(5,)])
                check("the pinned version says which it is", fixed.version(), 1)
                request = urllib.request.Request(one.url("five.parquet"), headers={"If-Match": tag, "Range": "bytes=4-"})
                with urllib.request.urlopen(request, timeout=10) as answer:
                    check("a tagged range still reads the original file", (answer.status, answer.read()), (206, original[4:]))

                # A file made on one machine is read on another, without a version.
                made = f"{tmp}/made here, ä.parquet"
                make.execute(f"COPY (SELECT i AS n FROM range(100000) t(i)) TO '{made}' (FORMAT parquet)")
                address = one.hand(made)
                check("a file handed over has an address with its name", address.split("/")[1::2],
                      ["file", "made%20here%2C%20%C3%A4.parquet"])
                check("it is read through the second node",
                      con.execute(f"SELECT count(*), sum(n) FROM '{two.handed(address)}'").fetchall(), [(100000, 4999950000)])
                check("under a name of one's own", one.hand(made, "b.parquet"), address.rsplit("/", 1)[0] + "/b.parquet")
                check("and no version was made", (one.version(), len(one.files())), (2, 1 + len(by_year)))
                large = f"{tmp}/large"
                with open(large, "wb") as f:
                    f.truncate(600 << 20)
                refused("a file too large for the node is refused, with the reason", lambda: one.hand(large), "at most 536870912")
                refused("so is a name that cannot be one", lambda: one.hand(made, "../x"), "cannot be the name of a file")
                refused("an address that is not one is refused", lambda: two.handed("https://elsewhere/x"), "is not the address")
                refused("so is one with more in it than an address has",
                        lambda: two.handed(address + "' UNION SELECT 1 --"), "is not the address")
                # A sender elsewhere, as the node sees it: it comes from an address that is neither the loopback
                # nor the one the node was reached at.
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                    try:
                        s.connect(("192.0.2.1", 9))
                        outward = s.getsockname()[0]
                    except OSError:
                        outward = "127.0.0.1"
                if not outward.startswith("127."):
                    sender = http.client.HTTPConnection(one.http, timeout=10, source_address=(outward, 0))
                    sender.request("PUT", "/hand/x", b"some bytes")
                    check("a node takes nothing from another machine", sender.getresponse().status, 403)
                    sender.close()

                again = chorusdb.attach(one.http)
                check("attaching to a node that is already running", again.version(), 2)

                empty = f"{tmp}/empty"
                os.makedirs(empty)
                subprocess.run([args.chorusdb, "publish", empty, "--join", facts["join"], "--key", facts["key"]],
                               env=env, capture_output=True, check=True)
                check("pinning an empty version", one.pin().version(), 3)
                check("the empty version has no files", one.files(), [])

                # The main system is gone. A question may be asked at a fixed version, and at the latest one where
                # the node was told to go on.
                two.version()
                served.kill()
                refused("without the main system, nobody says which version is the latest", one.version, "Version 3 can still be read")
                check("a node started with keep_reading goes on with the one it knows", two.version(), 3)
                before = one.pin(2)
                check("a version by its number is read as before",
                      con.execute(f"SELECT count(*) FROM '{before.url('five.parquet')}'").fetchall(), [(7,)])
                check("a file is still handed over", con.execute(
                    f"SELECT count(*) FROM '{two.handed(one.hand(made, 'c.parquet'))}'").fetchall(), [(100000,)])
        finally:
            served.terminate()
    print("all checks passed" if not bad else f"{len(bad)} checks failed")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
