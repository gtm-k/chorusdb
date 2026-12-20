#!/usr/bin/env python3
"""Run one prepared benchmark with several clients, the data reached five ways.

    python3 run.py --chorusdb ../target/release/chorusdb --data data/orders22 --out results/orders22.csv

Each client is its own DuckDB process. It opens the tables, then asks every
question of the benchmark once, in its own order. Every answer is checked
against the answer worked out from the files on disk by prepare.py. In
the `ok` column: 1 the same answer; 2 another right answer of a question
with ties at its LIMIT (common.py, second_look); 3 only the number of rows
could be checked; 0 wrong.

The five ways ("arms"):

  local        the files on this machine's disk. No network: the floor.
  direct       DuckDB reads from one plain, far web server with HTTP range
               requests (plain_origin.py). What people do today.
  origin-only  each client has its own chorusdb node, and the nodes may
               fetch only from the far origin.
  swarm        the same, and nodes fetch from each other first.
  bucket       the files stay on the plain, far web server of `direct`
               (`chorusdb serve --source`); each client has its own node,
               which reads blocks from that server or from another node.
               Nothing is copied to an origin beforehand. The serving
               program is told how much the far server can send
               (--source-mbit), as the origin of `swarm` knows its own
               link, and keeps count for it. Not run unless named with
               --arms.
  bucket-uncounted  the same, and nobody is told what the far server can
               send. Not run unless named.

"Far" is the same slow link in the last four: at most --origin-mbit in
total, whoever asks, and every answer --origin-delay-ms late.

Every program is started fresh for each run and every cache starts empty.
With --passes 2 each client asks everything a second time (a "hot" pass).
With --one-first, one client asks everything alone before the others join:
what a reader meets when someone was there before.

Output: one row per question asked (appended to --out), and one row per
run in the file beside it ending in `.runs.csv`.
Needs the `duckdb` Python package.
"""
import argparse, csv, json, os, random, re, shutil, signal, subprocess, sys, tempfile, threading, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from common import SAME, TIE, ROWS_ONLY, WRONG, digest, second_look  # noqa: E402

ARMS = ["local", "direct", "origin-only", "swarm", "bucket", "bucket-uncounted"]
DEFAULT_ARMS = ARMS[:4]


def worker():
    """One client: wait for its turn, open the tables, ask every question."""
    import duckdb
    plan = json.load(sys.stdin)
    rng = random.Random(plan["seed"])
    time.sleep(max(0.0, plan["join_at"] - time.time()))
    con = duckdb.connect()
    con.execute(f"SET threads={plan['threads']}; SET memory_limit='{plan['memory_mb']}MB'; "
                f"SET temp_directory='{plan['temp']}';")
    if plan["base"].startswith("http"):
        con.execute("LOAD httpfs; SET http_timeout=3600;")
    t = time.time()
    for s in plan["setup"]:
        con.execute(s.replace("{base}", plan["base"]))
    print(json.dumps({"pass": 1, "question": "open", "start": t, "seconds": time.time() - t, "ok": SAME}), flush=True)
    for turn in range(1, plan["passes"] + 1):
        order = sorted(plan["queries"])
        rng.shuffle(order)
        for q in order:
            time.sleep(rng.expovariate(1.0 / plan["think"]) if plan["think"] > 0 else 0)
            want = plan["expected"][q]
            t = time.time()
            try:
                rows = con.execute(plan["queries"][q]).fetchall()
                same = len(rows) == want["rows"] and want["digest"] is not None and digest(rows) == want["digest"]
                took = time.time() - t
                ok = SAME if same else second_look(rows, want, f"{plan['pools']}/{q}.bin")
            except Exception as e:  # a failed question is a result too
                print(f"client failed on question {q}: {e}", file=sys.stderr, flush=True)
                took, ok = time.time() - t, WRONG
            print(json.dumps({"pass": turn, "question": q, "start": t, "seconds": took, "ok": ok}), flush=True)


class Program:
    """A running program and the `name: value` lines it printed before `ready`."""

    def __init__(self, args):
        self.proc = subprocess.Popen(args, stdout=subprocess.PIPE, text=True)
        self.facts = {}
        for line in self.proc.stdout:
            line = line.rstrip("\n")
            if line == "ready":
                break
            if ": " in line:
                name, value = line.split(": ", 1)
                self.facts[name] = value
        else:
            sys.exit(f"did not start: {' '.join(args)}")
        threading.Thread(target=lambda: [None for _ in self.proc.stdout], daemon=True).start()

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()


def counters(address):
    text = urllib.request.urlopen(f"http://{address}/", timeout=60).read().decode()
    return {k.strip(): int(v) for k, v in re.findall(r"^(.*?): (\d+)$", text, re.M)}


def one_run(args, suite, arm, clients, seed, port, work):
    """Start what the arm needs, run the clients, return (rows, totals)."""
    running, bases = [], []
    link = ["--origin-mbit", str(args.origin_mbit), "--origin-delay-ms", str(args.origin_delay_ms)]
    try:
        if arm == "local":
            bases = [args.data] * clients
        elif arm == "direct":
            running.append(Program([sys.executable, f"{HERE}/plain_origin.py", args.data, "--port", str(port),
                                    "--mbit", str(args.origin_mbit), "--delay-ms", str(args.origin_delay_ms)]))
            bases = [f"http://127.0.0.1:{port}"] * clients
        elif arm in ("bucket", "bucket-uncounted"):
            origin = [sys.executable, f"{HERE}/plain_origin.py", args.data]
            told = ["--source-mbit", str(args.origin_mbit)] if arm == "bucket" and args.origin_mbit > 0 else []
            running.append(Program(origin + ["--port", str(port), "--mbit", str(args.origin_mbit),
                                             "--delay-ms", str(args.origin_delay_ms)]))
            # The lists that describe the files come over the same far link.
            serving = Program([args.chorusdb, "serve", "--store", f"{work}/store", "--open",
                               "--source", f"http://127.0.0.1:{port}/", "--listen", f"127.0.0.1:{port + 2}"]
                              + told + link)
            running.append(serving)
            # The index is made beforehand and is not part of what is timed:
            # the same files are read from a copy of the server without the
            # slow link, so that the far server's count holds only readers.
            near = Program(origin + ["--port", str(port + 4), "--mbit", "0", "--delay-ms", "0"])
            done = subprocess.run([args.chorusdb, "index"] + suite["files"] +
                                  ["--source", f"http://127.0.0.1:{port + 4}/",
                                   "--join", serving.facts["join"], "--key", serving.facts["key"]],
                                  capture_output=True, text=True)
            near.stop()
            if done.returncode != 0 or "indexed as version 2" not in done.stdout:
                sys.exit(f"the index failed: {done.stdout}{done.stderr}")
            for i in range(clients):
                running.append(Program([args.chorusdb, "node", "--join", serving.facts["join"],
                                        "--key", serving.facts["key"], "--http", f"127.0.0.1:{port + 6 + i}",
                                        "--cache", f"{work}/cache{i}", "--cache-mb", str(args.cache_mb)]))
            bases = [f"http://127.0.0.1:{port + 6 + i}/v/2" for i in range(clients)]
        else:
            serving = Program([args.chorusdb, "serve", args.data, "--store", f"{work}/store",
                               "--listen", f"127.0.0.1:{port}"] + link)
            running.append(serving)
            nodes = []
            for i in range(clients):
                cmd = [args.chorusdb, "node", "--join", serving.facts["join"], "--key", serving.facts["key"],
                       "--http", f"127.0.0.1:{port + 2 + i}", "--cache", f"{work}/cache{i}",
                       "--cache-mb", str(args.cache_mb)]
                if arm == "origin-only":
                    cmd.append("--no-sharing")
                nodes.append(Program(cmd))
                running.append(nodes[-1])
            bases = [f"http://127.0.0.1:{port + 2 + i}/v/1" for i in range(clients)]

        rng = random.Random(seed)
        t0 = time.time() + 2.0
        rows = []

        def start(i, join_at):
            plan = {"seed": seed * 1000 + i, "join_at": join_at,
                    "think": args.think, "base": bases[i], "threads": args.threads, "memory_mb": args.memory_mb,
                    "temp": f"{work}/tmp{i}", "passes": args.passes,
                    "setup": suite["setup"], "queries": suite["queries"], "expected": suite["expected"],
                    "pools": f"{args.data}/pools"}
            p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--worker"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            p.stdin.write(json.dumps(plan))
            p.stdin.close()
            return p

        def collect(i, p):
            for line in p.stdout:
                r = json.loads(line)
                rows.append({"suite": suite["name"], "arm": arm, "clients": clients, "seed": seed, "client": i,
                             "pass": r["pass"], "question": r["question"], "start_s": round(r["start"] - t0, 3),
                             "seconds": round(r["seconds"], 4), "ok": int(r["ok"])})
            p.wait()

        first = 0
        if args.one_first and clients > 1:
            # Client 0 comes first and finishes; only then do the others join.
            collect(0, start(0, t0))
            first = 1
        later = time.time() + 1.0 if first else t0
        procs = [(i, start(i, later + (rng.uniform(0, args.ramp) if clients > 1 else 0.0)))
                 for i in range(first, clients)]
        for i, p in procs:
            collect(i, p)
        totals = {"origin_bytes": 0, "peer_bytes": 0, "failed_checks": 0}
        if arm == "direct":
            totals["origin_bytes"] = counters(f"127.0.0.1:{port + 1}")["bytes sent"]
        elif arm in ("bucket", "bucket-uncounted"):
            # What the far server itself counted, plus the lists the nodes
            # took from the origin (what they fetched there in all, less
            # what came from the web address).
            totals["origin_bytes"] = counters(f"127.0.0.1:{port + 1}")["bytes sent"]
            for i in range(clients):
                s = counters(f"127.0.0.1:{port + 6 + i}")
                totals["origin_bytes"] += (s["bytes fetched from the origin"]
                                           - s["bytes fetched from that address (counted with the origin's above)"])
                totals["peer_bytes"] += s["bytes fetched from other nodes"]
                totals["failed_checks"] += s["blocks that failed their check"]
                if os.environ.get("CHORUSDB_BENCH_SAY"):
                    print("  node", i, {k: v for k, v in s.items() if k != "current version"}, file=sys.stderr)
        elif arm != "local":
            for i in range(clients):
                s = counters(f"127.0.0.1:{port + 2 + i}")
                totals["origin_bytes"] += s["bytes fetched from the origin"]
                totals["peer_bytes"] += s["bytes fetched from other nodes"]
                totals["failed_checks"] += s["blocks that failed their check"]
        return rows, totals
    finally:
        for p in reversed(running):
            p.stop()


def middle(values):
    values = sorted(values)
    return values[len(values) // 2] if values else float("nan")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker", action="store_true")
    ap.add_argument("--chorusdb")
    ap.add_argument("--data", help="a folder made by prepare.py")
    ap.add_argument("--out", default="runs.csv")
    ap.add_argument("--arms", default=",".join(DEFAULT_ARMS))
    ap.add_argument("--clients", default="1,2,5,10,20")
    ap.add_argument("--seeds", default="1")
    ap.add_argument("--origin-mbit", type=int, default=50)
    ap.add_argument("--origin-delay-ms", type=int, default=100)
    ap.add_argument("--ramp", type=float, default=20.0, help="clients join within this many seconds")
    ap.add_argument("--think", type=float, default=0.5, help="mean pause between questions, seconds")
    ap.add_argument("--passes", type=int, default=1)
    ap.add_argument("--one-first", action="store_true",
                    help="client 0 asks everything alone first; the others join when it has finished")
    ap.add_argument("--threads", type=int, default=2, help="DuckDB threads per client")
    ap.add_argument("--memory-mb", type=int, default=600, help="DuckDB memory limit per client")
    ap.add_argument("--cache-mb", type=int, default=4096, help="each node's cache")
    ap.add_argument("--port", type=int, default=17000)
    ap.add_argument("--work", help="folder for stores, caches and temporary files (default: a temporary one)")
    args = ap.parse_args()
    if args.worker:
        return worker()
    args.data = os.path.abspath(args.data)
    suite = json.load(open(f"{args.data}/suite.json"))
    arms = args.arms.split(",")
    for a in arms:
        if a not in ARMS:
            sys.exit(f"unknown arm {a}; choose from {', '.join(ARMS)}")

    fields = ["suite", "arm", "clients", "seed", "client", "pass", "question", "start_s", "seconds", "ok"]
    run_fields = ["suite", "arm", "clients", "seed", "origin_mbit", "origin_delay_ms", "ramp_s", "think_s",
                  "passes", "threads", "memory_mb", "one_first", "data_bytes", "origin_bytes", "peer_bytes",
                  "failed_checks", "wrong", "asked", "expected", "median_question_s", "median_client_s",
                  "first_client_s", "took_s"]
    runs_path = re.sub(r"\.csv$", "", args.out) + ".runs.csv"
    new = not os.path.exists(args.out)
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    print(f"# {suite['title']}: {len(suite['files'])} files, {suite['bytes'] / 1e6:.0f} MB, "
          f"{len(suite['queries'])} questions; far link {args.origin_mbit} Mbit/s and {args.origin_delay_ms} ms",
          flush=True)
    with open(args.out, "a", newline="") as f, open(runs_path, "a", newline="") as g:
        out, runs = csv.DictWriter(f, fieldnames=fields), csv.DictWriter(g, fieldnames=run_fields)
        if new:
            out.writeheader()
            runs.writeheader()
        port = args.port
        for seed in [int(s) for s in args.seeds.split(",")]:
            for clients in [int(c) for c in args.clients.split(",")]:
                for arm in arms:
                    work = tempfile.mkdtemp(prefix="chorusdb-bench-", dir=args.work)
                    t = time.time()
                    try:
                        rows, totals = one_run(args, suite, arm, clients, seed, port, work)
                    finally:
                        shutil.rmtree(work, ignore_errors=True)
                    port += clients + 8
                    out.writerows(rows)
                    f.flush()
                    # With --one-first the first client is reported on its own
                    # and the middle is taken over those who joined after it.
                    lead = args.one_first and clients > 1
                    asked = [r["seconds"] for r in rows
                             if r["question"] != "open" and r["pass"] == 1 and not (lead and r["client"] == 0)]
                    per_client = {}
                    for r in rows:
                        if r["pass"] == 1:
                            per_client[r["client"]] = per_client.get(r["client"], 0.0) + r["seconds"]
                    first_client = per_client.pop(0) if lead else None
                    wrong = sum(1 for r in rows if r["ok"] == WRONG)
                    ties = sum(1 for r in rows if r["ok"] == TIE)
                    weak = sum(1 for r in rows if r["ok"] == ROWS_ONLY)
                    expected = clients * args.passes * len(suite["queries"]) + clients
                    if len(rows) != expected:
                        print(f"!! {len(rows)} rows, expected {expected}: a client stopped early", flush=True)
                    runs.writerow({"suite": suite["name"], "arm": arm, "clients": clients, "seed": seed,
                                   "origin_mbit": args.origin_mbit, "origin_delay_ms": args.origin_delay_ms,
                                   "ramp_s": args.ramp, "think_s": args.think, "passes": args.passes,
                                   "threads": args.threads, "memory_mb": args.memory_mb,
                                   "one_first": int(args.one_first), "data_bytes": suite["bytes"], **totals,
                                   "wrong": wrong, "asked": len(rows), "expected": expected,
                                   "median_question_s": round(middle(asked), 4),
                                   "median_client_s": round(middle(per_client.values()), 3),
                                   "first_client_s": "" if first_client is None else round(first_client, 3),
                                   "took_s": round(time.time() - t, 1)})
                    g.flush()
                    print(f"{arm:11} clients {clients:3} seed {seed}: middle client waited "
                          f"{middle(per_client.values()):8.2f} s for its answers; middle question "
                          f"{middle(asked):7.3f} s; wrong {wrong}; judged by the rule for ties {ties}; by rows only {weak}; origin sent {totals['origin_bytes'] / 1e6:7.0f} MB; "
                          f"from other nodes {totals['peer_bytes'] / 1e6:7.0f} MB; failed checks "
                          f"{totals['failed_checks']}; took {time.time() - t:.0f} s", flush=True)


if __name__ == "__main__":
    sys.exit(main())
