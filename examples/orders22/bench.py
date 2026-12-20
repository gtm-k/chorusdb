#!/usr/bin/env python3
"""Time real DuckDB clients reading the Orders-22 data through chorusdb, far origin.

For each number of clients, and once with sharing between nodes and once
without, this starts a local swarm with one node per client and a slowed
origin, then starts one DuckDB process per client. Each client joins at a
random moment in the first seconds, then asks the 22 Orders-22 questions once,
in its own order, pausing between them. Every answer is checked.

    python3 bench.py --chorusdb ../../target/release/chorusdb --out runs.csv

Output: one row per question asked. Needs the `duckdb` Python package.
"""
import argparse, csv, hashlib, json, os, random, re, subprocess, sys, tempfile, time, urllib.request

import duckdb

TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]


def digest(rows):
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16]


def worker(args):
    """One client: wait for its turn, open the tables, ask every question."""
    plan = json.load(sys.stdin)
    rng = random.Random(plan["seed"])
    time.sleep(max(0.0, plan["join_at"] - time.time()))
    con = duckdb.connect()
    con.execute("LOAD httpfs; SET threads=2; SET http_timeout=900;")
    t = time.time()
    for name in TABLES:
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{plan['base']}/{name}.parquet')")
    print(json.dumps({"question": 0, "start": t, "seconds": time.time() - t, "ok": True}), flush=True)
    order = sorted(plan["queries"])
    rng.shuffle(order)
    for q in order:
        time.sleep(rng.expovariate(1.0 / plan["think"]))
        t = time.time()
        try:
            ok = digest(con.execute(plan["queries"][q]).fetchall()) == plan["expected"][q]
        except Exception as e:  # a failed question is a result too
            print(f"client failed on question {q}: {e}", file=sys.stderr, flush=True)
            ok = False
        print(json.dumps({"question": int(q), "start": t, "seconds": time.time() - t, "ok": ok}), flush=True)


def status(port):
    text = urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=30).read().decode()
    return {k.strip(): int(v) for k, v in re.findall(r"^(.*?): (\d+)$", text, re.M)}


def one_run(args, folder, queries, expected, clients, sharing, seed, port):
    cmd = [args.chorusdb, "local", folder, "--nodes", str(clients), "--port", str(port),
           "--cache-mb", str(args.cache_mb),
           "--origin-mbit", str(args.origin_mbit), "--origin-delay-ms", str(args.origin_delay_ms)]
    if not sharing:
        cmd.append("--no-sharing")
    swarm = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
    rows = []
    try:
        for line in swarm.stdout:
            if line.strip() == "ready":
                break
        else:
            sys.exit("chorusdb did not start")
        rng = random.Random(seed)
        t0 = time.time() + 2.0
        procs = []
        for i in range(clients):
            plan = {"seed": seed * 1000 + i, "join_at": t0 + rng.uniform(0, args.ramp), "think": args.think,
                    "base": f"http://127.0.0.1:{port + i}/v/1", "queries": queries, "expected": expected}
            p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--worker"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            p.stdin.write(json.dumps(plan))
            p.stdin.close()
            procs.append(p)
        for i, p in enumerate(procs):
            for line in p.stdout:
                r = json.loads(line)
                rows.append({"arm": "swarm" if sharing else "baseline", "clients": clients, "seed": seed,
                             "client": i, "question": r["question"], "start_s": round(r["start"] - t0, 3),
                             "seconds": round(r["seconds"], 4), "ok": int(r["ok"])})
            p.wait()
        stats = [status(port + i) for i in range(clients)]
        totals = {"origin_bytes": sum(s["bytes fetched from the origin"] for s in stats),
                  "peer_bytes": sum(s["bytes fetched from other nodes"] for s in stats),
                  "failed_checks": sum(s["blocks that failed their check"] for s in stats)}
    finally:
        swarm.terminate()
        swarm.wait()
    return rows, totals


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker", action="store_true")
    ap.add_argument("--chorusdb")
    ap.add_argument("--out", default="runs.csv")
    ap.add_argument("--sf", type=float, default=0.3)
    ap.add_argument("--clients", default="1,2,5,10,20")
    ap.add_argument("--seeds", default="1")
    ap.add_argument("--origin-mbit", type=int, default=50)
    ap.add_argument("--origin-delay-ms", type=int, default=100)
    ap.add_argument("--ramp", type=float, default=20.0, help="clients join within this many seconds")
    ap.add_argument("--think", type=float, default=0.5, help="mean pause between questions, seconds")
    ap.add_argument("--cache-mb", type=int, default=512)
    ap.add_argument("--port", type=int, default=7400)
    ap.add_argument("--arms", default="swarm,baseline", help="which of the two to run")
    args = ap.parse_args()
    if args.worker:
        return worker(args)

    with tempfile.TemporaryDirectory(prefix="chorusdb-bench-") as folder:
        con = duckdb.connect()
        con.execute("INSTALL tpch; LOAD tpch;")
        con.execute(f"CALL dbgen(sf={args.sf})")
        for t in TABLES:
            con.execute(f"COPY {t} TO '{folder}/{t}.parquet' (FORMAT parquet)")
        queries = {str(n): q for n, q in con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall()}
        local = duckdb.connect()
        for t in TABLES:
            local.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{folder}/{t}.parquet')")
        expected = {n: digest(local.execute(q).fetchall()) for n, q in queries.items()}
        size = sum(os.path.getsize(f"{folder}/{t}.parquet") for t in TABLES)
        print(f"# Orders-22 data, scale {args.sf:g}, {size / 1e6:.0f} MB; origin {args.origin_mbit} Mbit/s, "
              f"{args.origin_delay_ms} ms late; clients join within {args.ramp:g} s; "
              f"think {args.think:g} s", flush=True)

        fields = ["arm", "clients", "seed", "client", "question", "start_s", "seconds", "ok"]
        with open(args.out, "w", newline="") as f:
            f.write(f"# Orders-22 data, scale {args.sf:g} ({size} bytes), origin {args.origin_mbit} Mbit/s and "
                    f"{args.origin_delay_ms} ms, ramp {args.ramp:g} s, think {args.think:g} s. "
                    f"question 0 is opening the eight tables.\n")
            out = csv.DictWriter(f, fieldnames=fields)
            out.writeheader()
            port = args.port
            for seed in [int(s) for s in args.seeds.split(",")]:
                for clients in [int(c) for c in args.clients.split(",")]:
                    for sharing in [arm == "swarm" for arm in args.arms.split(",")]:
                        t = time.time()
                        rows, totals = one_run(args, folder, queries, expected, clients, sharing, seed, port)
                        port += clients + 3
                        out.writerows(rows)
                        f.flush()
                        asked = sorted(r["seconds"] for r in rows if r["question"] > 0)
                        wrong = sum(1 for r in rows if not r["ok"])
                        print(f"{'swarm' if sharing else 'baseline':8} clients {clients:3} seed {seed}: "
                              f"median {asked[len(asked) // 2]:.2f} s, mean {sum(asked) / len(asked):.2f} s, "
                              f"wrong {wrong}, origin {totals['origin_bytes'] / 1e6:.0f} MB, "
                              f"peers {totals['peer_bytes'] / 1e6:.0f} MB, failed checks {totals['failed_checks']}, "
                              f"took {time.time() - t:.0f} s", flush=True)


if __name__ == "__main__":
    main()
