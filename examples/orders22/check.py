#!/usr/bin/env python3
"""Orders-22 through chorusdb: 8 tables, 22 questions with joins.

Makes the tables as Parquet files with DuckDB's `tpch` extension, starts a local swarm
over them, runs all 22 questions three ways (from the files directly,
through node 1, through node 2) and checks that every answer is the same.

    python3 check.py --chorusdb ../../target/release/chorusdb [--sf 1] [--nodes 2]

Needs the `duckdb` Python package. If `polars` is installed, one join is
also run with it.
"""
import argparse, os, re, subprocess, sys, tempfile, time, urllib.request

import duckdb

TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]


def make_data(folder, sf):
    con = duckdb.connect()
    con.execute("INSTALL tpch; LOAD tpch;")
    con.execute(f"CALL dbgen(sf={sf})")
    for t in TABLES:
        con.execute(f"COPY {t} TO '{folder}/{t}.parquet' (FORMAT parquet)")
    queries = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
    return queries, sum(os.path.getsize(f"{folder}/{t}.parquet") for t in TABLES)


def connect(base, remote):
    con = duckdb.connect()
    if remote:
        con.execute("INSTALL httpfs; LOAD httpfs;")
    for t in TABLES:
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{base}/{t}.parquet')")
    return con


def status(port):
    text = urllib.request.urlopen(f"http://127.0.0.1:{port}/").read().decode()
    return {k.strip(): int(v) for k, v in re.findall(r"^(.*?): (\d+)$", text, re.M)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--sf", type=float, default=1, help="scale factor of the data (1 is about 320 MB of Parquet)")
    ap.add_argument("--nodes", type=int, default=2)
    ap.add_argument("--port", type=int, default=7979)
    args = ap.parse_args()

    with tempfile.TemporaryDirectory(prefix="chorusdb-orders22-") as folder:
        queries, total = make_data(folder, args.sf)
        print(f"Orders-22 data, scale {args.sf:g}: 8 files, {total / 1e6:.0f} MB")
        local = connect(folder, False)
        expected = {n: local.execute(q).fetchall() for n, q in sorted(queries.items())}

        proc = subprocess.Popen(
            [args.chorusdb, "local", folder, "--nodes", str(args.nodes), "--port", str(args.port)],
            stdout=subprocess.PIPE, text=True)
        try:
            for line in proc.stdout:
                if line.strip() == "ready":
                    break
            else:
                sys.exit("chorusdb did not start")

            failed = False
            for i in range(args.nodes):
                port = args.port + i
                # Node 1 by the address fixed to version 1; the others by "latest".
                base = f"http://127.0.0.1:{port}/" + ("v/1" if i == 0 else "latest")
                con = connect(base, True)
                wrong, t0 = [], time.time()
                for n, q in sorted(queries.items()):
                    if con.execute(q).fetchall() != expected[n]:
                        wrong.append(n)
                took = time.time() - t0
                s = status(port)
                peers, origin = s["bytes fetched from other nodes"], s["bytes fetched from the origin"]
                share = 100 * peers / max(1, peers + origin)
                print(f"node {i + 1} ({base}): 22 questions in {took:.1f} s, "
                      f"wrong answers: {wrong or 'none'}; fetched {(peers + origin) / 1e6:.0f} MB, "
                      f"{share:.0f}% of it from other nodes; blocks that failed their check: "
                      f"{s['blocks that failed their check']}")
                failed |= bool(wrong) or s["blocks that failed their check"] != 0
                time.sleep(0.5)  # let this node's report reach the directory

            try:
                import polars as pl
                base = f"http://127.0.0.1:{args.port}/v/1"
                got = (pl.scan_parquet(f"{base}/orders.parquet")
                       .join(pl.scan_parquet(f"{base}/customer.parquet"), left_on="o_custkey", right_on="c_custkey")
                       .group_by("c_mktsegment").agg(pl.len().alias("orders")).sort("c_mktsegment").collect())
                want = local.execute("SELECT c_mktsegment, count(*) FROM orders JOIN customer ON o_custkey = c_custkey "
                                     "GROUP BY 1 ORDER BY 1").fetchall()
                same = [tuple(r) for r in got.iter_rows()] == want
                print(f"Polars, a two-table join through node 1: {'same answer' if same else 'WRONG ANSWER'}")
                failed |= not same
            except ImportError:
                print("Polars is not installed: skipped")
        finally:
            proc.terminate()
            proc.wait()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
