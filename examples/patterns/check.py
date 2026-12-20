#!/usr/bin/env python3
"""Read many files at once through a chorusdb node, by pattern.

Makes a small folder with one plain file and one table split into folders
by year, starts a swarm of two nodes on this machine, and checks that
DuckDB and Polars find the files through `s3://` addresses with patterns,
that folders named `year=...` come back as a column, and that the plain
list of files can be read.

    python3 check.py --chorusdb ../../target/release/chorusdb

Needs the `duckdb` and `polars` Python packages.
"""
import argparse, subprocess, sys, tempfile

import duckdb
import polars as pl


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--port", type=int, default=7979)
    args = ap.parse_args()
    ok = True

    def check(what, got, want):
        nonlocal ok
        good = got == want
        ok &= good
        print(f"  {'ok  ' if good else 'FAIL'}  {what}" + ("" if good else f": got {got!r}, wanted {want!r}"))

    with tempfile.TemporaryDirectory(prefix="chorusdb-patterns-") as folder:
        make = duckdb.connect()
        make.execute("INSTALL tpch; LOAD tpch; CALL dbgen(sf=0.05)")
        make.execute(f"COPY nation TO '{folder}/nation.parquet' (FORMAT parquet)")
        make.execute(f"COPY (SELECT *, year(o_orderdate) AS year FROM orders) TO '{folder}/orders' "
                     "(FORMAT parquet, PARTITION_BY (year))")
        make.execute(f"COPY (SELECT * FROM region) TO '{folder}/odd name & co.parquet' (FORMAT parquet)")
        by_year = make.execute("SELECT year(o_orderdate), count(*) FROM orders GROUP BY 1 ORDER BY 1").fetchall()
        orders = sum(n for _, n in by_year)

        swarm = subprocess.Popen([args.chorusdb, "local", folder, "--nodes", "2", "--port", str(args.port)],
                                 stdout=subprocess.PIPE, text=True)
        try:
            for line in swarm.stdout:
                if line.strip() == "ready":
                    break
            else:
                sys.exit("chorusdb did not start")
            for node in (args.port, args.port + 1):
                print(f"node on port {node}")
                con = duckdb.connect()
                con.execute("INSTALL httpfs; LOAD httpfs;")
                con.execute(f"CREATE SECRET (TYPE s3, KEY_ID '', SECRET '', ENDPOINT '127.0.0.1:{node}', "
                            "URL_STYLE 'path', USE_SSL false)")
                ask = lambda q: con.execute(q).fetchall()
                check("DuckDB: every file of the current version",
                      len(ask("SELECT * FROM glob('s3://latest/**')")), 2 + len(by_year))
                check("DuckDB: a pattern over folders, the folder name as a column",
                      ask("SELECT year, count(*) FROM read_parquet('s3://latest/orders/*/*.parquet', "
                          "hive_partitioning=true) GROUP BY year ORDER BY year"), by_year)
                check("DuckDB: the same at a fixed version",
                      ask("SELECT count(*) FROM read_parquet('s3://v/1/orders/**/*.parquet')"), [(orders,)])
                check("DuckDB: a name with spaces and an ampersand",
                      ask("SELECT count(*) FROM read_parquet('s3://latest/odd*.parquet')"), [(5,)])
                check("DuckDB: the plain list of files",
                      ask(f"SELECT count(*), sum(bytes) > 0 FROM read_csv('http://127.0.0.1:{node}/latest/')"),
                      [(2 + len(by_year), True)])
                opts = {"aws_endpoint_url": f"http://127.0.0.1:{node}", "aws_allow_http": "true",
                        "aws_skip_signature": "true", "aws_region": "us-east-1"}
                got = (pl.scan_parquet("s3://latest/orders/*/*.parquet", storage_options=opts, hive_partitioning=True)
                       .group_by("year").len().sort("year").collect().rows())
                check("Polars: a pattern over folders, the folder name as a column", got, by_year)
                check("Polars: a folder at a fixed version",
                      pl.scan_parquet("s3://v/1/orders/", storage_options=opts).select(pl.len()).collect().item(),
                      orders)
        finally:
            swarm.terminate()
            swarm.wait()
    print("\nall checks passed" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
