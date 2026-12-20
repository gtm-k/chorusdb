#!/usr/bin/env python3
"""Make the data and the questions for one benchmark, as a folder.

    python3 prepare.py orders22 --sf 1 --out data/orders22
    python3 prepare.py retail99 --sf 1 --out data/retail99
    python3 prepare.py clickbench --files 5 --out data/clickbench
    python3 prepare.py orders22 --out data/orders22 --answers-only

The folder gets the Parquet files and `suite.json`: the statements that
open the tables (with {base} where the files' address goes), the
questions, and for each question a fingerprint of the right answer, worked
out here from the files on disk. With --answers-only the files and the
questions already in the folder are kept and only the answers are worked
out again.

Some questions have more than one right answer: they end in ORDER BY ...
LIMIT, and rows tie at the cut. For every question that ends in LIMIT the
folder therefore also gets `pools/<question>.bin`: every row of the answer
without the LIMIT. An answer that differs from the one worked out here is
accepted later only if it has the right number of rows and every row of it
is in that pool (common.py, second_look).

Needs the `duckdb` Python package. Orders-22 and Retail-99 are made by
DuckDB's own generators (its `tpch` and `tpcds` extensions; what that
means for the results is in docs/BENCHMARKS.md, section 6). ClickBench
files are downloaded.
"""
import argparse, json, os, shutil, sys, urllib.request

import duckdb

from common import digest, fingerprint, without_cut, write_pool

POOL_MOST = 30_000_000      # rows; a larger full answer gets no pool

CLICKBENCH_DATA = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{n}.parquet"
CLICKBENCH_QUERIES = "https://raw.githubusercontent.com/ClickHouse/ClickBench/main/duckdb-parquet/queries.sql"
# The view and the helper ClickBench's own DuckDB-on-Parquet entry uses
# (its create.sql), with a list of files where it has a pattern.
CLICKBENCH_MACRO = "CREATE MACRO toDateTime(t) AS epoch_ms(t * 1000)"
CLICKBENCH_VIEW = ("CREATE VIEW hits AS SELECT * REPLACE (make_date(EventDate) AS EventDate) "
                   "FROM read_parquet([{files}], binary_as_string=True)")


def fetch(url, path):
    request = urllib.request.Request(url, headers={"User-Agent": "benchmark-data-fetch"})
    with urllib.request.urlopen(request, timeout=600) as r, open(path + ".part", "wb") as f:
        while True:
            piece = r.read(1 << 20)
            if not piece:
                break
            f.write(piece)
    os.rename(path + ".part", path)


def generated(out, sf, extension, call, list_queries):
    con = duckdb.connect()
    con.execute(f"INSTALL {extension}; LOAD {extension}; CALL {call}(sf={sf})")
    tables = sorted(r[0] for r in con.execute("SHOW TABLES").fetchall())
    for t in tables:
        con.execute(f"COPY {t} TO '{out}/{t}.parquet' (FORMAT parquet)")
    queries = {str(n): q for n, q in con.execute(f"SELECT query_nr, query FROM {list_queries}()").fetchall()}
    setup = [f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{{base}}/{t}.parquet')" for t in tables]
    return [f"{t}.parquet" for t in tables], setup, queries


def clickbench(out, files, queries_file):
    names = [f"hits_{n}.parquet" for n in range(files)]
    for n, name in enumerate(names):
        if not os.path.exists(f"{out}/{name}"):
            print(f"downloading {name}", flush=True)
            fetch(CLICKBENCH_DATA.format(n=n), f"{out}/{name}")
    if queries_file:
        text = open(queries_file).read()
    else:
        text = urllib.request.urlopen(CLICKBENCH_QUERIES, timeout=60).read().decode()
    queries = {str(i + 1): q.strip().rstrip(";") for i, q in enumerate(l for l in text.splitlines() if l.strip())}
    setup = [CLICKBENCH_VIEW.replace("{files}", ", ".join(f"'{{base}}/{n}'" for n in names)), CLICKBENCH_MACRO]
    return names, setup, queries


def answers(out, setup, queries, threads):
    con = duckdb.connect()
    con.execute(f"SET threads={threads}")
    for s in setup:
        con.execute(s.replace("{base}", out))
    result = {}
    for n, q in queries.items():
        rows = con.execute(q).fetchall()
        result[n] = (digest(rows), len(rows))
    return result


def pools(out, setup, queries):
    """For each question that ends in LIMIT: every row of its answer without the LIMIT."""
    con = duckdb.connect()
    con.execute("SET threads=4")
    for s in setup:
        con.execute(s.replace("{base}", out))
    shutil.rmtree(f"{out}/pools", ignore_errors=True)
    os.makedirs(f"{out}/pools")
    made = {}
    for n, q in queries.items():
        full = without_cut(q)
        if full is None:
            continue
        answer, prints = con.execute(full), []
        while len(prints) <= POOL_MOST:
            rows = answer.fetchmany(100_000)
            if not rows:
                break
            prints.extend(fingerprint(r) for r in rows)
        if len(prints) > POOL_MOST:
            continue
        write_pool(f"{out}/pools/{n}.bin", prints)
        made[n] = len(prints)
    return made


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("suite", choices=["orders22", "retail99", "clickbench"])
    ap.add_argument("--out", required=True)
    ap.add_argument("--sf", type=float, default=1)
    ap.add_argument("--files", type=int, default=5, help="clickbench: how many of the 100 files")
    ap.add_argument("--queries", help="clickbench: a local copy of queries.sql")
    ap.add_argument("--answers-only", action="store_true",
                    help="keep the files and questions already in --out; work out the answers again")
    args = ap.parse_args()
    out = os.path.abspath(args.out)
    os.makedirs(out, exist_ok=True)

    if args.answers_only:
        old = json.load(open(f"{out}/suite.json"))
        if old["name"] != args.suite:
            sys.exit(f"{out} holds {old['name']}, not {args.suite}")
        files, setup, queries, title = old["files"], old["setup"], old["queries"], old["title"]
    elif args.suite == "orders22":
        files, setup, queries = generated(out, args.sf, "tpch", "dbgen", "tpch_queries")
        title = f"Orders-22, scale factor {args.sf:g}"
    elif args.suite == "retail99":
        files, setup, queries = generated(out, args.sf, "tpcds", "dsdgen", "tpcds_queries")
        title = f"Retail-99, scale factor {args.sf:g}"
    else:
        files, setup, queries = clickbench(out, args.files, args.queries)
        title = f"ClickBench questions on the first {args.files} of its 100 files"

    one, four = answers(out, setup, queries, 1), answers(out, setup, queries, 4)
    made = pools(out, setup, queries)
    expected = {n: {"rows": one[n][1], "digest": one[n][0] if one[n] == four[n] else None, "pool": made.get(n, 0)}
                for n in queries}
    size = sum(os.path.getsize(f"{out}/{f}") for f in files)
    suite = {"name": args.suite, "title": title, "files": files, "bytes": size,
             "setup": setup, "queries": queries, "expected": expected}
    with open(f"{out}/suite.json", "w") as f:
        json.dump(suite, f, indent=1)
    twice = sum(1 for e in expected.values() if e["digest"])
    weak = sorted((n for n, e in expected.items() if not e["digest"] and not e["pool"]), key=int)
    print(f"{title}: {len(files)} files, {size / 1e6:.0f} MB, {len(queries)} questions; "
          f"{twice} gave the same answer twice; {len(made)} end in LIMIT and have a pool of "
          f"{sum(made.values()):,} rows in all; checked by the number of rows only: {', '.join(weak) or 'none'}")


if __name__ == "__main__":
    sys.exit(main())
