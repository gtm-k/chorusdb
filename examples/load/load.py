#!/usr/bin/env python3
"""Load your data into a folder chorusdb can publish.

chorusdb serves files; DuckDB and Polars read Parquet best. This turns CSV
files, JSON files, Parquet files and database tables into one Parquet file
per table, sorted the way you ask, and (with --publish) hands the folder
to a running swarm as its next version.

    # two CSV files and one table from a SQLite database
    python3 load.py --out warehouse \\
        sales=exports/sales_2026.csv \\
        customers='exports/customers*.csv' \\
        products=sql:'SELECT * FROM shop.products' \\
        --attach shop=sqlite:shop.db \\
        --sort sales=day

    # the same, and publish it to a running swarm
    python3 load.py --out warehouse sales=exports/sales_2026.csv --sort sales=day \\
        --publish --chorusdb ./chorusdb --join 10.0.0.5:7400 --key <key>

A source is a file (or a pattern such as 'data/*.csv'; .csv, .tsv, .json,
.ndjson and .parquet are recognised) or `sql:` followed by any query
DuckDB can run. `--attach NAME=KIND:WHERE` makes a database visible to
those queries: KIND is sqlite, postgres or mysql and WHERE is the file or
connection string (DuckDB downloads its connector for that kind the first
time).

Why sort: DuckDB skips the parts of a Parquet file whose minimum and
maximum rule them out, so a table sorted by the column people filter on
(usually the date) is read in pieces instead of whole. Through chorusdb
that means fewer blocks to fetch.

A table that is given again replaces its file; tables that are not named
stay as they are in the folder. Publishing sends only the blocks the swarm
does not hold yet: tables that did not change cost nothing, and a table
that did change is sent again in part or in whole, depending on how far
the change moved its bytes (docs/DESIGN.md, C11).

Needs the `duckdb` Python package (pip install duckdb).
"""
import argparse, os, re, subprocess, sys

import duckdb

NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
READERS = {".csv": "read_csv_auto", ".tsv": "read_csv_auto", ".json": "read_json_auto",
           ".ndjson": "read_json_auto", ".parquet": "read_parquet"}


def quote(text):
    return "'" + text.replace("'", "''") + "'"


def pairs(items, what):
    out = {}
    for item in items:
        name, sep, value = item.partition("=")
        if not sep or not NAME.match(name) or not value:
            sys.exit(f"{what} must look like name=value, with a plain name: {item!r}")
        out[name] = value
    return out


def select(source):
    """The query that yields a table's rows."""
    if source.startswith("sql:"):
        return source[4:]
    kind = os.path.splitext(source.rstrip("*"))[1].lower() or os.path.splitext(source)[1].lower()
    reader = READERS.get(kind)
    if reader is None:
        sys.exit(f"do not know how to read {source!r}: use .csv, .tsv, .json, .ndjson, .parquet or sql:...")
    return f"SELECT * FROM {reader}({quote(source)})"


def main():
    ap = argparse.ArgumentParser(description="Turn files and database tables into Parquet files for chorusdb.")
    ap.add_argument("tables", nargs="+", metavar="TABLE=SOURCE")
    ap.add_argument("--out", required=True, help="folder to write TABLE.parquet files into")
    ap.add_argument("--sort", action="append", default=[], metavar="TABLE=COLUMN[,COLUMN]",
                    help="sort a table by these columns before writing")
    ap.add_argument("--attach", action="append", default=[], metavar="NAME=KIND:WHERE",
                    help="a database to read from in sql: sources (sqlite, postgres, mysql)")
    ap.add_argument("--rows-per-group", type=int, default=122880,
                    help="rows per row group; smaller groups let a reader skip more, at some cost in file size")
    ap.add_argument("--publish", action="store_true", help="publish the folder to a running swarm when done")
    ap.add_argument("--chorusdb", default="chorusdb", help="the chorusdb program (for --publish)")
    ap.add_argument("--join", help="the coordinator's address (for --publish)")
    ap.add_argument("--key", help="the swarm's key (for --publish)")
    ap.add_argument("--writer-key", help="the file with your writer's key (for --publish; "
                                         "default: the one `chorusdb keygen` made, ~/.chorusdb/writer.key)")
    args = ap.parse_args()
    if args.publish and not (args.join and args.key):
        sys.exit("--publish needs --join and --key: `chorusdb serve` prints them")

    tables, sorts = pairs(args.tables, "a table"), pairs(args.sort, "--sort")
    for name in sorts:
        if name not in tables:
            sys.exit(f"--sort names {name!r}, which is not one of the tables given")
    con = duckdb.connect()
    for name, where in pairs(args.attach, "--attach").items():
        kind, sep, place = where.partition(":")
        if not sep or kind not in ("sqlite", "postgres", "mysql"):
            sys.exit(f"--attach {name}: say sqlite:FILE, postgres:CONNECTION or mysql:CONNECTION")
        con.execute(f"INSTALL {kind}; LOAD {kind};")
        con.execute(f"ATTACH {quote(place)} AS {name} (TYPE {kind}, READ_ONLY)")

    os.makedirs(args.out, exist_ok=True)
    for name, source in tables.items():
        query = select(source)
        if name in sorts:
            columns = ", ".join('"' + c.strip().replace('"', '""') + '"' for c in sorts[name].split(","))
            query = f"SELECT * FROM ({query}) ORDER BY {columns}"
        target = os.path.join(args.out, f"{name}.parquet")
        # Written beside the old file and moved into place, so a reader of
        # the folder never sees half a table.
        try:
            con.execute(f"COPY ({query}) TO {quote(target + '.tmp')} "
                        f"(FORMAT parquet, ROW_GROUP_SIZE {int(args.rows_per_group)})")
            os.replace(target + ".tmp", target)
        except BaseException:
            if os.path.exists(target + ".tmp"):
                os.remove(target + ".tmp")
            raise
        rows, = con.execute(f"SELECT count(*) FROM read_parquet({quote(target)})").fetchone()
        columns = con.execute(f"DESCRIBE SELECT * FROM read_parquet({quote(target)})").fetchall()
        print(f"{name}: {rows} rows, {len(columns)} columns, {os.path.getsize(target)} bytes"
              + (f", sorted by {sorts[name]}" if name in sorts else ""))
        print("    " + ", ".join(f"{c[0]} {c[1]}" for c in columns))

    if args.publish:
        signed = ["--writer-key", args.writer_key] if args.writer_key else []
        done = subprocess.run([args.chorusdb, "publish", args.out, "--join", args.join, "--key", args.key] + signed)
        sys.exit(done.returncode)
    print(f"\nnext: chorusdb serve {args.out} --store <folder>   (a new swarm)")
    print(f"  or: chorusdb publish {args.out} --join HOST:PORT --key KEY   (a running one)")


if __name__ == "__main__":
    main()
