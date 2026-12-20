#!/usr/bin/env python3
"""Ask the dataset one question through one node, and write down what it cost.

    python ask.py --run <run folder> --agent a03 "SELECT ..."

This is the only way an agent in the measurement looks at the data. It
runs one SQL statement with DuckDB against the agent's own chorusdb node,
prints the answer, and appends one line to <run folder>/log/<agent>.jsonl:
who asked, when, the SQL text, how long it took, how many bytes the node
had to fetch for it, and the answer's size and fingerprint.

Each agent may ask a fixed number of questions (config.json: "cap").
"""
import argparse
import csv
import datetime
import decimal
import fcntl
import hashlib
import io
import json
import os
import re
import sys
import threading
import time
import urllib.request

import duckdb

ALLOWED = ("select", "with", "from", "describe", "summarize", "show")


def node_status(door):
    """The numbers on a node's status page."""
    page = urllib.request.urlopen(f"http://{door}/", timeout=30).read().decode()
    out = {}
    for line in page.splitlines():
        name, _, value = line.partition(": ")
        if value.strip().isdigit():
            out[name] = int(value)
    return out


def fetched(status):
    return status.get("bytes fetched from other nodes", 0), status.get("bytes fetched from the origin", 0)


def strip_comments(sql):
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    return re.sub(r"--[^\n]*", " ", sql)


def tables_named(sql, tables):
    """The tables whose names appear in the statement."""
    text = strip_comments(sql).lower()
    return [t for t in tables if re.search(rf"\b{re.escape(t)}\b", text)]


def connect(door, tables, threads=2):
    """DuckDB with one view per table, read through the node at `door`."""
    con = duckdb.connect()
    con.execute("LOAD httpfs")
    con.execute(f"SET threads = {threads}")
    for t in tables:
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('http://{door}/latest/{t}.parquet')")
    return con


def plain(value):
    """A value as text, the same for the same number however it was computed."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (float, decimal.Decimal)):
        return format(float(value), ".6g")
    if isinstance(value, (datetime.date, datetime.datetime, datetime.time)):
        return value.isoformat()
    return str(value)


def fingerprint(rows):
    """The same for two answers with the same rows in any order, whatever the columns are called."""
    lines = sorted("\x1f".join(plain(v) for v in row) for row in rows)
    return hashlib.sha256("\x1e".join(lines).encode()).hexdigest()[:24]


def as_csv(columns, rows):
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(columns)
    w.writerows([[plain(v) for v in row] for row in rows])
    return out.getvalue()


def readable(value):
    """A value as a person wants to read it."""
    if isinstance(value, bool) or value is None:
        return plain(value)
    if isinstance(value, (float, decimal.Decimal)):
        return f"{float(value):.4f}".rstrip("0").rstrip(".") if abs(float(value)) < 1e15 else plain(value)
    return plain(value)


def show(columns, rows, limit):
    cut = lambda s: s if len(s) <= 48 else s[:45] + "..."
    table = [[cut(readable(v)) for v in row] for row in rows[:limit]]
    widths = [max([len(c)] + [len(r[i]) for r in table]) for i, c in enumerate(columns)]
    line = lambda cells: "  ".join(c.ljust(w) for c, w in zip(cells, widths)).rstrip()
    print(line(columns))
    print(line(["-" * w for w in widths]))
    for r in table:
        print(line(r))
    if len(rows) > limit:
        print(f"... {len(rows)} rows in all; the first {limit} are shown. Aggregate or add LIMIT to see less.")
    else:
        print(f"({len(rows)} rows)")


def run_question(door, tables, sql, timeout):
    """Run `sql`; returns (columns, rows) or raises."""
    con = connect(door, tables_named(sql, tables))
    timer = threading.Timer(timeout, con.interrupt)
    timer.start()
    try:
        cur = con.execute(sql)
        columns = [d[0] for d in cur.description]
        return columns, cur.fetchall()
    finally:
        timer.cancel()
        con.close()


def main():
    args = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    args.add_argument("--run", required=True)
    args.add_argument("--agent", required=True)
    args.add_argument("sql")
    args = args.parse_args()
    with open(os.path.join(args.run, "config.json")) as f:
        config = json.load(f)
    door = config["doors"][args.agent]
    sql = args.sql.strip().rstrip(";").strip()
    os.makedirs(os.path.join(args.run, "log"), exist_ok=True)
    log_path = os.path.join(args.run, "log", f"{args.agent}.jsonl")

    with open(log_path, "a+") as log:
        # One question at a time for each agent, so that what a question
        # made the node fetch is not mixed up with another's.
        fcntl.flock(log, fcntl.LOCK_EX)
        log.seek(0)
        past = [json.loads(line) for line in log if line.strip()]
        asked = sum(1 for q in past if q["ok"])
        failed = len(past) - asked
        if asked >= config["cap"] or failed >= config["max_failed"]:
            print(f"You have used all your questions ({asked} answered, {failed} failed). Write your report now.")
            return 0

        words = strip_comments(sql).split()
        record = {"agent": args.agent, "n": len(past) + 1, "sql": sql, "ok": False}
        try:
            if not words or words[0].lower() not in ALLOWED:
                raise ValueError("only questions are allowed: one SELECT (or WITH, DESCRIBE, SUMMARIZE) statement")
            if len(duckdb.extract_statements(sql)) != 1:
                raise ValueError("one statement at a time")
            before = node_status(door)
            record["start"] = time.time()
            columns, rows = run_question(door, config["tables"], sql, config["timeout"])
            record["end"] = time.time()
            after = node_status(door)
            (p0, o0), (p1, o1) = fetched(before), fetched(after)
            text = as_csv(columns, rows)
            record.update(
                ok=True,
                seconds=round(record["end"] - record["start"], 4),
                version=after.get("current version"),
                from_nodes=p1 - p0,
                from_origin=o1 - o0,
                rows=len(rows),
                columns=len(columns),
                answer_bytes=len(text.encode()),
                answer=fingerprint(rows),
            )
            show(columns, rows, config["show_rows"])
            left = config["cap"] - asked - 1
            print(f"[{record['seconds']:.2f} s; questions left: {left}]")
        except Exception as e:  # the agent should see what went wrong and go on
            record["end"] = time.time()
            record["error"] = f"{type(e).__name__}: {e}"[:500]
            print(f"That did not run: {record['error']}")
            print(f"[not counted; questions left: {config['cap'] - asked}]")
        log.write(json.dumps(record) + "\n")
        log.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
