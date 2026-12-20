#!/usr/bin/env python3
"""Check the loader end to end, on made-up data.

  1. makes two kinds of source: CSV files and a table in a SQLite database;
  2. loads them into a folder of Parquet with load.py;
  3. serves the folder with `chorusdb serve` and starts two nodes;
  4. asks a three-table question through a node with DuckDB and compares
     the answer with the same question asked of the sources directly;
  5. adds a month of sales to the CSV, loads again with --publish while
     everything runs, and checks that `/latest/` gives the new answer and
     `/v/1/` the old one.

    python3 check.py --chorusdb ../../target/release/chorusdb

Needs the `duckdb` Python package. The first run downloads DuckDB's SQLite
and httpfs connectors.
"""
import argparse, csv, datetime, hashlib, os, random, signal, sqlite3, subprocess, sys, tempfile, threading

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
QUESTION = """
    SELECT c.country, p.category, sum(s.units) AS units, round(sum(s.units * s.price), 2) AS revenue
    FROM {sales} s JOIN {customers} c USING (customer_id) JOIN {products} p USING (product_id)
    WHERE s.day >= DATE '2026-06-01'
    GROUP BY ALL ORDER BY ALL"""


def write_sales(path, rng, first_day, days, rows, mode="w"):
    with open(path, mode, newline="") as f:
        w = csv.writer(f)
        if mode == "w":
            w.writerow(["day", "customer_id", "product_id", "units", "price"])
        for _ in range(rows):
            w.writerow([first_day + datetime.timedelta(days=rng.randrange(days)), rng.randrange(1, 501),
                        rng.randrange(1, 41), rng.randrange(1, 9), round(rng.uniform(1, 90), 2)])


def make_sources(work, rng):
    os.mkdir(f"{work}/exports")
    write_sales(f"{work}/exports/sales.csv", rng, datetime.date(2026, 1, 1), 334, 200_000)
    for part, first in (("a", 1), ("b", 251)):
        with open(f"{work}/exports/customers_{part}.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["customer_id", "name", "country"])
            for i in range(first, first + 250):
                w.writerow([i, f"Customer {i}", rng.choice(["DE", "FR", "IN", "US", "BR"])])
    db = sqlite3.connect(f"{work}/shop.db")
    db.execute("CREATE TABLE products (product_id INTEGER PRIMARY KEY, title TEXT, category TEXT)")
    db.executemany("INSERT INTO products VALUES (?,?,?)",
                   [(i, f"Product {i}", rng.choice(["tools", "toys", "food"])) for i in range(1, 41)])
    db.commit()
    db.close()


def load(work, extra=()):
    done = subprocess.run(
        [sys.executable, f"{HERE}/load.py", "--out", f"{work}/warehouse",
         f"sales={work}/exports/sales.csv", f"customers={work}/exports/customers_*.csv",
         "products=sql:SELECT * FROM shop.products", "--attach", f"shop=sqlite:{work}/shop.db",
         "--sort", "sales=day,customer_id,product_id,units,price", *extra],
        capture_output=True, text=True)
    if done.returncode != 0:
        sys.exit(f"load.py failed:\n{done.stdout}{done.stderr}")
    return done.stdout


def from_sources(work):
    con = duckdb.connect()
    con.execute("INSTALL sqlite; LOAD sqlite;")
    con.execute(f"ATTACH '{work}/shop.db' AS shop (TYPE sqlite, READ_ONLY)")
    return con.execute(QUESTION.format(sales=f"read_csv_auto('{work}/exports/sales.csv')",
                                       customers=f"read_csv_auto('{work}/exports/customers_*.csv')",
                                       products="shop.products")).fetchall()


def through(base):
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    return con.execute(QUESTION.format(**{t: f"read_parquet('{base}/{t}.parquet')"
                                          for t in ("sales", "customers", "products")})).fetchall()


def digest(folder):
    h = hashlib.sha256()
    for name in sorted(os.listdir(folder)):
        h.update(name.encode() + b"\0" + open(f"{folder}/{name}", "rb").read())
    return h.hexdigest()


class Program:
    """A running chorusdb program and the `name: value` lines it printed."""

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
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--port", type=int, default=7600, help="port of the coordinator; the origin takes the next")
    args = ap.parse_args()
    ok = True

    def check(what, good):
        nonlocal ok
        ok &= bool(good)
        print(f"  {'ok  ' if good else 'FAIL'}  {what}")

    rng = random.Random(7)
    with tempfile.TemporaryDirectory(prefix="chorusdb-load-") as work:
        make_sources(work, rng)
        print("1. Load two CSV sources and one SQLite table")
        print("    " + load(work).strip().replace("\n", "\n    "))
        first = digest(f"{work}/warehouse")
        load(work)
        check("loading the same sources a second time writes the same bytes", digest(f"{work}/warehouse") == first)
        v1 = from_sources(work)

        running = []
        try:
            # Who may publish: a writer's key is made, and the serving side is
            # told to accept it, before it starts.
            writer = f"{work}/writer.key"
            made = subprocess.run([args.chorusdb, "keygen", "--out", writer], capture_output=True, text=True, check=True)
            writer_key = next(l.split(": ", 1)[1] for l in made.stdout.splitlines() if l.startswith("writer key: "))
            subprocess.run([args.chorusdb, "allow", writer_key, "--name", "this script", "--store", f"{work}/store"],
                           capture_output=True, text=True, check=True)
            serving = Program([args.chorusdb, "serve", f"{work}/warehouse", "--store", f"{work}/store",
                               "--listen", f"127.0.0.1:{args.port}"])
            running.append(serving)
            join, key = serving.facts["join"], serving.facts["key"]
            nodes = []
            for i in range(2):
                nodes.append(Program([args.chorusdb, "node", "--join", join, "--key", key,
                                      "--http", "127.0.0.1:0", "--cache", f"{work}/cache{i}"]))
                running.append(nodes[-1])

            print("\n2. Ask through a node what the sources say directly")
            for n in nodes:
                got = through(f"http://{n.facts['http']}/latest")
                check(f"node {n.facts['node']}: a three-table question gives the same {len(got)} rows as the sources",
                      got == v1)

            print("\n3. A month of new sales arrives; load again and publish while everything runs")
            write_sales(f"{work}/exports/sales.csv", rng, datetime.date(2026, 12, 1), 31, 20_000, mode="a")
            out = load(work, ["--publish", "--chorusdb", args.chorusdb, "--join", join, "--key", key,
                              "--writer-key", writer])
            print("    " + out.strip().splitlines()[-1])
            v2 = from_sources(work)
            check("the new sales change the answer", v2 != v1)
            for n in nodes:
                check(f"node {n.facts['node']}: /latest/ gives the new answer and /v/1/ still the old",
                      through(f"http://{n.facts['http']}/latest") == v2
                      and through(f"http://{n.facts['http']}/v/1") == v1)
        finally:
            for p in running:
                p.stop()
    print("\nall checks passed" if ok else "\nSOME CHECKS FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
