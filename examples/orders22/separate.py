#!/usr/bin/env python3
"""Orders-22 through chorusdb, with every piece as its own program.

Starts `chorusdb serve` (origin and coordinator, blocks on disk) and several
`chorusdb node` programs, each with its own cache folder, and then:

  1. runs the 22 Orders-22 questions through every node and checks each answer
     against DuckDB reading the files directly;
  2. kills one node while another is in the middle of its questions;
  3. starts the killed node again on its cache folder and counts what it
     has to fetch;
  4. changes one row of one table, publishes the change while the nodes
     run, and checks that `/latest/` gives the new answers and `/v/1/` the
     old ones;
  5. changes a row near the start of the same file, to show how much of a
     Parquet file a small change can touch.

    python3 separate.py --chorusdb ../../target/release/chorusdb [--sf 0.3] [--nodes 3]

Needs the `duckdb` Python package.
"""
import argparse, os, re, signal, subprocess, sys, tempfile, threading, time, urllib.request

import duckdb

TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]


def export(con, folder, tables=TABLES):
    for t in tables:
        con.execute(f"COPY {t} TO '{folder}/{t}.parquet' (FORMAT parquet)")


def connect(base, remote):
    con = duckdb.connect()
    if remote:
        con.execute("INSTALL httpfs; LOAD httpfs;")
    for t in TABLES:
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{base}/{t}.parquet')")
    return con


def answers(base, queries, remote=True):
    con = connect(base, remote)
    return {n: con.execute(q).fetchall() for n, q in sorted(queries.items())}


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
        # Keep reading so the program never blocks on a full pipe.
        threading.Thread(target=lambda: [None for _ in self.proc.stdout], daemon=True).start()

    def kill(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()


def status(http):
    text = urllib.request.urlopen(f"http://{http}/").read().decode()
    return {k.strip(): int(v) for k, v in re.findall(r"^(.*?): (\d+)$", text, re.M)}


def fetched(http):
    s = status(http)
    return s["bytes fetched from other nodes"], s["bytes fetched from the origin"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chorusdb", required=True, help="path to the chorusdb program")
    ap.add_argument("--sf", type=float, default=0.3, help="scale factor of the data (0.3 is about 95 MB of Parquet)")
    ap.add_argument("--nodes", type=int, default=3)
    ap.add_argument("--port", type=int, default=7400, help="port of the coordinator; the origin takes the next")
    args = ap.parse_args()
    if args.nodes < 3:
        sys.exit("--nodes must be at least 3")
    ok = True

    def check(what, good):
        nonlocal ok
        ok &= bool(good)
        print(f"  {'ok  ' if good else 'FAIL'}  {what}")

    with tempfile.TemporaryDirectory(prefix="chorusdb-orders22-") as work:
        data, store = f"{work}/data", f"{work}/store"
        os.mkdir(data)
        con = duckdb.connect()
        con.execute("INSTALL tpch; LOAD tpch;")
        con.execute(f"CALL dbgen(sf={args.sf})")
        export(con, data)
        queries = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
        total = sum(os.path.getsize(f"{data}/{t}.parquet") for t in TABLES)
        print(f"Orders-22 data, scale {args.sf:g}: 8 files, {total / 1e6:.0f} MB")
        v1 = answers(data, queries, remote=False)

        running = []
        try:
            # Who may publish: a writer's key is made, and the serving side is
            # told to accept it, before it starts.
            writer = f"{work}/writer.key"
            made = subprocess.run([args.chorusdb, "keygen", "--out", writer], capture_output=True, text=True, check=True)
            writer_key = next(l.split(": ", 1)[1] for l in made.stdout.splitlines() if l.startswith("writer key: "))
            subprocess.run([args.chorusdb, "allow", writer_key, "--name", "this script", "--store", store],
                           capture_output=True, text=True, check=True)
            serving = Program([args.chorusdb, "serve", data, "--store", store, "--listen", f"127.0.0.1:{args.port}"])
            running.append(serving)
            join, key = serving.facts["join"], serving.facts["key"]

            def node(i):
                p = Program([args.chorusdb, "node", "--join", join, "--key", key,
                             "--http", "127.0.0.1:0", "--cache", f"{work}/cache{i}"])
                running.append(p)
                return p

            print(f"\n1. {args.nodes} nodes as separate programs, each with its own cache folder")
            nodes = [node(i) for i in range(args.nodes - 1)]
            for i, n in enumerate(nodes):
                t0 = time.time()
                got = answers(f"http://{n.facts['http']}/latest", queries)
                peers, origin = fetched(n.facts["http"])
                check(f"node {n.facts['node']}: 22 answers correct in {time.time() - t0:.1f} s; fetched "
                      f"{(peers + origin) / 1e6:.0f} MB, {100 * peers / max(1, peers + origin):.0f}% from other nodes",
                      got == v1)
                time.sleep(0.5)  # let this node's report reach the directory

            print("\n2. One node is killed while another is in the middle of its questions")
            last = node(args.nodes - 1)
            result = {}
            worker = threading.Thread(
                target=lambda: result.update(got=answers(f"http://{last.facts['http']}/latest", queries)))
            worker.start()
            time.sleep(0.3)
            victim = nodes[0]
            victim.kill()
            worker.join()
            peers, origin = fetched(last.facts["http"])
            s = status(last.facts["http"])
            check(f"node {last.facts['node']}: 22 answers correct with node {victim.facts['node']} killed under it; "
                  f"{100 * peers / max(1, peers + origin):.0f}% from other nodes, "
                  f"{s['requests to other nodes given up on']} requests given up on and asked elsewhere",
                  result.get("got") == v1)

            print("\n3. The killed node starts again on its cache folder")
            again = node(0)
            t0 = time.time()
            got = answers(f"http://{again.facts['http']}/latest", queries)
            peers, origin = fetched(again.facts["http"])
            check(f"{again.facts['cache'].split(' in ')[0]}; 22 answers correct in {time.time() - t0:.1f} s; "
                  f"fetched {peers + origin} bytes", got == v1 and peers + origin == 0)

            print("\n4. One row changes and is published while the nodes run")
            con.execute("UPDATE lineitem SET l_quantity = l_quantity + 1 "
                        "WHERE l_orderkey = (SELECT max(l_orderkey) FROM lineitem) AND l_linenumber = 1")
            export(con, data, ["lineitem"])
            v2 = answers(data, queries, remote=False)
            changed = [n for n in v1 if v1[n] != v2[n]]
            out = subprocess.run([args.chorusdb, "publish", data, "--join", join, "--key", key, "--writer-key", writer],
                                 capture_output=True, text=True)
            print(f"        {out.stdout.strip() or out.stderr.strip()}")
            check("the change was accepted as version 2", out.returncode == 0 and "published version 2" in out.stdout)
            check(f"the change alters the answers to questions {changed}", bool(changed))
            for n in [again, nodes[1], last]:
                before = sum(fetched(n.facts["http"]))
                new = answers(f"http://{n.facts['http']}/latest", queries)
                old = answers(f"http://{n.facts['http']}/v/1", queries)
                check(f"node {n.facts['node']}: /latest/ gives the new answers, /v/1/ still the old; "
                      f"{(sum(fetched(n.facts['http'])) - before) / 1e6:.1f} MB more fetched",
                      new == v2 and old == v1)
            print("\n5. One row near the start of the same file changes")
            con.execute("UPDATE lineitem SET l_quantity = l_quantity + 1 "
                        "WHERE l_orderkey = (SELECT min(l_orderkey) FROM lineitem) AND l_linenumber = 1")
            export(con, data, ["lineitem"])
            v3 = answers(data, queries, remote=False)
            out = subprocess.run([args.chorusdb, "publish", data, "--join", join, "--key", key, "--writer-key", writer],
                                 capture_output=True, text=True)
            print(f"        {out.stdout.strip() or out.stderr.strip()}")
            before = sum(fetched(last.facts["http"]))
            new = answers(f"http://{last.facts['http']}/latest", queries)
            check(f"node {last.facts['node']}: /latest/ gives the answers of version 3; "
                  f"{(sum(fetched(last.facts['http'])) - before) / 1e6:.1f} MB more fetched",
                  out.returncode == 0 and "published version 3" in out.stdout and new == v3)

            failed = sum(status(n.facts["http"])["blocks that failed their check"] for n in [again, nodes[1], last])
            check(f"blocks that failed their check, all nodes: {failed}", failed == 0)
        finally:
            for p in running:
                if p.proc.poll() is None:
                    p.proc.terminate()
                    p.proc.wait()
    print("\nall checks passed" if ok else "\nSOME CHECKS FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
