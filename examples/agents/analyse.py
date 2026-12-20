#!/usr/bin/env python3
"""How often did an agent ask what another agent had already asked?

    python analyse.py --data <folder> --work <scratch folder> --out <results folder> \
        --group same=<run folder> --group split=<run folder>

Reads the question logs that ask.py wrote and answers, for each group:

* What share of the questions had another agent already asked, with its
  answer ready before this one started? ("Another agent" means another
  machine: every agent has its own node.) Counted three ways, because
  "the same question" can be read strictly or generously:
    text    the same SQL text, spaces aside
    tree    the same statement once parsed (layout, letter case and
            comments aside)
    answer  any statement that gave the same rows (an upper bound: two
            different questions can have the same answer by chance)
* What share of the waiting time went to those questions?
* How many bytes would the nodes not have had to fetch, had each of
  those questions been answered with the other agent's answer in place
  of the data? For this, every distinct question is run once more on a
  fresh node with an empty cache folder, and the blocks that land in the
  folder are written down. A node's blocks are then the union over its
  questions, with and without the questions that were answered for it.

Also the same shares for every smaller group that can be picked from the
agents, to see how they grow with the size of the group.

The agents of a group start at the same moment, so the same question is
often asked by several at once, before any of them has an answer. The
"one after another" numbers leave time out: they count a question as a
repeat if any other agent of the group asked it at all, as if the agents
had worked one after another. They are the most a store of answers could
ever have served. Next to them, by the same rule, is the share of the
data: of the bytes of blocks the agents' questions needed, how many were
needed by more than one agent.
"""
import argparse
import csv
import hashlib
import itertools
import json
import os
import shutil
import signal
import subprocess
import sys
import time

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ask  # noqa: E402
from swarm import TABLES, wait_ready  # noqa: E402

KINDS = ["text", "tree", "answer"]
NAMES_IN_TREE = {"column_names", "table_name", "function_name", "alias", "schema_name", "catalog_name"}


def text_key(sql):
    return " ".join(sql.split())


def tree_key(con, sql):
    """The statement as DuckDB parses it: the same for two texts that differ in layout or letter case."""
    def clean(x, key=None):
        if isinstance(x, dict):
            return {k: clean(v, k) for k, v in sorted(x.items()) if k != "query_location"}
        if isinstance(x, list):
            return [clean(v, key) for v in x]
        if isinstance(x, str) and key in NAMES_IN_TREE:
            return x.lower()
        return x
    try:
        tree = json.loads(con.execute("SELECT json_serialize_sql(?::VARCHAR)", [sql]).fetchone()[0])
        if tree.get("error"):
            raise ValueError(tree)
        return hashlib.sha256(json.dumps(clean(tree), sort_keys=True).encode()).hexdigest()[:24]
    except Exception:
        # DESCRIBE, SUMMARIZE and the like cannot be serialised: compare their text.
        return "text:" + text_key(sql).lower()


def load(group, run):
    con = duckdb.connect()
    out = []
    for name in sorted(os.listdir(os.path.join(run, "log"))):
        with open(os.path.join(run, "log", name)) as f:
            for line in f:
                q = json.loads(line)
                if not q["ok"]:
                    continue
                q["group"] = group
                q["keys"] = {"text": text_key(q["sql"]), "tree": tree_key(con, q["sql"]), "answer": q["answer"]}
                out.append(q)
    return sorted(out, key=lambda q: q["start"])


def start(args, log):
    with open(log, "w") as out:
        return subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT)


def probe(texts, data, chorusdb, port, work):
    """For each SQL text: the blocks a node with nothing must fetch to answer it, and how long the answer takes with them all at hand."""
    os.makedirs(work, exist_ok=True)
    known_path = os.path.join(work, "probe.json")
    known = json.load(open(known_path)) if os.path.exists(known_path) else {}
    todo = [t for t in texts if t not in known]
    if not todo:
        return known
    serve_log = os.path.join(work, "serve.log")
    serve = start([chorusdb, "serve", data, "--store", os.path.join(work, "store"), "--listen", f"127.0.0.1:{port}"], serve_log)
    try:
        key = wait_ready(serve_log, "chorusdb serve")["key"]
        for i, sql in enumerate(todo):
            cache, node_log = os.path.join(work, "cache"), os.path.join(work, "node.log")
            shutil.rmtree(cache, ignore_errors=True)
            node = start([chorusdb, "node", "--join", f"127.0.0.1:{port}", "--key", key, "--http", "127.0.0.1:0",
                          "--cache", cache, "--no-sharing"], node_log)
            try:
                door = wait_ready(node_log, "probe node")["http"]
                t0 = time.time()
                ask.run_question(door, TABLES, sql, 300)
                t1 = time.time()
                blocks = {}
                for sub in os.listdir(cache):
                    if sub == "tmp":
                        continue
                    for name in os.listdir(os.path.join(cache, sub)):
                        blocks[name] = os.path.getsize(os.path.join(cache, sub, name))
                ask.run_question(door, TABLES, sql, 300)
                known[sql] = {"blocks": blocks, "cold_seconds": round(t1 - t0, 4), "warm_seconds": round(time.time() - t1, 4)}
            finally:
                node.send_signal(signal.SIGTERM)
                node.wait()
            if (i + 1) % 25 == 0 or i + 1 == len(todo):
                print(f"  probed {i + 1} of {len(todo)} distinct questions", file=sys.stderr)
                with open(known_path, "w") as f:
                    json.dump(known, f)
    finally:
        serve.send_signal(signal.SIGTERM)
        serve.wait()
    return known


def classify(questions, kind):
    """For each question (in start order): 'other' if another agent's answer to the same question was ready
    before it started, 'flying' if another agent had started the same question but not finished it,
    'own' if only this agent had asked it before, else 'new'."""
    seen = {}  # key -> list of (agent, start, end)
    out = []
    for q in questions:
        before = seen.setdefault(q["keys"][kind], [])
        others = [b for b in before if b[0] != q["agent"]]
        if any(end <= q["start"] for _, _, end in others):
            out.append("other")
        elif others:
            out.append("flying")
        elif before:
            out.append("own")
        else:
            out.append("new")
        before.append((q["agent"], q["start"], q["end"]))
    return out


def measure(questions, kind, blocks, sizes):
    """The shares for one set of agents' questions."""
    marks = classify(questions, kind)
    n = len(questions)
    seconds = sum(q["seconds"] for q in questions)
    live = sum(q["from_nodes"] + q["from_origin"] for q in questions)
    held, kept, answers = {}, {}, 0
    for q, mark in zip(questions, marks):
        mine = blocks[q["keys"]["text"]]
        held.setdefault(q["agent"], set()).update(mine)
        if mark == "other":
            answers += q["answer_bytes"]
        else:
            kept.setdefault(q["agent"], set()).update(mine)
    total = lambda per_agent: sum(sizes[b] for held_by in per_agent.values() for b in held_by)
    without, with_sharing = total(held), total(kept) + answers
    share = lambda mark, weight: sum(weight(q) for q, m in zip(questions, marks) if m == mark)
    return {
        "questions": n,
        "other": share("other", lambda q: 1),
        "flying": share("flying", lambda q: 1),
        "own": share("own", lambda q: 1),
        "share_count": share("other", lambda q: 1) / n if n else 0.0,
        "share_count_with_flying": (share("other", lambda q: 1) + share("flying", lambda q: 1)) / n if n else 0.0,
        "share_seconds": share("other", lambda q: q["seconds"]) / seconds if seconds else 0.0,
        "share_live_bytes": share("other", lambda q: q["from_nodes"] + q["from_origin"]) / live if live else 0.0,
        "bytes_without": without,
        "bytes_with": with_sharing,
        "share_bytes_saved": 1 - with_sharing / without if without else 0.0,
        "answer_bytes": answers,
    }


def one_after_another(questions, kind):
    """The share of questions another agent also asked, whenever: for a question asked by m agents, m - 1 are repeats."""
    askers = {}
    for q in questions:
        askers.setdefault(q["keys"][kind], set()).add(q["agent"])
    return sum(len(a) - 1 for a in askers.values()) / len(questions) if questions else 0.0


def blocks_needed_twice(questions, blocks, sizes):
    """(bytes of blocks the agents needed, counted once per agent; the same, counted once for the group)."""
    held = {}
    for q in questions:
        held.setdefault(q["agent"], set()).update(blocks[q["keys"]["text"]])
    each = sum(sizes[b] for mine in held.values() for b in mine)
    once = sum(sizes[b] for b in set().union(*held.values())) if held else 0
    return each, once


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--group", action="append", required=True, help="name=run folder")
    p.add_argument("--data", required=True)
    p.add_argument("--work", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--port", type=int, default=17950)
    p.add_argument("--chorusdb", default=os.path.join(HERE, "..", "..", "target", "release", "chorusdb"))
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    groups = {}
    for spec in a.group:
        name, run = spec.split("=", 1)
        groups[name] = load(name, run)
    everything = [q for qs in groups.values() for q in qs]
    probed = probe(sorted({q["keys"]["text"] for q in everything}), a.data, a.chorusdb, a.port, a.work)
    sizes = {}
    for found in probed.values():
        sizes.update(found["blocks"])
    blocks = {text: set(found["blocks"]) for text, found in probed.items()}

    with open(os.path.join(a.out, "questions.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["group", "agent", "n", "start", "seconds", "rows", "answer_bytes", "fetched_bytes", "cold_bytes",
                    "warm_seconds", "text", "tree", "answer", "asked_before_text", "asked_before_tree",
                    "asked_before_answer", "sql"])
        for name, qs in groups.items():
            t0 = qs[0]["start"] if qs else 0
            marks = {kind: classify(qs, kind) for kind in KINDS}
            for i, q in enumerate(qs):
                found = probed[q["keys"]["text"]]
                short = lambda s: hashlib.sha256(s.encode()).hexdigest()[:12]
                w.writerow([name, q["agent"], q["n"], round(q["start"] - t0, 2), q["seconds"], q["rows"], q["answer_bytes"],
                            q["from_nodes"] + q["from_origin"], sum(found["blocks"].values()), found["warm_seconds"],
                            short(q["keys"]["text"]), short(q["keys"]["tree"]), q["keys"]["answer"][:12],
                            marks["text"][i], marks["tree"][i], marks["answer"][i], " ".join(q["sql"].split())])

    summary, by_size, by_place, data = [], [], [], []
    for name, qs in groups.items():
        agents = sorted({q["agent"] for q in qs})
        each, once = blocks_needed_twice(qs, blocks, sizes)
        data.append({"group": name, "agents": len(agents), "questions": len(qs),
                     "bytes_needed_each_agent_counted": each, "bytes_needed_counted_once": once,
                     "share_needed_by_another_too": 1 - once / each,
                     "bytes_fetched_from_origin": sum(q["from_origin"] for q in qs),
                     "bytes_fetched_from_nodes": sum(q["from_nodes"] for q in qs),
                     "answer_bytes": sum(q["answer_bytes"] for q in qs),
                     "seconds_waited": sum(q["seconds"] for q in qs),
                     "seconds_with_data_at_hand": sum(probed[q["keys"]["text"]]["warm_seconds"] for q in qs)})
        subsets = {k: [set(c) for c in itertools.combinations(agents, k)] for k in range(1, len(agents) + 1)}
        chosen_questions = lambda chosen: [q for q in qs if q["agent"] in chosen]
        add = lambda kind, k, what, values: by_size.append(
            {"group": name, "same_by": kind, "agents": k, "what": what, "groups_tried": len(values),
             "mean": sum(values) / len(values), "min": min(values), "max": max(values)})
        for k, tried in subsets.items():
            shares = []
            for chosen in tried:
                each, once = blocks_needed_twice(chosen_questions(chosen), blocks, sizes)
                shares.append(1 - once / each if each else 0.0)
            add("blocks", k, "one_after_another", shares)
        for kind in KINDS:
            summary.append({"group": name, "same_by": kind, "agents": len(agents), **measure(qs, kind, blocks, sizes),
                            "share_one_after_another": one_after_another(qs, kind)})
            for k, tried in subsets.items():
                found = [measure(chosen_questions(chosen), kind, blocks, sizes) for chosen in tried]
                for what in ["share_count", "share_seconds", "share_bytes_saved"]:
                    add(kind, k, what, [m[what] for m in found])
                add(kind, k, "one_after_another", [one_after_another(chosen_questions(chosen), kind) for chosen in tried])
            # By how far into its work the agent was.
            marks = classify(qs, kind)
            order = {}
            for q, mark in zip(qs, marks):
                order.setdefault(q["agent"], []).append(mark)
            for first in range(0, 20, 5):
                part = [m for marks_of in order.values() for m in marks_of[first:first + 5]]
                if part:
                    by_place.append({"group": name, "same_by": kind, "questions": f"{first + 1} to {first + 5}",
                                     "asked": len(part), "share_count": part.count("other") / len(part)})

    for file, rows in [("summary.csv", summary), ("by_group_size.csv", by_size), ("by_place.csv", by_place), ("data.csv", data)]:
        with open(os.path.join(a.out, file), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            for row in rows:
                w.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in row.items()})

    for row in summary:
        print(f"{row['group']:6} same {row['same_by']:6}: {row['questions']} questions; another agent had the answer for "
              f"{row['other']} ({row['share_count']:.1%}), was on it for {row['flying']} more, own repeats {row['own']}; "
              f"waiting time {row['share_seconds']:.1%}; bytes not fetched {row['share_bytes_saved']:.1%} "
              f"({row['bytes_without'] / 1e6:.0f} -> {row['bytes_with'] / 1e6:.0f} MB); "
              f"asked by another agent at any time {row['share_one_after_another']:.1%}")
    for row in data:
        print(f"{row['group']:6} data: the agents' questions needed {row['bytes_needed_each_agent_counted'] / 1e6:.0f} MB of blocks, "
              f"{row['bytes_needed_counted_once'] / 1e6:.0f} MB counted once ({row['share_needed_by_another_too']:.1%} needed by another too); "
              f"fetched {row['bytes_fetched_from_origin'] / 1e6:.0f} MB from the origin and {row['bytes_fetched_from_nodes'] / 1e6:.0f} MB "
              f"from other nodes; answers {row['answer_bytes'] / 1e3:.0f} KB; waited {row['seconds_waited']:.0f} s "
              f"({row['seconds_with_data_at_hand']:.0f} s with the data at hand)")


if __name__ == "__main__":
    main()
