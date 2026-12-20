#!/usr/bin/env python3
"""Print the per-run file that run.py writes as a Markdown table.

    python3 table.py results/standard/orders22.runs.csv

One row per number of clients and way of reaching the data. Where a
setting was run more than once, the middle run is shown (the higher of
two) with the lowest and the highest behind it. If any answer was
judged by the rule for ties (a question with ties at its cut; see
common.py), a column counts them, from the per-question file beside it.
"""
import csv, os, re, sys
from collections import defaultdict

NAMES = {"local": "Own disk", "direct": "Plain web server", "origin-only": "ChorusDB, no sharing", "swarm": "ChorusDB swarm",
         "bucket": "Nodes in front of the web server", "bucket-uncounted": "The same, nobody told what the server can send"}
ORDER = ["local", "direct", "origin-only", "swarm", "bucket", "bucket-uncounted"]


def seconds(v):
    return f"{v:.2f} s" if v < 10 else f"{v:,.1f} s" if v < 100 else f"{v:,.0f} s"


def middle(values, show):
    values = sorted(values)
    text = show(values[len(values) // 2])
    if show(values[0]) == show(values[-1]):          # one run, or runs that read the same
        return text
    return f"{text} ({show(values[0])} to {show(values[-1])})"


def main():
    rows = list(csv.DictReader(open(sys.argv[1])))
    runs = defaultdict(list)
    for r in rows:
        runs[(int(r["clients"]), r["arm"])].append(r)
    later = rows[0].get("one_first") == "1"
    ties = defaultdict(int)                          # answers judged by the rule for ties
    asked_path = re.sub(r"\.runs\.csv$", ".csv", sys.argv[1])
    if asked_path != sys.argv[1] and os.path.exists(asked_path):
        for r in csv.DictReader(open(asked_path)):
            if r["ok"] == "2":
                ties[(int(r["clients"]), r["arm"])] += 1
    head = ["Clients", "How the data is reached", "Runs",
            "Middle later client's wait" if later else "Middle client's wait for all answers",
            "Middle question", "Origin sent", "From other nodes", "Wrong answers"]
    if ties:
        head.append("Judged by the rule for ties")
    if later:
        head.insert(3, "First client's wait")
    print("| " + " | ".join(head) + " |")
    print("|---:|---|---:|" + "---:|" * (len(head) - 3))
    mb = lambda v: f"{v / 1e6:,.0f} MB"
    for (clients, arm) in sorted(runs, key=lambda k: (k[0], ORDER.index(k[1]))):
        group = runs[(clients, arm)]
        cells = [str(clients), NAMES[arm], str(len(group)),
                 middle([float(r["median_client_s"]) for r in group], seconds),
                 middle([float(r["median_question_s"]) for r in group], lambda v: f"{v:.3f} s"),
                 "none" if arm == "local" else middle([int(r["origin_bytes"]) for r in group], mb),
                 middle([int(r["peer_bytes"]) for r in group], mb) if arm not in ("local", "direct") else "none",
                 # `asked` also counts each client's opening of the tables, which is not a question.
                 f"{sum(int(r['wrong']) for r in group)} of {sum(int(r['asked']) - clients for r in group):,}"]
        if ties:
            cells.append(f"{ties[(clients, arm)]:,}")
        if later:
            cells.insert(3, middle([float(r["first_client_s"]) for r in group if r["first_client_s"]], seconds))
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
