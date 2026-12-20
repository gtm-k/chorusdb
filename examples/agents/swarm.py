#!/usr/bin/env python3
"""Start or stop the swarm a group of agents works on.

    python swarm.py start <run folder> --data <folder> --agents 10 --port 17800
    python swarm.py stop  <run folder>

`start` runs `chorusdb serve` on the data (its origin slowed down, to stand
for data that is far away) and one `chorusdb node` per agent, each with its
own cache folder and its own door. It writes <run folder>/config.json for
ask.py and one script per agent, <run folder>/<agent>/ask, which is the
command the agent is given. `stop` stops exactly the programs `start`
started.
"""
import argparse
import json
import os
import signal
import stat
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
TABLES = ["regions", "countries", "customers", "suppliers", "products", "supply_offers", "orders", "order_lines"]


def wait_ready(path, what, seconds=60):
    """The `name: value` lines a chorusdb program printed before `ready`."""
    deadline = time.time() + seconds
    while time.time() < deadline:
        with open(path) as f:
            lines = f.read().splitlines()
        if "ready" in lines:
            return dict(line.split(": ", 1) for line in lines if ": " in line)
        time.sleep(0.05)
    raise SystemExit(f"{what} never said ready; see {path}")


def launch(args, log):
    with open(log, "w") as out:
        return subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, start_new_session=True).pid


def start(a):
    run = os.path.abspath(a.run)
    os.makedirs(os.path.join(run, "out"), exist_ok=True)
    pids = []
    try:
        serve = [a.chorusdb, "serve", a.data, "--store", os.path.join(run, "store"), "--listen", f"127.0.0.1:{a.port}"]
        if a.origin_mbit:
            serve += ["--origin-mbit", str(a.origin_mbit)]
        if a.origin_delay_ms:
            serve += ["--origin-delay-ms", str(a.origin_delay_ms)]
        pids.append(launch(serve, os.path.join(run, "out", "serve.log")))
        facts = wait_ready(os.path.join(run, "out", "serve.log"), "chorusdb serve")
        doors = {}
        for i in range(1, a.agents + 1):
            agent = f"a{i:02d}"
            door = f"127.0.0.1:{a.port + 10 + i}"
            node = [a.chorusdb, "node", "--join", f"127.0.0.1:{a.port}", "--key", facts["key"], "--http", door,
                    "--cache", os.path.join(run, "cache", agent)]
            pids.append(launch(node, os.path.join(run, "out", f"{agent}.log")))
            wait_ready(os.path.join(run, "out", f"{agent}.log"), f"node {agent}")
            doors[agent] = door
            os.makedirs(os.path.join(run, agent), exist_ok=True)
            script = os.path.join(run, agent, "ask")
            with open(script, "w") as f:
                f.write(f'#!/bin/sh\nexec "{sys.executable}" "{HERE}/ask.py" --run "{run}" --agent {agent} "$@"\n')
            os.chmod(script, os.stat(script).st_mode | stat.S_IXUSR)
    finally:
        with open(os.path.join(run, "pids.json"), "w") as f:
            json.dump(pids, f)
    config = {"cap": a.cap, "max_failed": 15, "timeout": 120, "show_rows": 40, "tables": TABLES, "doors": doors,
              "join": f"127.0.0.1:{a.port}", "key": facts["key"],
              "origin_mbit": a.origin_mbit, "origin_delay_ms": a.origin_delay_ms}
    with open(os.path.join(run, "config.json"), "w") as f:
        json.dump(config, f, indent=1)
    print(f"{a.agents} nodes on a swarm at 127.0.0.1:{a.port}; agents ask with {run}/aNN/ask")


def stop(a):
    path = os.path.join(a.run, "pids.json")
    with open(path) as f:
        pids = json.load(f)
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    os.remove(path)
    print(f"stopped {len(pids)} programs")


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="what", required=True)
    s = sub.add_parser("start")
    s.add_argument("run")
    s.add_argument("--data", required=True)
    s.add_argument("--agents", type=int, default=10)
    s.add_argument("--port", type=int, default=17800)
    s.add_argument("--cap", type=int, default=20)
    s.add_argument("--origin-mbit", type=int, default=50)
    s.add_argument("--origin-delay-ms", type=int, default=100)
    s.add_argument("--chorusdb", default=os.path.join(HERE, "..", "..", "target", "release", "chorusdb"))
    s.set_defaults(go=start)
    t = sub.add_parser("stop")
    t.add_argument("run")
    t.set_defaults(go=stop)
    a = p.parse_args()
    a.go(a)


if __name__ == "__main__":
    main()
