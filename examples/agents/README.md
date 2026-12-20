# Do agents repeat each other's questions?

A measurement, not a feature. Before building a way for nodes to share
computed answers, this finds out how often a
group of agents working on one dataset asks a question that another agent
of the group has asked too. The result is in `docs/RESULTS.md` (last
section) and `results/agent_questions/`.

## What is here

| File | What it does |
|---|---|
| `prepare.py` | Makes the dataset: the Orders-22 rows (`docs/BENCHMARKS.md`, section 6) under plain business names (`orders`, `order_lines`, `customers`, ...), so that an agent given an open job does not recite the benchmark's 22 queries. |
| `swarm.py` | Starts `chorusdb serve` (origin slowed to 50 Mbit/s and 100 ms, to stand for data far away) and one `chorusdb node` per agent, each with its own cache folder. Stops them again. |
| `ask.py` | The only way an agent looks at the data: one SQL statement, run by DuckDB through the agent's own node. Prints the answer and logs who asked, when, the SQL, the seconds, the bytes the node fetched, and the answer's size and fingerprint. |
| `briefs.py` | The instructions each agent got, word for word. Two groups of ten: the same open job for everyone, and one job split into ten topics. No agent is told what is measured or sees another's work. |
| `analyse.py` | Counts repeats three ways (same SQL text, same parsed statement, same rows in the answer), with the real timing and with time left out. Runs every distinct question once more on a fresh node with an empty cache folder to learn exactly which blocks it needs, and from that works out how many bytes a store of answers would have saved, and how much of the data was needed by more than one agent. |

The chart is drawn by `cargo run --release -p chorusdb-experiments --bin chart_agents`.

## Running it again

```bash
W=/tmp/agents                      # any scratch folder
python examples/agents/prepare.py $W/data
```

```bash
python examples/agents/swarm.py start $W/same --data $W/data --agents 10 --port 17800
```

```bash
python examples/agents/briefs.py same $W/same a01    # and a02 ... a10: one brief per agent
```

Give each brief to one agent (any agent that can run a shell command),
all ten at the same moment, and wait for their reports. Then:

```bash
python examples/agents/swarm.py stop $W/same
```

The second group is the same with `split` in place of `same` and another
port. Then:

```bash
python examples/agents/analyse.py --data $W/data --work $W/work --out results/agent_questions --group same=$W/same --group split=$W/split
```

```bash
cargo run --release -p chorusdb-experiments --bin chart_agents
```

Python needs the `duckdb` package with its `httpfs` and `tpch` extensions
(test tools only; `chorusdb` itself does not use them).

## What the files in `results/agent_questions/` hold

- `questions.csv`: every answered question: group, agent, when, seconds,
  rows, bytes of the answer, bytes the node fetched for it, bytes it
  needs from a cold start, and the SQL.
- `summary.csv`: the shares for each group and each way of calling two
  questions the same.
- `by_group_size.csv`: the same for every smaller group that can be
  picked from the ten.
- `by_place.csv`: repeats by how far into its work the agent was.
- `data.csv`: bytes needed, fetched from the origin and from other nodes,
  bytes of all answers, seconds waited.
