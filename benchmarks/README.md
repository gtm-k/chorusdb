# Benchmarks: standard workloads, 1 to 20 clients

What was measured and what it showed is in `docs/BENCHMARKS.md`. This page
says how to run it again.

## What it does

Three well-known sets of questions are run by unmodified DuckDB, with the
data reached four ways, and two more that are run only when named:

| Name in the files | What it is |
|---|---|
| `local` | The files on the client's own disk. No network. The floor. |
| `direct` | DuckDB reads from one plain web server far away, with HTTP range requests. What people do today. |
| `origin-only` | Each client has its own ChorusDB node, and nodes may fetch only from the far origin. |
| `swarm` | The same, and nodes also fetch from each other: each block from the source that has been answering soonest. |
| `bucket` | The files stay on the plain far web server of `direct` (`chorusdb serve --source`). Each client has its own node, which reads blocks from that server or from another node. Nothing is copied to an origin beforehand. The serving program is told how much the far server can send (`--source-mbit`), as the origin of `swarm` knows its own link. |
| `bucket-uncounted` | The same, and nobody is told what the far server can send. |

"Far" is the same made-up link in the last five: a fixed number of
megabits a second in total, whoever asks, and every answer a fixed time
late. In the two `bucket` ways the lists that describe the files come
over a link of the same kind from the serving program, and the index is
made before the clock starts. Every client is its own DuckDB process. Each asks every question
once, in its own order. Every answer is compared with the answer worked
out beforehand from the files on disk.

Some questions end in "the first 10 by ..." and have rows that tie at the
cut, so more than one answer is right. An answer that differs from the one
worked out beforehand is accepted only if it has the right number of rows
and every row of it is a row of the full answer without the cut
(`common.py`, `second_look`).

## Run it

You need the `chorusdb` program built, and Python with DuckDB:

```bash
cargo build --release -p chorusdb
```

```bash
pip install duckdb
```

Make the data and the expected answers (once per workload):

```bash
python3 benchmarks/prepare.py orders22 --sf 1 --out benchmarks/data/orders22
```

```bash
python3 benchmarks/prepare.py retail99 --sf 1 --out benchmarks/data/retail99
```

```bash
python3 benchmarks/prepare.py clickbench --files 2 --out benchmarks/data/clickbench
```

The first two make their data with DuckDB's own `tpch` and `tpcds`
extensions. `orders22` and `retail99` are this project's own names for
those two workloads; [docs/BENCHMARKS.md](../docs/BENCHMARKS.md), section
6, says what they are derived from and what differs. Until 2026-12-20
the result files and the first column inside them said `tpch` and
`tpcds`. Only that label was changed, and no number. The third
downloads the first files of the ClickBench `hits` data and the 43
questions from the ClickBench repository; nothing of ClickBench is kept
in this repository.

Run a sweep:

```bash
python3 benchmarks/run.py --chorusdb target/release/chorusdb --data benchmarks/data/orders22 --out results/standard/orders22.csv --arms local,direct,swarm --clients 1,2,5,10,20 --seeds 1,2
```

Draw the charts:

```bash
python3 benchmarks/chart.py wait results/standard/orders22.runs.csv docs/charts/bench_orders22_wait.svg direct,swarm,local
```

```bash
python3 benchmarks/chart.py origin results/standard/orders22.runs.csv docs/charts/bench_orders22_origin.svg
```

Print a table:

```bash
python3 benchmarks/table.py results/standard/orders22.runs.csv
```

## The runs behind docs/BENCHMARKS.md

Every result file in `results/standard/`, with the options it was run
with besides `--chorusdb`, `--data` and `--out`. A file with more than
one line was filled by more than one call; `run.py` adds to a file that
is already there.

| Result file | Data | Options |
|---|---|---|
| `orders22.csv` | Orders-22 | `--arms local,direct,swarm --clients 1,2,5 --seeds 1,2` |
| | | `--arms local,swarm --clients 10,20 --seeds 1,2` |
| | | `--arms direct --clients 10,20 --seeds 1` |
| | | `--arms origin-only --clients 1,5,20 --seeds 1` |
| `orders22_one_first.csv` | Orders-22 | `--one-first --arms swarm --clients 2,5,10,20 --seeds 1,2` |
| | | `--one-first --arms direct --clients 2,5,10,20 --seeds 1` |
| `clickbench.csv` | ClickBench, 2 files | `--arms local,direct,swarm --clients 1,2,5 --seeds 1,2` |
| | | `--arms local,swarm --clients 10,20 --seeds 1,2` |
| | | `--arms direct --clients 10,20 --seeds 1` |
| `retail99.csv` | Retail-99 | `--arms local,direct,swarm --clients 1,5,20 --seeds 1` |
| `orders22_second_pass.csv` | Orders-22 | `--arms local,direct,swarm --clients 1,5 --seeds 1 --passes 2` |
| `orders22_near.csv` | Orders-22 | `--arms local,direct,swarm --clients 1,5,20 --seeds 1 --origin-mbit 0 --origin-delay-ms 0` |
| `orders22_big_memory.csv` | Orders-22 | `--arms direct,swarm --clients 1 --seeds 1 --memory-mb 8000` |
| `retail99_big_memory.csv` | Retail-99 | `--arms direct,swarm --clients 1 --seeds 1 --memory-mb 8000` |
| `clickbench5.csv` | ClickBench, 5 files | `--arms local,direct,swarm --clients 1 --seeds 1` |
| `clickbench5_big_memory.csv` | ClickBench, 5 files | `--arms direct,swarm --clients 1 --seeds 1 --memory-mb 8000` |
| `orders22_bucket.csv` | Orders-22 | `--arms bucket --clients 1,2,5,10,20 --seeds 1,2` |
| `orders22_bucket_one_first.csv` | Orders-22 | `--one-first --arms bucket --clients 2,5,10 --seeds 1` |
| `orders22_bucket_uncounted.csv` | Orders-22 | `--arms bucket-uncounted --clients 1,2,5,10,20 --seeds 1,2` |
| `orders22_bucket_uncounted_one_first.csv` | Orders-22 | `--one-first --arms bucket-uncounted --clients 2,5,10 --seeds 1` |

The slowest settings (the far plain web server with 10 and 20 clients,
and nodes without sharing) were run once, the others twice where the
table shows two seeds. The runs were made one after another, with no
other heavy work on the machine, and took 3.8 hours in all on 4 cores
(the four `bucket` files, made later, 45 minutes more).

The two `bucket-uncounted` files were measured with the program as it
was one step earlier, before the serving program could keep count for a
web address. The way was then called `bucket`; the name
in those two files was changed afterwards, the numbers were not.

## The settings

| Option | Default | Meaning |
|---|---:|---|
| `--arms` | the first four | Which ways of reaching the data to run |
| `--clients` | `1,2,5,10,20` | How many clients, one run each |
| `--seeds` | `1` | Repeat every run with other question orders and arrival times |
| `--origin-mbit` | 50 | The far link, megabits a second in total. 0 for no limit (an origin next door). |
| `--origin-delay-ms` | 100 | How late every answer from the far origin is |
| `--ramp` | 20 | Clients join at random moments within this many seconds |
| `--think` | 0.5 | Mean pause between a client's questions, seconds |
| `--passes` | 1 | 2 makes every client ask everything a second time |
| `--one-first` | off | One client asks everything alone; the others join when it has finished |
| `--threads` | 2 | DuckDB threads per client |
| `--memory-mb` | 600 | DuckDB memory limit per client |
| `--cache-mb` | 4096 | Each node's cache |

Everything else in DuckDB is left as it comes, including its cache of
remote files. The plain web server sends `ETag` and `Last-Modified`, as
real web servers and S3 do. Without them DuckDB does not keep what it
has fetched, and the `direct` way looks far worse than it is (in our
trial, a lone client took 370 s instead of 54 s).

## What comes out

- `<out>`: one row per question asked: which client, which pass, when it
  started, how long it took, and whether the answer was right (`ok`: 1
  the answer worked out beforehand; 2 another right answer of a question
  with ties at its cut; 3 only the number of rows could be checked; 0
  wrong).
- `<out>.runs.csv`: one row per run: the middle client's wait for all its
  answers, the middle question, how many bytes the origin sent, how many
  came from other nodes, how many answers were wrong, how many blocks
  failed their check.

A run prints a warning if a client stopped early. Do not use such a run.

## What to keep in mind

- All clients share one machine. With 20 clients at 2 threads each on a
  few cores, the clients also wait for each other's processor time. That
  is why `local` is always run too: it shows how much of a wait is the
  machine and how much is the data.
- The far link is made up. Real links lose packets and vary.
- These are not official results of any benchmark. The rules we do not
  follow are listed in `docs/BENCHMARKS.md`.

## Files

| File | What it does |
|---|---|
| `prepare.py` | Makes or downloads the data, collects the questions, works out the expected answers |
| `run.py` | Starts the programs and the clients, measures, checks, writes the result files |
| `plain_origin.py` | The plain far web server for `direct`, with the same link as ChorusDB's far origin |
| `chart.py` | Draws one chart from a `.runs.csv` file |
| `table.py` | Prints a `.runs.csv` file as a Markdown table |
| `chart_place.py` | Draws the four bars of "where ChorusDB sits" from two `.runs.csv` files |
| `common.py` | How an answer is turned into a fingerprint for comparing, and the rule for questions with ties |
