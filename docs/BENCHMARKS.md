# Benchmarks: standard workloads, 1 to 20 clients

**Run on 2026-12-20**, on one machine, with the pieces as separate
programs. Three sets of questions, asked by unmodified DuckDB 2.0.1, with
the data reached in different ways over a slow, far link. Two of the
three carry names of our own, **Orders-22** and **Retail-99**: they are
workloads derived from the TPC-H and TPC-DS Benchmarks, not those
benchmarks. None of this is an official result of any benchmark; section
6 says what each workload is and lists the rules we do not follow.

![Orders-22: how long a client waits for all its answers](charts/bench_orders22_wait.svg)

<sub>This workload is derived from the TPC-H Benchmark and is not
comparable to published TPC-H Benchmark results, as this implementation
does not comply with all requirements of the TPC-H Benchmark.</sub>

## In short

130 runs, 30,663 answers, none wrong, no block failed its check.

| Middle client's wait for all its answers | 1 client | 5 clients | 20 clients |
|---|---:|---:|---:|
| **Orders-22** (22 questions), far plain web server | 54 s | 161 s | 650 s |
| the same, ChorusDB swarm | 50 s | 43 s | 55 s |
| the same, ChorusDB nodes in front of that web server, nothing copied | 52 s | 43 s | 57 s |
| **43 ClickBench questions**, far plain web server | 52 s | 176 s | 722 s |
| the same, ChorusDB swarm | 46 s | 38 s | 48 s |
| **Retail-99** (99 questions), far plain web server | 125 s | 266 s | 902 s |
| the same, ChorusDB swarm | 74 s | 56 s | 97 s |

- **Reading straight from a far web server, the wait grows with every
  client.** The same bytes cross the slow link once per client.
- **Through a ChorusDB swarm the wait stays near what it is for one
  client.** The far origin sends the data once, whatever the number of
  clients.
- **A client that joins after another has read the data waits 3.5 to
  4 s** (11 s when nineteen join within 20 seconds on this machine),
  against 50 s for the first reader and 2.3 to 2.7 s from its own disk
  (3.2).
- **Sharing is the whole effect.** The same nodes with sharing switched
  off wait 50, 208 and 871 s at 1, 5 and 20 clients: worse than no node
  at all (3.3).
- **The files can stay on the web server they are on.** Nodes in front
  of the far plain web server, with nothing copied to an origin first,
  do what a swarm with its own origin does: 52 s for one client, 57 s
  for twenty, and the server sends 284 MB instead of 4,192 MB. For that,
  someone has to say how much the server can send; without that number
  it sent 362 MB and the wait was 69 s (3.7).
- **Where it does not help:** a client alone gains little (50 s against
  54 s on the first workload); the first reader always pays for the far
  link; with a fast origin next door there is nothing to gain and twenty
  nodes are slower than none (3.6).
- **All of it ran on one machine with a made-up slow link.** Section 4
  says what that leaves open.

---

## 1. What was chosen, and why

ChorusDB does not answer questions. DuckDB and Polars do. So a benchmark
of ChorusDB is a benchmark of **reaching the data**: the same engine, the
same questions, the same files, and only the way the bytes arrive changes.

| Workload | What it is | Why it fits |
|---|---|---|
| **Orders-22**: 22 questions about the orders of a wholesale business, scale factor 1 | 8 tables, joins of up to 8 tables; 323 MB as 8 Parquet files. Data and questions from DuckDB's `tpch` extension (section 6) | The kind of workload DuckDB and Polars themselves publish (Polars under a name of its own, PDS-H). Joins across files are where reading remote data is hardest. |
| **The 43 ClickBench questions** on the first 2 of its 100 files | One wide table of web traffic, 105 columns; 297 MB | The benchmark with official DuckDB entries for Parquet on disk and Parquet read from S3. One wide table, few columns per question: the best case for range requests. |
| **Retail-99**: 99 questions about a retail business, scale factor 1 | 24 tables, many small ones; 388 MB as 24 Parquet files. Data and questions from DuckDB's `tpcds` extension (section 6) | The broadest of the three: many files, many questions that touch little. |

Looked at and left out:

- **H2O.ai db-benchmark** (group-by and join on one in-memory table). It
  measures the engine with the data already in memory, so the way the
  bytes arrive plays no part.
- **Polars' own benchmark (PDS-H).** It has the same source as
  Orders-22, so it would repeat that workload.

**No recognised benchmark varies the number of clients.** TPC-H has a
throughput test with a few query streams against one server, and
ClickBench states that it "runs its queries one after another and does
not test workloads with concurrent queries". The sweep from 1 to 20
clients is therefore **our own design, run on standard questions and
data**. Its closest relatives are the charts peer-to-peer delivery systems
publish: time to fetch against number of machines, and the share of bytes
that came from other machines instead of the source. Both are reported
here. ClickBench's sentence is from the README of its repository,
<https://github.com/ClickHouse/ClickBench>.

## 2. How it was run

**Four ways of reaching the data.**

| Name | What it is |
|---|---|
| Own disk | The files on the client's own disk. No network. The floor: nothing can be faster. |
| Plain web server | DuckDB reads from one web server far away with HTTP range requests. What people do today with a bucket. |
| ChorusDB, sharing switched off | Each client has its own node, and nodes may fetch only from the far origin. |
| ChorusDB swarm | The same, and nodes also fetch from each other: each block from the source that has been answering soonest. |

**The far link** is the same in the last three and is made up: 50 Mbit/s
in total, whoever asks and however many connections they open, and every
answer 100 ms late. The plain web server sends `ETag` and `Last-Modified`
headers as real servers and S3 do, so that DuckDB keeps what it has
fetched; without them it fetches the same bytes again and again and the
comparison would be unfair to it.

**The clients.** Each client is its own DuckDB process with 2 threads and
a 600 MB memory limit, and DuckDB's other settings as they come. It opens
the tables, then asks every question once, in its own random order, with
half a second of thinking between questions on average. Clients join at
random moments within the first 20 seconds. Every program is started
fresh for every run, and every cache starts empty.

**The machine.** Everything runs on one machine: 4 processor cores (Intel
Xeon, 2.3 GHz), 15 GB of memory, Linux. With 20 clients the clients also
wait for each other's processor time, which is why "own disk" is always
run too: it shows how much of a wait is the machine and how much is the
data.

**Checks.** Every answer of every client is compared with the answer
worked out beforehand from the files on disk. Some questions end in "the
first 10 by ..." and have rows that tie at the cut, so more than one
answer is right: ten of the 43 ClickBench questions on this data. For a
question that ends in such a cut, an answer that is not the one worked
out beforehand is accepted only if it has the right number of rows and
every row of it is a row of the full answer without the cut. The result
files mark the answers judged this way and the tables count them. The
rule catches a changed, missing or repeated row. It does not check that
DuckDB kept the right rows at the cut; that is DuckDB's work and not what
is measured here. An answer to any other question must be the one worked
out beforehand. Every block a node receives is checked against its name;
the count of blocks that failed is in the result files.

**What is reported.** For each run: how long the middle client waited
for answers (opening the tables plus every question, added up; the
pauses between questions are not counted); the middle question; how many
bytes the far origin sent; how many bytes nodes got from each other; how
many answers were wrong. Where a setting was run twice, the tables show the
higher of the two with both behind it.

---

## 3. Results

### 3.1 Orders-22: everyone starts cold

| Clients | How the data is reached | Runs | Middle client's wait for all answers | Middle question | Origin sent | From other nodes | Wrong answers |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Own disk | 2 | 2.64 s (2.27 s to 2.64 s) | 0.110 s (0.091 s to 0.110 s) | none | none | 0 of 44 |
| 1 | Plain web server | 2 | 54.1 s (53.3 s to 54.1 s) | 1.202 s (0.713 s to 1.202 s) | 209 MB | none | 0 of 44 |
| 1 | ChorusDB, no sharing | 1 | 49.9 s | 0.130 s | 280 MB | 0 MB | 0 of 22 |
| 1 | ChorusDB swarm | 2 | 50.2 s (50.0 s to 50.2 s) | 0.365 s (0.117 s to 0.365 s) | 280 MB | 0 MB | 0 of 44 |
| 2 | Own disk | 2 | 2.49 s (2.28 s to 2.49 s) | 0.093 s (0.086 s to 0.093 s) | none | none | 0 of 88 |
| 2 | Plain web server | 2 | 80.9 s (79.4 s to 80.9 s) | 1.350 s (0.835 s to 1.350 s) | 419 MB | none | 0 of 88 |
| 2 | ChorusDB swarm | 2 | 49.3 s (49.0 s to 49.3 s) | 0.107 s | 280 MB | 280 MB | 0 of 88 |
| 5 | Own disk | 2 | 2.29 s (2.24 s to 2.29 s) | 0.094 s (0.087 s to 0.094 s) | none | none | 0 of 220 |
| 5 | Plain web server | 2 | 161 s (156 s to 161 s) | 2.634 s (1.186 s to 2.634 s) | 1,048 MB | none | 0 of 220 |
| 5 | ChorusDB, no sharing | 1 | 208 s | 0.109 s | 1,402 MB | 0 MB | 0 of 110 |
| 5 | ChorusDB swarm | 2 | 42.5 s (30.4 s to 42.5 s) | 0.115 s (0.103 s to 0.115 s) | 281 MB | 1,121 MB (1,120 MB to 1,121 MB) | 0 of 220 |
| 10 | Own disk | 2 | 2.72 s (2.61 s to 2.72 s) | 0.103 s (0.101 s to 0.103 s) | none | none | 0 of 440 |
| 10 | Plain web server | 1 | 321 s | 3.182 s | 2,096 MB | none | 0 of 220 |
| 10 | ChorusDB swarm | 2 | 41.9 s (34.7 s to 41.9 s) | 0.197 s (0.184 s to 0.197 s) | 280 MB | 2,523 MB | 0 of 440 |
| 20 | Own disk | 2 | 5.57 s (4.80 s to 5.57 s) | 0.175 s (0.163 s to 0.175 s) | none | none | 0 of 880 |
| 20 | Plain web server | 1 | 650 s | 8.011 s | 4,192 MB | none | 0 of 440 |
| 20 | ChorusDB, no sharing | 1 | 871 s | 0.142 s | 5,608 MB | 0 MB | 0 of 440 |
| 20 | ChorusDB swarm | 2 | 54.8 s (51.8 s to 54.8 s) | 0.755 s (0.704 s to 0.755 s) | 280 MB | 5,327 MB | 0 of 880 |

<sub>This workload is derived from the TPC-H Benchmark and is not
comparable to published TPC-H Benchmark results, as this implementation
does not comply with all requirements of the TPC-H Benchmark.</sub>

![How much the far origin had to send](charts/bench_orders22_origin.svg)

What the numbers say:

- **The plain web server's line is the link, counted once per client.**
  Each DuckDB fetches 209 MB of the 323 MB for these questions. Twenty of
  them need 4,192 MB through a link that carries 6.25 MB a second: 670 s.
- **The swarm's line is the link, counted once.** The origin sent 280 MB
  in every run, with 1 client or with 20. A node fetches whole blocks of
  1 MiB, so it takes a little more than DuckDB would alone (280 MB
  against 209 MB) and then nobody needs the far link again.
- **Everyone in a cold swarm finishes at about the same moment**, when
  the data has crossed the far link once: with 5 clients, 52 to 61 s
  after the first one joined, whenever each joined. That is why the line
  is flat and not falling: the clients that joined later waited less,
  and the middle of them is close to a client alone.
- **Flat here, falling in the earlier measurement: the difference is
  when clients join.** In the first measurement with real DuckDB
  ([RESULTS.md](RESULTS.md#real-duckdb-clients-data-far-away)) the wait
  fell from 16.8 s alone to 1.3 s with 20 clients. There the data needed
  about 15 s to cross the far link and the clients joined over 30 s, so
  most of them found it already nearby. Here it needs about 45 s and
  everyone has joined after 20 s, so most of them wait for the same
  crossing. The line falls when clients join over a longer time than the
  data needs to cross once; 3.2 is that case taken to its end.
- **At 20 clients this machine is the limit, not the data.** The clients
  with the files on their own disk take twice as long as at 10 clients
  (5.6 s against 2.7 s): 20 DuckDB processes and 20 nodes share 4
  processor cores. The swarm's rise from 42 s to 55 s between 10 and 20
  clients is of the same kind. On machines of their own this would not
  happen; it was not measured.

### 3.2 Joining after one reader has finished

![Joining after one reader has finished](charts/bench_orders22_one_first.svg)

One client asks everything alone. When it has finished, the others join
within 20 seconds. This is the usual day in an office or a group of
agents: somebody was there before you.

| Clients | How the data is reached | Runs | First client's wait | Middle later client's wait | Middle question | Origin sent | From other nodes | Wrong answers |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 2 | Plain web server | 1 | 53.8 s | 52.3 s | 0.737 s | 419 MB | none | 0 of 44 |
| 2 | ChorusDB swarm | 2 | 50.2 s (50.0 s to 50.2 s) | 3.49 s (3.21 s to 3.49 s) | 0.106 s (0.103 s to 0.106 s) | 280 MB | 280 MB | 0 of 88 |
| 5 | Plain web server | 1 | 53.8 s | 131 s | 1.155 s | 1,048 MB | none | 0 of 110 |
| 5 | ChorusDB swarm | 2 | 50.1 s | 3.62 s (3.25 s to 3.62 s) | 0.106 s (0.100 s to 0.106 s) | 280 MB | 1,122 MB | 0 of 220 |
| 10 | Plain web server | 1 | 53.7 s | 286 s | 4.092 s | 2,095 MB | none | 0 of 220 |
| 10 | ChorusDB swarm | 2 | 50.1 s (49.8 s to 50.1 s) | 4.09 s (3.92 s to 4.09 s) | 0.122 s (0.112 s to 0.122 s) | 280 MB | 2,523 MB | 0 of 440 |
| 20 | Plain web server | 1 | 53.7 s | 613 s | 7.949 s | 4,192 MB | none | 0 of 440 |
| 20 | ChorusDB swarm | 2 | 50.3 s (49.9 s to 50.3 s) | 11.1 s (10.8 s to 11.1 s) | 0.312 s (0.283 s to 0.312 s) | 280 MB | 5,327 MB | 0 of 880 |

<sub>This workload is derived from the TPC-H Benchmark and is not
comparable to published TPC-H Benchmark results, as this implementation
does not comply with all requirements of the TPC-H Benchmark.</sub>

- **In the swarm, the first client waits 50 s and everyone after it 3.5
  to 4 s (11 s at twenty clients).** The origin sends nothing more: all 280 MB are already in the
  first client's cache, and the others take them from there and from each
  other.
- **With the plain web server, having been there first helps nobody.**
  Every later client downloads its own copy.
- **11 s with 19 clients joining within 20 seconds** is this machine again (see
  3.1): the same 20 clients need 5.6 s with the files on their own disk.

### 3.3 The same program with sharing switched off

![The same nodes, with and without sharing](charts/bench_orders22_sharing.svg)

This is the comparison the project began with: the same nodes, the same
far origin, the same questions, and one switch. With the switch off a
node may fetch only from the far origin. Everyone starts cold, as in 3.1.

| Clients | Sharing | Runs | Middle client's wait for all answers | Origin sent | From other nodes |
|---:|---|---:|---:|---:|---:|
| 1 | off | 1 | 49.9 s | 280 MB | 0 MB |
| 1 | on | 2 | 50.2 s (50.0 s to 50.2 s) | 280 MB | 0 MB |
| 5 | off | 1 | 208 s | 1,402 MB | 0 MB |
| 5 | on | 2 | 42.5 s (30.4 s to 42.5 s) | 281 MB | 1,121 MB |
| 20 | off | 1 | 871 s | 5,608 MB | 0 MB |
| 20 | on | 2 | 54.8 s (51.8 s to 54.8 s) | 280 MB | 5,327 MB |

<sub>This workload is derived from the TPC-H Benchmark and is not
comparable to published TPC-H Benchmark results, as this implementation
does not comply with all requirements of the TPC-H Benchmark.</sub>

- **The test the project set itself is met on these questions, from 1 to
  20 clients**: with sharing the line stays flat (50, 43, 55 s), without
  it the line rises in step with the clients (50, 208, 871 s). 50 clients
  were not run; this machine cannot hold 50 DuckDB processes.
- **Sharing is the whole effect.** A node on its own does not make a far
  origin faster. All of the gain comes from blocks that another node
  already has.
- **Without sharing, a node is worse than no node** once several clients
  share the far link: 871 s at 20 clients, against 650 s for DuckDB
  reading the far web server by itself (3.1). A node fetches whole blocks
  of 1 MiB, 280 MB for each client where DuckDB takes 209 MB, so it puts
  a third more on the link. Sharing, or reading the same data again
  (3.6), is what pays that back.

### 3.4 The 43 ClickBench questions

![The 43 ClickBench questions: how long a client waits for all its answers](charts/bench_clickbench_wait.svg)

<sub>Not a ClickBench result: the first 2 of its 100 data files, several
clients at once, each keeping one DuckDB session open. See section
6.</sub>

One wide table (105 columns, 2 million rows, 297 MB in 2 files), and 43
questions that each touch a few columns. Everyone starts cold.

| Clients | How the data is reached | Runs | Middle client's wait for all answers | Middle question | Origin sent | From other nodes | Wrong answers | Judged by the rule for ties |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Own disk | 2 | 4.45 s (3.99 s to 4.45 s) | 0.055 s (0.048 s to 0.055 s) | none | none | 0 of 86 | 20 |
| 1 | Plain web server | 2 | 51.5 s (51.1 s to 51.5 s) | 0.312 s (0.300 s to 0.312 s) | 236 MB | none | 0 of 86 | 20 |
| 1 | ChorusDB swarm | 2 | 45.7 s (45.4 s to 45.7 s) | 0.113 s (0.095 s to 0.113 s) | 249 MB | 0 MB | 0 of 86 | 20 |
| 2 | Own disk | 2 | 4.43 s (4.08 s to 4.43 s) | 0.052 s | none | none | 0 of 172 | 40 |
| 2 | Plain web server | 2 | 81.3 s (77.8 s to 81.3 s) | 0.423 s (0.415 s to 0.423 s) | 472 MB | none | 0 of 172 | 40 |
| 2 | ChorusDB swarm | 2 | 42.2 s (37.7 s to 42.2 s) | 0.083 s (0.077 s to 0.083 s) | 251 MB (249 MB to 251 MB) | 249 MB (247 MB to 249 MB) | 0 of 172 | 40 |
| 5 | Own disk | 2 | 4.60 s (4.28 s to 4.60 s) | 0.054 s (0.049 s to 0.054 s) | none | none | 0 of 430 | 100 |
| 5 | Plain web server | 2 | 176 s (169 s to 176 s) | 2.855 s (1.567 s to 2.855 s) | 1,182 MB (1,181 MB to 1,182 MB) | none | 0 of 430 | 100 |
| 5 | ChorusDB swarm | 2 | 38.4 s (28.4 s to 38.4 s) | 0.069 s (0.067 s to 0.069 s) | 255 MB (249 MB to 255 MB) | 997 MB (990 MB to 997 MB) | 0 of 430 | 100 |
| 10 | Own disk | 2 | 5.87 s (5.32 s to 5.87 s) | 0.066 s (0.062 s to 0.066 s) | none | none | 0 of 860 | 200 |
| 10 | Plain web server | 1 | 356 s | 5.906 s | 2,363 MB | none | 0 of 430 | 100 |
| 10 | ChorusDB swarm | 2 | 32.7 s (30.9 s to 32.7 s) | 0.093 s (0.075 s to 0.093 s) | 260 MB (251 MB to 260 MB) | 2,241 MB (2,232 MB to 2,241 MB) | 0 of 860 | 200 |
| 20 | Own disk | 2 | 12.3 s (11.0 s to 12.3 s) | 0.107 s (0.106 s to 0.107 s) | none | none | 0 of 1,720 | 400 |
| 20 | Plain web server | 1 | 722 s | 11.499 s | 4,727 MB | none | 0 of 860 | 200 |
| 20 | ChorusDB swarm | 2 | 47.5 s (45.4 s to 47.5 s) | 0.226 s (0.199 s to 0.226 s) | 263 MB (255 MB to 263 MB) | 4,728 MB (4,721 MB to 4,728 MB) | 0 of 1,720 | 400 |

- **The same picture as with Orders-22.** From the far web server the wait grows with every client: 52 s alone, 722 s for
  each of twenty. Through the swarm it is 46 s alone and 33 to 48 s with
  2 to 20 clients.
- **Here the line falls before the machine fills up**: 46, 42, 38, 33 s
  at 1, 2, 5 and 10 clients. A client that joins a few seconds after the
  others finds part of the data already next to it. At 20 clients the
  wait is back at 48 s, and the clients with the files on their own disk
  show why: they need 12 s instead of 4.5 s, on 4 processor cores.
- **The far origin sent 249 to 263 MB in every swarm run**, and 4,727 MB
  to twenty clients of the plain web server.
- **A node fetches barely more than DuckDB alone here** (249 MB against
  236 MB), where on Orders-22 it fetched a third more.
  A likely reason: together the 43 questions read four fifths of the two
  files, so fetching whole blocks wastes little.
- No answer was wrong. Ten questions per client were judged by the rule
  for ties (section 2).

### 3.5 Retail-99

![Retail-99: how long a client waits for all its answers](charts/bench_retail99_wait.svg)

<sub>This workload is derived from the TPC-DS Benchmark and is not
comparable to published TPC-DS Benchmark results, as this implementation
does not comply with all requirements of the TPC-DS Benchmark.</sub>

24 tables in 24 files (388 MB), most of them small, and 99 questions.
Everyone starts cold. One run per setting.

| Clients | How the data is reached | Runs | Middle client's wait for all answers | Middle question | Origin sent | From other nodes | Wrong answers |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Own disk | 1 | 8.80 s | 0.066 s | none | none | 0 of 99 |
| 1 | Plain web server | 1 | 125 s | 0.716 s | 296 MB | none | 0 of 99 |
| 1 | ChorusDB swarm | 1 | 73.6 s | 0.085 s | 347 MB | 0 MB | 0 of 99 |
| 5 | Own disk | 1 | 9.74 s | 0.072 s | none | none | 0 of 495 |
| 5 | Plain web server | 1 | 266 s | 0.951 s | 1,463 MB | none | 0 of 495 |
| 5 | ChorusDB swarm | 1 | 56.5 s | 0.089 s | 351 MB | 1,384 MB | 0 of 495 |
| 20 | Own disk | 1 | 28.7 s | 0.176 s | none | none | 0 of 1,980 |
| 20 | Plain web server | 1 | 902 s | 2.765 s | 5,833 MB | none | 0 of 1,980 |
| 20 | ChorusDB swarm | 1 | 96.8 s | 0.359 s | 368 MB | 6,594 MB | 0 of 1,980 |

- **From the far web server: 125 s alone, 902 s for each of twenty.**
  Through the swarm: 74 s alone, 56 s with five, 97 s with twenty.
- **At twenty clients the swarm's line rises above a client alone**
  (97 s against 74 s), which the other two workloads did not show. The
  machine explains part of it: twenty clients with the files on their own
  disk need 29 s where one needs 8.8 s, because 99 questions from each of
  twenty DuckDB processes keep 4 processor cores busy. Whether it explains
  all of it was not established; it needs more processor cores to tell.
- **Here a node helps even a client that is alone**: 74 s against 125 s.
  DuckDB asks a far web server for many small pieces of many files, and
  every one of them is 100 ms late. A node asks for whole blocks, fewer
  and larger, and so waits less often. It fetched more bytes to do it
  (347 MB against 296 MB).
- No answer was wrong.

### 3.6 Other runs

One run per setting. The questions are those of Orders-22 unless the
table says otherwise.

**Asking everything a second time.** Each client asks the 22 questions,
then asks them all again. The second time round:

| Clients | Own disk | Plain far web server | ChorusDB swarm |
|---:|---:|---:|---:|
| 1 | 2.5 s | 9.7 s | 2.5 s |
| 5 | 2.6 s | 11.2 s | 2.6 s |

- **Behind a node, data that has been read once costs what a file on
  disk costs.** The node has it on its own disk. DuckDB reading the far
  web server keeps part of what it fetched and goes back for the rest.

**The origin next door.** No slow link at all: the origin is on the same
machine and sends as fast as it can.

| Clients | Own disk | Plain web server | ChorusDB swarm |
|---:|---:|---:|---:|
| 1 | 2.4 s | 6.0 s | 3.1 s |
| 5 | 2.5 s | 6.2 s | 3.8 s |
| 20 | 4.5 s | 9.3 s | 12.5 s |

- **With a fast origin nearby there is nothing to gain, and at twenty
  clients something to lose.** Every way takes seconds. Twenty nodes are
  twenty more programs on 4 processor cores, and there is no slow link
  for them to spare anyone: 12.5 s through the swarm against 9.3 s from
  the web server.
- **Next to a fast origin the nodes mostly ask the origin, not each
  other**: at twenty clients 3,619 MB came from it and 1,989 MB from
  neighbours. That is the rule at work (ask whichever source has been
  answering soonest), not a fault.
- The plain web server in these runs is a small Python program. Behind a
  slow link its own speed does not show. Here it does, so a production
  web server would probably do better than 6 s, and the swarm would look
  worse against it than it does in this table.

**More memory for DuckDB.** One client, with 8,000 MB instead of 600 MB.

| Workload | Plain far web server, 600 MB | 8,000 MB | ChorusDB node, 600 MB | 8,000 MB |
|---|---:|---:|---:|---:|
| Orders-22 (323 MB) | 54.1 s | 53.3 s | 50.2 s | 49.9 s |
| Retail-99 (388 MB) | 125 s | 123 s | 73.6 s | 73.2 s |
| 43 ClickBench questions, 5 of its files (861 MB) | 315 s | 151 s | 146 s | 144 s |

- **For data that fits in DuckDB's memory, more memory changes nothing.**
- **For data that does not, DuckDB fetches from the far web server more
  than once.** With 600 MB it fetched 1,865 MB to read 861 MB of files;
  with 8,000 MB it fetched 827 MB and was level with the node. A node
  keeps what it fetched on disk, so the client's memory does not matter:
  836 MB and about 145 s either way. From its own disk the same client
  needs 10 s.

<sub>Orders-22 and Retail-99 are derived from the TPC-H and TPC-DS Benchmarks and
are not comparable to published TPC-H or TPC-DS Benchmark results, as
this implementation does not comply with all requirements of those
Benchmarks. The ClickBench runs are not ClickBench results (section
6).</sub>

### 3.7 The files stay on the far web server

![Orders-22: the files stay on a far web server](charts/bench_orders22_bucket.svg)

Everything so far gave the data to an origin of ChorusDB's own. Here
nothing is copied. The files stay on the plain far web server that the
"plain web server" clients read, the same program behind the same link.
`chorusdb serve --source` keeps only the lists that describe the files,
and each client's node reads blocks from the web server or from another
node ([USAGE.md](USAGE.md), section 3). Orders-22, two runs per point.

| Clients | Plain far web server | Nodes in front of that server | ChorusDB swarm with its own origin (3.1) | Far server sent: read directly | through nodes |
|---:|---:|---:|---:|---:|---:|
| 1 | 54.1 s | 52.2 s (51.6 s to 52.2 s) | 50.2 s | 209 MB | 280 MB |
| 2 | 80.9 s | 49.9 s (49.0 s to 49.9 s) | 49.3 s | 419 MB | 280 MB |
| 5 | 161 s | 43.3 s (31.7 s to 43.3 s) | 42.5 s | 1,048 MB | 280 MB |
| 10 | 321 s | 43.3 s (36.5 s to 43.3 s) | 41.9 s | 2,096 MB | 282 MB (280 MB to 282 MB) |
| 20 | 650 s | 57.2 s (53.8 s to 57.2 s) | 54.8 s | 4,192 MB | 284 MB (280 MB to 284 MB) |

![How much the far web server had to send](charts/bench_orders22_bucket_sent.svg)

- **Nodes in front of a web server do what a swarm with its own origin
  does.** The wait is within 2.4 s of it at every number of clients, and
  the far server sends the data once: 280 to 284 MB, with 1 client or
  with 20. All 1,672 answers were right and no block failed its check.
- **It costs a client alone about two seconds** (52.2 s against 50.2 s
  with an origin of our own). Its node asks the serving program before
  each block, which is the next point.
- **A client that joins after one reader has finished** waits 4.1 s at
  2 and 5 clients and 5.8 s at 10 (one run each; with an origin of our
  own 3.5, 3.6 and 4.1 s, section 3.2). The first reader waited 51.4 to
  51.7 s. The far server sent 280 MB in each of those runs.

**Someone has to say "busy".** This was run twice, because the first
time the result was worse and the reason is worth knowing.

| Clients | Nobody told what the far server can send: wait | far server sent | The serving program told (50 Mbit/s): wait | far server sent |
|---:|---:|---:|---:|---:|
| 1 | 50.8 s (50.3 s to 50.8 s) | 280 MB | 52.2 s (51.6 s to 52.2 s) | 280 MB |
| 2 | 51.3 s (50.2 s to 51.3 s) | 290 MB (287 MB to 290 MB) | 49.9 s (49.0 s to 49.9 s) | 280 MB |
| 5 | 47.6 s (34.0 s to 47.6 s) | 313 MB (296 MB to 313 MB) | 43.3 s (31.7 s to 43.3 s) | 280 MB |
| 10 | 51.8 s (43.2 s to 51.8 s) | 341 MB (327 MB to 341 MB) | 43.3 s (36.5 s to 43.3 s) | 282 MB (280 MB to 282 MB) |
| 20 | 69.1 s (65.7 s to 69.1 s) | 362 MB (359 MB to 362 MB) | 57.2 s (53.8 s to 57.2 s) | 284 MB (280 MB to 284 MB) |

- **Left to itself, a web server lets blocks cross the slow link
  twice.** An origin of ChorusDB's own tells a node "I am busy with
  others, take this block from the node that is already fetching it".
  A web server answers everyone. With 20 clients it sent 362 MB where
  280 MB would do, and since the link was full the whole time, everyone
  waited for the extra 82 MB: 69 s instead of 55 s.
- **So the serving program now says it instead**, when it is started
  with the server's capacity (`--source-mbit 50`). A node asks it before
  fetching a block it could also get from a neighbour, and tells it
  about every block it fetches. That brought the 20-client run to 284 MB
  and 57 s. In the swarm of 3.1 the origin knows the same number about
  its own link, so the two are now compared like for like.
- **Asking costs a client alone a little**: 52.2 s against 50.8 s.
- **Without the number it is still far from the plain web server**: 69 s
  against 650 s at 20 clients. For a bucket that is fast and far (the
  usual cloud bucket), the number matters less for the wait and more
  for the bill, since each block fetched twice is paid for twice. That
  case was not measured.
- The nodes with nobody told were measured with the program one step
  earlier, before it could keep count for a web address; the
  one-reader-first runs of that program are in
  `results/standard/orders22_bucket_uncounted_one_first.csv`.

Not measured here: `https://` (built later and tested, not timed), a real bucket, files that
change while clients read (tested for correctness, not timed), and the
other two workloads.

<sub>This workload is derived from the TPC-H Benchmark and is not
comparable to published TPC-H Benchmark results, as this implementation
does not comply with all requirements of the TPC-H Benchmark.</sub>

### 3.8 Passing a new file to a neighbour

Another question than the ones above: one machine has just made a file,
and two machines next to it want it. The origin and the coordinator are
far away: 50 Mbit/s each way, 100 ms for a question and its answer. The
file is a Parquet file of 60 MB, and each neighbour asks DuckDB a question
that reads all of it. The clock starts when the file is ready on the disk
of the machine that made it. Three runs each, all answers right.

| The file is | first neighbour has its answer after | second neighbour | sent to the far side | sent by the far side |
|---|---:|---:|---:|---:|
| published, and read from the origin (`chorusdb add --no-node`) | 21.1 s (21.1 s to 21.2 s) | 21.9 s (21.9 s to 22.0 s) | 60 MB | 60 MB |
| published, with the new blocks given to the node beside the writer too (`chorusdb add`) | 11.6 s (11.5 s to 11.6 s) | 12.4 s | 60 MB | 2.3 MB |
| handed over, not published (`chorusdb hand`) | 0.8 s (0.8 s to 0.9 s) | 1.4 s (1.4 s to 1.5 s) | 0 MB | 0 MB |

The table gives the middle run, and the lowest and highest where they
differ.

- **Publishing takes 10.6 s of this whatever is done after it.** The
  origin must have the whole file before a version is signed. Giving the
  blocks to the node beside the writer saves the second trip over the slow
  link, not the first.
- **A file that is handed over does not touch the slow link.** What is
  given up for that is in [USAGE.md](USAGE.md), section 5: it is in no
  version, nobody has signed it, and it is gone when no node keeps it.
- **With the main system next door there is little to gain.** That was
  not measured.
- The link is made up, and the nodes share one machine: between real
  machines, a neighbour is as fast as the network between them.

Run it again:
`python3 examples/handover/check.py --chorusdb target/release/chorusdb --mb 60`.
The runs are in `results/handover/runs.csv`.

### 3.9 Reading without the main system

Not a race this time, but a question: what do readers notice when the
machine that runs `chorusdb serve` is gone? One main system and eight
nodes ("robots") with cache folders, all real programs on one machine
without a made-up link, eight files of up to 12 MB, and a reader on each
robot.
Six robots were started with `--keep-reading`, two without. The highest
value of three runs, and the lowest where it differs:

| What happens | How long it takes |
|---|---:|
| The main system is killed. A robot answers `/latest/` from its own copy (`--keep-reading`) | 0.05 s (0.02 s) |
| The same without `--keep-reading`: `/latest/` says that the main system is out, and which version can be read | 3.0 s |
| Every robot reads all eight files, from whichever robot has them: the slowest answer | 0.1 s |
| All eight robots are stopped and started again without the main system | 0.2 s |
| A file made now is handed over and read by the other robots: the slowest answer | under 0.05 s |
| A file nobody has: the reader is told so | under 0.05 s |
| The robots are split into two groups by links that go dead without a word. What only the other group has: the reader is told so | 3.0 s |
| The groups can reach each other again: all have read what the other group made | 0.4 s (0.2 s) |
| The main system is back with a new version: every robot answers with that one, confirmed | 1.8 s (1.7 s) |

- **The three seconds are chosen, not measured.** So long is a main system
  given that is only being started again, and so long is a robot waited
  for that says nothing. After the first question it is not waited for
  again.
- **Before these measurements comes a storm** of 20 seconds, in which
  robots and the main system were killed (63 and 15 times in the three
  runs), programs were frozen (31 times) and links went dead (88 times)
  while everybody read. Of 11,788 right answers, 4,125 were given without
  the main system. No answer was wrong.
- **Between machines it takes longer.** Here a message needs no time at
  all. Real radio links also get slow before they break. That was not
  measured.

Run it again (as root, for the links):
`python3 examples/alone/chaos.py --chorusdb target/release/chorusdb`.
The runs are in `results/alone/runs.csv`.

---

## 4. What these runs do not show

- **One machine, a made-up link.** The far origin is a program on the
  same machine that sends at most 50 Mbit/s in total and answers 100 ms
  late. A real far link has loss, changing speed and other traffic. Nodes
  reached each other over the machine's own loopback, which costs almost
  nothing; on a real local network a neighbour is fast but not free.
  **No run has yet been made between machines that are really apart.**
- **A small machine.** 4 processor cores for up to 20 DuckDB processes
  and 20 nodes. From about 10 clients on, part of every wait is waiting
  for a processor. The "own disk" line shows how much.
- **Small data.** 0.3 to 0.4 GB per workload, so that a run over a
  50 Mbit/s link ends within minutes. Larger data was not run.
- **Two runs per point at most**, one for the slowest settings. The
  tables give both values where there are two.
- **Not compared with the other ways of keeping data near readers**: a
  caching proxy or a mirror next to the clients, a content delivery
  network, or a copy of the data in the readers' region. Each of those
  also makes the far link carry the data once. What ChorusDB offers
  against them is not more speed: it needs no extra server, and every
  block is checked against what the publisher signed, whoever passed it
  on. Neither of those two claims is measured here.
- **50 clients were not run.** This machine cannot hold 50 DuckDB
  processes. The simulator runs
  go to 500 clients ([RESULTS.md](RESULTS.md)), with the project's own
  small engine instead of DuckDB.
- **The pattern of arrival is ours.** Clients join within 20 seconds and
  pause half a second between questions. With longer gaps between
  clients, more of them find the data already nearby (3.2); with all of
  them at the same instant, fewer do.
- **Not a comparison with any database.** See the next section.

---

## 4a. How this relates to database leaderboards

![Where ChorusDB sits: between a far source and your own disk](charts/bench_where_it_sits.svg)

<sub>This workload is derived from the TPC-H Benchmark and is not
comparable to published TPC-H Benchmark results, as this implementation
does not comply with all requirements of the TPC-H Benchmark.</sub>

**These runs do not rank ChorusDB against ClickHouse, DuckDB, Snowflake
or any other engine, and they cannot.** ChorusDB does not answer
questions. DuckDB answers every question on this page. ClickBench and the
TPC benchmarks rank engines with the data next to them, which is the grey
bar above. With ChorusDB in front, the best possible result is that
engine's own time; everything ChorusDB adds is the time to fetch.

For scale, these are published ClickBench results for DuckDB itself, on
all 100 million rows and a 16-core machine (run dated 2026-12-12; the
sums over the 43 questions are ours, from the result files
`duckdb-parquet-partitioned/results/20261212/c6a.4xlarge.json` and
`duckdb-datalake-partitioned/results/20261212/c6a.4xlarge.json` in the
[ClickBench repository](https://github.com/ClickHouse/ClickBench)):

| DuckDB entry | First run of each question | Best later run |
|---|---:|---:|
| Parquet files on the machine's own disk | 124 s | 31.5 s |
| Parquet files read from S3, bucket in the machine's region | 67 s | 62 s |

Our ClickBench runs use 2 million of those rows on 4 cores, so no number
of ours can be set beside these. What the table does show is the gap this
project is about: even next to the bucket, reading from it costs twice
the time of local files once the files are warm (on the first run, that
machine's own disk is the slower of the two). ClickBench's own
maintainers report that when their machines moved to another continent
than the bucket, the entries that read from S3 became 3.8 to 30 times
slower, and that they solved it by copying the bucket into the new
region (`lib/dataset-bucket.sh` in the same repository).

**So the things ChorusDB competes with are not engines.** They are the
other ways of getting far data near its readers: a copy of the data in
each region, a content delivery network, a caching proxy next to the
readers, or a cloud warehouse that does the reading on its own servers.
Against those the claim is not more speed. It is that no extra server or
copy has to be run, and that every block is checked. **None of them has
been measured against here**, and until one has, nothing on this page
says where ChorusDB stands among them.

---

## 5. What follows from these runs

1. **The size of the effect is the number of readers.** A far source
   sends the data once to a swarm and once per client otherwise. In every
   swarm run behind the far link the origin sent between 0.8 and 1.0
   times the size of the files, with 1 client or with 20.
2. **The test the project set itself** (the swarm's line flat or
   falling while the line without sharing rises) **is met on
   Orders-22 and on the ClickBench questions, from 1 to 20 clients.** On
   Retail-99 the swarm's line rises at 20 clients (74 s alone, 97 s with twenty) while the other
   rises to 902 s; this machine explains at least part of that.
3. **"Faster as more clients join" depends on when they join.** If they
   all join before the data has crossed the far link once, the wait
   stays where it is for a client alone. If they join after someone has
   read it, they wait about as long as with the files on their own disk.
4. **Where it does not help:** a client alone, unless its questions make
   many small requests (3.5) or its data does not fit in DuckDB's memory
   (3.6); the first reader of anything; an origin that is near and fast,
   where twenty nodes are a cost; and nodes that may not share, which
   are worse than no node.
5. **The data does not have to be handed over first.** Nodes in front
   of a web server that already holds the files give the same wait and
   the same saving at the far end as a swarm with its own origin (3.7),
   as long as someone says "busy" for the web server. That is the form
   in which most teams could try this: their files stay where they are.
6. **What is still missing before these numbers can be relied on
   elsewhere:** the same runs between machines that are really apart, on
   machines with enough processor cores for the clients, and on more
   than 0.4 GB of data.

---

## 6. The rules we do not follow

### Orders-22 and Retail-99

**Orders-22** and **Retail-99** are this project's own names for two
workloads. Both are Non-TPC Benchmarks: work derived from benchmarks of
the Transaction Processing Performance Council (TPC), used under the
TPC's fair use rules. They are not the TPC's benchmarks and must not be
called by their names.

Orders-22 is eight tables and 22 questions about the orders of a
wholesale business:

> This workload is derived from the TPC-H Benchmark and is not comparable
> to published TPC-H Benchmark results, as this implementation does not
> comply with all requirements of the TPC-H Benchmark.

Retail-99 is 24 tables and 99 questions about a retail business:

> This workload is derived from the TPC-DS Benchmark and is not comparable
> to published TPC-DS Benchmark results, as this implementation does not
> comply with all requirements of the TPC-DS Benchmark.

What differs from the TPC's specifications:

- The data and the questions come from DuckDB's `tpch` and `tpcds`
  extensions, not from the TPC's own tools. The questions use the fixed
  example values, not freshly drawn ones.
- The data is stored as Parquet files and read in place. Nothing is
  loaded into a database, and no load time is reported.
- There are no refresh functions: no rows are inserted or deleted during
  a run.
- There is no power test and no throughput test as the TPC defines them.
  Every client asks each question once, in a random order, with pauses.
- No TPC metric is computed or reported (no QphH, no QphDS, no price per
  performance).
- Nothing was audited.

These numbers must not be compared with published TPC results. The TPC
prohibits any comparison between its official results and non-TPC
workloads.

**Why the names.** The TPC's policies (version 6.20, section 8.1.4) ask
for its written permission before the name of one of its benchmarks is
used for derived work in public material. We have not asked. So the
workloads have names of their own, and the TPC's names appear only where
its required disclaimer and the list above need them. Other projects do
the same: Polars calls its workload PDS-H, and the workloads that began
in the Apache DataFusion community are called SQLBench-H and SQLBench-DS.
The files and charts were renamed on 2026-12-20.

TPC, TPC Benchmark, TPC-H and TPC-DS are trademarks of the Transaction
Processing Performance Council.

### ClickBench

This is not a ClickBench result and was not submitted to ClickBench.

- 2 of the 100 data files are used (2 million of 100 million rows),
  because a far link of 50 Mbit/s would need 40 minutes to carry the
  whole 14 GB even once.
- ClickBench runs each question three times in a fresh process, one
  question at a time, and reports the first run and the faster of the
  other two. Here every client keeps one DuckDB session open, asks each
  question once, and several clients run at once.
- ClickBench runs on a named cloud machine. This ran on the machine
  described above.
- The questions are downloaded from the ClickBench repository when the
  benchmark is prepared. They are not kept in this repository. The
  ClickBench repository is published under a Creative Commons licence
  that does not allow commercial use (CC BY-NC-SA 4.0).

## 7. Running it again

[benchmarks/README.md](../benchmarks/README.md) has the commands. The raw
files behind every table and chart here are in `results/standard/`: one
row per question asked, and one row per run. Section 3.8 has its own
script and its own file, named there.
