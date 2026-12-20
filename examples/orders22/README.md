# Example: Orders-22 through ChorusDB

Eight tables, 22 questions with joins of up to eight tables. DuckDB asks
the questions. ChorusDB brings the bytes.

Orders-22 is this project's name for the data and the questions that
DuckDB's `tpch` extension makes
([what that means](../../docs/BENCHMARKS.md#6-the-rules-we-do-not-follow)).

> This workload is derived from the TPC-H Benchmark and is
> not comparable to published TPC-H Benchmark
> results, as this implementation does not comply
> with all requirements of the TPC-H Benchmark.

```bash
cargo build --release -p chorusdb
```

```bash
pip install duckdb polars
```

```bash
python3 examples/orders22/check.py --chorusdb target/release/chorusdb --sf 1 --nodes 3
```

The script makes the tables as Parquet with DuckDB, starts a swarm of
three nodes on this machine, runs every question from the files directly
and through each node, and checks that the answers are the same.

Last run here (2026-12-19, scale 1, 323 MB of Parquet):

| | Answers | Fetched | From other nodes |
|---|---|---:|---:|
| Node 1 | 22 of 22 the same | 280 MB | 0% (nobody had anything yet) |
| Node 2 | 22 of 22 the same | 280 MB | 100% |
| Node 3 | 22 of 22 the same | 280 MB | 48% |

No block failed its check. At scale 3 (1,012 MB) with two nodes: all
answers the same, node 2 took 100% of its 856 MB from node 1.

`check.py` shows that the answers are right, not how fast they come:
on one machine the origin is as near as any neighbour.

## Every piece as its own program

```bash
python3 examples/orders22/separate.py --chorusdb target/release/chorusdb
```

`separate.py` starts `chorusdb serve` and three `chorusdb node` programs,
each with its own folder, and checks five things. Last run here
(2026-12-19, scale 0.3, 95 MB):

| | Result |
|---|---|
| 22 answers through each node | all correct; the second node took 99% of its bytes from the first |
| A node killed while another was in the middle of its questions | all 22 answers still correct |
| The killed node started again on its cache folder | found 91 blocks; 22 answers correct; 0 bytes fetched |
| One row changed and published while the nodes ran | 3 of 104 blocks sent; every node gave the new answers at `/latest/` and the old ones at `/v/1/` |
| A row changed near the start of the same file | again 3 of 104 blocks |
| Blocks that failed their check | 0 |

## How fast: the data far away

```bash
python3 examples/orders22/bench.py --chorusdb target/release/chorusdb \
    --out runs.csv --clients 1,2,5,10 --seeds 1,2,3 --ramp 30
```

`bench.py` slows the origin down (50 Mbit/s in total, every answer 100 ms
late) and starts one DuckDB process per client, each reading through its
own node. Every client asks the 22 questions once, in its own order. It
runs everything twice: with sharing, and with sharing switched off.

![How long a client waits for its 22 answers](../../docs/charts/real_orders22.svg)

Last run here (2026-12-19, scale 0.3, 95 MB; the middle client's wait for
its 22 answers):

| Clients | Origin only | Swarm |
|---:|---:|---:|
| 1 | 16.7 s | 16.8 s |
| 2 | 21.3 s | 10.7 s |
| 5 | 45.2 s | 5.3 s |
| 10 | 102.7 s | 2.1 s |
| 20 | 227.8 s (one run) | 1.3 s |

Every one of 4,136 answers was right. With sharing, the wait falls with
every client that joins, and the far origin sends each block once (81 MB
in every run) where without sharing it sends 81 MB per client. The first
client to arrive is not helped: it waits about 15 s, like a client alone.
The full account, and what the run does not cover (one machine, a made-up
far link, a cold start only, no 50 clients), is in `docs/RESULTS.md`.

To try it by hand:

```bash
target/release/chorusdb local /path/to/folder/of/parquet --nodes 2
```

then, in DuckDB:

```sql
SELECT count(*) FROM read_parquet('http://127.0.0.1:7979/latest/orders.parquet');
```
