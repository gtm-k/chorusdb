<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/brand/banner-dark.svg">
    <img alt="ChorusDB: analytics data, passed from reader to reader" src="docs/brand/banner-light.svg" width="880">
  </picture>
</p>

<p align="center">
  <a href="docs/USAGE.md">How to use it</a> ·
  <a href="docs/BENCHMARKS.md">Benchmarks</a> ·
  <a href="docs/DESIGN.md">Design</a> ·
  <a href="docs/RESULTS.md">Every result, also the bad ones</a> ·
  <a href="SECURITY.md">Security</a>
</p>

<p align="center">
  <a href="https://github.com/gtm-k/chorusdb/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/gtm-k/chorusdb/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="#limits-today"><img alt="Status: experimental research preview" src="docs/brand/preview.svg"></a>
  <a href="LICENSE"><img alt="Licence: Apache-2.0" src="docs/brand/licence.svg"></a>
</p>

**ChorusDB serves analytics data so that every reader also serves the
next one.** You keep asking with DuckDB or Polars. ChorusDB brings the
bytes, from the nearest machine that already has them, and checks every
block before it is used.

It is for data that is read much more than it is changed, sits far from
the people or agents who read it, and is read by several of them near
each other: a team in one office, a fleet of build machines, a group of
agents working on one dataset.

> [!IMPORTANT]
> **This is an experimental research preview.** ChorusDB explores one
> idea: analytics data that is served faster, not slower, as more
> readers join. It works, it is tested, and what was measured is
> published, the bad results included. It is **not finished**. We are
> still building it and changing it as we learn: commands and formats
> may change without notice, it has only been run on one machine so far,
> and reading is open to anyone who can reach a node. Do not put data in
> it that you cannot lose or must keep private. Trying it and telling us
> what you find is what this preview is for. See
> [Limits today](#limits-today).

## What it does to a slow, far-away source

![Orders-22: how long a client waits for all its answers](docs/charts/bench_orders22_wait.svg)

Up to twenty clients read the same 323 MB of Parquet from a source that
is slow and far away (50 Mbit/s, every answer 100 ms late). Each client
is unmodified DuckDB asking 22 questions with joins (the workload we
call Orders-22).

- **Reading straight from the far source, every client pays for the
  whole download.** One client waits 54 s for its answers. With twenty,
  each waits 650 s, because the same bytes cross the slow link twenty
  times.
- **Through ChorusDB the wait stays where it was for one client:** 50 s
  alone, 55 s with twenty. The far source sends the data once (280 MB
  instead of 4,192 MB) and the clients pass it on to each other.
- **A client that joins after someone else has read the data waits 3.5
  to 4 s** instead of 50 s (11 s when nineteen join within 20 seconds on
  this 4-core machine). From its own disk the same questions take 2.3 to
  2.7 s.

Where it does not help, measured the same way: a client alone gains
almost nothing (50 s against 54 s). The first reader always pays for the
far link. With the data next door there is nothing to gain, and twenty
nodes are slower than none. And all of this ran on one machine, with a
slow link that is made up. The whole account, with two more workloads,
is in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

<sub>Orders-22 is our own name for this workload. This workload is
derived from the TPC-H Benchmark and is not comparable to published TPC-H
Benchmark results, as this implementation does not comply with all
requirements of the TPC-H Benchmark.</sub>

## How it works

![The pieces and what moves between them](docs/diagrams/architecture.svg)

- **Files are cut into blocks of 1 MiB. A block's name is the hash of its
  bytes.** A reader checks every block against its name before using it,
  so it does not matter which machine a block came from.
- **A version is a list of files, and each file is a list of block
  names.** Changing a file makes new blocks only where bytes changed.
  Everything else is reused.
- **One small signed record, the head, says which version is current.**
  It is the only thing that ever changes in place.
- **Three roles.** The *origin* holds every block of every version. The
  *coordinator* signs the head and knows who has which block (it never
  carries data). A *node* runs on each reader's machine: it fetches,
  checks, keeps, and serves to other nodes.
- **DuckDB and Polars do not know any of this.** A node looks like a web
  server, and like an S3 bucket, on `127.0.0.1`.

### Reading

```mermaid
sequenceDiagram
    autonumber
    participant D as DuckDB or Polars
    participant N as Your node
    participant C as Coordinator
    participant P as Other nodes nearby
    participant O as Origin, far away
    D->>N: GET /latest/orders.parquet (a range of bytes)
    N->>C: which version is current?
    C-->>N: signed head: version 7
    Note over N: Which blocks cover those bytes?<br/>Blocks already kept need no network.
    N->>C: who has block X?
    C-->>N: these nodes
    alt a node that has it, or is fetching it, would answer soonest
        N->>P: send block X
        P-->>N: block X
    else the origin would answer soonest, or nobody has it yet
        N->>O: send block X
        O-->>N: block X
    end
    Note over N: Check the block against its name.<br/>Keep it. Serve it to the next node that asks.
    N-->>D: the bytes, from that file as it is in version 7
```

### Changing

```mermaid
sequenceDiagram
    autonumber
    participant W as Writer (chorusdb publish)
    participant O as Origin
    participant C as Coordinator
    participant N as Nodes
    Note over W: Cut the files into blocks.<br/>Name each block by its hash.
    W->>O: which of these blocks do you lack?
    O-->>W: only these
    W->>O: the missing blocks, signed by the writer
    W->>C: make this the version after 7 (signed by the writer)
    alt the writer is allowed and version 7 is still current
        C-->>W: signed head: version 8
    else someone else published first
        C-->>W: the head is already version 8
        Note over W: Make the change again on top of version 8.
    end
    C->>N: the head is version 8 (passed on from node to node)
    Note over N: A file DuckDB is reading is finished as it was in version 7.<br/>The next question reads version 8<br/>and fetches only the new blocks.
```

## Try it

You need stable Rust and a C compiler to build it (the TLS library
brings a C library with it), and DuckDB or Polars to ask with.

```bash
cargo install --locked --path crates/chorusdb
```

### On one machine, in one minute

```bash
chorusdb local /path/to/folder/of/parquet --nodes 2
```

It prints where its two nodes answer. Then, in DuckDB:

```sql
SELECT count(*) FROM read_parquet('http://127.0.0.1:7979/latest/orders.parquet');
```

Open `http://127.0.0.1:7979/` in a browser to see what the node fetched
from the origin and what it got from the other node.

### Many files at once

A node also answers the way an S3 bucket does, so patterns work, and
folders named `year=2024` come back as a column:

```sql
CREATE SECRET (TYPE s3, KEY_ID '', SECRET '', ENDPOINT '127.0.0.1:7979', URL_STYLE 'path', USE_SSL false);
SELECT year, count(*) FROM read_parquet('s3://latest/orders/*/*.parquet', hive_partitioning = true) GROUP BY year;
```

### From Python

```python
import chorusdb                      # pip install ./python

with chorusdb.join("data.example.org:7400", key="3b6a27bc...") as swarm:
    swarm.duckdb().sql("SELECT count(*) FROM 's3://latest/orders/*/*.parquet'").show()
    orders = swarm.scan_parquet("orders/*/*.parquet")     # Polars
```

### Across machines

On the machine that is always on and has the data:

```bash
chorusdb serve /path/to/folder/of/parquet --store /var/lib/chorusdb
```

It prints a `join:` address and a `key:`. On every machine that reads:

```bash
chorusdb node --join HOST:7400 --key KEY --cache ~/.chorusdb-cache
```

To change the data, a writer makes a key once and the operator allows it:

```bash
chorusdb keygen
```

```bash
chorusdb allow WRITER_KEY --store /var/lib/chorusdb
```

Then the writer publishes a whole folder, or single files:

```bash
chorusdb publish /path/to/folder/of/parquet --join HOST:7400 --key KEY
```

```bash
chorusdb add june.parquet --as sales/ --join HOST:7400 --key KEY
```

Nodes keep running, and only the blocks that changed travel. A reader
that must not see a change halfway asks at `/v/<number>/` (the Python
helper's `pin()` does that): every file then comes from that one
version. At `/latest/`, DuckDB still finishes each file as it was when
it began to read it, because it sends the file's tag back. A question
over several files, or a tool that does not send the tag back (Polars),
can meet the new version in the middle. A node keeps answering at
`/v/<number>/` for each version it has read since it started.

### Passing a new file straight to a neighbour

A program that has just worked something out can give it to the others
without waiting for the main system. `hand` gives a file to the node on
this machine and prints an address for it:

```bash
chorusdb hand result.parquet
```

Send that address (`/file/<hash>/result.parquet`) to whoever needs the
file. On any machine with a node of the same swarm it is read from that
node:

```sql
SELECT * FROM 'http://127.0.0.1:7979/file/<hash>/result.parquet';
```

The bytes come from your machine and are checked on the way. Nothing goes
to the origin and no version is made, so the file is there only while a
node keeps it. In a test with a main system 50 Mbit/s away, a neighbour
had its answer from a new 60 MB file 0.8 s after it was ready. Published
and read from the origin it took 21 s
([docs/BENCHMARKS.md](docs/BENCHMARKS.md), 3.8).

`publish`, `add` and `replace` use the same way: new blocks go to the
origin as always, and to the node on the writer's machine too, so that
neighbours can read the new version from there (12 s in the same test).

### When the main system cannot be reached

Nodes go on reading, from their own cache and from each other. Each one
keeps what it needs for that ready: the newest signed version with its
list of files, and the addresses of the other nodes. A robot that drives
out of range, or a site whose line is down, still has every file that
some node in reach holds, and `chorusdb hand` still passes on new ones.

One thing a node cannot know by itself is whether there is a newer
version. So without the main system `/latest/` answers with a clear no
after at most three seconds, and names the version that can still be
read at `/v/<number>/`. If you would rather go on with the newest
version the node knows, start it with `--keep-reading`:

```bash
chorusdb node --join HOST:7400 --key KEY --cache ~/.chorusdb-cache --keep-reading
```

With `--cache`, a node can even be stopped and started again meanwhile.
When the main system is back, nodes notice within seconds and there is
nothing to clean up. New versions cannot be made while it is out. Real
programs were killed, frozen and cut off from each other to test this:
[examples/alone](examples/alone).

### From other formats

If your data is CSV, JSON or in a database, `examples/load` turns it into
sorted Parquet and publishes it. All of this, step by step, is in
[docs/USAGE.md](docs/USAGE.md).

### With the files where they already are

If the Parquet files already lie on a web server or in a bucket, they
can stay there. The serving machine then keeps only a description of
them, and nodes fetch the data from that address and from each other:

```bash
chorusdb serve --store /var/lib/chorusdb --source https://files.example.com/warehouse/
```

```bash
chorusdb index --all --join HOST:7400 --key KEY
```

Nodes are started as above. `index` reads the files once and copies
nothing; run it again when files there change. The address may start
with `http://` or `https://`. For a private bucket on Amazon S3, or on a
store that signs requests the same way, add `--sign-in` to `serve`,
`index` and `node`: each machine then reads it with its own key, and no
key is given to the swarm ([docs/USAGE.md](docs/USAGE.md), section 3).
Mind that a node hands what it has read to anyone who can reach it.

## What was measured

Three sets of questions, asked by unmodified DuckDB. Middle
client's wait for all its answers, with the data behind a far link of
50 Mbit/s and 100 ms, every cache empty at the start, and every answer
checked (130 runs in all, 30,663 answers, none wrong):

| Workload | Clients | Own disk | Plain far web server | ChorusDB swarm | Far origin sent (web server / swarm) |
|---|---:|---:|---:|---:|---:|
| Orders-22: 22 questions (323 MB) | 1 | 2.6 s | 54 s | 50 s | 209 MB / 280 MB |
| | 5 | 2.3 s | 161 s | 43 s | 1,048 MB / 281 MB |
| | 20 | 5.6 s | 650 s | 55 s | 4,192 MB / 280 MB |
| The 43 ClickBench questions (297 MB) | 1 | 4.5 s | 52 s | 46 s | 236 MB / 249 MB |
| | 5 | 4.6 s | 176 s | 38 s | 1,182 MB / 255 MB |
| | 20 | 12 s | 722 s | 48 s | 4,727 MB / 263 MB |
| Retail-99: 99 questions (388 MB) | 1 | 8.8 s | 125 s | 74 s | 296 MB / 347 MB |
| | 5 | 9.7 s | 266 s | 56 s | 1,463 MB / 351 MB |
| | 20 | 29 s | 902 s | 97 s | 5,833 MB / 368 MB |

Four more things the same runs showed:

- **Sharing is the whole effect.** The same nodes with sharing switched
  off wait 50, 208 and 871 s at 1, 5 and 20 clients on the first
  workload: worse than no node at all.
- **Who joins after someone has read the data waits 3.5 to 4 s**, where
  the first reader waited 50 s.
- **With a fast origin next door, ChorusDB does not help**: 3.1 s
  through a node against 2.4 s from disk for one client, and with twenty
  clients the swarm (12.5 s) is slower than a plain web server (9.3 s).
- **Nodes in front of a web server you already have do the same as a
  swarm with its own origin**, with nothing copied beforehand:
  52 s for one client and 57 s for twenty, where clients reading that
  server directly wait 54 s and 650 s, and the server sends 284 MB
  instead of 4,192 MB. For that, the serving program has to be told how
  much the server can send; without it, 69 s at twenty clients.

The whole account, with the settings, the charts and what these runs
leave open, is in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

<sub>Orders-22 and Retail-99 are our own names. These workloads are
derived from the TPC-H and TPC-DS Benchmarks and are not comparable to
published TPC-H or TPC-DS Benchmark results, as this implementation does
not comply with all requirements of those Benchmarks
([what differs](docs/BENCHMARKS.md#6-the-rules-we-do-not-follow)). The
second is not a ClickBench result: it uses the
first 2 of ClickBench's 100 data files and several clients at
once.</sub>

Earlier measurements, with a simulator and with the first prototype, are
in [docs/RESULTS.md](docs/RESULTS.md). One idea that was measured and did
not hold: handing a computed answer from one node to the next that asks
the same question. Twenty agents working on one dataset almost never
asked the same question in the same words. What they shared was the data
they read, which is what ChorusDB already passes between nodes.

## What it is, and what it is not

| It is | It is not |
|---|---|
| A way to deliver files, block by block, checked, from the nearest machine that has them | A query engine. DuckDB and Polars do the SQL and the data frames. |
| Something to compare with a mirror, a CDN or a caching proxy (not done yet) | Something to rank against ClickHouse, DuckDB or Snowflake. With ChorusDB in front, the engine's own speed is the best case ([why](docs/BENCHMARKS.md#4a-how-this-relates-to-database-leaderboards)). |
| Versioned: a question asked at `/v/<number>/` reads exactly one version, whatever is published meanwhile | A database with transactions. One coordinator orders changes to whole files. |
| Faster for the second reader than for the first | Faster for a reader alone, or when the data is already next door |
| Open for reading by anyone who can reach a node | A place for private data (not yet) |
| Able to sit in front of files you already have on a web server or in a bucket, a private one included | A gatekeeper for a private bucket: whoever can reach a node can read what it has fetched |
| Built on five outside libraries, and what they bring with them: three for cryptography (BLAKE3, Ed25519 and `rustls` for `https://`), one that finds the machine's trusted certificates (`rustls-native-certs`) and one that reads the XML list a bucket answers with (`roxmltree`) | Built on BitTorrent, libp2p, Arrow or Parquet libraries. The format, protocol and cache are its own. |

## Limits today

- **Reading is open.** Anyone who can reach a node or the serving machine
  can read the data. Nothing that passes between ChorusDB's own programs
  is encrypted. Only writers the operator
  has allowed can change anything. See [SECURITY.md](SECURITY.md).
- **Tested on one machine.** The pieces run as separate programs that
  talk over real TCP, but they have not yet been run between machines
  far apart. The "far" link in the measurements is made up. Nodes must be
  able to reach each other directly.
- **A small change can cost a whole file.** Deleting one row from a
  Parquet file re-sends nearly all of that file, because the file's bytes
  shift ([docs/DESIGN.md](docs/DESIGN.md), C11).
- **One coordinator and one origin.** While they are stopped or out of
  reach, no change can be published, a block that no node in reach has
  kept cannot be read, and a node that has never joined cannot start.
  Nodes read on from each other, but `/latest/` answers only where the
  node was started with `--keep-reading`, and may then be behind.
- **Nodes find each other through the main system.** While it is out, a
  node knows the others it was told of before, at the addresses they had
  then or have told it since. If all of them get a new address at the
  same time, they do not find each other until it is back.
- **Nothing is ever erased.** The serving machine keeps every version
  for good. The one exception: with files left at a web address, a file
  overwritten there takes its old version with it.
- **A file handed over is not stored for good.** It is there while some
  node keeps it in its cache. To keep it, publish it.
- **A node reads only the versions it has seen.** `/v/<number>/` works
  for the current version and for each version the node read while that
  version was current. A node that joined or restarted later answers
  "this node does not know that version" (an `s3://` pattern finds no
  files there), although the serving machine still holds the blocks.
- **Buckets were tested on one machine only.** `https://` against two
  different TLS implementations, and private buckets against an S3 server
  made by others and against Amazon's published examples. Neither has
  been run against a cloud provider's bucket yet. Signing in works the
  way S3 does it and in no other way, and the key must be in the
  environment or in `~/.aws/credentials`.
- **You build it from source**, with Rust and a C compiler. There are
  no packages yet.
- **Linux only so far.** It was built and tested on Linux. macOS is
  untried. Windows is not supported: the program reads its random
  numbers from `/dev/urandom`.

## Where to read more

| Read this | To find |
|---|---|
| [docs/USAGE.md](docs/USAGE.md) | Loading data, starting, asking, changing, with a table of what is built and what is not |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | The standard workloads with 1 to 20 clients, and the rules we do not follow |
| [docs/RESULTS.md](docs/RESULTS.md) | Every experiment since the first prototype, including the ones that went against the idea |
| [docs/DESIGN.md](docs/DESIGN.md) | The design, the messages, and each decision that was challenged |
| [SECURITY.md](SECURITY.md) | What a reader can rely on, who may change data, what is open |
| [CHANGELOG.md](CHANGELOG.md) | What changed in each release |

## What is in the repository

| Path | What is there |
|---|---|
| `crates/core` | Blocks, file lists, versions, the signed head. No I/O, no async; written to be formally verified later. |
| `crates/net` | The messages, a simulated network for repeatable experiments, and real TCP |
| `crates/node` | The origin, the coordinator, a node and its cache |
| `crates/chorusdb` | The `chorusdb` program and the HTTP and S3-style door |
| `crates/engine`, `crates/experiments` | The first prototype's tiny query engine and the simulated experiments |
| `python` | The Python helper |
| `examples` | Checks with real DuckDB and Polars: loading, 22 questions with joins, patterns, a private bucket, passing a file to a neighbour, going on without the main system, a group of agents |
| `benchmarks` | The standard workloads and how to run them again |
| `results` | The raw result files behind every chart |

## Contributing

A measurement that contradicts one of ours is the most useful thing you
can send. See [CONTRIBUTING.md](CONTRIBUTING.md).

## Licence

[Apache License 2.0](LICENSE). You may use, change and pass on the code,
also commercially; keep the licence text and say what you changed. It
comes with a patent grant and without any warranty.
