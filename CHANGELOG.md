# Changelog

Every notable change to ChorusDB is written in this file, for the people
who use it.

The format follows [Keep a Changelog](https://keepachangelog.com/en/2.0.0/),
and the version numbers follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Read files that stay in a private bucket.** With `--sign-in` on
  `serve`, `index` and `node`, a swarm can sit in front of a bucket on
  Amazon S3, or on a store that signs requests the same way. Each machine
  signs in with its own key, from the environment or
  `~/.aws/credentials`; the swarm never sees one. Reading from a node
  stays open: whoever can reach a node can read what it fetched, with or
  without a key to the bucket. Tested against an S3 server on one machine,
  not yet against a cloud provider. From Python: `join(..., sign_in=True)`.
- **Pass a new file straight to a neighbour.** `chorusdb hand <file>` gives
  a file to the node on your machine and prints an address. On any
  machine with a node of the same swarm the file is read at that address
  from yours, without going through the origin. The address contains the
  file's hash, so a reader gets exactly that file. It is not published and
  not kept for good. With the main system 50 Mbit/s away, a neighbour had
  its answer from a new 60 MB file after 0.8 s instead of 21 s. From
  Python: `hand` and `handed`.
- **A new version can be read from the writer's machine.** If a node of the
  same swarm runs there, `publish`, `add` and `replace` give it the new
  blocks as well as the origin (12 s instead of 21 s in the same test).
  They look for it at `127.0.0.1:7979`; `--node` names another address and
  `--no-node` turns this off.

### Fixed

- `publish`, `add` and `replace` on a swarm whose files stay at a web
  address name that address on one line. With `--source-mbit`, the message
  used to have a stray line in it.

## [0.1.0] - 2026-12-20

The first release, as an experimental research preview. It has been run
on one machine only (Linux), with a made-up slow link between the parts,
and its commands and formats may still change without notice. Reading is
open to anyone who can reach a node, and nothing that passes between
ChorusDB's own programs is encrypted. What it cannot do yet is listed
under "Limits today" in the [README](README.md). This section says what
you can do with it.

### Added

- **Serve a folder of Parquet files to DuckDB and Polars.** `chorusdb serve`
  runs the always-on side (the origin and the coordinator), `chorusdb node`
  runs on each machine that reads and answers at an HTTP address, and
  `chorusdb local` runs all of it in one program so you can try it in a
  minute.
- **Readers pass the data on.** Files are cut into blocks of 1 MiB. A node
  takes each block from the source that has been answering soonest:
  usually a nearby node that has it, otherwise the origin. It checks every
  block against its name, which is the BLAKE3 hash of its bytes, keeps
  it, and serves it to the next node. With `node --cache`, the blocks are
  there again after a restart.
- **Ask with the tools you already use.** Any SQL that DuckDB can run and
  Polars data frames work against the address of your node. A node also
  lists its files the way an S3 bucket does, so patterns such as
  `s3://latest/sales/*.parquet` work, and folders named `year=2024` come
  back as a column.
- **Versions.** Every change makes a new numbered version. `/latest/` is
  the current one and `/v/<number>/` a fixed one: a question asked there
  reads exactly that version, whatever is published meanwhile. At
  `/latest/`, DuckDB finishes each file as it was when it began to read
  it. A node answers for the current version and for each version it has
  read since it started; it cannot yet look up an older version that it
  has not seen.
- **Change the data while nodes run.** `chorusdb publish` makes a folder
  the next version. `chorusdb add`, `replace` and `rm` change single
  files, `chorusdb ls` lists the current version, and `--dry-run` shows
  what would change. Only the blocks that the origin lacks are sent.
- **Only writers you allow can change anything.** Each writer makes a key
  with `chorusdb keygen` and signs what it sends. The operator keeps the
  list with `chorusdb allow`, `deny` and `writers`. `serve --open` takes
  changes from anyone who can reach it, for trying things out.
- **Leave the files where they already are.** With
  `chorusdb serve --source <address>` the files stay on a web server or in
  a bucket, at an `http://` or `https://` address that can be read without
  signing in. `chorusdb index` reads them once and copies nothing.
  `--source-mbit` says how much that server can send, so that a block
  another node is already fetching is taken from that node and not
  fetched over the slow link again.
- **See what a node has done.** The page at a node's own address shows
  how many bytes it took from other nodes and from the origin, how many
  it served, and whether any block failed its check.
- **A Python helper** (`pip install ./python`, standard library only).
  `chorusdb.join(address, key)` or `chorusdb.local(folder)` starts a node
  and hands DuckDB or Polars the addresses, and `pin()` fixes a version
  for a piece of work.
- **A loader** (`examples/load`) that turns CSV, JSON and Parquet files and
  database tables into sorted Parquet files and publishes them. It was
  tested with CSV and SQLite.
- **Measurements that you can repeat.** Three standard workloads with 1 to
  20 clients are in `benchmarks/`, with the results and the rules that we
  do not follow in [docs/BENCHMARKS.md](docs/BENCHMARKS.md). The settings
  they use are in the program: `--origin-mbit` and `--origin-delay-ms`
  make the origin slow and far on one machine, and `--no-sharing`
  switches the passing-on off. Every
  experiment, with the ones that went against the idea, is in
  [docs/RESULTS.md](docs/RESULTS.md), and the raw numbers are in
  `results/`.

[Unreleased]: https://github.com/gtm-k/chorusdb/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/gtm-k/chorusdb/releases/tag/v0.1.0
