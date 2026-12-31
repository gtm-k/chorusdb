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

- **Reading goes on when the main system cannot be reached.** If the
  machine that runs `chorusdb serve` is off or out of reach, nodes read
  from their own cache and from each other. They keep the newest signed
  version with its list of files, and each other's addresses, ready for
  that. With `--cache` they can also be stopped and started again
  meanwhile. When it is back, they notice within seconds.
- **`--keep-reading`** for `chorusdb node` (`keep_reading=True` from
  Python). Without the main system nobody can say whether there is a newer
  version. A node started with this switch then answers `/latest/` with
  the newest version it knows and can read, and marks the answer with the
  header `Chorusdb-Unconfirmed`. Without it, see "Changed".

### Changed

- While the main system cannot be reached, `/latest/` answers after at
  most three seconds with an error that names the version that can still
  be read. It used to wait, for up to ten minutes.
- If the main system was put back to an older state (a backup), a node that
  knows a later version answers `/latest/` with an error that names both,
  until the node is started again. With `--keep-reading` it answers from
  the later one, marked as unconfirmed. It used to give out the later one
  as the newest.
- A block that no node in reach has fails within seconds while the main
  system is out, with the reason. That used to wait as well.
- `chorusdb hand`, and reading what was handed over, no longer need the
  main system.
- A node with a cache folder listens for other nodes on the port it had
  last time, if that is free and `--listen` does not name another.

### Fixed

- A connection between programs that went dead without being closed (a
  cable pulled, a machine out of range) could hold up a reader for many
  minutes. It is now replaced after seconds.
- A message that was lost right after another one was not reported to the
  node, which could then wait for an answer that never came.
- A node could forget that another one was waiting for a block from it. The
  other then waited up to 15 seconds before it asked elsewhere.
- After one lost message, the coordinator could take a node for gone and
  forget what it holds, without the node noticing. Files that only that
  node had could then not be found.
- If the main system lost its list of nodes, or the last lines of it in a
  power cut, it could not answer the nodes that were running until they
  were started again.
- With files in a bucket and `--source-mbit` set, a reader could wait for
  minutes if the main system went silent. The node now reads from the
  bucket without asking after three seconds.
- If several nodes asked at the same time for something that nobody has any
  more, they could wait for each other. Their readers were then told only
  after 15 seconds or more. Nodes no longer wait like that.
- A node that was refused many times in a row could take a source for far
  slower than it is.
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
