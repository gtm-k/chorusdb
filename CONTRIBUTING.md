# Contributing to ChorusDB

Thank you for looking. ChorusDB is an experimental research preview: it
works, and it is not finished. So the most useful things right now are, in this order: a measurement that contradicts one of ours,
a bug with steps to repeat it, and a run on machines that are really apart.

## Before you start

- "Limits today" in the README and the "what is built" table in
  `docs/USAGE.md` say what works and what does not. Read them first.
- `docs/DESIGN.md` gives the design and, at the top, each decision that
  was challenged and why. If you want to change how something works, say
  which decision you are challenging and what it is for.
- For a security problem, do not open a public issue. See `SECURITY.md`.

## Build and check

You need stable Rust and a C compiler (`cc`, `gcc` or `clang`; the TLS
library builds a C library). On some systems that build also wants
`cmake`. Nothing else is needed to build.

```bash
cargo build --workspace --release
```

```bash
cargo test --workspace --release
```

```bash
cargo clippy --workspace --all-targets --release -- -D warnings
```

```bash
cargo fmt --all -- --check
```

All four must pass. CI builds and tests with the newest stable Rust, and
checks formatting and lints with Rust 1.97.0, so that a new compiler
release cannot fail a change that did not touch the code. The checks that
use real DuckDB and Polars are Python scripts, each with its own README:

| Folder | What it checks |
|---|---|
| `examples/orders22` | The 22 Orders-22 questions, every answer compared, one node killed and restarted, a change published |
| `examples/load` | CSV, JSON and database tables turned into Parquet and published |
| `examples/patterns` | file lists and `s3://` patterns from DuckDB and Polars |
| `examples/private` | files left in a private bucket, behind a small bucket that checks every signature |
| `examples/handover` | a new file passed to neighbours while the main system is far away, how long that takes, and what is left when nodes go away |
| `examples/alone` | real programs killed, frozen and cut off from each other, the main system among them, while everybody reads. Run it with `sudo` to include the links that go dead |
| `python` | the Python helper: join, ask with DuckDB and Polars, pin a version |
| `benchmarks` | the standard workloads with 1 to 20 clients (`docs/BENCHMARKS.md`) |

They need `pip install duckdb polars`.

## The rules of the code

1. **No new dependencies without asking first.** What the project is
   about is written here: the block format, the file lists, the
   protocol, the cache and the engine. Standards that somebody else
   defines come from an established library, and there are five:
   `blake3` for hashing, `ed25519-dalek` for signatures, `rustls` and
   `rustls-native-certs` for reading `https://` addresses, and
   `roxmltree` for reading the XML list a bucket answers with. Open an
   issue and say what the dependency is for before you add one.
2. **Never write your own cryptography.** Hashing, signatures and TLS
   come from the first three of those crates and nowhere else.
3. **`crates/core` stays pure.** No I/O, no async, no clock, no threads,
   and nothing but `blake3` and `ed25519-dalek`. It is the part that will
   be formally verified. Every public function there states what must be
   true before it is called and what is true after, in its doc comment.
4. **A block is never used before it is checked against its name.** If
   your change adds a way for bytes to reach a reader, show where the
   check happens.
5. **A change in behaviour comes with a test** that fails without it.
6. **A claim about speed comes with a measurement** that someone else can
   run again: the command, the machine, and the file of results.

## How we report results

If a result contradicts what the project hopes for, it is written down
as plainly as one that agrees. `docs/RESULTS.md` has several. A flat or
negative result is a valid outcome and a welcome contribution.

## Commits and pull requests

- Small commits, each one thing. The first line says what changed in
  plain words; the body says why.
- A pull request says what it changes, how you checked it, and what you
  did not check.
- Update the "what is built" table in `docs/USAGE.md` when a command
  changes.
- Add a line to `CHANGELOG.md` under "Unreleased" when a change matters
  to a person who uses the project.

## Where things are

| Path | What is there |
|---|---|
| `crates/core` | Blocks, file lists, catalogs, the signed head. Pure; to be verified. |
| `crates/net` | The messages, a simulated network, and real TCP. |
| `crates/node` | The origin, the coordinator, a reading node and its cache. |
| `crates/chorusdb` | The `chorusdb` program: the commands and the HTTP door. |
| `crates/engine`, `crates/experiments` | The tiny query engine and the simulated experiments behind `docs/RESULTS.md`. |
| `examples`, `benchmarks` | Checks and measurements with real DuckDB and Polars. |
| `python` | The Python helper (`chorusdb.join`, `chorusdb.local`) and its check. |
| `results` | The raw files behind every table and chart. |
| `docs` | Design, usage, benchmarks, results, charts, diagrams. |

## Licence

ChorusDB is released under the [Apache License 2.0](LICENSE). What you
send to this repository is released under the same licence (section 5 of
the licence says so), so send only work you have the right to give.
