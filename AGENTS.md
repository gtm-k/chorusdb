# ChorusDB — repo guide

Context for AI-assisted work in this repository. `CLAUDE.md` only imports this file.

- Stack: Rust (stable), a Cargo workspace of six crates in `crates/`; a Python helper in `python/` (standard library only).
- Gates (run before every commit): `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --release --locked -- -D warnings`, `cargo test --workspace --release --locked`, then `python3 python/check.py --chorusdb target/release/chorusdb`.
- Canonical documents: `docs/USAGE.md` (what is built and what is not), `docs/DESIGN.md` (the design and each decision), `CONTRIBUTING.md` (the rules: no new dependency without asking first, never write your own cryptography, the core crate stays free of I/O).
- This repo is public. It holds code, tests and documents for people who use the project. Keep status notes, plans, internal research, reviews, TODOs with internal paths and session references out of it.
- Work on a branch named `fix/<what>` or `feat/<what>`. Write commit messages for a stranger.
- Changelog: `CHANGELOG.md` follows Keep a Changelog. Add a line under `Unreleased` with each notable change, written for a person who uses the project.
