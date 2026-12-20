## What this changes

## Why

## How it was checked

- [ ] `cargo test --workspace --release`
- [ ] `cargo clippy --workspace --all-targets --release -- -D warnings`
- [ ] `cargo fmt --all -- --check`

## What was not checked

## Notes

- New dependency? (Say which and what for. Ask in an issue first.)
- Touches `crates/core`? (It must stay free of I/O, with conditions in the doc comments.)
