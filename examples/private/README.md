# A private bucket behind a swarm

A swarm can leave its files in a private bucket (Amazon S3, or a store
that wants its requests signed the same way) and have its nodes read them
from there. Each machine signs in with its own key. The key never leaves
the machine: not to the swarm, and its secret half not to the bucket.

```bash
python3 check.py --chorusdb ../../target/release/chorusdb
```

The script starts a small private bucket on this machine, a swarm in front
of it and two nodes, and checks with real DuckDB that:

- both nodes give the right answer, and the second takes blocks from the
  first instead of the bucket;
- files whose names need care on the way (spaces, `+`, `%`, accents) arrive;
- without a key, with the wrong key and for the wrong region, nothing is
  read, and the message says what is wrong;
- the serving side needs no key and has seen none.

The bucket in the script works out every signature itself, from Amazon's
description and with Python's own `hmac`. It shares no code with `chorusdb`.

It needs `pip install duckdb`. How to set this up by hand is in
`docs/USAGE.md`, under "Private buckets".
