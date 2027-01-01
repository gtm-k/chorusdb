# ChorusDB from Python

A small helper that starts a node for you and hands you DuckDB or Polars
already pointed at it. It needs the `chorusdb` program (on your `PATH`, or
named in `CHORUSDB_BIN`). It is not on PyPI yet; install it from this
folder:

```bash
pip install ./python
```

## Join a swarm and ask

```python
import chorusdb

with chorusdb.join("data.example.org:7400", key="3b6a27bc...", cache="~/.chorusdb-cache") as swarm:
    con = swarm.duckdb()
    con.sql("SELECT year, count(*) FROM read_parquet('s3://latest/orders/*/*.parquet', hive_partitioning=true) GROUP BY year").show()
```

With Polars:

```python
orders = swarm.scan_parquet("orders/*/*.parquet", hive_partitioning=True)
print(orders.group_by("year").len().collect())
```

## Try it on a folder, with nothing else running

```python
with chorusdb.local("/path/to/folder/of/parquet") as swarm:
    print(swarm.files())
    print(swarm.duckdb().sql(f"SELECT count(*) FROM '{swarm.url('orders.parquet')}'").fetchall())
```

## One version for a whole piece of work

Data can change while you work. `pin()` fixes everything you ask on one
version, whatever is published meanwhile. This is what a report, a test,
or an agent that asks twenty questions in a row wants:

```python
fixed = swarm.pin()              # the version that is current now
print(fixed.version())           # for example 7: write it down next to your results
con = fixed.duckdb()
con.sql(f"SELECT count(*) FROM '{fixed.s3('orders/*/*.parquet')}'")
```

## What you get

| Call | What it gives |
|---|---|
| `chorusdb.join(address, key, cache=..., cache_mb=...)` | Starts a node on this machine and waits until it answers |
| `chorusdb.join(..., sign_in=True)` | The same, for a swarm whose files stay in a private bucket: the node reads it with this machine's own key |
| `chorusdb.join(..., keep_reading=True)` | The same, and the node goes on answering for the latest version with the newest one it knows while the main system cannot be reached |
| `swarm.hand("result.parquet")` | Give a file to this machine's node and get an address to pass on; nothing is published |
| `swarm.handed(address)` | Where to read a file somebody handed over: the http address on this machine's node |
| `chorusdb.local(folder, nodes=2)` | An origin and nodes in one program, to try it |
| `chorusdb.attach("127.0.0.1:7979")` | A node that is already running |
| `swarm.duckdb()` | A DuckDB connection that finds the swarm under `s3://latest/` and `s3://v/<version>/` |
| `swarm.scan_parquet(pattern)` | A Polars lazy frame over the files that match |
| `swarm.url(path)`, `swarm.s3(pattern)` | Addresses, for any other tool |
| `swarm.files()` | Every file of the version, with its size |
| `swarm.version()` | The version questions are answered from |
| `swarm.pin()` | The same node fixed on one version |
| `swarm.counters()` | Bytes from the origin, bytes from other nodes, blocks that failed their check |
| `swarm.close()` | Stops the node (also done when a `with` block or Python ends) |

The helper adds nothing you could not do by hand with the `chorusdb`
program and plain DuckDB or Polars (`docs/USAGE.md`, section 4).
`check.py` in this folder tries all of it.
