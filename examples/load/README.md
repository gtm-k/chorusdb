# Loading your data

ChorusDB serves files. DuckDB and Polars read Parquet best. `load.py` turns
what you have into one Parquet file per table and can publish the folder
in the same step.

```bash
pip install duckdb
```

```bash
python3 examples/load/load.py --out warehouse \
    sales=exports/sales_2026.csv \
    customers='exports/customers*.csv' \
    products=sql:'SELECT * FROM shop.products' \
    --attach shop=sqlite:shop.db \
    --sort sales=day
```

| Your data is in | What to write |
|---|---|
| CSV, TSV or JSON files | `name=path`; a pattern such as `'data/*.csv'` reads many files into one table |
| Parquet files | copy them into the folder, or `name=path` to sort them again |
| SQLite, Postgres or MySQL | `--attach db=sqlite:file.db` (or `postgres:...`, `mysql:...`) and `name=sql:'SELECT ... FROM db.table'` |
| Anything else DuckDB can query | `name=sql:'...'` |

Then start a swarm on the folder:

```bash
chorusdb serve warehouse --store /var/lib/chorusdb
```

or, if one is already running, add `--publish --chorusdb ./chorusdb --join
HOST:PORT --key KEY` to the `load.py` line.

Sort each large table by the column people filter on, usually the date.
DuckDB then reads the file in pieces instead of whole, and a node fetches
fewer blocks.

## Checking it

```bash
python3 examples/load/check.py --chorusdb target/release/chorusdb
```

makes CSV files and a SQLite database, loads them, serves them, asks a
three-table question through two nodes, then loads and publishes a month
of new sales while everything runs. Last run here (2026-12-19): all checks
passed.

## Limits

- Postgres and MySQL use the same path as SQLite but have not been tested
  (there was no such server to test against).
- The loader reads each source in full every time. It does not yet load
  only what is new.
- A table that changed is written again as a whole file. How much of it
  is then sent depends on the change (`docs/DESIGN.md`, C11).
