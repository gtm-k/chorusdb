# Many files at once: lists and patterns

A node can say which files a version has, and it answers the way an S3
bucket does. That is what lets DuckDB and Polars read a whole folder with
one pattern, and turn folders named `year=2024` into a column.

```bash
python3 check.py --chorusdb ../../target/release/chorusdb
```

The script makes a small folder (one plain file and one table split into
folders by year), starts two nodes on this machine, and checks with real
DuckDB and real Polars that:

- `s3://latest/orders/*/*.parquet` finds every file;
- `year=...` folders come back as a column (`hive_partitioning`);
- `s3://v/1/...` reads one exact version;
- the plain list at `http://127.0.0.1:7979/latest/` can be read.

It needs `pip install duckdb polars`. How to set this up by hand is in
`docs/USAGE.md`, under "Many files at once: patterns".
