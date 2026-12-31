# Passing a new file to a neighbour

One machine has just made a file, and its neighbours want it. The main
system (origin and coordinator) is far away. This example shows the three
ways the file can take, and how long each one is:

1. it is published, and the neighbours read it from the origin;
2. it is published, and the new blocks go to the node beside the writer
   too, so the neighbours read them there;
3. it is handed over by name with `chorusdb hand`, and not published.

```bash
python3 check.py --chorusdb ../../target/release/chorusdb
```

The script starts the main system and three nodes on this machine, with a
made-up slow link between them (50 Mbit/s each way, 100 ms). It checks with
real DuckDB that both neighbours get the right answer each time, and how
much crossed the slow link. Then it stops the nodes one after the other and
checks that the file is still there while one of them has it, and that the
answer is a clear no after that.

`--mb 60` uses a larger file. The numbers in `docs/BENCHMARKS.md`, section
3.8, were made that way.

It needs `pip install duckdb`, and Linux (the far side listens on
127.0.0.2). How to use this by hand is in `docs/USAGE.md`, section 5.
