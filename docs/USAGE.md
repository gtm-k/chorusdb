# How ChorusDB is used: load, start, ask, change

**State on 2026-12-31.** ChorusDB is a program you can run. It serves files
to DuckDB, Polars or anything else that reads parts of a file over HTTP.
The pieces run as separate programs, each with its own folder on disk, and
have been tested that way on one machine. They have not yet been tried on
machines far apart.

The table in section 1 says what is built and what is not. Sections 2 to 6
show each step with the commands that work today. The appendix keeps the
description of the first prototype, which had its own table format and its
own small query engine; the direction changed from that to "serve the
files, let DuckDB or Polars ask" (`DESIGN.md`, C7).

![The pieces and what moves between them](diagrams/architecture.svg)

---

## 1. Built and not built

| Step | Built and tested | Not built |
|---|---|---|
| **Loading** | A loader that turns CSV, JSON and Parquet files and database tables into sorted Parquet files (`examples/load/load.py`; it uses DuckDB to do the reading). Tested with CSV and SQLite. | Postgres and MySQL are wired in the same way but were not tested here (no such server on this machine). Loading on a schedule. |
| **Starting it** | `chorusdb serve` (origin and coordinator, everything kept in a folder), `chorusdb node` (one per reading machine, cache in a folder if you want), `chorusdb local` (everything in one program, to try it). | An installer or packages: today you build it from source with `cargo build --release`. Machines far apart. |
| **Files that stay where they are** | `chorusdb serve --source https://host/folder/` (or `http://`): the files stay on the web server or in the bucket they are already in. `chorusdb index` reads them once and makes a version; nodes fetch blocks from that address and from each other. No second copy. Private buckets, with `--sign-in`: each machine uses its own key (section 3). | Signing in any other way than S3 does (Azure's own way, for one), or with a key that a cloud machine gets from its provider. Reaching the address through a proxy. A run against a cloud provider's bucket: `https://` and private buckets were tested against servers on one machine. |
| **Who may change it** | Only writers the operator has allowed. Each writer has a key of its own (`chorusdb keygen`) and signs everything it sends; the operator keeps the list (`chorusdb allow`, `deny`, `writers`). A stranger can change nothing and store nothing (section 3). | Private data: **reading is open** to anyone who can reach a node or the serving machine. Rights per file or per folder: an allowed writer may change any file. |
| **Asking** | Any SQL DuckDB can run, and Polars data frames, against the address of your node. Joins across many tables work. A node lists its files, also the way an S3 bucket does, so patterns like `s3://latest/sales/*.parquet` work. | See section 4: nothing is missing for a person who runs DuckDB or Polars. What is missing is a way in for tools that cannot use them. |
| **Changing** | `chorusdb publish <folder>`: the folder becomes the next version while nodes keep running. `chorusdb add`, `replace` and `rm`: change single files without having the others; `chorusdb ls` lists the current version; `--dry-run` shows what would change and be sent. Only blocks the origin lacks are sent. A node keeps answering for each version it has read. Writers at the same moment do not undo each other. | Changing a row with SQL. Writing from DuckDB or Polars straight into the swarm. Removing old versions. Reading an old version on a node that never read it. See section 5. |
| **Passing on a new file** | `chorusdb hand <file>`: a file goes to the node on this machine, and nodes on other machines read it from there by its hash, with nothing published. `publish`, `add` and `replace` give new blocks to the node on the writer's machine as well (section 5). | Keeping it for good (publish it for that). `index` gives nothing to the node beside it. |
| **Going on without the main system** | Nodes read on from their own cache and from each other while the machine that runs `chorusdb serve` cannot be reached, also after a restart, and pass on new files with `hand`. `--keep-reading` lets `/latest/` go on with the newest version a node knows (section 3). | Making new versions meanwhile. A node that has never joined before. Finding other nodes that this one was never told of. |
| **Sharing** | Blocks, between nodes. A block that is on its way to one node is not fetched from the origin again by its neighbours. | Sharing computed answers, and asking another machine to compute. See section 6. |

---

## 2. Getting your data in

ChorusDB serves files as they are. DuckDB and Polars read Parquet files
best, because they can fetch only the columns and row ranges a question
needs. So loading means: make Parquet files, then publish the folder.

If your data is already Parquet, put the files in a folder and go to
section 3. Otherwise use the loader:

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
| CSV, TSV or JSON files | `name=path` (a pattern such as `'data/*.csv'` reads many files into one table) |
| Parquet files | copy them into the folder, or `name=path` to re-sort them |
| SQLite, Postgres or MySQL | `--attach db=sqlite:file.db` (or `postgres:...`, `mysql:...`) and `name=sql:'SELECT ... FROM db.table'` |
| Anything else DuckDB can query | `name=sql:'...'` |

Things to know:

- **Sort by what people filter on**, usually the date (`--sort sales=day`).
  DuckDB skips the parts of a file whose smallest and largest values rule
  them out. Through ChorusDB that means fewer blocks to fetch.
- **Column types** are whatever DuckDB finds in your data, dates and
  decimals included. The loader prints them so you can check.
- **The loader needs the `duckdb` Python package.** It runs on the machine
  that publishes, not on the readers' machines.
- **Add `--publish --join HOST:PORT --key KEY`** to hand the folder to a
  running swarm in the same step.
- **Checked end to end** by `examples/load/check.py`: CSV files and a
  SQLite table are loaded, served, and asked a three-table question
  through two nodes (same answer as from the sources); then a month of new
  sales is loaded and published while everything runs (`/latest/` gives
  the new answer, `/v/1/` the old). Loading the same sources twice wrote
  the same bytes, so nothing is sent again when nothing changed.

---

## 3. Starting it

**On the machine that is always on:**

```bash
chorusdb serve warehouse --store /var/lib/chorusdb
```

This publishes the folder as version 1, keeps every block, the signing key
and the current version in the store folder, and prints the line to start
a node with. It runs the origin and the coordinator. After a restart it
carries on from the store folder, with or without the data folder.

**On each machine that reads:**

```bash
chorusdb node --join 10.0.0.5:7400 --key <the key serve printed> --cache ~/.chorusdb-cache
```

A node needs two things to join: the address of the serving machine and
the key. From then on it trusts nothing else. The current version must
carry that key's signature; the list of files must match the hash named
in the version; every block must match its hash in the list.

A node keeps the blocks it fetches (up to `--cache-mb`, 1 GB unless you
say otherwise) and serves them to other nodes. With `--cache` they are
still there after a restart: a node restarted on its cache folder answered
all 22 Orders-22 questions (`BENCHMARKS.md`, section 6) without fetching a byte.

**To try everything on one machine in one program:** `chorusdb local <folder>`.

What you should know before relying on it:

- **Reading is open.** Anyone who can reach the serving machine or a
  node can read every file and can register as a node. There are no
  logins and nothing is encrypted in transit. Do not serve data that is
  not meant for everyone on the network it runs on.
- **Changing is closed** (next section): only writers you have allowed.
- **Nodes must be able to reach each other.** A node behind a home router
  cannot be reached by others; it can still fetch.
- **The store keeps a second copy of your data** (as blocks) and never
  deletes an old version.

### When the main system cannot be reached

The *main system* is the machine that runs `chorusdb serve`. It may be
switched off, or the node may be out of its reach: a robot in the field,
a site whose line is down. Nodes then go on by themselves:

| What a reader asks for | What happens |
|---|---|
| `/v/<number>/…`, a version this node has read | As before. Blocks this node does not hold come from other nodes. |
| `/file/<hash>/…`, a file that was handed over | As before, from any node in reach that has it. `chorusdb hand` works too. |
| `/latest/…`, `s3://latest/…`, on a node started as usual | After at most 3 seconds, `503` and a message that says since when the main system is out and which version can still be read at `/v/<number>/`. |
| `/latest/…`, `s3://latest/…`, with `--keep-reading` | The newest version this node knows, marked with the header `Chorusdb-Unconfirmed: <number>`. So is a 404: there may be such a file by now. |
| Something no node in reach has | After a few seconds at most, `503` with the reason. |

```bash
chorusdb node --join 10.0.0.5:7400 --key <key> --cache ~/.chorusdb-cache --keep-reading
```

From Python: `chorusdb.join(..., keep_reading=True)`.

**Which one to choose.** `--keep-reading` is for readers to whom
yesterday's data is better than none: a robot with its map. Leave it out
where a number that is out of date does harm: a report should rather
fail. DuckDB and Polars do not show the header, so a person who asks
through them does not see that an answer is unconfirmed. The node's
status page does (`main system: out of reach`).

What you should know:

- **A node gets ready while the main system is there.** It fetches the
  list of files of each new version and keeps it, and it writes down who
  the other nodes are and where. It does *not* fetch the files
  themselves: a file nobody has read is on the main system only. Read
  what you will need before you leave.
  With very many files and a small cache, that list may not stay: a node
  can drop one that is larger than a quarter of `--cache-mb`. It then gets
  it from a neighbour, or says that it holds no version to read.
- **Nodes agree on the newest version among themselves.** They greet each
  other every two seconds and show the newest signed version they have
  seen. None goes back to an older one, and none can make one up: it has
  to carry the swarm's signature. A node moves up as soon as it has the
  list of files of the newer version. If nobody in reach has a file of that
  one, it can still be read in the older version, at `/v/<number>/`.
- **How long things take.** If the main system refuses a connection, a
  node notices at once; if it is only silent, after 3 seconds. The first
  question after that can take up to 3 seconds longer, because nodes that
  do not answer are waited for once. Measured: `BENCHMARKS.md` 3.9.
- **A node can be started meanwhile** if it has a cache folder (`--cache`)
  from an earlier run. It then starts from what it wrote down there. It
  listens on the same port as last time, if that is free, so that the
  others find it. Without a cache folder it says why it cannot start.
- **Another address is no problem for one node.** It tells the others when
  it greets them. If *all* nodes get new addresses while the main system
  is out, they do not find each other until it is back. Give robots
  fixed addresses.
- **Two nodes that were never told of each other** do not find each other
  either. A node learns of a new one within about 30 seconds after that
  one has joined, mostly within a few.
- **A long answer can break off.** The reader is sent the blocks of a file
  as they come in. If a later block turns out to be in nobody's reach, the
  connection ends early. DuckDB and Polars report that as an error.
- **When the main system is back**, nodes notice within a few seconds.
  They tell it what they hold and take over the newest version. There is
  nothing to clean up. Over a very slow link (a round trip of a second)
  it can take ten seconds, and joining for the first time twenty.
- **If the main system comes back at another address**, start the nodes
  again with the new `--join`. They keep their cache folders.
- **If its folder was put back to an older state** (a backup), a running
  node may know a later version than the main system does. It then does
  not say which one is the newest: `/latest/` answers `503` and names both
  versions, or, with `--keep-reading`, answers from the later one, marked
  as unconfirmed. Start the nodes again: from then on they go by what the
  main system says. Those that joined after the backup was made have to be
  started again in any case, because their numbers may be given out twice.
- **New versions need the main system.** `publish`, `add`, `replace`, `rm`
  and `index` end with an error meanwhile and change nothing.

How it works: `DESIGN.md` C16 and 7.10. `examples/alone/chaos.py` kills,
freezes and cuts off real nodes and checks every answer.

### Who may change the data

Nobody, until you say so. `chorusdb serve` publishes the folder it is
started with, because whoever starts it owns the store. Every later
change comes over the network and must be signed by a writer on the
list.

```bash
# each person or program that publishes, once, on their own machine:
chorusdb keygen
#   writer key: 3b6a27bc...da29        <- the public half; send it to the operator
#   kept in: /home/maria/.chorusdb/writer.key

# the operator, on the serving machine:
chorusdb allow 3b6a27bc...da29 --name maria --store /var/lib/chorusdb
chorusdb writers --store /var/lib/chorusdb     # who is on the list
chorusdb deny maria --store /var/lib/chorusdb  # take someone off again
```

- The running `chorusdb serve` follows the list within a second. No
  restart.
- The writer's commands (`publish`, `add`, `replace`, `rm`) sign what
  they send with the key in `~/.chorusdb/writer.key`, or the file
  `--writer-key` names. Looking (`ls`, `--dry-run`) needs no key.
- Someone not on the list is refused, and is told the exact line to send
  to the operator. Nothing they sent is kept: a stranger cannot fill the
  origin's disk.
- The store notes who asked for each version and when, in the file
  `history` (one line per version). It is a record kept by the serving
  machine; readers cannot check it.
- The list is the plain text file `writers` in the store folder: one
  public key per line, then a name. It can be set up before the first
  start and kept under version control.
- `chorusdb serve --open` switches all of this off: anyone who can
  reach it may publish. For a network where every machine is trusted,
  and for trying things out.

What a signature covers, and what it does not, is in `SECURITY.md`.

### Files that stay in a bucket or on a web server

If your Parquet files already lie somewhere that answers HTTP, a web
server or a bucket, you do not have to load a second copy. The serving
machine then keeps only a description of the files (a few kilobytes per
gigabyte), and nodes fetch the data from the address the files are at,
and from each other.

```bash
# the machine that is always on: no data folder, only where the files are
chorusdb serve --store /var/lib/chorusdb --source https://files.example.com/warehouse/

# once, and again whenever files there have changed (needs a writer key):
chorusdb index --all --join 10.0.0.5:7400 --key <key>          # every file the address lists
chorusdb index sales/2026-12.parquet --join 10.0.0.5:7400 --key <key>   # or named files

# each reading machine: exactly as before
chorusdb node --join 10.0.0.5:7400 --key <key> --cache ~/.chorusdb-cache
```

`index` reads each file once, works out its blocks and their names, and
makes that the next version. It sends no file data to the serving
machine: for the five test files (6.3 MB) it sent 5 lists, and the store
stayed under 10 KB.

What you should know:

- **The address must answer requests for a part of a file** (HTTP byte
  ranges). nginx, Apache, Caddy, MinIO and S3 do. Python's
  `python3 -m http.server` does not, and a node says so in plain words
  when it meets one.
- **The address may start with `https://` or `http://`.** With
  `https://`, the server has to show a certificate for the name in the
  address, signed by a certificate authority the machine trusts. The
  machine's own list of authorities is used, as a browser would. There
  is no switch to skip this check.
- **A certificate authority of your own** (a MinIO inside your company,
  say) is trusted by naming its certificate file when you start `index`
  and each `node`: `SSL_CERT_FILE=/path/to/authority.pem chorusdb node …`.
  That file then takes the place of the machine's list. A node on a
  machine that does not trust the server's certificate fetches nothing
  at the address, says why on its status page, and reads what other
  nodes hold.
- **Every reading machine must reach the address directly.** A proxy
  (`HTTPS_PROXY`) is not used. A node that cannot reach the address
  still reads the blocks other nodes hold.
- **A bucket that is not open to everyone** needs `--sign-in`: see
  "Private buckets" below.
- **How far `https://` was tested:** against two servers on one machine,
  built on two different TLS libraries (`rustls` and OpenSSL), with
  TLS 1.3 and 1.2. Not yet against a cloud provider's bucket.
- **`--all` needs a list.** It asks the address for its files in the
  form S3 uses (MinIO, S3 and most object stores answer it; a plain web
  server does not). Without a list, name the files. `--bucket URL` says
  where to ask if the list is at a different address from the files.
- **When a file changes at the address, run `index` again.** Until you
  do, readers of that file are refused with a message that says the file
  is not the one that was indexed. They are never given other bytes:
  every block is still checked against the name the signed version gives
  it. Files that did not change keep working.
- **Old versions last as long as the old files.** A file overwritten in
  place takes its old version with it. Adding new files and leaving old
  ones alone, which is what table formats do, keeps every version.
- **Index from a machine and over a network you trust.** What `index`
  reads is what gets signed.
- `publish`, `add` and `replace` are refused on such a swarm (put the
  file at the address and run `index`). `rm` and `ls` work. `--dry-run`
  on `index` shows what would change.
- **If the address is the slow part, say how fast it is:**
  `chorusdb serve ... --source-mbit 50` for a server that can send about
  50 megabits a second in all. A web server cannot tell a reader "I am
  busy with others, take this block from your neighbour". With the
  number, the serving machine keeps count and says it instead, so that a
  block does not cross the slow link twice. Measured with 20 readers
  joining within 20 seconds: the far server sent 284 MB with the number
  and 362 MB without, and the middle reader waited 57 s instead of 69 s.
  A reader alone waits about a second longer with it (52 s against
  51 s), because its node asks before each block. For a bucket that is
  not the slow part, leave it out. `--source-mbit 0` forgets a number
  given before.
- The address (and that number) is kept in the store folder, so a
  restart needs no `--source`. A node's status page shows the address,
  how many bytes came from it, and the last problem there, if any.

Measured: `BENCHMARKS.md` 3.7. Why it is built this way and what it
gives up: `DESIGN.md` C14.

### Private buckets

A bucket that wants its requests signed is read the same way, with
`--sign-in` on each command that reads it. This works for Amazon S3 and
for stores that take the same signatures.

```bash
# the machine that is always on: says that signing in is needed; it has no key itself
chorusdb serve --store /var/lib/chorusdb --source https://BUCKET.s3.eu-west-1.amazonaws.com/warehouse/ --sign-in

# on the machine that indexes, and on each reading machine: its own key to the bucket
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...

chorusdb index --all --bucket https://BUCKET.s3.eu-west-1.amazonaws.com/ --sign-in --join 10.0.0.5:7400 --key <key>
chorusdb node --sign-in --join 10.0.0.5:7400 --key <key> --cache ~/.chorusdb-cache
```

- **The bucket's rules end at the node.** What a node has fetched, it
  hands to anyone who can reach it, like everything in ChorusDB. Someone
  without a key to the bucket can read those files from a node. Run such
  a swarm only where everybody who can reach it may see the files.
- **Give it a key that can only read**, and only this folder. Nodes need
  to get objects; `index --all` also needs to list them.
- **Where the key is looked for:** `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY` (with `AWS_SESSION_TOKEN` if the key runs out),
  else `~/.aws/credentials`. `AWS_SHARED_CREDENTIALS_FILE` names another
  file and `AWS_PROFILE` a part of it other than `default`.
- **No key is sent to the swarm.** Each machine signs its own requests.
  The secret half does not go to the bucket either, only signatures made
  with it.
- **A key that runs out** should be kept in the file, not in the
  environment. The file is read again for every request, so a running
  node uses a new key as soon as another tool has put it there.
- **The region** is read from an Amazon address, else from `AWS_REGION`,
  else it is `us-east-1`. `--region` names it: on `serve` for all nodes,
  on `node` and `index` for that one.
- **A node signs in where the swarm says the files are.** To make sure a
  machine's key is used at one address and no other, name the address on
  that machine too: `chorusdb node --source URL --sign-in …`.
- **What does not work:** single sign-on, a key the provider gives to a
  cloud machine by itself, and Azure's own way of signing.
- **When it is refused,** the message says why in words, with the
  bucket's own term: a key it does not know, a wrong secret, a key that
  has run out, the wrong region, a clock that is off.
- The store remembers `--sign-in` for the address it was said for.
  `--no-sign-in` takes it back.

From Python: `chorusdb.join(..., sign_in=True)`.

How far it was tested: the signatures match the examples in Amazon's
documents and those of Amazon's Python library, and files were indexed
and read with DuckDB through nodes from an S3 server that others wrote
(Versity S3 Gateway 1.12.0). It has not been run against Amazon S3 or
another provider yet. `examples/private/check.py` runs the whole of it on
your machine against a small bucket that checks every signature.

---

## 4. Asking

A person asks with the tool they already use. The node answers on
`http://127.0.0.1:7979` unless you chose another address.

```sql
-- DuckDB
SELECT region, sum(amount)
FROM read_parquet('http://127.0.0.1:7979/latest/sales.parquet')
WHERE day >= DATE '2026-11-01'
GROUP BY region;
```

```python
# Polars
import polars as pl
pl.scan_parquet("http://127.0.0.1:7979/latest/sales.parquet").filter(pl.col("day") >= pl.date(2026, 11, 1)).collect()
```

- `/latest/<file>` is the newest version. `/v/<number>/<file>` is one
  fixed version, which never changes under you in the middle of a piece
  of work.
- A change can land while you read at `/latest/`. DuckDB sends each
  file's tag back, so it finishes every file as it was when it began to
  read it; two files of one question can still come from two versions.
  Polars does not send the tag back. For work that must see one version,
  ask at `/v/<number>/`, or use `pin()` of the Python helper below.
- A node knows the current version and each version it read while that
  version was current, since it started. For any other number it answers
  `404`, "this node does not know that version", and an `s3://` pattern
  finds no files there. Looking up an older version on a node that has
  not seen it is not built.
- `/latest/` and `/v/<number>/` on their own give the list of files, one
  per line with its size. Add folders to narrow it: `/latest/sales/`.
- Joins, filters, window functions: whatever the engine can do. The engine
  computes on your own processor; ChorusDB fetches the parts of the files it
  asks for, from the nearest machine that has them.
- `http://127.0.0.1:7979/` shows what the node has done: bytes from other
  nodes, bytes from the origin, blocks that failed their check.

### Many files at once: patterns

A node also answers the way an S3 bucket does when asked what it holds.
So a tool given an `s3://` address can use patterns, and folders named
`year=2024` are read as columns:

```sql
-- DuckDB: say once where the "bucket" is
CREATE SECRET chorusdb (TYPE s3, KEY_ID '', SECRET '',
                        ENDPOINT '127.0.0.1:7979', URL_STYLE 'path', USE_SSL false);

SELECT year, count(*)
FROM read_parquet('s3://latest/orders/*/*.parquet', hive_partitioning = true)
GROUP BY year;

SELECT * FROM glob('s3://latest/**');          -- every file of the current version
SELECT count(*) FROM read_parquet('s3://v/12/orders/**/*.parquet');   -- the same at version 12
```

```python
# Polars
import polars as pl
node = {"aws_endpoint_url": "http://127.0.0.1:7979", "aws_allow_http": "true",
        "aws_skip_signature": "true", "aws_region": "us-east-1"}
pl.scan_parquet("s3://latest/orders/*/*.parquet", storage_options=node, hive_partitioning=True).collect()
```

- There are two buckets: `latest` is the current version, and `v` holds
  each version the node knows under its number (`s3://v/12/...`).
- Only reading. Nothing is signed or checked on the way in: the address
  is as open to an `s3://` reader as to any other.
- For a quick look without any tool:
  `curl http://127.0.0.1:7979/latest/`, or in DuckDB
  `SELECT * FROM read_csv('http://127.0.0.1:7979/latest/')`.

Checked with real DuckDB and Polars by `examples/patterns/check.py`.

### From Python, in two lines

The folder `python/` holds a small helper that starts a node for you and
hands back DuckDB or Polars already pointed at it (`pip install ./python`;
it needs the `chorusdb` program on your `PATH`):

```python
import chorusdb

with chorusdb.join("HOST:7400", key="KEY", cache="~/.chorusdb-cache") as swarm:
    con = swarm.duckdb()                                   # s3://latest/ and s3://v/<n>/ are set up
    con.sql("SELECT count(*) FROM 's3://latest/orders/*/*.parquet'").show()
    orders = swarm.scan_parquet("orders/*/*.parquet")      # Polars

    fixed = swarm.pin()                                    # everything below reads one version
    print("answered from version", fixed.version())
```

`pin()` is for a report, a test, or an agent that asks many questions in
a row: all of them read the same version, whatever is published
meanwhile, and the version's number can be written down next to the
results. The helper adds nothing that the commands above cannot do; see
`python/README.md`. Checked by `python/check.py`.

**What is missing here, exactly.** For a person or an agent that can run
DuckDB or Polars: nothing. What is not there:

1. **A way in for tools that cannot run DuckDB or Polars.** A dashboard
   tool that expects to connect to a database server (over the Postgres
   protocol, JDBC or ODBC) has nothing to connect to. ChorusDB is not a
   database server and does not run SQL itself.
2. **Browsers.** A web page cannot use a node directly.
3. **Access control.** The door listens on your own machine only, unless
   you open it. Whoever can reach it can read everything.
4. **Asking another machine to compute.** Every question is computed
   where it is asked. See section 6.

The first prototype's own query engine (filters, one group-by, sum, count,
min, max, average) is still in the repository and is what the simulator
experiments use. A person cannot reach it and it is not the direction.

---

## 5. Changing data

```bash
# edit, add or remove files in the folder (or run the loader again), then:
chorusdb publish warehouse --join 10.0.0.5:7400 --key <key>
```

- You need to be an allowed writer (section 3, "Who may change the
  data"). The command signs with your writer's key by itself.
- The folder becomes the next version. Nodes that are running see it on
  their next question; nothing is restarted.
- Only the blocks the origin does not hold are sent. Measured on the
  95 MB Orders-22 example: changing one number in the largest table sent 3 of
  104 blocks (1.05 MB), and each node fetched 1.1 MB to move to the new
  version.
- A node that read the old version keeps answering for it under
  `/v/<number>/`, so work that asks there is not disturbed. A node that
  joined or restarted after the change cannot read the old version
  (section 4).
- If two people publish a folder at the same moment, one is accepted and
  the other is refused and told to run it again. Nothing is half-changed.

### One file at a time

A folder stands for every file of the version, so whoever publishes one
needs all of them on disk. To change single files, name them:

```bash
J="--join 10.0.0.5:7400 --key <key>"

chorusdb ls $J                                        # what the current version holds
chorusdb add june.parquet --as sales/ $J              # a new file, as sales/june.parquet
chorusdb replace fixed.parquet --as sales/may.parquet $J   # another file in an existing place
chorusdb rm sales/2019.parquet sales/2020.parquet $J  # take files out
chorusdb add june.parquet --as sales/ --dry-run $J    # change nothing; say what would happen
```

- Every file the command does not name stays exactly as it is. The
  writer needs only the files it brings.
- The files of one command become one new version, or none.
- `add` refuses to overwrite: if the path is taken it says so and points
  to `replace`. `replace` and `rm` refuse a path that is not there.
- `--dry-run` also works with `publish <folder>`. There it shows which
  files the folder would remove, which is the mistake to look for before
  publishing a folder that is not complete.
- **Two writers at the same moment.** Each change is based on the version
  it read. If someone else published in between, the change is made again
  on top of their version, without asking, as long as they left the named
  files alone. If they touched one of them, the change is refused, says
  which file, and nothing has changed. Tested with six `chorusdb add` for
  six different files started together: all six got in, as six versions.
- What it does not do: change part of a file. A file is replaced whole
  (only its blocks that differ are sent).

What a small change really costs is measured in `DESIGN.md` (C11).
In short: a change that makes a Parquet file's contents shift (a deleted
row, a longer piece of text) changes almost every block of that file with
today's fixed 1 MiB blocks, so the whole file is sent again.

### When a node runs on the writer's machine

Then `publish`, `add` and `replace` give it the new blocks too, and other
nodes can read the new version from it instead of from the origin. The
command looks for a node of the same swarm at `127.0.0.1:7979` and says
what it handed over. `--node HOST:PORT` names another address, `--no-node`
leaves it out.

- The version is made as always: the origin must have every block before
  it is signed. If the node stops answering on the way or is very slow, the
  change goes through without it. If a node named with `--node` does not
  answer at the start, the command says so and changes nothing.
- If a node of another swarm has taken its place meanwhile, that one gets
  nothing.
- The node is given at most half of what it may keep (`--cache-mb`). The
  rest of a large change is read from the origin, as before.
- This helps when the origin is far away or busy. Next to a fast origin
  it changes little.

### Handing a file over without publishing it

A program, a person or an agent has made a file, and somebody else needs
it now:

```bash
chorusdb hand result.parquet
# /file/9be00f7eb30a8e04...a9ea1c/result.parquet
```

Pass the printed address on, in a message for example. Whoever gets it
puts the address of their own node in front:

```sql
SELECT * FROM 'http://127.0.0.1:7979/file/9be00f7eb30a8e04...a9ea1c/result.parquet';
```

In Python:

```python
address = swarm.hand("result.parquet")        # on the machine that made it
duckdb.read_parquet(swarm.handed(address))    # on the machine that needs it
```

Without this program, any tool that can send a file will do:

```bash
curl -T result.parquet http://127.0.0.1:7979/hand/result.parquet
```

What you should know:

- **The address names the bytes, not a place.** The long part is a hash
  of the file. A reader gets exactly that file or an error, whichever node
  it came from. Change the file and hand it over again, and it has another
  address.
- **Nobody has signed it.** A version is signed by the swarm; an address
  is as good as whoever sent it to you. No writer's key is needed to hand
  a file over, because nothing in the swarm changes.
- **It is not stored for good.** The file is in the cache of your node,
  and of each node that has read it, until the room is needed for
  something else. A node with a cache folder (`--cache`) still has it after
  a restart, one without does not. When nobody has it any more, a reader is
  told so (404; 503 while the main system cannot be reached, because
  somebody out of reach may have it). To keep it, publish it with `chorusdb add`.
- **Anyone who can reach a node and knows the address can read it**, as
  with everything here. It is in no list of files.
- **The origin gets nothing.** The coordinator only notes who has which
  block. If it cannot be reached, handing over still works, and nodes ask
  each other who has the file (section 3, "When the main system cannot be
  reached").
- **Up to half of what the node may keep** in one command (`--cache-mb`,
  1024 unless said otherwise: 512 MiB). If there is no room even for that
  at the moment, because much else is being read from the node, it says so
  (`503`) and gives no address. Hand the file over again a little later.
- **Files, and nothing from a store.** The folder of `chorusdb serve` holds
  the swarm's key. What lies in it is refused, also through a link.
- **From this machine only.** A node takes files from programs that run
  where it runs, whatever address it answers on (`SECURITY.md`).
- A node started with `--no-sharing` takes none.

Measured (`BENCHMARKS.md` 3.8) and checked with real DuckDB by
`examples/handover/check.py`. How it works: `DESIGN.md` C15 and 7.9.

---

## 6. Sharing

Built: nodes share **blocks**. That is what makes a reader fast when a
neighbour already holds the data (`RESULTS.md`).

Not built: sharing **answers**. Two forms:

- a node that already computed an answer hands it to the next node that
  asks the same question at the same version;
- a node that does not hold the data asks a group that does to compute,
  and only the small answer travels.

![Today the data travels. With shared answers, only the answer would.](diagrams/sharing_answers.svg)

**Measured since** (`RESULTS.md`, last section): before building the
first form, twenty agents were set to work on one dataset and every
question was logged. Agents that write their own SQL almost never ask
the same question in the same words: of 158 questions from ten agents on
the identical job, one had an answer waiting at another node, and at most
9.5% could ever have been served by a store of exact answers. What the
agents shared was the data they read (about nine tenths of it), and the
block sharing above already uses that. So the first form is not being
built as designed. The second form is not settled by that measurement.

---

## Appendix: the first prototype (its own table format and query engine)

Kept as written before the direction changed. It describes the prototype
that the simulator experiments in `RESULTS.md` ran on. In its diagrams,
shaded steps were not built at the time.

### A1. The pieces and where they sit

![Where the pieces sit and what moves between them](diagrams/topology.svg)

Three kinds of traffic, and they stay separate:

| What moves | Between | Size |
|---|---|---|
| A question and its answer | a person's tool and a node | small |
| Chunks | node and node; origin to node | the bulk of the data |
| The head, and "who has what" | node and coordinator; node and node (gossip) | tiny |

**A node belongs to a machine, not to a user.** A node on a server can answer
for many users. A user's own computer can run a node too, and then it adds
its storage, uplink and processor to the swarm. Ten nodes on one machine
would add nothing: they would share one disk, one processor and one network
link (`DESIGN.md`, C6). The swarm grows by machines.

What each piece keeps:

| Piece | Keeps | In the prototype | For real use (not built) |
|---|---|---|---|
| Origin | every chunk and manifest of every version still kept, each stored under the hash of its bytes | in memory | a folder of files or an object-store bucket; blobs named by their hash are what those are good at |
| Coordinator | the signing key, the current head, the directory of which node holds which chunk | in memory | the head and key on disk; the directory can be rebuilt as nodes announce what they hold |
| Node | a cache of chunks up to its storage budget; the newest head and manifest it has seen | in memory | cache on disk, so a restart does not start cold |

Other pieces a real deployment would need, none built: the loader (section
2), a front door on each node for questions (section 4), handing the
coordinator's public key to nodes, a rule for how long old versions are
kept, and monitoring.

---

### A2. Getting your data in

![Loading a table](diagrams/load.svg)

| Your data is in | How it would get in | Needs |
|---|---|---|
| A CSV file | The loader reads it directly. | Building the loader. A CSV reader is small and can be written from scratch, as the project's rule on dependencies asks. |
| A database | Export the table or a query result to CSV, then as above. | Nothing more. (A loader that connects to the database itself would need a driver: a new dependency.) |
| A Parquet file | Export to CSV with a tool you already have, then as above. | Nothing more. Reading Parquet directly needs a Parquet library, which the project's rule on dependencies rules out. Allowing one in the loader only, never in the core or the nodes, was left open. |

Things to know:

- **Column types** are whole numbers, decimals (64-bit floating point) and
  text. There is no date type: the built-in table stores the day as a whole
  number.
- **Sort order matters.** A query skips whole row groups using each group's
  minimum and maximum. That works only if the rows are sorted by the column
  people filter on, usually the date.
- **One table.** The prototype has one table per swarm.
- **Not built:** adding rows later, deleting rows, changing columns. Adding
  rows fits the design as it is (new row groups become new chunks, and the
  new manifest lists the old chunks unchanged), but no code does it yet.

---

### A3. Installing a node and joining

![Installing a node and joining](diagrams/install.svg)

A node needs two things to join: the coordinator's address and the
coordinator's public key. From then on it trusts nothing else: the head must
carry the coordinator's signature, the manifest must hash to the name in the
head, and every chunk must hash to its name in the manifest.

A new node holds no data. It fills its cache as questions arrive.

**Not built:** the installable program itself. The natural shape is one
program with a sub-command per role (origin, coordinator, node, load, ask).

---

### A4. Connecting and asking a question

![One question, start to finish](diagrams/query.svg)

- **What a question can be today:** filters on columns (equal, less than,
  greater than and so on; a row must pass all of them), an optional
  group-by on one column, and one or more of sum, count, minimum, maximum,
  average. No joins, no sorting, no SQL.
- **How a question is asked today:** as a value built in Rust code inside
  the test and experiment programs. There is no front door.
- **Not built:** the front door. The smallest useful one is a local port on
  the node that takes a question as text and returns rows, plus a
  command-line tool that uses it. Browsers and BI tools need more: a small
  subset of SQL and a way in that they already speak (HTTP, or a database
  wire protocol). SQL and browser clients were out of scope for the first
  prototype.
- **Every question runs on exactly one version.** The node picks the newest
  head before it starts and uses that version's manifest for the whole
  question, even if the table changes meanwhile.

#### A4a. Ask with DuckDB or Polars, and let the swarm serve the bytes (the proposal that became the direction)

![Asking with an engine you already use](diagrams/engine.svg)

The aim was SQL or data frames, with DuckDB or Polars doing the work.
This is the way to get that without building a SQL engine
(`DESIGN.md`, C7):

- Your node opens a local address. The table appears there as a file.
- DuckDB, Polars and pandas can already read a Parquet file from an address
  and, by their documentation, fetch only the parts a question needs. Not
  tested here.
- Whatever bytes the engine asks for, the node gets from its cache, another
  node or the origin, checks them, keeps them and passes them on. That part
  is the swarm and already exists.
- The answer is computed on your own processor. The engine needs no
  plug-in.
- What you would type, for example in Python (the helper `swarm.address`
  does not exist yet):

  ```python
  import duckdb, swarm
  sales = swarm.address("sales")        # an address for the current version
  duckdb.sql(f"select region, sum(amount) from '{sales}' where day >= 700 group by region")
  ```

**Not built when this was written, and a change of direction:** it stores
your file's own bytes instead of this project's chunk format, and testing
it needs DuckDB or Polars installed as a test tool. It is what was built
next (sections 1 to 6 above).

---

### A5. Changing data

![Changing one value](diagrams/update.svg)

This path is built and tested, apart from the first step (a person asking
for the change). The change costs one new chunk and one new manifest; every
other chunk is reused by every node that already has it. No message tells
nodes to throw anything away: old chunks stay valid for questions that
started on the old version, and drop out of caches when nothing refers to
them.

Measured in experiment B (`RESULTS.md`), where one value changes a minute
into a run with 2 to 200 clients:

- The change is accepted a quarter to half a second after it is asked for.
- The typical client holds the new head about a tenth of a second later;
  the last one within 0.6 seconds up to 50 clients and about 3 seconds at
  100 and 200.
- No question asked after the change was accepted was answered on the old
  version, and no answer mixed the two (681,000 answers checked).
- Each client fetches 184 KB for the change, 0.18% of the table: the one new
  chunk and the whole manifest again.

The diagram sources are next to the pictures (`docs/diagrams/*.mmd`; the
layout pictures are hand-written SVG).
