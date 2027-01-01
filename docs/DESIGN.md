# ChorusDB — design (prototype)

(The swarm-accelerated analytics database. The owner locked the name
"ChorusDB" on 2026-12-19.)

This is a living document. Sections 1 and 2 are the parts that need a decision
from the project owner. Everything after that is the design as built.

---

## 1. Decisions I would challenge

"The brief" is the plan the project started from. It made six design
decisions, which this document cites by number:

1. **Immutable chunks named by their content.** Table data is columnar and
   cut into chunks. A chunk's name is the hash of its bytes. Chunks are
   never edited. A client checks every chunk against its name before
   using it.
2. **One manifest per version.** It lists the chunk names that make up
   the table at that version, with each chunk's row count and its
   smallest and largest value per column. A change makes new chunks and
   a new manifest; unchanged chunks are reused.
3. **One mutable thing: the head.** A small signed record of the version
   number and the manifest's hash.
4. **Three roles.** The origin always holds every chunk of every kept
   version; it is the safety net, not the main path. The coordinator
   orders writes and signs the head (a write names the version it was
   based on and is refused if that is stale), and is the directory of
   which client holds which chunk; it never handles chunk data. Clients
   run queries on their own compute, fetch chunks from other clients
   first and from the origin as a fallback, offer every chunk they keep
   to others, and evict unreferenced and well-replicated chunks first.
5. **Sync.** A new head spreads from client to client (push) and is
   checked before each query (pull). Every query runs on exactly one
   version. Old chunks stay valid for queries under way and are evicted
   later. No message tells anyone to throw data away.
6. **Three conversations.** Client to directory, "who has X" (tiny);
   client to client, "send X" (bulk); client to client, "the head is
   version N" (tiny).

Each of these is built **as the brief says** (so the first experiment tested
the brief's design, not mine). Where the alternative is cheap it is behind a
switch so the cost of the decision can be measured, not argued.

**After experiment A:** C1 and C2 are no longer predictions. Together they were
why the swarm as briefed got slower between 1 and 10 clients
(`docs/RESULTS.md`). The project owner then asked for that to be fixed, so the
alternatives to both are now built as the **revised swarm** and measured next
to the swarm as briefed, which is unchanged and still selectable. C3 and C4
are still untested.

**After the owner's review of the second run:** the owner expected one
client's 162 ms to *fall* as clients join, and proposed nodes that are not
tied to a user's machine. C5 and C6 are the functional points that follow.
Neither is built. Both are new scope and wait for the owner's yes.

**After the owner's fourth message** ("do the source rule", "test the
idea", SQL and data frames, "infinitely scalable"): the one source rule that
C1 asked for is built and measured (third run of experiment A). Experiment B
has been run, which gives C3 and C4 their first numbers. C7 answers the SQL
and data-frame question and C8 the "infinitely scalable" one. C7 is a
proposal and needs the owner's yes. C8 is a measurement and a list of what
is not built.

**After the owner's sixth message** ("we are basically the engine that
serves the data ... you need to connect to it with either a DuckDB or
something on the client side. That works."; "let's get this released as an
MVP"): C7 is approved and is now the direction. C9 is the one decision
of the brief that C7 changes.

**After the owner's seventh and eighth messages** ("Build multi-machine
MVP"; the review of `USAGE.md`: build a loader, research how a person asks
for a change, and "this sharing is a really interesting answer ... building
that out would be great"): each piece is now its own program with its own
folder on disk, and a change can be published while nodes run. Building
that added four points, C10 to C13. C10 and C12 are additions to the
brief's roles that are **built**. C11 is a **measured** weakness of a
choice I made (fixed-size blocks) and needs the owner's decision. C13 is
the one place where sharing computed answers cannot keep decision 1's
guarantee.

**After the owner's "Build bucket support" (2026-12-20):** C14 challenges
decision 4 ("the origin always holds every chunk referenced by a retained
version"). It is **built**, as a second way to run a swarm next to the
briefed one. The briefed origin is unchanged and is still what
`chorusdb serve <folder>` gives.

**After the owner's "we should add HTTPS" (2026-12-20):** the address may
start with `https://`. That brought the first new dependency since
BLAKE3 and Ed25519: the TLS library `rustls`, with `aws-lc-rs` under it
and `rustls-native-certs` to read the machine's trusted certificate
authorities. It is in the program crate `chorusdb` only; the trusted
core is untouched (section 10). No TLS code is written here. One rule of
the client changed with it: a block the origin cannot supply is given up
only after the clients that hold it, or are fetching it, were tried
(7.8, last point but one).

**After the owner's "accept and merge" (2026-12-20):** the list a bucket
answers with (`chorusdb index --all`) is read with the library
`roxmltree`, the second dependency outside the brief's list. The reason
is the same as for TLS: XML is a standard that somebody else defines,
it arrives from a server the project does not control, and a list that
was cut short must never replace the list of files; a complete reader
checks that the whole answer is well formed. It forbids unsafe code,
refuses document type definitions, and is given a limit on the size of
what it reads. It is in the program crate `chorusdb` only, in one file
(`web.rs`). The rule this gives: the block format, the file lists, the
protocol, the cache and the engine are written here; standards defined
elsewhere use an established library.

### C1. "Peers first, origin as fallback" minimises origin load, not query time

- **Brief:** a client fetches from other clients first and uses the origin only
  when no client has the chunk.
- **Functional problem:** the hypothesis is about *query time*. A client wants
  each chunk from whichever source will deliver it soonest. Client uplinks are
  usually much slower than a server's (home and office links are asymmetric).
  While the origin still has spare capacity — i.e. at small swarm sizes — a peer
  is the *slower* source, so "peers first" makes queries slower than the
  baseline exactly where the origin is not yet a problem.
- **What follows from function:** treat the origin as one more source and choose
  by expected delivery time; let the origin protect itself by refusing or
  delaying work when it is busy. Then the swarm can never be slower than the
  baseline and peers take over only as the origin fills up.
- **Built:** both, behind one switch (`SourcePolicy`). Peers-first as briefed;
  and, in the revised swarm, "the origin while it is idle": the client asks
  the origin and the directory together, and the origin answers `Busy` when
  it has more than 60 ms of sending queued for other clients (section 7.2).
  This is the origin protecting itself, as above. It is not a full choice by
  expected delivery time: clients still do not compare peers by load or
  speed.
- **Measured (experiment A, first run):** as briefed, with up to 10 clients
  the swarm is slower than the origin-only baseline, by 2.1 times at 5
  clients. Raising client uplinks from 20 to 100 Mbit/s, which removes the
  reason a peer is the slower source, cuts the 10-client median from 532 ms
  to 354 ms.
- **Measured (experiment A, second run):** the revised swarm equals the
  baseline up to 5 clients (within 1%) and is faster from 10 clients on
  (273 ms against 329 ms at 10; 338 ms against 2,524 ms at 50). The price:
  the origin is used to its capacity (4.2 GB at 50 clients against 0.13 GB
  as briefed). The line still rises about twofold from 1 to 50 clients, so
  the pass rule is still not met.
- **Measured (two settings added later, origin 100 ms away):** where clients
  sit 2 to 6 ms from each other on fast links, peers-first is the right rule
  and the line falls from 490 ms alone to 73 ms at 50 clients; "the origin
  while it is idle" falls only to 254 ms, because it keeps sending clients
  to the far origin while it has room. In the headline setting it was the
  other way round. **So neither fixed order is right.** The rule that
  follows from function is the one above: ask whichever source has been
  delivering soonest (each client can time its own fetches), with the
  origin's "busy" answer kept as its protection.
- **Built since (`SourcePolicy::Soonest`, section 7.2), and measured
  (experiment A, third run):** one rule, with nothing set per setting. Over
  9 settings and 6 swarm sizes it is within 3% of the better fixed order,
  or better, at 50 of 54 points. Headline setting: 162 ms alone, 329 ms at
  50 clients (revised 338, as briefed 392). Clients next to each other with
  a far origin: 468 ms alone, 71 ms at 50 (peers-first 73, origin-while-idle
  254).
- **Where the built rule is still wrong:** (a) while it is learning: with
  near peers at 5 clients it is 22% slower than peers-first (134 ms against
  110 ms); (b) with two clients and a far origin it waits for the
  directory's answer before it asks the origin, and the one other client
  often lacks the chunk (560 ms against 411 ms). Asking both when unsure
  ("hedging") would fix (b) at the price of origin sending that is thrown
  away. Not built.
- **What the rule cannot do:** make the headline line fall. There a lone
  client already has the best source there is (an idle origin that fills its
  line), and every client that joins takes 100 Mbit/s and gives 20. See
  `RESULTS.md`, "When the line falls and when it cannot".

### C2. Evicting "well-replicated chunks first" evicts the chunks a client is most likely to need again

- **Brief:** eviction drops unreferenced and well-replicated chunks first.
- **Functional problem:** with skewed popularity, the best-replicated chunks are
  the popular ones, and those are exactly what each client will read again. The
  rule trades a local cache hit (no network at all) for a peer fetch. It also
  pushes every chunk toward the same replica count regardless of how often it
  is read, so the share of queries answered with no network *falls* as the
  swarm grows. Rarity does not need protecting by clients: the origin already
  guarantees every chunk exists.
- **What follows from function:** evict unreferenced chunks first, then the
  least recently used. Use the replica count only to break ties.
- **Built:** both policies behind one switch (`EvictionPolicy`). The swarm as
  briefed uses the brief's rule; the revised swarm uses plain LRU.
- **Measured (experiment A):** with the brief's rule the share of queries
  answered from the local cache falls from 27% to about 15% at 5 and 10
  clients, and the 10-client median is 532 ms against 408 ms with plain LRU.
  The price of LRU is that the origin serves more (0.40 GB instead of 0.13 GB
  at 50 clients, still 2.5% of all bytes). The same holds in the revised
  swarm: with the brief's rule its 10-client median is 386 ms instead of
  279 ms.
- **Measured later, against my own argument (near peers, far origin):** there
  the brief's rule gives the *lower mean and 90th percentile* from 5 clients
  up (10 clients, peers-first: mean 181 ms against 238 ms with LRU, 90th
  percentile 329 ms against 631 ms), though the higher median. Keeping rare
  chunks means the swarm as a whole holds more of the table, so fewer
  fetches go to the far origin. "Rarity does not need protecting" is true
  only when the origin is a cheap source. So neither eviction rule is right
  everywhere, as with C1.
- **What follows from function, restated:** evict the chunk that is cheapest
  to do without: (chance it is needed again) × (expected time to get it
  back from the soonest source that has it). With a near origin that is
  LRU; with a far origin and near peers it protects chunks only the origin
  has. The client already has both numbers (its own read history, and the
  delivery times the soonest-source rule keeps). Not built.

### C3. A blocking head check before every query puts a floor under query time and a central hop on the read path

- **Brief:** the head is checked before each query (pull).
- **Functional problem:** if the check is a round trip the query waits for, then
  (a) no query can be faster than one round trip to the coordinator, even when
  all its data is already local; (b) every read by every client touches the
  coordinator, so its load grows in step with total query rate — the one part
  of the design that gets *busier* as clients join; (c) reads stop if the
  coordinator is unreachable. Data changes are "small and infrequent", so
  almost every check returns "nothing changed".
- **What follows from function:** let a query run on the newest head the client
  already holds if that head was confirmed recently (by pull *or* by gossip),
  and refresh in the background. That is bounded staleness instead of a
  per-query round trip.
- **Built:** the blocking check, as briefed. It shows up as a constant in both
  lines of the chart and does not affect the comparison.
- **Seen in experiment A, not isolated:** when the cache is roomy (25% of the
  table) the median query needs no data at all and still takes about 72 ms,
  which is this round trip plus local computation.
- **Built since (C16):** point (c). When the coordinator cannot be reached,
  reads go on. The check stays as it is while it can be.
- **Seen in experiment B:** the check is what makes the guarantee. Telling
  each other (3 others, once) reached about nine clients in ten in swarms of
  50 and more; the tenth found out at its next question, through this
  check. None of 681,000 answers was computed on the old version after the
  change had been accepted. A non-blocking check would trade that for
  "possibly stale by up to the refresh interval". That trade is the
  owner's to make (Q10 in section 2).
- **Seen in the scale test:** the head check is one message per question.
  Once reports are batched it is the largest single part of the
  coordinator's load (C8).

### C4. One flat manifest per version makes a one-value change cost in proportion to table size

- **Brief:** one manifest per version, listing every chunk.
- **Functional problem:** changing one value creates one small new chunk — and a
  complete new manifest that every client must download. Manifest size grows
  with the table (about 60–90 bytes per chunk), so for a large table the
  "10 becomes 11" change is dominated by re-sending the list of everything that
  did *not* change.
- **What follows from function:** make the manifest a tree of content-addressed
  pages (the same trick already used for chunks). A change then rewrites one
  path; unchanged pages are reused and already cached.
- **Built:** flat manifest, as briefed.
- **Measured (experiment B):** changing one value moves 184 KB to each
  client: the new chunk (131 KB) and the whole manifest again (52 KB, 29%).
  The manifest is the part every client wants at the same moment, and at
  that moment only the writer and the origin hold it. Up to 50 clients this
  does not show. At 100 and 200 clients the first question after the change
  takes 2 and 5 times as long as usual (4 and 11 times with peers-first,
  where all 199 clients ask the writer). For a table a hundred times larger
  the manifest would be about 5 MB per client per change.

### C5. "Clients run queries locally" on raw chunks puts a floor under query time that no number of clients can lower

- **Brief:** clients run queries locally; they fetch the chunks they lack.
  Sharing computed results between clients is phase 2.
- **Functional problem:** a client that must download the raw bytes and scan
  them itself is bounded by its own line and by round trips, however many
  other clients there are. Measured for one client alone in the headline
  setting: about 40 ms for the head check (C3), then 61 ms + 115 ms per
  megabyte fetched, of which 80 ms per megabyte is the client's own line
  (`docs/RESULTS.md`). Other clients can supply the same bytes from a
  better place (C1), and that is all. The hypothesis says every client
  contributes storage, bandwidth **and compute**; as briefed, nobody's
  compute is ever used for anyone else.
- **What follows from function:** let a client use work that others have
  already done, so that the bytes need not move at all:
  1. *Shared computed pieces.* The per-row-group partial result of an
     aggregate (for example sum and count of `amount` by `region` over one
     row group) is a few hundred bytes. Name it by the hash of (the names of
     the chunks it was computed from, the operation). Any node that has
     computed it can serve it, and a query assembles its answer from pieces.
     Pieces at row-group grain are reusable by *different* questions that
     touch the same row groups, which whole-query results are not.
  2. *Ask a node that holds the chunks to compute the piece.* If nobody has
     the piece yet but a node holds the chunks, that node scans them and
     returns the piece, instead of shipping megabytes to be scanned
     elsewhere. Several nodes can do this for different row groups at once.
- **What it would cost:**
  - *Trust.* A chunk can be checked against its name. A computed piece
    cannot be checked without redoing the work. Among cooperative nodes (the
    brief's scope) that is acceptable; outside it this needs spot checks,
    asking two nodes, or signed answers. Decision 1 ("verify every chunk
    before use") does not extend to computed pieces.
  - *A fair test needs a new workload.* The current 40 fixed questions
    repeat: one client alone re-asks its own earlier questions 83% of the
    time, so any answer cache would look good with no swarm at all.
  - It reverses "sharing computed results is out of scope for now".
- **Expected, not measured:** the fetch part of a query (about 120 of the
  162 ms in the headline setting) shrinks to one round trip to a node that
  has, or can compute, the piece; and the more clients there are, the more
  pieces already exist. How much of that survives a realistic workload is
  what an experiment would have to show.
- **Built:** nothing.

### C6. A node belongs to a machine, not to a user (response to the owner's "a node per user on the server" idea)

- **Brief:** client = user: each client runs queries locally on its own
  machine and is also a seed.
- **Owner's proposal:** install the system on a server; each user gets a
  node there and connects to it; users' own machines may also join and
  bring storage and compute.
- **What holds, from function:** separating the *user* from the *node* is
  sound. Only a question and its answer cross between a person's tool and a
  node; chunks never do. That hop is what would let a browser or a BI tool
  use the system without being a node (the brief leaves browser clients out of
  scope; this hop would be the way in). Nodes that sit next to each other are
  also the layout in which the swarm line was measured to fall
  (`docs/RESULTS.md`, near peers).
- **What does not hold:** ten nodes on one machine share that machine's
  disk, memory, processor and network link. They add no capacity; they
  split one cache into ten that hold overlapping copies and then send
  chunks to each other across no distance. One node per machine serving
  many users holds strictly more distinct data in the same memory. The
  resources that make a swarm faster arrive per *machine*: another server,
  or a user's own computer running a node.
- **What follows:** node = one per machine; a node serves any number of
  users; users connect to a nearby node; machines join and leave the swarm
  by the protocol that already exists (nothing in it depends on where a
  node runs). A user's own machine can run a node and then contributes its
  cache, uplink and processor, which is the original hypothesis.
- **Consequence to be honest about:** with nodes on servers, "more users"
  no longer means "more resources" by itself. It does only when users bring
  machines or the operator adds servers.
- **Built:** nothing. Today each simulated client is one node with one
  built-in stream of questions. Flows and a picture: `docs/USAGE.md`.
- **Owner's answer (after reading this):** stay with the client-side
  design, because nodes on servers mean more servers to scale, while
  clients bring their own compute. That is the brief's own layout (node =
  the user's machine), so nothing changes in what is built, and the
  "consequence to be honest about" above does not arise.

### C7. The swarm should serve data to the query engines people already use, not be one (response to the owner's "SQL, data frames, DuckDB, Polars")

- **Brief:** own chunk format, own tiny query engine, no SQL parser; no
  DuckDB, Arrow or Parquet libraries.
- **Owner's direction:** people will ask in SQL or with data frames; DuckDB
  and Polars are fast; this system can be the engine that manages serving
  the data.
- **Function:** answering a question is two jobs. (1) Work out which bytes
  the question needs and compute the answer. (2) Get those bytes to the
  machine: the right version, checked, from the best source, kept and
  passed on. A swarm changes job 2 only. Job 1 is where DuckDB and Polars
  have years of work behind them; the tiny engine here exists so the
  experiments can be measured, and should stay that.
- **What follows from function:** let the user's own engine do job 1 and
  hand it job 2 through the door those engines already use: *a file read
  over HTTP by byte range*. DuckDB, Polars and pandas can all read a
  Parquet file from an address; by their documentation they read the
  file's index at its end and then only the columns and row groups the
  question needs (not tested here). So:
  - Each node opens a local address. A table appears there as a file.
  - Every byte range the engine asks for is turned into blocks named by
    the hash of their bytes. The node takes each block from its cache,
    from another node or from the origin (whichever answers soonest, C1),
    checks it against its name, keeps it and hands the bytes over.
  - The address contains the version number, so one question reads
    exactly one version (decision 5 holds). A one-line helper asks the
    node for the current address before a question.
  - The engine needs no plug-in, and the answer is computed on the user's
    processor: clients bring the compute, as the owner wants.
  - Flow: `docs/USAGE.md`, section 4a.
- **What it changes in the brief:**
  - *"Own chunk format"* is reversed for this path. A block is a byte
    range of the user's file; the manifest lists (offset, length, name).
    The core never has to understand the file format, so the same door
    would serve any format that keeps an index in the file. Loading an
    existing Parquet file becomes "hash it", with no conversion. The
    column-chunk format stays for the experiments.
  - *Min and max per chunk in the manifest* (decision 2) move into the
    file's own index, and with them open question Q5: whoever wrote the
    file is trusted for its statistics, as with any Parquet file today.
  - *A one-value change* is not solved by this. Rewriting a file moves the
    bytes after the change. The usual answer is the one decision 2 already
    takes: a table is a list of files, and a change adds a small file.
    This needs design before building.
- **What needs the owner's yes:** it changes a decision of the brief; and
  testing it needs DuckDB or Polars installed as a test tool (not linked
  into the product), which is a dependency outside the brief's list. The
  block level itself needs no Parquet library. Aligning blocks to a file's
  column sections, or converting CSV into Parquet on load, would need a
  Parquet reader or writer, hand-written or a library.
- **Alternatives, and why not:**
  - *A small SQL of our own on the tiny engine:* no dependency, but a toy
    beside DuckDB, and every feature users miss becomes our work.
  - *A plug-in per engine:* can be tighter (the engine could use our
    manifest directly), but it is separate work for each engine and ties
    the build to each engine's internals.
  - *Copy whole tables to the user's disk first:* simplest, but fetches
    everything and gives up "only what the question needs".
  - *Speak a database protocol from each node:* then each node must be a
    complete SQL engine.
- **Built:** nothing.

### C8. "Infinitely scalable, with no new servers": what the design gives, and what stays on two servers (response to the owner)

- **The owner's reasoning:** if every client adds capacity, the system can
  grow without limit and without adding servers.
- **What the measurements support** (scale test, `RESULTS.md`): on the same
  origin and the same coordinator, 500 clients get the same query time as
  100 (headline setting 355, 361, 361 ms at 100, 200, 500 clients; near
  peers 70, 70, 69 ms). Without the swarm 200 clients wait 11 seconds. The
  origin's sending per client falls from 341 MB to 9 MB. So the *data
  path* does scale with the clients: each brings about as much capacity as
  it uses.
- **What the design does not give, by function:**
  1. *The coordinator's work grows in step with the clients.* It is the
     directory for every chunk held by every client, and it answers a head
     check before every question (C3). Measured: about 30 messages per
     question as first built, 8,100 a second at 500 clients; 94% of them
     are one-chunk reports. Batching the reports
     (`Announce::Batched`, built, off by default) brings that to 3 to 9 per
     question (2,300 a second at 500 clients) with no change in query
     time. The growth is still linear. How many clients one coordinator
     can carry was not measured: the simulator does not charge it for
     computing.
  2. *The origin is still needed.* It is the only source for the first copy
     of every chunk and of every new version, and the only place where the
     whole table is sure to exist: clients hold a tenth of it each and
     evict as they please. When 500 clients arrive within 30 seconds, the
     first minute is slow for exactly this reason (Q9).
  3. *Both are single machines.* If the coordinator stops, no question can
     start (blocking head check) and no change is accepted. If the origin
     stops, any chunk that no client happens to hold is gone. (C16 changes
     the first for `chorusdb`: questions go on, changes do not.)
  4. *More clients do not shorten a question below what one client's own
     line and one round trip allow* (C5), and in the headline setting they
     lengthen it up to about 100 clients.
- **What follows from function:** "no servers" would need three things this
  prototype rules out or has not designed: a directory kept by the clients
  themselves (the brief excludes libp2p-style libraries, so it would be
  hand-built), agreement on the head without one coordinator (the brief
  excludes multi-writer consensus), and a rule that keeps enough copies of
  every chunk alive among clients without an origin (the opposite of C2's
  finding that clients should evict freely *because* the origin exists).
  Every existing system we looked at keeps a source and a coordinator.
- **A claim the measurements do support:** *on the same two small servers,
  500 clients get the query time of 100, where a plain server is 5 times
  slower at 20 clients than at 1 and 60 times slower at 200.* The servers'
  work per client becomes small (a few messages per question and a few
  megabytes per run); it does not become zero. This is from simulation, up
  to 500 clients, one run at 500.
- **Next steps if the owner wants to push this further**, cheapest first:
  make batched reports the default; carry reports and lookups on the head
  check so a question costs the coordinator one message; let a query run on
  a recently confirmed head (C3, Q10) so the coordinator is off the read
  path; name clients that are fetching a chunk as sources for it (Q9);
  split the directory by chunk name over several coordinators.

### C9. Under C7 the manifest need not carry row counts or minimum and maximum values

- **Brief (decision 2):** one manifest per version, listing chunk names
  plus per-chunk row count and min/max per column.
- **What that is for:** letting whoever plans a query skip chunks without
  fetching them.
- **What changes with C7:** the planner is now DuckDB or Polars, and it
  reads those facts from the Parquet file's own footer. Measured: for one
  month of the `lineitem` table (the Orders-22 data, `BENCHMARKS.md`
  section 6) DuckDB fetched 45 MB of a 205 MB
  file, using nothing but the footer. A second copy
  of the same facts in our manifest would never be read, and keeping the
  two in step would be one more thing to get wrong.
- **So, for files served to other engines:** a file is opaque bytes cut
  into fixed-size blocks; its list holds only the file's length and the
  block names; a catalog per version lists the files. What decision 2
  protects is kept: one version names exactly one set of bytes, unchanged
  blocks are reused, and every block is checked against its name.
- **The table format of the prototype** (typed column chunks with
  statistics, `chorusdb-core::chunk` and `::manifest`) stays, with its own
  engine, as the test bed the experiments ran on.
- **Status:** built (MVP milestone 1).

### C10. The directory must also know who is fetching a block, not only who holds it

- **Brief (decisions 4 and 6):** the directory maps a chunk name to the
  clients that hold it; a client asks other clients first and the origin
  as fallback.
- **What that does at a cold start:** when several clients want the same
  block before anyone holds it, the directory has nobody to name, so each
  of them fetches it from the origin. Measured with real DuckDB and a far
  origin, 20 clients starting together: the origin sent 401 MB of an
  81 MB working set and the middle client waited 45.8 s (Q9).
- **Function:** a block should leave the origin once. That needs one more
  fact than the brief's directory keeps: who has *asked* for a block and
  not yet reported holding it.
- **What is built:** the directory names those clients to later askers
  (`Sources` in place of `Holders`); a client that is asked for a block it
  is still fetching holds the request and answers when the block arrives;
  the asker gives up on a client that does not answer in time or goes
  away, and avoids it for a while. `Tuning::sharing_fetches`; on in
  `chorusdb`, off in every earlier experiment arm so their numbers stand.
- **Measured:** simulator, ten clients wanting the same chunks at once:
  the origin sent 10 times the data before and 1.02 times after. Real
  DuckDB, 20 clients starting together: the origin sent 81 MB (was
  401 MB) and the middle client waited 1.3 s (was 45.8 s). With this the
  swarm line falls at every step from 1 to 20 clients (`RESULTS.md`,
  "What changed between the two measurements").
- **Cost:** the directory stays metadata only, but it now holds a short
  list of askers per block as well as holders.

### C11. Fixed-size blocks make some small changes cost the whole file

- **Brief (decision 2):** a change creates new chunks; unchanged chunks
  are reused.
- **My choice under C9:** a file is cut into blocks at fixed 1 MiB steps.
- **What that does:** a block is reused only if its bytes are the same *at
  the same position*. Parquet packs values tightly, so a change that makes
  one value longer or removes a row shifts every byte after it. Measured
  on a 59.8 MB Parquet file of 58 blocks: one number
  changed, 1 block differs; 1,000 rows added at the end, 4 blocks; one
  piece of text made longer near the start, 56 blocks; one row deleted
  near the start, all 58.
- **Function:** what should be sent after a change is what changed, not
  everything stored after it.
- **Alternative:** cut blocks where the content says so (a rolling hash
  picks the cut points, so they move with the data). Published
  measurements on Parquet say this only pays in full when the file's
  writer also cuts its own pages by content.
- **Status:** not built. It changes the stored format (a file list would
  carry a length per block), so it is cheaper to decide before a public
  release. Adding a new file, the most common change by the published
  figures, is not affected: every block of the old files is reused.

### C12. The coordinator also keeps an address book, and writers must be known

- **Brief:** all on one machine, all nodes cooperative; the coordinator is
  the directory of chunk names.
- **What separate machines need:** a way for a node to learn where another
  node listens. The serving program answers that on the coordinator's
  port: a node registers its listening port and is given an id; anyone can
  ask where an id listens. Ids are never reused. This is a second, smaller
  directory (id to address) beside the brief's (block name to ids), and
  like the first it carries no data.
- **A head is saved before it is shown.** The coordinator writes a new
  head to disk before it answers the writer. If it cannot, the write is
  refused. So a serving program that is stopped and started again never
  shows a version older than one a client has already seen.
- **What "cooperative" hides:** in the brief nothing checks who is
  speaking. Readers were always safe from wrong *bytes* (every block is
  checked against the signed head), but not from an unwanted new
  version, because the coordinator signed what any writer sent.
- **Built since (2026-12-19, with the owner's word): only writers the
  operator allowed can change a swarm.** Each writer signs every upload
  and every commit with their own key; the origin and the coordinator
  check the signature and the operator's list (7.7). This is a first
  step into access control, which the brief left out, taken because one
  command (`chorusdb rm`) could otherwise remove a file for everyone.
- **Still open:** reading (anyone who can reach a node can read),
  registering as a node, and what a node says it holds. None of these
  can make a reader wrong; see `SECURITY.md` for the full list.

### C13. A computed answer cannot prove itself the way a chunk can

- **Brief (decision 1):** a chunk's name is the hash of its bytes, so a
  client can take a chunk from anyone and check it.
- **The owner's idea (eighth message):** nodes that hold the data compute
  an answer and share it with nodes that do not.
- **Where decision 1 stops:** the hash of an answer says the bytes arrived
  intact. It says nothing about whether they are the right answer to the
  question. Proving that with cryptography is not practical for general
  SQL today.
- **So:** blocks can be shared among strangers; answers only among
  machines that trust each other's keys, signed by whoever computed them,
  with a random sample recomputed to catch mistakes. The measurement
  that came first is in `RESULTS.md` ("Do agents repeat each other's
  questions?").
- **Status:** proposal. The brief put this in phase 2; the owner has asked
  for it to be built out and has not yet chosen the first step.

### C14. The origin need not hold the blocks: a place that already has the files can

- **Brief (decision 4):** the origin always holds every chunk referenced
  by a retained version.
- **What the origin is for:** two things. It is the source of last resort
  for every block, and it is how the coordinator knows, before it signs a
  version, that the version's data exists. Neither needs the bytes to sit
  in *our* program. Both need a place that holds them and answers "send
  bytes a to b of file F".
- **Why it matters:** most teams already keep their Parquet files in a
  bucket or on a web server. Decision 4 makes them load a second copy
  into `chorusdb serve` and keep it in step. That is a reason not to try
  the system at all, and the second copy buys the reader nothing: a block
  is trusted because of its name, not because of who sent it (decision 1).
- **Built:** `chorusdb serve --source http://host/folder/` keeps only the
  lists that describe the files (which files a version has, which blocks
  each file is made of). `chorusdb index` reads files at the address once
  and makes those lists the next version. A node sends what would have
  been its request to the origin as an HTTP request for exactly that
  block's bytes, checks them against the block's name, and from then on
  serves the block to other nodes like any other. Decisions 1, 2, 3, 5
  and the rest of 4 hold as briefed. Section 7.8 has the detail.
- **What this gives up, plainly:**
  1. *The promise at commit.* The coordinator used to sign a version only
     when the origin held every block. Now it signs when the origin holds
     every list. That the blocks exist was true when the indexer read
     them, and nobody checks it again until a node reads them.
  2. *Old versions.* A version stays readable only while its files stay
     unchanged at the address (or some node still holds their blocks). A
     bucket that never rewrites a file, as most table formats arrange,
     keeps every version; a file overwritten in place loses its old one.
  3. *A changed file.* If a file changes at the address and is not
     indexed again, its blocks no longer match their names. Nodes refuse
     them and readers of that file get an error that says so. Nobody is
     given other bytes. It is safe, and it has to be explained.
  4. *"Busy" has to be said by someone else.* The briefed origin tells a
     node to take a block from another node while it is busy sending to
     others (C1). That is what keeps a block from crossing a slow link
     twice. A web server says nothing of the kind. The first measurement
     showed what that costs: with 20 clients the far server sent 362 MB
     where an origin of our own sends 280 MB, and the middle client
     waited 69 s where it waits 55 s. So the serving program now says
     "busy" on the address's behalf: a node asks it before fetching a
     block it could also wait for from another node, and tells it about
     every block it fetches. This needs the operator to say how much the
     address can send (`--source-mbit`), which an origin knows about its
     own link and a serving program cannot know about someone else's
     server. Without that number nothing is asked and the first
     measurement is what you get. With it: 284 MB and 57 s, and a client alone pays about a second and
     a half for the asking (52.2 s against 50.8 s; `BENCHMARKS.md` 3.7).
  5. *A fourth kind of conversation:* node → web address, "send bytes a
     to b of F" (section 6). And one more question in an existing one:
     node → serving program, "is the address busy with others?"
- **What it does not give up:** a reader's guarantee. Every byte handed to
  DuckDB still comes from a block that matched a name in a list that
  matched a name in a catalog named by a signed head.
- **A new place where trust sits:** the indexer. It reads the files over
  the network and what it reads is what gets signed. Over plain `http://`
  someone on the path between the indexer and the address could feed it
  other bytes, and the swarm would then faithfully serve those. Over
  `https://` that path is closed: the server must show a certificate for
  its name that the machine trusts. What is left is trusting the server
  itself, as before (`SECURITY.md`).
- **Status: built for `http://` and `https://`.** Measured over
  `http://` (`BENCHMARKS.md` 3.7). `https://` is tested against two
  servers on one machine, built on two TLS libraries, and not yet
  against a cloud provider's bucket.
- **Built since (2026-12-31, with the owner's word): private buckets.**
  A node can sign its requests the way S3 asks (7.8). What this gives up
  is not a reader's guarantee but the bucket owner's: C12 leaves reading
  open, so whoever can reach a node can read what it fetched, with or
  without a key to the bucket.

### C15. A new file need not go through the origin to reach a neighbour

- **Brief (decision 4, and "cache = seed"):** the origin holds every chunk
  of a version, and a client serves what it has *fetched*. So a chunk
  somebody has just made is at the origin first and nowhere else, and the
  machine that made it is the one place nobody can read it from.
- **Why it matters:** a group of agents, or of machines, that work side by
  side pass on what they make. With the main system 50 Mbit/s away, a
  neighbour waited 21 s for a 60 MB file that lay on the machine next to
  it (`BENCHMARKS.md` 3.8): up the slow link once and down it once.
- **Built:** a node keeps blobs that a program on its own machine gives
  it, and offers them like any it fetched (7.9). Two things use that:
  1. *Publishing* gives new blobs to the node beside the writer as well as
     to the origin. Decision 4 holds as briefed. The coordinator signs
     when the origin has everything, and the second trip is saved.
  2. *Handing over by name* leaves the origin and the coordinator's
     signature out. The name of a file's list of blocks says which bytes
     are meant (decision 1), so a name passed from one program to another
     is enough to read the file from whoever has it.
- **Why not sign first and upload later?** That would give the short wait
  to published versions too, and break the promise that a version, once
  signed, can be read. The writer's machine could be switched off with
  the only copy. Those who can live without the promise say so by handing
  over instead of publishing.
- **What handing over gives up:** the file is in no version, nobody vouches
  for it but whoever passed on the name, and it lasts as long as a cache
  keeps it. It is an error to need it later and not have published it,
  and the message to a reader says so.
- **What it does not give up:** every byte is checked against its name, on
  every node, as always. No message between nodes is new.
- **What it still needed when it was built:** the coordinator, as the
  directory of who has which block. Since C16, nodes ask each other when
  they cannot reach it.

### C16. Reading must not stop when the main system cannot be reached

- **Brief:** the coordinator is asked for the head before each query and is
  the directory; the origin is the safety net. So a client that can reach
  neither reads nothing, although its neighbours hold what it wants (C3,
  C8).
- **Why it matters:** machines that move, or stand where the line is bad,
  are cut off as a matter of course. They often still reach each other, and
  that is when passing data on is worth most.
- **What only the coordinator could say:** which head is the newest, who
  has which block, and where the others listen. The last two are facts
  anyone can tell: a wrong answer costs time, because every block is
  checked against its name. For the first, the signature vouches for a
  head whoever shows it. What nobody else can say is that there is *no
  newer one*.
- **Built (7.10):** each node keeps the newest head with its catalog and
  everybody's address ready, on disk too. When the coordinator does not
  answer, it asks its neighbours who has a block, and compares heads with
  them. When the coordinator is back, it has the last word again.
- **What a reader is told.** Until now, no question asked at `/latest` was
  answered on a version older than the newest accepted one (Q10). That
  promise is kept: `/latest` then says that it cannot tell, and which
  version can still be read by its number. The operator of a node can
  choose to go on instead (`--keep-reading`), and those answers are
  marked. The choice is made per node, because it depends on the reader:
  for a robot's map an old version is better than none, for a report it is
  not.
- **What was not built: making new versions meanwhile.** Two groups that
  cannot reach each other could each make a version 8. Settling that needs
  agreement among nodes or a way to merge, and the brief leaves
  multi-writer consensus out. What is made in the field can be handed over
  (C15) and published later.
- **No message is new.** A node of version 0.1.0 closes the connection when
  it meets a message it does not know. So neighbours are asked with the
  messages the coordinator is asked with (`WhoHas`, `GetHead`). A 0.1.0
  node does not answer them and counts as one out of reach. The address
  book has two new requests, which an older one refuses in peace (C12).
- **What it costs.** While all is well: a node nobody reads from asks the
  coordinator for the head every ten seconds, every node asks the address book
  for everybody every 30 seconds, and each fetches the catalog of every new
  version, whether it is read or not. While cut off, each question goes to
  every neighbour (to 128 of them at most), where the directory took one. For
  the groups this is meant for, that is nothing. For hundreds of nodes a
  directory among the nodes would be the next step.
- **What remains one machine:** the origin's only copy of a file that no
  node has read, and the signing key.

---

## 2. Open questions (I picked a default for each so work could continue)

| # | Question | Default I built |
|---|----------|-----------------|
| Q1 | **Who answers the pre-query head check?** The brief lists three conversations and none is "client asks coordinator for the head". | The coordinator answers (it is the only party that can say what is newest). This is a fourth conversation. |
| Q2 | **How does new data reach the origin before a write is accepted?** The origin must hold every chunk of a retained version, and the coordinator must not touch chunk data. | Writer uploads the new chunk and manifest to the origin; the coordinator asks the origin "do you hold manifest M and everything it lists?" and signs the head only on yes. Two more conversations. |
| Q3 | **What is one chunk?** | One column of one row group (default 16,384 rows). A query fetches only the columns it reads, and a one-value change rewrites one small chunk. |
| Q4 | **What exactly is the baseline?** | Same clients, same cache budget, same queries, peer sharing off: fetch only from the origin, no directory, no gossip. Local caching stays on. |
| Q5 | **Is the manifest's min/max trusted?** Chunk bytes are checked against their name, but min/max are just numbers the writer typed, and a wrong one silently drops rows from answers. | The origin recomputes row count and min/max of every new chunk before it confirms a write. Clients trust the signed head for this. |
| Q6 | **Does a cold start count?** The median depends on whether a client's first, empty-cache queries are included. | Yes, every query from the moment a client joins is counted. |
| Q7 | **Simulation parameters.** The N at which the baseline bends is set by the origin's bandwidth relative to demand — an input, not a finding. | Listed in section 9. The origin is sized so it saturates inside the tested range; sensitivity runs vary it. |
| Q8 | **Formal verification of the core.** The tool for it is not settled. | The core crate follows generic "easy to port and verify" rules (section 10). Tell me what the chosen tool requires and I will adjust. |
| Q9 | **Several clients wanting the same not-yet-shared chunk at once** all fall through to the origin (nobody has it yet). | As briefed in every experiment arm. **Built since for `chorusdb` (C10):** the directory tracks who is fetching. Measured in the scale test before that: with 500 clients joining within 30 s and a far origin, 0.6% of questions (all in the first minute) take more than 5 s and make up 63% of all waiting. |
| Q10 | **May an answer be a little out of date?** Today no question asked after a change is accepted is answered on the old version, and the price is one round trip to the coordinator before every question (C3). | Never out of date: the blocking check, as briefed. While the coordinator cannot be reached, no answer from `/latest`, or, where a node's operator chose so, the newest version known, marked as unconfirmed (C16). |

---

## 3. What is being tested

Hypothesis: a read-heavy analytics database can get faster, not slower, as more
clients join, because every client adds storage, bandwidth and compute.

Deliverable: one chart — median query time against number of clients
(1, 2, 5, 10, 20, 50), swarm against an origin-only baseline. **Pass:** the
swarm line stays flat or falls while the baseline rises.

In scope: read-heavy analytics, small infrequent changes, cooperative nodes,
one machine. Out of scope: multi-writer consensus, real internet peers and NAT,
private data and access control, full SQL, sharing computed results, browsers.

---

## 4. Shape of the system

```
                       tiny messages                    tiny messages
        ┌───────────┐  head? / who has X? / I have X  ┌─────────────┐
        │  Client   │ ───────────────────────────────▶│ Coordinator │
        │           │◀─────────────────────────────── │  signs head │
        │  cache    │                                 │  directory  │
        │  = seed   │                                 └──────┬──────┘
        │  queries  │                                        │ "do you hold
        │  run here │      bulk: send X                      │  manifest M?"
        │           │◀──────────────────────┐         ┌──────▼──────┐
        └─────┬─────┘                       └─────────│   Origin    │
              │  ▲                    (only when no   │ every chunk │
   bulk:      │  │ tiny:               peer has X)    │ safety net  │
   send X     ▼  │ head is vN                         └─────────────┘
        ┌────────┴──┐
        │  Client   │   ... every client is the same
        └───────────┘
```

- **Origin** holds every chunk and manifest. It answers "send X" and accepts
  uploads from writers. It never initiates anything.
- **Coordinator** holds the signing key and two small tables: the current head,
  and chunk name → set of clients that say they hold it. It never sees chunk
  bytes.
- **Client** plans and runs queries on its own CPU, keeps a byte-budgeted cache,
  serves anything in that cache to any other client, and tells the directory
  what it holds.

---

## 5. Data model (the trusted core, crate `chorusdb-core`)

Three kinds of object. Two are immutable and named by their BLAKE3 hash; one is
mutable and signed.

### 5.1 Chunk — one column of one row group

```
"SWC1" | type:u8 (0=i64 1=f64 2=str) | rows:u32 | payload
  i64 : rows × 8 bytes, little-endian
  f64 : rows × 8 bytes, little-endian IEEE-754, NaN forbidden
  str : dict_count:u32 | dict_count × (len:u32 | utf-8)   strictly ascending
        rows × code (1, 2 or 4 bytes chosen by dict_count), each < dict_count
```

- Name = BLAKE3(bytes). Decoding is only possible from a `VerifiedBlob`, a type
  that can only be constructed by checking bytes against a name, so
  "verify before use" is enforced by the compiler, not by convention.
- Decoding is strict: wrong magic, wrong length, trailing bytes, NaN, bad
  UTF-8, unsorted dictionary or out-of-range code are all errors.
- No compression (out of scope; it would shrink everything by a constant and
  not change the shape of the result).

### 5.2 Manifest — the table at one version

```
"SWM1" | column_count:u16 | columns × (name_len:u16 | name | type:u8)
       | group_count:u32
       | groups × ( rows:u32 | columns × ( chunk name:32 | bytes:u32 | min | max ) )
```

- Name = BLAKE3(bytes), so a manifest is fetched and verified exactly like a
  chunk — there is no separate manifest protocol.
- `min`/`max` let a client skip a row group without fetching anything.
  `bytes` lets it budget before downloading.
- A change is `with_replaced_chunk(group, column, new_entry)`: a new manifest
  that differs in one entry. Every other entry is reused byte for byte.
- The skip rule `range_may_match(min, max, op, value)` lives in the core
  because a wrong skip is a wrong answer. Its contract: it returns `false`
  only if *no* value in `[min, max]` can satisfy the comparison.

### 5.3 Head — the one mutable thing

```
signed bytes: "SWH1" | version:u64 | manifest name:32        (44 bytes)
on the wire : version:u64 | manifest name:32 | Ed25519 signature:64   (104 bytes)
```

- `adopt(current, candidate, coordinator_key)` — a client moves to a candidate
  only if the signature is valid and the version is strictly higher. Versions
  never go backwards. The same version with a different manifest is reported as
  a conflict (proof the coordinator signed two things) and ignored.
- `commit(current, base_version, new_manifest)` — the coordinator's rule: accept
  only if `base_version == current.version`; the new head is `version + 1`.

### 5.4 Chain of trust

```
coordinator's public key ─▶ head signature ─▶ manifest name ─▶ manifest bytes
                                                             ─▶ chunk names ─▶ chunk bytes
```

A client that knows only the coordinator's public key can check everything it
receives, whoever sent it.

The head does not say *who asked* for a version. That is checked before
the coordinator signs (7.7) and is not something a reader can check.

### 5.5 Files served as blocks (MVP milestone 1, `chorusdb-core::files`)

For data served to DuckDB or Polars (C7, C9) the head names a **catalog**
instead of a table manifest:

```
catalog   = "SWD1" | file count | per file: path, length, name of its file list
file list = "SWF1" | file length | block size | block names, in order
block     = up to `block size` bytes of the file, as they are
```

- A file is opaque. Blocks are 1 MiB (the reads DuckDB and Polars make are
  0.2 to 2 MB); the last block of a file is shorter.
- Paths are checked when a catalog is built and again when it is decoded:
  no empty, `.` or `..` segments, no backslashes or control characters,
  strictly ascending order.
- `FileList::blocks_for(first, last)` says which blocks hold a byte range;
  `check_block` says a verified blob is the block the list expects at that
  place (right name, right length).
- The chain of trust is one link longer than for tables: key → head →
  catalog → file list → block.
- A node in file mode (`ClientConfig::tables = false`) treats catalogs,
  file lists and blocks alike: blobs it fetches, verifies, keeps and offers
  to other nodes. Only the reader beside the door decodes them
  (`crates/chorusdb/src/reader.rs`).
- The door is HTTP on the reader's own machine
  (`crates/chorusdb/src/http.rs`): `/v/<version>/<path>` for a fixed
  version, `/latest/<path>` for the current one (the node asks the
  coordinator first: the pull check of decision 5). A file's tag (`ETag`)
  is the name of its file list. A read that names a tag is served from
  that exact file list, which is how a question that began on one version
  of a file finishes on it.
- On disk (`crates/chorusdb/src/disk.rs`) a block is one file named by its
  hash, `<folder>/<first 2 hex digits>/<64 hex digits>`, written under a
  temporary name and renamed, and checked against its name every time it
  is read. A block that fails the check is deleted and fetched again. The
  serving program's folder also holds its key, the newest signed head and
  the address book.

---

## 6. Conversations

The brief's three, plus the ones it implies (marked +).

| Between | Message | Size | Purpose |
|---------|---------|------|---------|
| client → coordinator | `Join` → `Welcome{head, peers}` + | tiny | learn the head and some peers for gossip |
| client → coordinator | `GetHead` → `HeadIs{head}` + | tiny | pull check before each query (Q1) |
| client → coordinator | `WhoHas{names}` → `Holders{name, replica count, up to 8 holders}` | tiny | directory lookup |
| client → coordinator | `Have{names}`, `Dropped{names}` + | tiny | advertise cache contents |
| client ↔ client, client → origin | `Get{name}` → `Blob{name, bytes}` or `Missing{name}` | bulk | the only bulk transfer |
| client → origin | `GetIfIdle{name}` → `Blob`, `Missing` or `Busy{name, retry after}` + | bulk or tiny | revised swarm only (C1): fetch from the origin unless it is busy |
| client ↔ client | `HeadAnnounce{head}` | tiny | gossip push |
| client ↔ client | `WhoHas{names}` → `Holders{name, itself or nobody}`; `GetHead` → `HeadIs{head}` + | tiny | `chorusdb` only, while the coordinator cannot be reached (C16): each client answers for itself |
| client → origin | `Put{bytes, by}` → `Stored{name}` or `NotAllowed{why}` + | bulk | writer hands new data to the safety net (Q2). `by` is the writer's key and signature (7.7); absent in the experiments |
| client → coordinator | `Commit{base version, manifest, by}` → `Committed{head}` / `Stale{head}` / `Rejected` / `NotAllowed{why}` + | tiny | optimistic write, signed by the writer (7.7) |
| coordinator → origin | `Confirm{manifest}` → `Confirmed{ok}` + | tiny | durability check before signing (Q2); for files, the origin checks the catalog, every file list and every block it names |
| client → coordinator | `WhoHas{names}` → `Sources{name, holders, clients still fetching it}` + | tiny | `chorusdb` only (C10): the directory also names who is fetching |
| writer → origin | `Check{names}` → `Lacking{names}` + | tiny | `chorusdb publish`: which blocks does the origin not hold yet? Only those are sent |
| writer → origin | `Get{catalog of the current version}` (the ordinary block request) | small | `chorusdb add`, `replace`, `rm`, `ls`: a change to named files is made on the current list of files, which the writer does not have |
| node → serving program | register `port` → `id`; resolve `id` → address + | tiny | the address book (C12). Not a node message: a separate, fixed-format exchange on the coordinator's port |
| node → serving program | note → a short text + | tiny | the web address a swarm's files are read from, if they stay at one (C14), and whether to ask first and to sign in there. Same exchange as the address book |
| node → serving program | everyone → each node's `id` and address + | tiny | so that nodes find each other without the address book later (C16). Same exchange |
| node → node | here `id`, `port` → yes or no + | tiny | "this is where I listen", said before the first message on a connection while the address book cannot be asked (C16). Same exchange, on the node's own port |
| program → node on its machine | HTTP `PUT` of a file or of one blob → where to read it + | bulk | C15 only, never between machines: what was just made here is offered to other nodes from here |
| node → web address | HTTP `GET` with `Range: bytes=a-b` → those bytes + | bulk | C14 only: a block of a file, fetched where the file already lies instead of from the origin. Signed, if it is a private bucket (7.8) |
| indexer → web address | HTTP `GET` of a whole file; a list request in the form S3 uses + | bulk | C14 only: `chorusdb index` reads each file once to work out its list of blocks |
| node → origin | `GetIfIdle` for a block of a file → `Busy`, or `Missing` ("not here: fetch it at the address") + | tiny | C14 only, and only where the operator said what the address can send: the origin counts what nodes fetch there and answers "busy" in the address's stead. No new message: the two answers already existed |

There are no invalidation messages. `Dropped` only tells the directory that a
client no longer offers a chunk; a stale directory entry is harmless because
the asked client answers `Missing` and the requester moves on.

---

## 7. Client behaviour

### 7.1 One query, start to finish

```
1. GetHead ───────────────▶ coordinator        (pull; one tiny round trip)
2. verify signature; if newer, fetch the new manifest (it is just a blob)
3. PLAN on that one manifest: drop row groups whose min/max cannot match,
   list the chunks of the columns the query reads
4. pin the chunks already cached; for the rest:
     WhoHas ─────────────▶ directory            (swarm only)
     Get ────────────────▶ a peer that has it, else the origin
                           (revised swarm: the origin while it is idle,
                            else a peer; see 7.2)
     verify each arriving chunk against its name; cache it; advertise it
5. RUN the query locally over the pinned chunks, in manifest order
6. unpin; trim the cache back to its budget
```

**One version per query.** The version is fixed at step 2. The plan, every chunk
name and therefore every byte the query reads come from that one manifest. If a
newer head arrives mid-query the query finishes on the version it started
with; its chunks are pinned, so they cannot be evicted under it.

### 7.2 Fetching

- At most 6 transfers in flight per client, at most 2 from any one peer.
- A blob that fails verification is treated like `Missing` from that source.
- No timeouts: nodes are cooperative and always answer. (A real deployment
  needs failure detection.)

**Source choice as briefed** (`SourcePolicy::PeersFirst`): among peers the
directory named, the one this client is currently asking least (ties broken by
seeded random). The origin is used only when the list is empty or every listed
peer answered `Missing`.

**Source choice in the revised swarm** (`SourcePolicy::OriginWhileIdle`, built
after experiment A, see C1):

1. The client sends `WhoHas` to the directory and `GetIfIdle` to the origin at
   the same moment. A blob the origin can send at once does not wait for the
   directory's answer.
2. The origin keeps a running estimate of its upload backlog, per client:
   every blob it agrees to send adds its size to that client's queue, and the
   queues drain together at the origin's upload rate. While what it owes to
   *other* clients would take longer than 60 ms to send, the origin answers
   `GetIfIdle` with `Busy{retry after}` instead of the blob. A client's own
   queue never counts against it: it would wait behind its own requests at
   any source. The origin decides because only the origin sees all of its
   demand. The estimate is the origin's own bookkeeping: it is told its
   upload rate as configuration and does not observe the network.
3. A refused client fetches that blob from a peer the directory named (chosen
   as above). It sends the origin no further `GetIfIdle` for the time the
   origin named or its own back-off, whichever is longer. The back-off is
   100 ms after the first refusal and doubles with each further refusal in a
   row, up to 3.2 s. After the wait the client tries the origin with one
   request at a time; the first one served clears the back-off.
4. If no peer has the blob, the client sends the origin a plain `Get`, which
   the origin never refuses. The origin is still the safety net.

The 60 ms threshold is a setting: how long a request may wait behind other
clients' transfers at the origin before a peer is the better bet. For scale,
one peer needs about 40 ms to send one 100 KB chunk at 20 Mbit/s. Experiment A
varies it (30 ms and 200 ms).

**One rule for the source** (`SourcePolicy::Soonest`, built after the
second run, see C1). It replaces both orders above with one question: which
source is expected to deliver this blob soonest?

1. **What a client learns.** It times every fetch. For each source it has
   used it fits a line through those timings (`crates/node/src/speed.rs`):
   `delivery time = latency + bytes on order / rate`, where "bytes on order"
   is everything this client had asked of that source when it sent the
   request, the new blob included. Recent fetches count for more (each
   observation keeps 85% of its weight when a newer one arrives). A refusal
   or "not found" is an observation with zero bytes: it shows the round trip
   alone. All clients' timings together give the same line for "a client I
   have not asked yet".
2. **After the directory has answered.** Each listed holder and the origin
   get an expected delivery time from their line, counting what is already
   on order there. The request goes to the soonest. The limit of 2 requests
   per peer stays; if the soonest source is a peer already at that limit,
   the request waits for it and is not sent to a slower one. The origin is
   asked with `GetIfIdle`, so its `Busy` answer and the client's back-off
   work exactly as in the revised swarm.
3. **Before the directory has answered.** The origin is asked at once only
   if that is expected to be sooner than waiting:
   `expect(origin) <= time until the answer + hit × expect(a client) +
   (1 − hit) × expect(origin)`, where `hit` is the share of this client's
   recent lookups that named at least one holder, and the time until the
   answer is this client's smoothed lookup time less what has already
   passed.
4. **Starting out.** A source never asked is expected to take zero time, so
   it gets tried; an unasked client is expected to do as well as the average
   client so far.
5. If no client has the blob, a plain `Get` to the origin, as before.

It is a pure function of what the client has seen: no clock of its own, no
randomness beyond the seeded shuffle of the holder list. Settings: the 85%
above, and the same 60 ms and back-off as the revised swarm.

Not built: a peer cannot say `Busy`; a client does not ask two sources for
the same blob at once (see C1, "hedging"). A client asked with either
message serves the blob if it has it.

### 7.3 Cache = seed

Every verified chunk goes in the cache, is advertised to the directory at once
(`Announce::EachChunk`, the default; see below), and is served to any client
that asks. Eviction runs when the cache is over
budget and never touches a chunk pinned by a running query.

Eviction order as briefed (`EvictionPolicy::ReplicationFirst`):

1. chunks the client's current version no longer references;
2. well-replicated chunks — at least 3 other clients known to hold it — least
   recently used first;
3. everything else, least recently used first.

"Known to hold it" is what the directory said when the chunk was fetched, plus
one for every *distinct* peer this client has since served it to. It is cheap
and slightly stale.

Variant (`EvictionPolicy::Lru`, see C2): step 1, then plain least recently used.
The baseline always uses this variant because it has no replica information.
The revised swarm and the soonest-source swarm use it too.

**Reporting to the directory in batches** (`Announce::Batched { within }`,
built after the scale test, see C8; off by default). A client keeps the set
of chunks it has stored or evicted since its last report. It reports when
the question it is answering ends, or `within` after the first unreported
chunk, whichever comes first: one `Have` with the chunks it now holds and
one `Dropped` with those it no longer holds. Until then the directory lags:
it does not yet offer a chunk just fetched, and may still name a client for
a chunk just evicted (that client answers `Missing` and the asker tries the
next source). Manifests and the two blobs of a write are still announced at
once, because a new version should spread without delay. Measured with
`within` at 100 ms: query time unchanged at every size up to 500 clients,
3.6 to 9.5 times fewer messages at the coordinator. With no limit (one
report per question) the start of a 500-client run suffers badly; see
`RESULTS.md`.

### 7.4 Head sync

- **Pull:** before every query (step 1 above).
- **Push:** when a client adopts a newer head from anyone, it sends
  `HeadAnnounce` to 3 random peers it knows. A receiver that already has that
  version or newer ignores it; otherwise it adopts, forwards, and starts
  fetching the new manifest so its next query does not wait for it.

With a blocking pull, gossip is an optimisation (the manifest is already there
when the next query starts), not the freshness guarantee. See C3.

`chorusdb` also pulls when nobody has asked for ten seconds, and keeps the
catalog of the newest head: see 7.10.

### 7.5 Writing one value

```
1. pull the head; fetch the manifest and the one chunk that holds the row
2. decode, change the value, encode  ─▶ new chunk, new name
3. new manifest = old manifest with that one entry replaced
4. Put chunk, Put manifest ─────────▶ origin        (waits for both Stored)
5. Commit{base version, manifest} ──▶ coordinator
        coordinator ── Confirm ────▶ origin  (origin re-derives stats of new chunks)
        coordinator signs head v+1, or answers Stale if someone else got there first
6. on Committed: adopt, cache and advertise the new chunk, gossip the head
   on Stale: adopt the newer head and redo from step 1
```

### 7.6 Changing named files (`chorusdb add`, `replace`, `rm`)

The same shape one level up: files in a version's list of files (the
catalog) in place of values in a chunk.

```
1. GetHead ─────────────────────────▶ coordinator   (check the signature)
2. Get{the catalog that head names} ─▶ origin        (check it against its name)
3. next catalog = that catalog with the named files added, replaced, removed
   (chorusdb-core: Catalog::apply; refuses to add what is there, or to
    replace or remove what is not; nothing else is touched)
4. Check{blocks, file lists, next catalog} ▶ origin ; Put what it lacks
5. Commit{base version, next catalog} ─▶ coordinator
6. on Committed: done
   on Stale{newer head}: fetch its catalog. If every named path holds
   the same thing there as in the version the change was made on
   (chorusdb-core: first_conflict), go to step 3 on the newer catalog.
   If not, stop: refused, naming the file. Nothing has changed.
```

Why retrying is safe: a change only says something about the paths it
names. If the other writer left those alone, making the change on their
version gives the same files at those paths as it would have before, and
keeps everything they did. The test in `chorusdb-core` tries every pair of
small versions for this.

Why a whole folder is not retried: a folder says something about every
path (those it lacks are to go), so publishing it over a version it has
not seen would undo the other writer's work. It is refused, and the
person runs it again knowing that.

Cost of losing the race: one catalog (a few hundred bytes) was sent for
nothing; blocks and file lists are not sent twice.

### 7.7 Who may change a swarm (writer keys)

The function: one command can replace or remove a file for every reader,
so the swarm must be able to refuse a stranger, and say afterwards who
asked for what. Reading is left open.

```
signed by the writer, for an upload:  "SWU1" | swarm key:32 | block name:32             (68 bytes)
signed by the writer, for a commit :  "SWC1" | swarm key:32 | base version:u64 | manifest name:32   (76 bytes)
on the wire, beside the request    :  writer's public key:32 | Ed25519 signature:64      (96 bytes)
```

- **The rule is in the trusted core** (`chorusdb-core::writer`):
  `may_upload(writers, swarm, name, proof)` and
  `may_commit(writers, swarm, base, manifest, proof)`. `writers` is
  either `Anyone` or a list of public keys. With a list, a request is
  allowed only if it carries a proof, the key is on the list, and the
  signature is valid for exactly these bytes. The list is looked at
  before the signature, so a stranger costs a set lookup, not a
  signature check.
- **A proof is good for one request in one swarm.** The swarm's key and
  the request are in the signed bytes, and each kind of signature starts
  with its own four bytes, so an upload proof is not a commit proof and
  neither is a head signature. Sending a request again changes nothing:
  a block is stored once, and a base version is current at most once.
- **The origin** works out a block's name from the bytes it received,
  then asks `may_upload`. Refused: nothing is stored, the writer is
  told why. A stranger cannot fill the disk.
- **The coordinator** asks `may_commit` when a commit arrives, before
  the staleness check and before asking the origin anything, and asks
  the list once more at the moment of signing. A writer taken off the
  list while the origin was answering gets no head.
- **The list is the operator's**, a plain text file in the store folder
  (`writers`), changed with `chorusdb allow` and `deny` and followed by
  the running program within a second. No list means nobody: closed is
  the default. `chorusdb serve --open` means `Anyone`.
- **The version made at start comes from the operator**, who started
  the program on a folder and owns the store. It needs no writer key.
- **Who asked for each version** is written to `<store>/history` when
  the head is saved. It is the serving machine's own record. The head
  does not carry it, so readers cannot check it.
- **Unsigned requests are encoded exactly as before** (a signed one has
  its own tag), so every experiment, where nobody signs and the rule is
  `Anyone`, reproduces byte for byte.

Not covered: `Check`, `Get`, registering as a node and reporting what a
node holds are all still open. See `SECURITY.md`.

### 7.8 Files that stay at a web address (`serve --source`, `chorusdb index`)

The second way to run a swarm (C14). Everything above still applies; this
is what differs.

- **The serving program holds lists and no blocks.** Started with
  `--source https://host/folder/` (or `http://`), it writes the address to
  `<store>/source`, so later starts need no option. A fresh store starts
  at version 1 with no files. The origin runs with "blocks elsewhere":
  to confirm a catalog it needs every file's list, and each list must
  cover the file's stated length. It is not asked about blocks.
- **`chorusdb index` makes a version without moving data.** It reads
  each file once at the address, four at a time, cuts it into the same
  1 MiB blocks `publish` would, keeps only the names, and sends the lists
  and the catalog through the ordinary writer path (signed, optimistic
  concurrency, 7.5 to 7.7). `--all` asks the address for its list of
  files in the form S3 uses; without it the paths are named. A named
  path that already has the same content is left alone.
- **A node learns the address from the serving program** when it joins
  (the "note" in section 6), or is told with `--source`.
- **The client is not changed.** It still sends `Get` to the origin for
  a block nobody else has. A layer between the client and the network
  (`chorusdb::source`) takes those requests, and for a block whose file
  it knows, asks the web address for exactly that block's bytes instead:
  one HTTP request with a byte range, on a small pool of connections
  that are kept open. What comes back is checked against the block's
  name before the client sees it, and handed over as if the origin had
  sent it. A block of the wrong content is handed over as "the origin
  does not have it", so the client's own rules for giving up apply.
- **Where a block lies** is remembered as (file, offset, length) when a
  reader opens a file. The same block can lie in several files; up to
  four places are tried, newest first.
- **Requests that fail for a moment are tried again** (three tries,
  pauses of 0.2 s and 1 s) for network errors and the answers a busy
  server gives. A file that is gone or has changed is not tried again.
- **Other nodes are still asked first.** Only the last-resort source
  changed. A block read from the address by one node is served to the
  others exactly like a block read from an origin.
- **"Busy" comes from the origin, for the address** (only when the
  serving program was started with `--source-mbit`; it then tells every
  node that joins to ask first). The client asks the origin in two ways,
  as it always has: `GetIfIdle`, "send it if you are not busy", when it
  could also get the block from another node, and `Get` when nobody else
  can have it. In this layer a `GetIfIdle` for a block goes to the
  origin first. The origin applies the rule of 7.2 with the address's
  capacity in place of its own link, and answers `Busy`, which the
  client is handed and acts on as always, or `Missing`: "not here". Only
  then is the block fetched at the address. A `Get` is fetched at once,
  and sent to the origin as well so that the block is counted. The
  origin counts one block's worth of sending per request, as if it had
  sent the block itself. Its "not here" for a block never reaches the
  client, which would take it to mean the block cannot be had.
- **If the origin cannot be reached, or does not answer such a question
  within 3 seconds,** every block that waits for an answer is fetched at
  the address without one, and for 30 s nobody asks. The address may well
  still answer. Only the question is given 3 seconds: a block on its way
  from the address has the time it needs.
- **What has no place at the address comes from the origin or a
  neighbour.** That is so for lists and catalogs, and for the blocks of a
  file that was handed over (7.9). The layer tells the client which
  requests are answered from elsewhere (`Net::elsewhere`). All others go to
  the origin itself, and are given up on when that cannot be reached.
- **`https://` is TLS by a library, checked the way the machine checks.**
  The reader (`chorusdb::web`) wraps the connection with `rustls`: TLS
  1.2 or 1.3, HTTP/1.1 inside, one handshake per kept-open connection.
  The server must show a certificate for the host in the address that
  leads back to an authority in the machine's list, or in the file
  `SSL_CERT_FILE` names. There is no option to skip the check, and a
  server that fails it is sent no request. Such a failure is not tried
  again: it will not pass a moment later.
- **A private bucket is read with each machine's own key**
  (`chorusdb::sign_in`). The key cannot travel with the address, which
  the serving program hands to anyone who asks. So the note says only
  that signing in is needed, and for which region; a node that knows
  nothing of these lines passes over them. The node takes the key from
  where S3 tools keep it, and only if it was started with `--sign-in`:
  the address is the swarm's choice, the key is the machine's, and the
  person at the machine puts the two together. Each request is signed on
  its own (AWS Signature Version 4: the path, the query, the host, the
  range and the time) and sent in exactly the spelling that was signed.
  A key kept in a file is read again for every request, a few
  microseconds beside a block of 1 MiB, so a renewed one is used at once.
  SHA-256 and HMAC come from the TLS library through its public
  interface, so this brought no new dependency. A refusal that is about
  the key is not tried again, and is told in the bucket's own word.
- **A node that cannot read the address still reads from other nodes.**
  One machine may not trust a certificate, or have no route to the
  address, while its neighbours do. So when the origin's answer for a
  block is "cannot supply it" (which is how this layer hands over a
  failed fetch), the client no longer gives the block up at once. It
  asks the origin no more for that block, tries the clients the
  directory names as holding or fetching it, and gives up when none is
  left. With no such client the block is given up as before, with the
  reason. The same now holds in an ordinary swarm for a block of a
  version the origin no longer keeps and a client still has. A client that
  can only wait for another one's fetch tells whoever asks it for the block
  that it does not have it. Otherwise several could wait for each other in
  a circle for a block that nobody has.
- **`publish`, `add` and `replace` are refused** on such a swarm, with a
  line that says to put the file at the address and run `index`. `rm`
  and `ls` work: they only touch lists.
- **The status page** names the address, counts the bytes fetched from
  it, the blocks it could not supply, and shows the last problem there.

### 7.9 Files made on a node's own machine (`chorusdb hand`)

Why: C15. A program on the machine gives a file, or single blobs, to the
node there. (`chorusdb::http` takes them, `chorusdb::hand` sends them.)

- **`PUT /hand/<name>`, a file.** The door cuts the body into 1 MiB blocks
  as `publish` would, and hands each to the client as it comes in
  (`Local::Keep`), so a large file is never held in memory whole. Then the
  file's list of blocks. The client stores each like a blob it fetched and
  sends the directory `Have`. The answer is `/file/<name of the list>/…`.
- **`PUT /block/<name>`, one blob.** For a publisher. It is kept only if
  its bytes have that name. The publisher sends each blob here just before
  it sends it to the origin, and waits until the node has the last one
  before it asks for the new version, so that the directory usually names
  this node by the time anyone hears of the version. (If it does not yet,
  a reader goes to the origin, as before.) The sending is done on a thread
  of its own. If the node fails, or keeps the publish waiting for 20
  seconds in all, it is given no more and the publish goes on without it.
- **`GET /file/<name>/…`** reads a file by the name of its list, on any
  node: the list is fetched and checked like any blob, then the blocks it
  names. No head and no catalog are involved, so the coordinator is asked
  only who has the blobs.
- **Whether the node is of the right swarm is asked on each connection,**
  before anything else is sent on it (`GET /hand`). A publish can last long
  enough for another node to be started in the first one's place.
- **"Taken" means that all of it is there.** What readers are using cannot
  be evicted, so a file that was just taken in may have to go at once. When
  the coordinator has answered (see below), the node checks that it still
  has the list and every block. If not, the answer is 503.
- **What is refused:** anything but a regular file, and anything whose real
  place is in a store's folder, since the swarm's key lies there. The
  program and the Python helper apply the same rule before they send.
- **The answer to a hand-over waits for the coordinator.** The node asks
  it for the head, which it sends after the `Have`s on the same
  connection. The coordinator takes messages in the order they were sent,
  so its reply shows that the directory is up to date. Whoever is given
  the address can use it at once.
- **Half the cache is the most** for one file, and for one publish. What is
  handed over is evicted like anything else, least recently used first,
  and one file should not drive out everything the node had.
- **Only from this machine:** the sender's address must be a loopback
  address or the very address the node was reached at, and the `Host` it names must be `localhost` or a number (a web
  page can make its own host name lead to 127.0.0.1). A page that names
  the number itself is stopped by its browser: before a `PUT` to another
  site it sends `OPTIONS`, and the door answers 405.
- **When nobody has it:** the directory names no one, the origin says
  `Missing`, the neighbours are asked once themselves (one of them may be
  cut off, and then the directory knows nothing of what it holds), and the
  reader gets 404 with the reason. While the coordinator and the origin
  cannot be reached, the neighbours are all there is to ask, and the
  answer is 503: somebody out of reach may have it.

### 7.10 Without the coordinator

Why: C16. This is for `chorusdb` (`ClientConfig::deadlines` without
`tables`). The clients of the experiments stop when the coordinator does.

**Getting ready, while it is there.**

- A client that has heard no head for five seconds pulls one, every ten
  seconds. One second after a new head it fetches that version's catalog,
  and keeps it from being evicted (unless it would fill more than a quarter
  of the cache). The file lists and blocks are not fetched ahead. A catalog
  that large may be gone when it is needed. So the program names a version
  the coordinator has not confirmed only once it has the catalog, from its
  memory, the cache or a neighbour.
- The program asks the address book for everybody, 1, 2, 4, 8 and 16
  seconds after it joined and then every 30 seconds.
- Heads and addresses are written to the cache folder (`heads`, `swarm`;
  see `crates/chorusdb/src/kept.rs`). A head is written before the client
  answers anyone with it.

**What counts as confirmed.** Only the very head the coordinator has named
in answer to a question asked for that reader. What the client does with
a head that is older than one it knows, or another one with the same
number, depends on where it has its own from:

- It *goes by* a head if the coordinator has named it, if it was started
  with it while the coordinator was out, or if it has told a reader of it.
  It does not go back from that one. The coordinator must have forgotten
  it: its folder was put back to an older state. The client then confirms
  nothing. A reader gets an error that names both versions, or, with
  `--keep-reading`, the version the client goes by, not confirmed.
- A head it has only heard of from neighbours, or found in its cache folder,
  counts less than the coordinator's word. It is dropped, and not taken
  from a neighbour again.

A restart settles it: a client that finds the coordinator there goes by the
first head that one names, whatever is in its cache folder.

**Noticing.** If a connection is refused or closed, at once. If nothing is
answered, 3 seconds after the oldest unanswered question, unless anything
else was heard from the coordinator since. A slow origin is given its time:
only if it has been quiet for a second is the coordinator asked whether it
is there. If the coordinator is, a request the origin has not answered
with a single byte for 30 seconds counts as lost and is sent again.

**While cut off:**

- *Knocking.* Every 2 seconds the client asks the coordinator and the
  origin again. If the last knock was not answered it gives up the old
  connection first, unless that opened less than 15 seconds ago: over a
  slow link an answer on a new connection takes about six round trips, and
  whoever starts anew every 2 seconds never gets one. It greets up to 16
  neighbours it has not heard from and 3 of the others.
- *Which version.* A greeting shows the newest signed head the client has
  seen and asks for the neighbour's. Each moves up to the newer one if the
  signature holds, and tells the other if its own is newer. A client
  answers readers with the newest head **whose catalog it holds**: a head
  alone is of no use to them. If it holds none yet (it has only just
  joined), it names no version until a neighbour has given it one: 503,
  after 3 seconds. It never answers with an older one than before, not
  even after a restart (`Client::knowing`).
- *Who has it.* `WhoHas` goes to all neighbours at once. The first to say
  yes is asked for the blob, and later ones count as further sources. An
  answer counts only for the neighbour that gave it. One that has not
  answered after 3 seconds is not waited for again until it is heard from.
  If a connection ends with a question on it, the question is asked once
  more.
- *Giving up.* A blob that nobody in reach has is given up on when 3
  seconds have passed since the coordinator was last there: it may only be
  starting again. Before that the neighbours are asked again if their
  answers are older than a second, or if one that had it has gone, but
  three times at most.
- *Neighbours that fail.* One that says yes gets four times the time that
  is to be expected, and between 5 and 20 seconds, longer while bytes come
  in, and two minutes in all. After that, or after wrong bytes, it is not
  asked for 30 seconds.

**When the coordinator is heard from again,** the client sends it the
names of everything it holds, asks it all that is still open, and pulls
the head. Requests on their way to neighbours go on. If the coordinator
had only missed the client, and not the other way round, it says so: a
client it had counted as gone gets a `Welcome` that names the client
itself, and announces what it holds again.

**Starting while it is out.** A node with a cache folder from an earlier run
starts as if it had just been cut off (`Client::carrying_on`). It gives
itself an id from a range the address book never hands out from, at random,
and keeps it: the address book takes it in when the node says where it is.
It listens on the port it had last, and looks for the coordinator where
`--join` says, not where it was last. When the coordinator is first heard
from and shows an *older* head than the folder, it has the last word: its
own folder was put back.

**Addresses.** A node that cannot ask the address book tells every
neighbour where it listens before the first message on a connection. If a
node gets a message from one it has no address for, it closes that
connection, which makes the other introduce itself. The address book also
takes in a node it does not know. Its list may have been lost, or put back
to an older state, and it could not answer that node otherwise. (If it has
given the id to another node by then, both use it, until one of them is
started again.)

---

## 8. Query engine (crate `chorusdb-engine`)

Deliberately tiny. A query is a Rust struct:

```rust
Query { filters: Vec<Filter{column, op, value}>,   // all must hold
        group_by: Option<String>,                  // i64 or string column
        aggs: Vec<Agg{func: Count|Sum|Min|Max|Avg, column}> }
```

- `plan` checks the query against the schema and applies the skip rule.
- `execute` reads only `VerifiedBlob`s, processes row groups in manifest order
  and returns rows sorted by group key, so every client on the same version
  produces a bit-identical result (including floating-point sums). Results
  carry a digest; experiments compare it with a reference answer per version,
  which is how "no query mixes two versions" is checked.
- The synthetic table is sales-like and time-ordered: `order_id, day, region,
  category, customer_id, quantity, unit_price, amount`. Because rows arrive in
  date order, date filters skip most row groups.

---

## 9. Network (crate `chorusdb-net`)

Nodes are plain state machines: they receive a message or a timer and react by
sending messages and setting timers through the `Net` trait. They never touch a
socket or a clock directly, so the same node code runs on both networks.

### 9.1 Simulated network (experiments run here)

- **Deterministic.** One thread, one event queue ordered by (virtual time,
  sequence number), integer arithmetic only, seeded random numbers. Same seed,
  same result, on any machine.
- **Per-node latency.** One-way delay between A and B is `latency(A) +
  latency(B)`.
- **Per-node bandwidth.** Each node has an upload and a download rate. Bulk
  transfers in progress share them max-min fairly (progressive filling): no
  transfer can go faster without slowing one that is already no faster than
  it, so capacity a slow transfer cannot use is handed to the others. Rates
  are recomputed whenever a transfer starts or ends. Messages of 16 KB or less
  do not compete for bandwidth but keep their order between any two nodes.
- **Per-node CPU speed.** Work is really done (chunks really are hashed, queries
  really are executed) but takes zero virtual time; the client then waits for
  `work / cpu speed`, using reference rates of 1.5 GB/s for hashing, 1 GB/s for
  decoding and 100 million values/s for scanning.

Headline parameters for experiment A (`Params::experiment_a` in
`crates/experiments/src/scenario.rs`; why these, and what happens when they
change, is in `docs/RESULTS.md`):

| | upload | download | latency | CPU |
|---|---|---|---|---|
| Origin | 100 Mbit/s | 1 Gbit/s | 10 ms | – |
| Coordinator | 100 Mbit/s | 100 Mbit/s | 10 ms | – |
| Client | 20 Mbit/s | 100 Mbit/s | 5–25 ms | 0.5×–2× |

Table: 2 million rows, 984 chunks, 100 MB. Each client's cache holds 10 MB
(a tenth of the table). Each client runs 200 queries with a mean think time
of 1 s between them.

Simplifications that favour neither side unless noted: no packet loss; no
protocol slow-start; every pair of nodes can connect; clients are no closer to
each other than to the origin (co-located clients would favour the swarm).

### 9.2 Real TCP (end-to-end check, and what `chorusdb` runs on)

Standard library only. Per node: one listening socket, one event-loop thread
that owns the node, one reader thread per incoming connection and one writer
thread per destination (so a large blob never blocks the event loop). A
connection carries one direction: a hello (`"SWT1"`, sender id) and then
length-prefixed frames holding the same message encoding the simulator
prices. Timers use the real clock and `cpu_time` is zero, because the work
took real time.

A node is an **endpoint**: one node in one program (`tcp::start`). A
cluster in one program, as the experiments' check uses, is several
endpoints with a fixed address list. Separate programs find each other
through the address book of C12 (`crates/net/src/registry.rs`).

What happens when a peer is not there:

- a writer that cannot connect or send tries once more on a new
  connection, then drops the message and tells its own node the peer is
  unreachable (`Node::on_unreachable`), at most once a second per peer;
- before each send the writer looks whether the other side has closed the
  connection, because the first send to a closed peer succeeds in TCP;
- a reader whose connection ends tells its node the same;
- the client then asks someone else for what it was waiting for. If it was
  the coordinator that went, it goes on without it (7.10). If it was the
  origin, it waits and tries again.

A link can also go dead without a word: no connection breaks, and nothing
arrives. TCP by itself notices after many minutes. Here the client notices
that a question is not answered and has the connection dropped
(`Net::reset`), so that the next message goes out on a new one. The other
side sees a second connection from the same node, takes the first for dead,
and drops the one it was answering on too.

The sender id in the hello is taken on trust (C12).

The checks:

- `crates/node/tests/tcp_cluster.rs`: an origin, a coordinator and four
  clients on six localhost ports run 160 queries and one write. Every
  answer equals the reference answer for the version it ran on, every
  client ends on the new version, clients fetch chunks from each other,
  and no chunk bytes pass through the coordinator.
- `crates/chorusdb/tests/separate_programs.rs`: the real program started
  as separate processes (`serve`, several `node`, `publish`). Every byte
  read through every node equals the file; a node is killed mid-run and
  nothing fails; a restarted node finds its blocks on disk; a change is
  published while nodes run and the nodes that read the old version still
  answer for it; the serving
  program is stopped and comes back from its folder.
- `examples/orders22/separate.py`: the same with real DuckDB and the 22 Orders-22
  questions.
- `crates/node/tests/chaos.rs`: the real client, coordinator and origin on
  a played network, clock and disk, where programs crash, machines lose
  power, links are slow, go silent or refuse, groups are cut off from each
  other, blocks vanish and some nodes lie. In one run of four the files lie
  in a bucket that a node may not reach, and in one of four the main system
  can be put back to an older state. Every read is checked: the right bytes
  or an error, never an older version than before, none called confirmed
  that the main system did not name while the reader waited, none named
  without its list of files, and an end in good time. When the failures stop,
  everything has to work again. A run follows from one number, so what it
  finds can be repeated. Each test run does 300 of them; 30,000 were run
  for this version.
- `examples/alone/chaos.py`: the same idea with real programs on real TCP,
  with kills, frozen programs and links cut by the firewall.

Not yet tried: machines that are actually far apart. Every test so far
runs the separate programs on one machine.

---

## 10. Rules for the trusted core

`chorusdb-core` is the part meant to be formally verified later.

- `#![no_std]` and `#![forbid(unsafe_code)]`: it cannot do I/O even by accident.
- No async, no threads, no globals, no clocks, no randomness.
- Dependencies: `blake3` and `ed25519-dalek` only. (The TLS library that
  reads `https://` addresses and the XML reader for a bucket's list are
  dependencies of the program crate `chorusdb`, not of the core.)
- Every public function documents **Requires** (what the caller must ensure)
  and **Ensures** (what holds afterwards). Functions return errors instead of
  panicking on bad input.
- Plain data and plain loops; no trait objects, no macros of our own, no
  generics beyond the standard containers.
- Parsers are strict and canonical: one byte string per value, so "same hash"
  and "same content" mean the same thing.

---

## 11. Experiments

**A — scaling.** Fixed mix of 40 query templates with Zipf popularity, recent
data most popular. For N = 1, 2, 5, 10, 20, 50: each client joins at a seeded
random moment in the first 30 s, then alternates think time and queries.
Recorded per query: latency, version, bytes needed, bytes fetched from origin
and from peers. Baseline: identical clients, queries and seeds with peer
sharing off. Five lines: the baseline, the swarm as briefed, the swarm as
briefed with LRU eviction, the revised swarm, and the swarm with the
soonest-source rule. Five seeds for the headline setting, three for each
variation (cache size, origin speed, client uplink speed, everyone joining
at once, transfers at once and per peer, the origin's "busy" threshold, the
eviction rule in the revised swarm), and two settings added later in which
the origin is far away. 888 runs.
Run with `cargo run --release --bin exp_a`; results in `results/exp_a/`,
charts in `docs/charts/`, write-up in `docs/RESULTS.md`.

**B — "10 becomes 11".** One minute into a headline run one client changes
one value, chosen so that 11.7% of the questions asked get a different
answer. 2 to 200 clients. Measured: time until every client holds the new
head, has an answer on the new version, and has an answer that reads the
changed chunk; bytes moved (manifest and chunk separately); and a check that
every answer equals the right answer for the version it says it ran on,
computed separately from each version of the table. 93 runs.
Run with `cargo run --release --bin exp_b`; results in `results/exp_b/`.

**Scale — past 50 clients.** Experiment A's headline and near-peers settings
up to 500 clients, with the coordinator's messages counted by kind.
Run with `cargo run --release --bin exp_scale`; results in
`results/exp_scale/`.

---

## 12. Not handled (deliberately)

Malicious nodes beyond hash and signature checks; any check of who is
*reading* or of which node is speaking (writers are checked, 7.7);
encryption on the wire; garbage collection of old versions on the origin; nodes
behind a home router or firewall that other nodes cannot reach; key
rotation; sharing computed results (C13).

In the table prototype only (the experiments): schema changes; appends and
deletes (only in-place value changes); more than one table; compression.
`chorusdb` serves files, so all four are whatever the files hold.

Handled since the first draft of this list, for `chorusdb`: a node that
stops answering or goes away (9.2), and reading while the coordinator and
the origin are out of reach (7.10). The experiment arms have no time-outs,
because no node fails in them.
