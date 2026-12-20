# Results

**The newest measurements are on a page of their own:**
[BENCHMARKS.md](BENCHMARKS.md), standard workloads with 1 to 20 clients
(2026-12-20). Unmodified DuckDB asks the 22 Orders-22 questions, the 43
ClickBench questions and the 99 Retail-99 questions (the first and the
last are workloads derived from the TPC-H and TPC-DS Benchmarks under
names of our own, `BENCHMARKS.md` section 6), with
the data behind a slow, far link. From a far plain web server the middle
client's wait grows from 54 s alone to 650 s with twenty clients (first
workload); through the swarm it is 50 s alone and 55 s with twenty.
This page holds everything measured before that, in the order it was
measured.

Status: experiment A has been run three times.

1. **First run:** the swarm as briefed.
2. **Second run:** a revised swarm with two fixed changes, after the project
   owner chose to fix the small-swarm slowdown. Two settings with a far
   origin were added afterwards.
3. **Third run** (after the owner's review of the second): one rule for
   which source a client asks, in place of the two fixed orders.

Each run repeated every earlier run and reproduced its numbers exactly.
Experiment B ("10 becomes 11") and a scale test up to 500 clients have been
run too; they follow experiment A.

All of the above is the simulator with the prototype's own small query
engine. **The last two sections of this file are different.** The very last
one is a measurement of what agents ask, made before building anything for
sharing answers ([Do agents repeat each other's
questions?](#do-agents-repeat-each-others-questions)); its result is
negative for that idea. The one before it: real DuckDB
processes reading Parquet files through `chorusdb` nodes over real sockets
([Real DuckDB clients, data far away](#real-duckdb-clients-data-far-away)).
There, with the data far away and the readers next to each other, **the
brief's test is met from 1 to 20 clients**: a client alone waits 16.8 s
for its 22 answers, the middle client of 20 waits 1.3 s, and without
sharing 228 s.

---

## Experiment A — does query time fall or rise as clients join?

![Median query time as clients join](charts/exp_a_median.svg)

### What the chart says

This is the headline setting: the origin is 10 ms away and clients are on
ordinary links (20 Mbit/s up, 100 Mbit/s down). The swarm line is the
current design, with the source rule of the third run.

- **Baseline (origin only) rises**, as expected: the median query takes
  162 ms with 1 client and 2,524 ms with 50, about 16 times longer.
- **The swarm rises too, but far less**: from 162 ms with 1 client to
  329 ms with 50, about 2 times longer.

**Against the pass rule** ("the swarm line stays flat or falls while the
baseline rises"): **not met in this setting.** The baseline rises, but the
swarm line is not flat and never falls. **It is met in the setting of the
next chart**, where clients sit next to each other and the origin is far
away: there the line falls from 468 ms to 71 ms.

| | What happened in the headline setting |
|---|---|
| 1 to 5 clients | The swarm and the baseline are the same within 2%. |
| 10 clients | A query takes 22% less time in the swarm than in the baseline (258 ms against 329 ms). |
| 20 and 50 clients | The swarm is 2.8 and 7.7 times faster than the baseline. |
| Against one client alone | At 50 clients the swarm (329 ms) is twice as slow as a single client with the origin to itself (162 ms). |
| Run by run | In 168 of the 174 runs where both were run (9 settings), the swarm's median was within 3% of the baseline's in the same run, or better. The six others are all swarms of 2 or 5 clients. The worst is 24% slower (two clients, far origin, one seed; its mean is 2% slower); the rest are 3 to 6% slower. |

In plain terms: the swarm costs next to nothing while it is small, it is the
faster system from 10 clients on, and the hypothesis as written is still not
true in this setting. More clients make each query slower: 2 times slower at
50 clients, against 16 times without the swarm.

### When the line falls and when it cannot

![Clients next to each other, origin far away](charts/exp_a_near_peers.svg)

Same table, same queries, same swarm code. Only the place changes: the
origin is 100 ms away, and the clients are 1 to 3 ms from each other on
1 Gbit/s links (think of one building or one data centre whose data lives
far away). Here the swarm line falls at every step, from 468 ms with one
client to 71 ms with 50, while the baseline rises from 470 ms to 2,466 ms.

What differs between the two settings is what one client alone already has:

| | Headline setting | Clients next to each other |
|---|---|---|
| One client alone fetches from | an idle origin 10 ms away that can fill the client's whole line | an origin 100 ms away: every fetch costs a round trip of more than 200 ms |
| What another client can offer | the same bytes from a slower uplink (20 Mbit/s against the origin's 100) | the same bytes from 2 to 6 ms away at 1 Gbit/s |
| Upload capacity per client: alone, then at 50 clients | 100 Mbit/s, then 22 Mbit/s (the origin's 100 plus 50 times 20, shared by 50) | 100 Mbit/s, then about 1,000 Mbit/s |
| Swarm line from 1 to 50 clients | 162 → 329 ms: rises | 468 → 71 ms: falls |

**The rule this suggests.** The swarm gets faster as clients join when each
client that joins is a better source than the one a lone client had: closer,
or with more upload capacity. It cannot when a lone client already has the
best source there is. On home-style links a client can take 100 Mbit/s and
gives 20, so a line that stays near the lone client's time is the best this
design can do there. This comes from two simulated settings that were chosen
to test it. It has not been tested on a real network.

### The third run: one rule for which source to ask

The first two runs each fixed an order: "other clients first" (as briefed)
or "the origin while it is idle" (revised). The second run showed that each
is right in one setting and wrong in the other. The third run replaces both
with one rule (`DESIGN.md`, C1 and section 7.2):

- Each client times its own fetches. For every source it has used it keeps
  two numbers fitted from those timings: how long a request takes to come
  back at all, and how fast the bytes then arrive.
- Each request goes to the source expected to deliver soonest, counting
  what the client already has on order from that source. The origin is one
  more source. A client that has not been asked yet is assumed to be as fast
  as the clients that have.
- While the directory has not yet said who holds a chunk, the client asks
  the origin straight away only if that is expected to be sooner than
  waiting for the directory and then asking a client.
- The origin still answers "busy" when it has more than 60 ms of sending
  queued for other clients. That is unchanged.

Nothing in the rule is set per setting. Eviction is least-recently-used, as
in the revised swarm. In the two charts below all three lines use that
eviction rule, so only the source rule differs.

![Three rules for which source to ask: origin nearby](charts/exp_a_rules.svg)

![Three rules for which source to ask: origin far away](charts/exp_a_near_peers_swarms.svg)

Median query time in milliseconds (middle of 5 runs for the headline, of 3
for the others):

| Setting | Clients | Other clients first | Origin while it is idle | Soonest source |
|---|--:|--:|--:|--:|
| Headline | 10 | 408 | 273 | 258 |
| Headline | 50 | 373 | 338 | 329 |
| Clients next to each other, origin far | 10 | 80 | 337 | 85 |
| Clients next to each other, origin far | 50 | 72 | 254 | 71 |
| Origin far, clients as in the headline | 10 | 425 | 558 | 428 |
| Origin far, clients as in the headline | 50 | 378 | 464 | 369 |
| Client uplinks at 100 Mbit/s | 10 | 280 | 256 | 235 |
| Client uplinks at 100 Mbit/s | 50 | 261 | 267 | 236 |

- **One rule does the work of both.** Over all 9 settings in which it was
  run and all 6 swarm sizes (54 points, each the middle of its runs) it is
  within 3% of the best earlier swarm, or better, at 50 points, and better
  than every earlier swarm at 23.
- **In the headline setting it is the best of the three from 10 clients
  on**, and its mean is 6 to 9% below the revised swarm's (399, 451 and
  480 ms against 426, 496 and 520 ms at 10, 20 and 50 clients).
- **With client uplinks as fast as the origin's, the line is flat from 10
  clients on** (235, 237, 236 ms), 39% above one client alone (170 ms).
- **Where it is worse, and why.** With clients next to each other it is 22%,
  5% and 3% slower than "other clients first" at 5, 10 and 20 clients
  (134 ms against 110 ms at 5): a client needs some fetches before it has
  learned that other clients are the better source. With a far origin and
  only two clients it is slower than "origin while it is idle" (560 ms
  against 411 ms; by seed 3%, 24% and 45% slower): it waits for the
  directory before it asks a far origin, and the one other client often
  does not hold the chunk. Asking both at once when unsure would fix that
  at the price of some wasted origin sending. Not built.
- **Eviction shows the same pattern, and that is not fixed.** With clients
  next to each other, the briefed eviction rule (drop well-replicated chunks
  first) gives a higher median than least-recently-used but a lower mean and
  90th percentile at every size from 5 clients up (with "other clients
  first" at 10 clients: mean 181 ms against 238 ms, 90th percentile 329 ms
  against 631 ms). The swarm as a whole then holds more of the table, so
  fewer fetches go to the far origin. In the headline setting
  least-recently-used is better on every measure. So neither fixed eviction
  rule is right everywhere either (`DESIGN.md`, C2).

### The second run: what changed since the first run

Kept for the record. The third run repeated these runs with identical
numbers.

![Second run: the revised swarm](charts/exp_a_revised_median.svg)

![Close-up: the first 20 clients](charts/exp_a_closeup.svg)

Two changes, both to decisions the first run had traced the slowdown to
(C1 and C2 in `DESIGN.md`):

1. **Use the origin while it has spare capacity.** A client asks the origin
   and the directory at the same moment. The origin sends the chunk unless it
   already has more than 60 ms of sending queued for *other* clients; then it
   answers "busy", and the client fetches from another client and leaves the
   origin alone for a while. As briefed, clients went to other clients first
   and to the origin only when nobody else had the chunk.
2. **When a cache is full, drop the least recently used chunk.** As briefed,
   it dropped well-replicated chunks first.

The swarm as briefed is unchanged in the code and still selectable; it was
re-run alongside and gives the same numbers as before.

### The numbers

Median query time in milliseconds. Each cell is the middle of 5 runs with
different random seeds; brackets show the fastest and slowest run.

| Clients | Origin only | Swarm, as briefed | Swarm, revised | Swarm, soonest source |
|--:|--:|--:|--:|--:|
| 1 | 162 (106–177) | 192 (136–230) | 162 (106–176) | 162 (106–176) |
| 2 | 198 (175–208) | 346 (279–359) | 197 (174–213) | 200 (172–205) |
| 5 | 231 (190–246) | 489 (460–569) | 229 (194–237) | 228 (193–240) |
| 10 | 329 (311–350) | 532 (502–589) | 273 (248–294) | 258 (232–285) |
| 20 | 835 (815–850) | 467 (448–494) | 313 (303–335) | 299 (287–319) |
| 50 | 2,524 (2,495–2,556) | 392 (380–409) | 338 (327–349) | 329 (315–343) |

The revised swarm is faster than the swarm as briefed at every size: by 16%
with 1 client, by 2.1 times with 5, by 14% with 50. The soonest-source rule
equals the revised swarm up to 5 clients (within 2%) and is 3 to 6% faster
from 10 clients on.

The average and the slow end of the distribution, same runs:

| Clients | Mean: origin only | Mean: as briefed | Mean: revised | Mean: soonest | 90th percentile: origin only | 90th percentile: as briefed | 90th percentile: revised | 90th percentile: soonest |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 249 | 276 | 248 | 249 | 536 | 573 | 536 | 536 |
| 2 | 312 | 578 | 312 | 315 | 679 | 1,389 | 684 | 705 |
| 5 | 368 | 676 | 361 | 352 | 845 | 1,477 | 812 | 811 |
| 10 | 541 | 690 | 426 | 399 | 1,343 | 1,410 | 983 | 908 |
| 20 | 1,521 | 615 | 496 | 451 | 3,908 | 1,296 | 1,142 | 1,027 |
| 50 | 5,087 | 545 | 520 | 480 | 13,239 | 1,223 | 1,200 | 1,083 |

### Why the swarm line still rises

![The swarm, change by change](charts/exp_a_swarms.svg)

This analysis was made on the second run's revised swarm. The third run's
rule moves the figures by a few percent (the same client takes 1.8 to 2.0
times as long in a swarm of 50 as alone, and the line ends at 329 ms, not
338 ms); the explanation is unchanged.

Each change lowers the line, and the line still climbs from 162 ms to 338 ms.
The rise is real, not an effect of averaging over different clients: the
*same* client, on the same link, asking the same 200 queries, takes 1.9 to
2.1 times as long in a swarm of 50 as it does alone (5 seeds).

Where that time goes. The table follows the first client of each run (1,000
queries in all), alone and in a swarm of 50, grouped by how many chunks a
query had to fetch (median time per group; 975 of the 1,000 queries fetched
the same number of chunks in both cases):

| Chunks the query had to fetch | Share of queries | Alone | In a swarm of 50 | Times slower | Fetched bytes that came from other clients |
|---|--:|--:|--:|--:|--:|
| None (all in the local cache) | 27% | 40 ms | 40 ms | 1.0 | – |
| 1 to 4 | 10% | 98 ms | 221 ms | 2.3 | 70% |
| 5 to 10 | 18% | 138 ms | 256 ms | 1.9 | 74% |
| 11 to 20 | 13% | 250 ms | 450 ms | 1.8 | 78% |
| 21 to 40 | 16% | 398 ms | 732 ms | 1.8 | 79% |
| 41 or more | 17% | 536 ms | 1,069 ms | 2.0 | 69% |

What this shows:

- **Queries that need no data are untouched.** The whole rise is in fetching.
- **With 50 clients the origin is full.** It sends 4.2 GB in a 365-second
  run, 92% of what a 100 Mbit/s link can carry. Three quarters of the bytes
  (11.9 GB) have to come from other clients.
- **Other clients are slower sources than an idle origin.** One client alone
  has the origin's whole 100 Mbit/s for its own 100 Mbit/s downlink; nothing
  in this model is faster than that. A peer uploads at 20 Mbit/s and shares
  that with whoever else is asking it. Give clients 100 Mbit/s uplinks and
  the revised line rises 1.6 times instead of 2.0 (168 → 267 ms instead of
  168 → 337 ms, same 3 seeds).
- **Fetching from peers has fixed costs too**, which is why even small
  fetches double: when the origin says "busy" the client has spent a round
  trip finding that out, the peer is found through the directory, and now and
  then a peer has already dropped the chunk. I have not measured these
  separately.

What this means for the hypothesis: with these link speeds, "flat" would need
every fetch from peers to be as fast as a fetch from an idle server, and
"falls" would need something a lone client does not have at all. In this
design more clients add capacity, which is why the swarm line stays low, but
they add nothing that makes one query quicker than it is on an idle system.
Two things could: peers that are a better source than the origin (measured
two sections below), and sharing computed results instead of raw chunks
(phase 2, not built; `DESIGN.md`, C5).

Built since, in the third run: choosing a source by how fast it has been
answering. Not built, and each would be new scope: letting a busy peer say
"busy", and drawing on more peers at once. Allowing 16 transfers at once instead of 6 is the one of
these that could be tried as a setting: it cuts the slow queries (mean 376 ms
instead of 531 ms at 50 clients, 90th percentile 720 ms instead of 1,227 ms)
but hardly moves the median (322 ms).

### Why one client alone takes 162 ms, and why other clients cannot lower it here

One client alone, 1,000 queries over 5 seeds:

- 27% of its queries need no data and take about 40 ms. That is the round
  trip to the coordinator for the head check, plus local computation.
- For the rest, time grows with the bytes fetched: a straight line of
  61 ms + 115 ms per megabyte fits the 1,000 queries well (it explains 95%
  of the variation). The median query fetches 0.79 MB.
- Of the 115 ms per megabyte, 80 ms is the client's own 100 Mbit/s line and
  about 3 ms is modelled processor time (checking, decoding, scanning). I
  have not broken down the remaining 30 ms or so; most likely it is waiting
  for request round trips, since chunks are asked for a few at a time.

So a lone client is held back by its own line and by round trips to an origin
that is 10 ms away and has nothing else to do. Another client can only send
the same bytes down the same line, from further away and from a slower
uplink. In the headline setting there is nothing for a swarm to beat. The
swarm line can stay near 162 ms, which is what the revised swarm tries to do,
but it cannot go below it.

That makes a prediction: the line should fall where another client is a
*better* place to get a chunk than the origin. The next section tests it.

### A setting where the swarm line falls: clients near each other, origin far away

Two settings were added after the second run, to test the explanation above.
They were chosen to favour the swarm, so they test the explanation; they are
not an independent confirmation of the hypothesis. The chart for the first
of them is near the top of this document ("When the line falls and when it
cannot").

| Setting | Origin | Clients |
|---|---|---|
| Headline (all results above) | 10 ms away | 20 Mbit/s up, 100 down, 5 to 25 ms away |
| Far origin | **100 ms away** | as headline |
| Near peers (the chart) | **100 ms away** | **1 Gbit/s both ways, 1 to 3 ms away** |

Everything else is the headline: same table, same queries, cache 10% of the
table, origin uplink 100 Mbit/s. Three seeds each. "Near peers" stands for
nodes in one building or one data centre whose data lives far away or is slow
to answer.

**Near peers** (median ms, middle of 3 runs, fastest to slowest run):

| Clients | Origin only | Swarm, other clients first (as briefed) | As briefed, least-recently-used eviction | Swarm, origin while idle (revised) | Swarm, soonest source |
|--:|--:|--:|--:|--:|--:|
| 1 | 470 (295–477) | 490 (320–492) | 490 | 468 (295–470) | 468 (295–470) |
| 2 | 464 (320–483) | 289 (286–292) | 289 | 327 (315–492) | 292 (286–296) |
| 5 | 474 (394–489) | 119 (114–119) | 110 | 459 (334–477) | 134 (134–150) |
| 10 | 497 (468–497) | 90 (87–98) | 80 | 337 (335–349) | 85 (84–96) |
| 20 | 840 (812–857) | 80 (79–85) | 74 | 301 (301–311) | 76 (76–83) |
| 50 | 2,466 (2,457–2,517) | 73 (71–73) | 72 | 254 (253–256) | 71 (69–72) |

- **Here the pass rule is met, by the swarm as briefed and by the third
  run's rule.** As briefed, the line falls at every step, from 490 ms with
  one client to 73 ms with 50, while the baseline rises from 470 ms to
  2,466 ms. With 50 clients a query takes a seventh of the time it takes one
  client alone. The mean falls from 776 ms to 90 ms and the 90th percentile
  from 1,836 ms to 151 ms. With the soonest-source rule the line falls from
  468 ms to 71 ms, the mean from 760 ms to 103 ms and the 90th percentile
  from 1,814 ms to 150 ms.
- **Why:** one client alone must fetch every missing chunk from an origin
  100 ms away, so each fetch costs a round trip of more than 200 ms. Fifty
  clients hold most of the table between them, 2 to 6 ms from each other. At
  50 clients the origin sends 0.12 GB and other clients 16.4 GB (0.45 GB and
  15.6 GB with the soonest-source rule).
- **Do not compare 73 ms with the headline's 162 ms.** The clients here have
  faster links than in the headline. The comparison that counts is inside
  the setting: 490 ms alone, 73 ms in a swarm of 50.

- **The revised swarm is the wrong rule here.** "Use the origin while it is
  idle" keeps sending clients to the far origin as long as it has room:
  468 ms falls only to 254 ms. In the headline setting it was the right rule
  and "other clients first" the wrong one. Neither fixed order is right in
  both. What follows from function is one rule: ask whichever source has
  been delivering soonest. The third run built it (`DESIGN.md`, C1); see
  "The third run" above for the chart.

**Far origin** (origin 100 ms away, clients as in the headline; median ms,
middle of 3 runs):

| Clients | Origin only | As briefed | As briefed, least-recently-used eviction | Revised | Soonest source |
|--:|--:|--:|--:|--:|--:|
| 1 | 512 | 548 | 548 | 512 | 512 |
| 2 | 556 | 588 | 588 | 411 | 560 |
| 5 | 549 | 598 | 519 | 547 | 505 |
| 10 | 564 | 545 | 425 | 558 | 428 |
| 20 | 866 | 475 | 390 | 473 | 395 |
| 50 | 2,477 | 392 | 378 | 464 | 369 |

With only the origin moved away and clients still on slow uplinks, the swarm
as briefed rises a little up to 5 clients (548 to 598 ms) and then falls to
392 ms at 50, 28% below one client alone; with least-recently-used eviction
it ends at 378 ms, 31% below. The revised swarm ends 9% below (512 to
464 ms). The soonest-source rule rises at 2 clients (560 ms) and then falls
to 369 ms, 28% below one client alone. So distance to the origin alone is enough for the line to end lower
than it starts; near, fast peers make it fall steeply.

**What this says about the hypothesis.** "Faster as more clients join" is
true where a client can get data from another client sooner than from the
origin, and false where the origin is the best source a lone client could
have. Which of the two a deployment is in depends on where the nodes sit and
what the origin is. It is a property of the layout, not only of the
protocol.

### Where the data came from

![Data the origin had to send](charts/exp_a_origin_bytes.svg)

The two swarms use the origin in opposite ways, and this is a real trade:

- **As briefed**, the origin is nearly idle: 0.13 GB at 50 clients, under 1%
  of the bytes. That was the first run's one unqualified success.
- **Revised**, the origin is used up to its capacity and no further: 4.2 GB at
  50 clients, a quarter of what the baseline's origin sends (16.2 GB) and 26%
  of the swarm's bytes. Query time is lower *because* that capacity is used.

- **Soonest source** (third run, not in the chart) uses the origin where
  that is the quicker source and leaves it alone where it is not: 3.98 GB at
  50 clients in the headline setting, 0.92 GB when the origin is far, and
  0.45 GB when the origin is far and clients are next to each other.

If what the origin sends costs money, the "busy" threshold is the dial
between the two. At 60 ms it is set for speed.

| Clients | Origin only: from origin | As briefed: from origin | Revised: from origin | Revised: from other clients | Origin's share, revised | Soonest: from origin | Soonest: from other clients | Origin's share, soonest |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 | 0.34 GB | 0.34 GB | 0.34 GB | 0 | 100% | 0.34 GB | 0 | 100% |
| 2 | 0.67 GB | 0.45 GB | 0.67 GB | 0.00 GB | 100% | 0.66 GB | 0.01 GB | 99% |
| 5 | 1.68 GB | 0.48 GB | 1.62 GB | 0.05 GB | 97% | 1.50 GB | 0.17 GB | 90% |
| 10 | 3.26 GB | 0.32 GB | 2.74 GB | 0.52 GB | 84% | 2.43 GB | 0.83 GB | 75% |
| 20 | 6.52 GB | 0.17 GB | 3.72 GB | 2.80 GB | 57% | 3.33 GB | 3.20 GB | 51% |
| 50 | 16.17 GB | 0.13 GB | 4.20 GB | 11.90 GB | 26% | 3.98 GB | 12.13 GB | 25% |

### How much of this depends on the settings I chose

The brief did not fix the cache size, the link speeds or the workload, so I
had to. Two of those choices decide what the chart can show at all, and you
should know them:

- **The cache holds 10% of the table.** With a roomier cache most queries need
  no network, and then the *median* cannot move for either line (see below).
- **The origin uploads at 100 Mbit/s**, which is enough for about 10 of these
  clients. That the baseline rises is therefore built in; where it bends is an
  input, not a finding. The finding is what the swarm line does.

What happens when the settings change (median ms, middle of 3 runs with the
same seeds in every row; the headline rows differ slightly from the 5-run
table above for that reason):

| Setting | Line | 1 | 2 | 5 | 10 | 20 | 50 |
|---|---|--:|--:|--:|--:|--:|--:|
| Headline | Origin only | 176 | 201 | 232 | 347 | 831 | 2,496 |
| Headline | Swarm, as briefed | 210 | 356 | 500 | 532 | 472 | 394 |
| Headline | Swarm, revised | 168 | 201 | 231 | 279 | 313 | 337 |
| Headline | Swarm, soonest source | 170 | 204 | 229 | 263 | 299 | 335 |
| Origin at 50 Mbit/s | Origin only | 221 | 278 | 409 | 889 | 2,013 | 5,391 |
| Origin at 50 Mbit/s | Swarm, as briefed | 263 | 414 | 533 | 545 | 474 | 390 |
| Origin at 50 Mbit/s | Swarm, revised | 220 | 271 | 350 | 382 | 366 | 361 |
| Origin at 50 Mbit/s | Swarm, soonest source | 220 | 269 | 326 | 357 | 351 | 354 |
| Origin at 200 Mbit/s | Origin only | 176 | 195 | 195 | 204 | 283 | 1,057 |
| Origin at 200 Mbit/s | Swarm, as briefed | 210 | 356 | 514 | 534 | 466 | 396 |
| Origin at 200 Mbit/s | Swarm, revised | 168 | 195 | 194 | 204 | 243 | 308 |
| Origin at 200 Mbit/s | Swarm, soonest source | 170 | 196 | 194 | 204 | 230 | 284 |
| Cache holds 25% of the table | Origin only | 53 | 68 | 74 | 74 | 73 | 72 |
| Cache holds 25% of the table | Swarm, as briefed | 53 | 68 | 286 | 77 | 73 | 72 |
| Cache holds 25% of the table | Swarm, revised | 53 | 68 | 74 | 74 | 73 | 72 |
| Cache holds 25% of the table | Swarm, soonest source | 53 | 68 | 74 | 74 | 73 | 72 |
| Everyone joins at once | Origin only | 151 | 201 | 218 | 316 | 838 | 2,558 |
| Everyone joins at once | Swarm, as briefed | 191 | 380 | 516 | 538 | 482 | 392 |
| Everyone joins at once | Swarm, revised | 151 | 200 | 209 | 264 | 329 | 348 |
| Everyone joins at once | Swarm, soonest source | 151 | 204 | 207 | 246 | 310 | 333 |
| Client uplinks at 100 Mbit/s | Origin only | 175 | 201 | 235 | 338 | 819 | 2,496 |
| Client uplinks at 100 Mbit/s | Swarm, as briefed | 210 | 301 | 341 | 354 | 312 | 268 |
| Client uplinks at 100 Mbit/s | Swarm, revised | 168 | 201 | 230 | 256 | 271 | 267 |
| Client uplinks at 100 Mbit/s | Swarm, soonest source | 170 | 201 | 217 | 235 | 237 | 236 |
| Up to 16 transfers at once (default 6) | Origin only | 154 | 192 | 234 | 398 | 1,310 | 4,662 |
| Up to 16 transfers at once (default 6) | Swarm, revised | 153 | 191 | 239 | 269 | 294 | 322 |
| Up to 16 transfers at once (default 6) | Swarm, soonest source | 154 | 193 | 242 | 273 | 294 | 316 |

Reading the table:

- **The revised swarm matches the baseline at small sizes in every setting**
  (within 2%), and pulls ahead as soon as the origin starts to fill: from 5
  clients with a slow origin, from 20 with a fast one.
- **The soonest-source rule is at or below the revised swarm from 10 clients
  on in every one of these settings but the last**, by up to 13% (client
  uplinks at 100 Mbit/s, 20 clients). With 16 transfers at once the two are
  within 2% of each other.
- **The swarm as briefed hardly cares how fast the origin is** (390, 394,
  396 ms at 50 clients for a 50, 100 and 200 Mbit/s origin), because it
  hardly uses it. The revised swarm does care, because it does: 361, 337 and
  308 ms.
- **With a cache that holds 25% of the table, the median is the wrong
  measure.** About 60% of queries are answered from the local cache, so the
  median query never touches the network and sits at about 72 ms for every
  line however many clients there are. The origin still runs out; it shows
  in the slower queries instead. At 50 clients the mean is 1,375 ms for the
  baseline, 241 ms for the swarm as briefed, 233 ms for the revised swarm
  and 208 ms with the soonest-source rule.
- **Everyone joining at the same instant** changes little.

The revised swarm has settings of its own. Median ms, same 3 seeds:

| Revised swarm | 1 | 2 | 5 | 10 | 20 | 50 |
|---|--:|--:|--:|--:|--:|--:|
| Origin only, for comparison | 176 | 201 | 232 | 347 | 831 | 2,496 |
| As run (origin says busy at 60 ms) | 168 | 201 | 231 | 279 | 313 | 337 |
| Origin says busy at 30 ms | 168 | 201 | 232 | 276 | 311 | 335 |
| Origin says busy at 200 ms | 168 | 200 | 232 | 336 | 507 | 582 |
| With the briefed eviction rule | 168 | 201 | 265 | 386 | 436 | 363 |

- **The "busy" threshold must not be too generous.** At 200 ms the origin
  keeps too much work to itself and the line rises to 582 ms. Between 30 and
  60 ms the median does not change. The mean is a little lower at 30 ms
  (508 ms against 531 ms at 50 clients); I did not re-tune after seeing
  that.
- **The eviction rule matters in the revised swarm too.** With the briefed
  rule (drop well-replicated chunks first) the 10-client median is 386 ms
  instead of 279 ms. So both changes are needed, not just the first.

### The first run: the swarm as briefed

Kept for the record. These runs were repeated in the second run and gave
identical numbers.

![First run: the swarm as briefed](charts/exp_a_briefed_median.svg)

As briefed, the swarm line rose from 192 ms (1 client) to 532 ms (10 clients)
and then fell to 392 ms (50 clients). Up to 10 clients it was slower than the
baseline, by 2.1 times at 5 clients; it overtook the baseline between 10 and
20 clients.

**Why small swarms were slower: three measured causes**

**1. Asking the directory costs a round trip.** Before it can fetch anything, a
swarm client asks the coordinator who holds the chunks. The baseline skips
that. With one client this is the whole difference: 192 ms against 162 ms.
(The revised swarm asks the origin without waiting for that answer.)

**2. "Peers first" sends clients to slower sources** (challenge C1 in
`DESIGN.md`). Clients upload at 20 Mbit/s; the origin uploads at 100 Mbit/s.
While the origin still has spare capacity, a peer is the slower place to fetch
from, and the brief says to go to peers first. Giving clients 100 Mbit/s
uplinks cuts the 10-client median from 532 ms to 354 ms.

**3. The eviction rule throws away what the client needs next** (challenge
C2). The brief says to drop well-replicated chunks first. Popular chunks are
the well-replicated ones, and they are what each client reads again. With this
rule the share of queries answered entirely from the local cache drops from
27% to about 15% at 5 and 10 clients. Switching to plain "least recently used"
keeps it at 27% and removes most of the hump:

![Two eviction rules](charts/exp_a_eviction.svg)

Most of the improvement from 10 to 50 clients in the chart above is
this damage wearing off (at 50 clients nearly every chunk counts as
well-replicated, so the rule stops discriminating). With plain LRU the line is
close to flat from 5 clients on: 411, 408, 384, 373 ms.

The two fixes add up. Median at 10 clients, where the swarm is at its worst
(middle of 3 runs, same seeds in every row):

| At 10 clients | Median query time |
|---|--:|
| Origin only | 347 ms |
| Swarm as briefed | 532 ms |
| Swarm, LRU eviction | 408 ms |
| Swarm, 100 Mbit/s client uplinks | 354 ms |
| Swarm, both | 280 ms |

Even with both, the swarm does not beat a lone client on an idle origin
(261 ms at 50 clients against 210 ms for one client, same seeds). What is left
is the directory round trip, peers that are on average slightly further away
than the origin in this network model, and retries: roughly one fetch in 20
reaches a peer that has already dropped the chunk, because the directory's
picture is a little out of date. I have not split the remainder further.

Other settings tried on the swarm as briefed (median ms, middle of 3 runs).
The limit of 2 transfers per peer, a value I picked, is not what shaped the
curve:

| Setting | Line | 1 | 2 | 5 | 10 | 20 | 50 |
|---|---|--:|--:|--:|--:|--:|--:|
| Client uplinks at 100 Mbit/s | As briefed, LRU eviction | 210 | 301 | 294 | 280 | 266 | 261 |
| Up to 6 transfers per peer (default 2) | As briefed | 210 | 331 | 496 | 548 | 475 | 392 |
| Up to 6 transfers per peer (default 2) | As briefed, LRU eviction | 210 | 331 | 411 | 411 | 387 | 378 |
| 100 Mbit/s uplinks and 6 per peer | As briefed, LRU eviction | 210 | 256 | 267 | 267 | 265 | 261 |

### Other things the runs showed

- **The coordinator gets busy in the swarm.** It handled about 31 messages
  per query (312,597 for 10,000 queries at 50 clients as briefed, 305,869
  revised, 305,965 with the soonest-source rule) against exactly 1 per query in the baseline. About 94% of them are clients announcing chunks they have
  just cached or dropped, which is frequent when caches are small. In bytes
  this is small (about 32 MB of metadata against 16 GB of data) and it grows
  in step with the number of clients, not faster. No chunk data passes
  through the coordinator.
- **Runs agree closely.** The shaded bands in the charts are the full spread
  across seeds; the shape is the same in every run.
- **Nothing failed.** All 888 runs (570 in the second run, 144 in the two
  added settings, 174 with the third run's rule) completed every query with
  no client error. Every chunk was verified against its name before use.

### What this result does not cover

- The network is simulated: no packet loss, no connection start-up cost,
  every pair of nodes can connect, and nodes never leave or misbehave.
  Clients never leaving flatters the swarm.
- One table (2 million rows, 100 MB) and one mix of 40 query shapes. The
  seeds vary link speeds, join times, think times and which queries are
  asked, but not the table or the 40 shapes.
- In the headline setting peers are no closer to each other than to the
  origin. The two added settings change that, with 3 seeds each and no
  variations of their own (cache size, origin speed and so on were not
  varied there).
- The 40 query shapes are fixed, so a client repeats its own earlier
  questions 83% of the time. That does not matter for sharing chunks, but it
  would flatter any scheme that shares computed answers: one client alone
  could reuse its own. Testing such a scheme needs a workload whose
  questions overlap without being identical.
- Whether an answer equals the reference answer is checked in the test suite
  on a smaller table, not during these runs. (Experiment B does check every
  answer.)
- The third run's rule was written after the first two runs. While writing
  it I tried it on small test cases and on one seed of three settings
  (headline, far origin, near peers). Those three are therefore not an
  independent test of it. The other six settings were first run with it in
  the full third run.

### Reproducing it

```bash
cargo run --release --bin exp_a
```

About 21 minutes on 4 cores. It rewrites `results/exp_a/*.csv` and
`docs/charts/*.svg` with identical contents: every run is deterministic.
`results/exp_a/summary.csv` holds the per-point medians used above;
`results/exp_a/<setting>.csv` holds every run; the per-query records for the
headline setting are written to `results/exp_a/headline_queries.csv` (22 MB,
not committed).

---

## The same code on real sockets

The experiments run on the simulated network. As a check that the node code
does not depend on it, `crates/node/tests/tcp_cluster.rs` starts an origin, a
coordinator and four clients on six localhost TCP ports. In a typical run:
160 queries, 7 or 8 answered on version 1 and the rest on version 2 after one
client changed one value; every answer equal to the reference answer for the
version it ran on; 1.76 MB fetched from other clients against 0.57 MB from
the origin; 47 KB of metadata through the coordinator. A second test does the
same with the revised swarm and an origin that says "busy" after about one
chunk, so that request and its refusal also travel over real sockets (8
refusals in a typical run). Both take about a second:

```bash
cargo test -p chorusdb-node --test tcp_cluster -- --nocapture
```

---

## Experiment B — "10 becomes 11"

![One value changes: how long until the last client knows](charts/exp_b_spread.svg)

One minute into a run of the headline setting, one client changes one value
in the table: a `quantity` of 10 becomes 11. The row was picked so that the
change matters: 11.7% of the questions clients ask read the changed chunk,
and all of those get a different answer afterwards. Swarms of 2 to 200
clients, 5 seeds each (1 seed at 200), three systems: 93 runs.

### What the runs say

- **In the swarm every client knows within a few seconds, at every size.**
  The typical client holds the new signed head about a tenth of a second
  after the coordinator accepts the change. The last client holds it after
  0.3 to 0.6 seconds in swarms of up to 50, and after about 3 seconds at 100
  and 200 clients.
- **Without the swarm the time grows with the number of clients**: 2 seconds
  for the last client at 5 clients, 27 seconds at 50, 131 seconds at 200. A
  baseline client finds out only when it next asks a question, and with a
  crowded origin its current question takes a long time to finish.
- **No answer mixed two versions.** All 681,000 answers in the 93 runs were
  compared with the right answer for the version they said they ran on,
  computed separately straight from each version of the table. None
  differed. No client ever went back a version.
- **No question asked after the change was accepted was answered on the old
  version** (0 of 681,000). 1,602 questions were under way when the change
  was accepted; they finished on the old version with the old, correct
  answer. That is decision 5 of the brief working as intended: old chunks
  stay valid for queries in flight.
- **Bytes moved per client: 184 KB, 0.18% of the table.** Every client
  fetches the new manifest (52,492 bytes). A client fetches the one new
  chunk (131,081 bytes) when it first asks a question that reads it. The
  other 983 chunks are not fetched again. The manifest is 29% of those
  bytes, and it is the same size whether one value changed or a thousand.

### The numbers

Time from the writer asking for the change until the last other client holds
the new head, in milliseconds. Middle of 5 runs; lowest and highest in
brackets for the current swarm.

| Clients | Origin only | Swarm, as briefed | Swarm, soonest source |
|--:|--:|--:|--:|
| 2 | 515 | 354 | 300 (233–404) |
| 5 | 2,218 | 469 | 293 (240–422) |
| 10 | 2,702 | 917 | 374 (309–2,311) |
| 20 | 6,259 | 776 | 419 (307–565) |
| 50 | 27,027 | 1,440 | 594 (540–3,897) |
| 100 | 54,272 | 2,031 | 2,726 (1,775–4,273) |
| 200 (1 run) | 131,117 | 4,081 | 2,993 |

The same for the swarm with the soonest-source rule, step by step
(milliseconds, middle of 5 runs):

| Clients | Change accepted by the coordinator | Typical client knows, after acceptance | Last client knows, after acceptance | Told by another client | Typical client has its first answer on the new version | Last client has it |
|--:|--:|--:|--:|--:|--:|--:|
| 2 | 268 | 30 | 30 | 100% | 1,284 | 1,284 |
| 5 | 251 | 26 | 42 | 100% | 1,519 | 2,446 |
| 10 | 244 | 49 | 108 | 100% | 1,421 | 3,103 |
| 20 | 283 | 71 | 126 | 100% | 1,600 | 4,236 |
| 50 | 402 | 90 | 192 | 92% | 1,894 | 4,745 |
| 100 | 402 | 85 | 2,280 | 90% | 2,249 | 6,469 |
| 200 (1 run) | 444 | 98 | 2,549 | 90% | 3,741 | 7,395 |

- **Accepting the change** takes a quarter to half a second. The writer
  sends the new chunk and the new manifest to the origin, then asks the
  coordinator to sign. Without the swarm this takes 2.4 seconds at 50
  clients and 11 seconds at 200, because the writer first has to fetch the
  chunk it changes from a crowded origin.
- **Telling each other reaches about nine clients in ten.** Each client
  that learns of the change tells three others, once. In swarms of 50 and
  more, about one client in ten is told by nobody and finds out when it
  next asks a question. Those clients are the "last client" figures of 2 to
  4 seconds. They are still never answered on the old version after the
  change, because the check before each question catches it.
- **The first answer on the new version** comes 1.3 to 3.7 seconds after the
  change for the typical client. Most of that is the client's own pause
  between questions (1 second on average) and the question itself.
- **"Reads the new value"**: every other client did, in every run. The
  typical client had its first answer that includes the changed value 6 to
  11 seconds after the change, the last one after 8 to 67 seconds. That
  time is set by how often a client asks about that part of the table
  (about one question in nine), not by the system.

### What the change costs the swarm

| Clients | Manifest bytes fetched after the change | Of which from other clients: as briefed | Of which from other clients: soonest source | First question after the change against the usual question: as briefed | The same: soonest source |
|--:|--:|--:|--:|--:|--:|
| 2 | 52 KB | 100% | 0% | 0.8 times | 1.8 times |
| 5 | 210 KB | 100% | 0% | 1.2 times | 0.9 times |
| 10 | 472 KB | 100% | 11% | 1.1 times | 1.3 times |
| 20 | 997 KB | 100% | 32% | 1.3 times | 1.0 times |
| 50 | 2.6 MB | 100% | 49% | 2.4 times | 1.1 times |
| 100 | 5.2 MB | 100% | 70% | 4.1 times | 2.2 times |
| 200 (1 run) | 10.4 MB | 100% | 82% | 11 times | 5.1 times |

- **In large swarms the first question after a change is slow**: 2 times the
  usual at 100 clients and 5 times at 200 with the soonest-source rule
  (0.7 and 1.8 seconds against 0.35), and 4 and 11 times with the swarm as
  briefed. Up to 50 clients the soonest-source rule shows no slowdown.
- **My reading of why (not isolated):** every client wants the same 52 KB
  manifest at the same moment, and at that moment only the writer and the
  origin hold it. With "other clients first", 199 clients ask the writer,
  whose uplink is 20 Mbit/s: 10.4 MB takes about 4.2 seconds, which is what
  the first question took (4.1 seconds).
- **This is the cost that C4 in `DESIGN.md` predicted.** The manifest lists
  every chunk, so a one-value change re-sends the whole list to every
  client. For this table that is 52 KB; for a table a hundred times larger
  it would be about 5 MB per client per change. Splitting the manifest into
  pages that are named by their content, like chunks, would cut it to the
  one page that changed. Not built.

### What this does not cover

- One change by one writer. Two writers at once (the coordinator refuses the
  second, which then retries) is covered by the test suite, not here.
- One table and one changed row, chosen so that many questions notice it.
- All clients are online. A client that is away when the change happens
  finds out at its next question; that path is the same as the one in ten
  above.
- The chunk bytes in the table above are calculated (chunk size times the
  clients that read it); the manifest bytes are counted.

```bash
cargo run --release -p chorusdb-experiments --bin exp_b -- all
```

About 7 minutes on 4 cores. Every run is in `results/exp_b/runs.csv`.

---

## Scale test — past 50 clients

![Up to 500 clients, origin nearby](charts/exp_scale_headline.svg)

The brief asked for swarms of up to 50 clients. The owner's question after
the second run was whether this can grow without limit and without new
servers, so the same two settings of experiment A were run up to 500
clients, and the work of the two central machines (origin and coordinator)
was counted. Same table, queries, clients and seeds as experiment A: every
run here with 50 clients or fewer repeats a run of experiment A, and all
108 such runs gave identical numbers. 3 seeds per point, 1 at 500 clients
(one 500-client run takes between 4 and 25 minutes to simulate). The baseline was
run up to 200 clients.

### What the runs say

- **Past 100 clients the swarm line is flat.** Headline setting: 355 ms at
  100 clients, 361 ms at 200, 361 ms at 500. Four hundred more clients
  change nothing. Without the swarm the median is 5.4 seconds at 100
  clients and 11 seconds at 200.
- **Where clients are next to each other and the origin is far, the line
  falls and then stays at about 70 ms** from 50 to 500 clients.
- **The two source rules meet as the swarm grows** (368 ms and 361 ms at 500
  clients in the headline setting): in a large swarm nearly everything comes
  from other clients whichever rule is used.
- **So the honest wording of what was measured is:** in the headline
  setting the swarm does not get faster as clients join, but beyond about
  100 clients it stops getting slower. Each new client brings as much
  capacity as it uses.

![Up to 500 clients, origin far away](charts/exp_scale_near_peers.svg)

Median query time in milliseconds, middle of 3 runs (1 run at 500 clients).
These are seeds 1 to 3; the headline table of experiment A uses 5 seeds, so
its figures differ by a few milliseconds (162 ms there, 170 ms here for one
client).

| Clients | Headline: origin only | Headline: other clients first | Headline: soonest source | Near peers: origin only | Near peers: other clients first | Near peers: soonest source |
|--:|--:|--:|--:|--:|--:|--:|
| 1 | 176 | 210 | 170 | 470 | 490 | 468 |
| 2 | 201 | 356 | 204 | 464 | 289 | 292 |
| 5 | 232 | 428 | 229 | 474 | 110 | 134 |
| 10 | 347 | 408 | 263 | 497 | 80 | 85 |
| 20 | 831 | 385 | 299 | 840 | 74 | 76 |
| 50 | 2,496 | 376 | 335 | 2,466 | 72 | 71 |
| 100 | 5,360 | 383 | 355 | 5,301 | 72 | 70 |
| 200 | 11,010 | 379 | 361 | 10,957 | 71 | 70 |
| 500 | not run | 368 | 361 | not run | 70 | 69 |

"Other clients first" here uses least-recently-used eviction, like the
soonest-source swarm, so the two columns differ only in the source rule.

### What the origin has to do

![Data the origin sends for each client](charts/exp_scale_origin_per_client.svg)

- **Without the swarm the origin sends about 325 MB for every client**, at
  every size: twice the clients, twice the data.
- **With the swarm the origin's share per client falls from 341 MB to 9 MB**
  at 500 clients. Its total levels off at about 4.4 GB a run, which is what
  its 100 Mbit/s uplink can send in the time a run takes: the soonest-source
  rule keeps the origin busy because it is a fast source, and other clients
  carry everything above that (157 GB at 500 clients).
- With "other clients first" the origin sends 0.13 GB in a whole run at 500
  clients, for a median 2% higher. Where origin traffic costs money, that
  is the setting to use.

### What the coordinator has to do

![Messages the coordinator handles each second](charts/exp_scale_coordinator.svg)

The coordinator never touches table data, but every client talks to it.

- **As first built, it receives about 30 messages for every question**, at
  every swarm size: 8,100 a second at 500 clients (headline) and 9,700 a
  second with near peers, 4 to 5 Mbit/s in and about 3 Mbit/s out. Its load grows in
  step with the number of clients. Nothing about it gets cheaper as the
  swarm grows.
- **94% of those messages are clients reporting one chunk stored or one
  chunk evicted.** The check for the newest head is 3% (one per question)
  and "who holds this chunk" is 2%.
- **Reporting in batches cuts that by 3.6 to 9.5 times at no cost in query
  time.** With the batched variant a client reports stored and evicted
  chunks together when a question ends, and at least every 100 ms while one
  runs. Built as a switch (`Announce::Batched`); the default is unchanged.

| Clients | Headline: messages per question, one per chunk | Headline: batched | Headline median, one per chunk | Headline median, batched | Near peers: messages per question, batched | Near peers median, one per chunk | Near peers median, batched |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 10 | 31.1 | 7.2 | 263 | 268 | 4.8 | 85 | 84 |
| 50 | 30.4 | 8.3 | 335 | 331 | 3.5 | 71 | 71 |
| 100 | 30.6 | 8.6 | 355 | 358 | 3.3 | 70 | 70 |
| 200 | 30.5 | 8.5 | 361 | 350 | 3.2 | 70 | 68 |
| 500 | 30.5 | 8.7 | 361 | 362 | 3.3 | 69 | 69 |

(At 200 and 500 clients the batched variant was run with one seed; with the
same seed the two differ by less than 1 ms at 200 clients.)

- **A first attempt was worse, and is worth recording.** Reporting only once
  per question, with no 100 ms limit, cut the messages further (3.2 per
  question in both settings) and cost up to 4% in the median up to 200
  clients. At 500 clients it broke the start of the run: the mean query time
  went from 209 ms to 1,042 ms with near peers and from 513 ms to 830 ms in
  the headline setting, because a chunk fetched early in a slow first
  question could not be found by anyone until that question ended. With the
  100 ms limit the near-peers mean is 259 ms.
- **What is left is the head check**: one message per question, by the
  brief's decision 5 (`DESIGN.md`, C3 and Q10).

### The first minute of a large swarm

In these runs all clients join within 30 seconds whatever the swarm size, so
at 500 clients 17 arrive every second and every cache is empty.

- **Near peers, 500 clients:** the median is 69 ms, but the mean is 209 ms
  (80 ms at 200 clients). 616 of the 100,000 questions took more than
  5 seconds; all of them started in the first 64 seconds, and together they
  are 63% of all time spent waiting. A client's first question took 136 ms
  in the middle case and 66 seconds in the worst. After the first 140
  seconds the mean is 76 ms.
- **Why:** the first copy of every chunk has to come from the far origin at
  100 Mbit/s, and many clients ask it for the same chunk before any of them
  has it to share. That is open question Q9 in `DESIGN.md`, which was left
  unmitigated; at 500 clients it shows. A client that is fetching a chunk
  could be named as a source for it, so later askers wait for that client
  and not for the origin. Not built.
- In the headline setting the origin is near and this does not show (mean
  513 ms at 500 clients, 519 ms at 200).

### What this does not cover

- 500 simulated clients, one run. Real swarms of that size were not tried.
- The coordinator's own time per message is not modelled: the simulator
  charges it for bandwidth and latency only. So these runs count its
  messages; they do not show how many a real machine could handle.
- Clients never leave. A client that disappears is still listed in the
  directory; the client asking it would need a timeout, which is not built
  (`DESIGN.md` section 7.2).
- One origin and one coordinator. Neither is duplicated, so either one
  failing stops the system: writes at once, and reads as soon as a client
  needs a chunk nobody near it holds or checks the head.

```bash
cargo run --release -p chorusdb-experiments --bin exp_scale -- all
```

About an hour on 4 cores. `--ns 1,2,5,10,20,50,100` skips the large swarms
and takes roughly 10 minutes. Every run is in `results/exp_scale/`.

---

## Real DuckDB clients, data far away

![Real DuckDB clients, data far away: how long a client waits for its 22 answers](charts/real_orders22.svg)

**In this setting the brief's test is met: from 1 to 20 clients the swarm
line falls at every step while the origin-only line rises.** A client
alone waits 16.8 s for its 22 answers. With 20 clients the middle client
waits 1.3 s with sharing and 228 s without.

This is real software on both ends: the `chorusdb` program and DuckDB
2.0.1. Everything before this section is the simulator. It was measured
twice. The chart above is the second measurement, from the code as it
stands (after the cold-start fix, `DESIGN.md` C10, and the move to
separate programs with blocks on disk). The
first measurement, before the fix, met the test only up to 5 clients. It
is kept below, because the difference between the two is the finding.

**What was run.** The Orders-22 data (`BENCHMARKS.md`, section 6) at scale 0.3: eight Parquet files, 95 MB. One
origin, one coordinator and N nodes, all on one machine (4 processor
cores). Each client is its own DuckDB process that reads through its own
node's HTTP door and asks the 22 Orders-22 questions once, in its own random
order, pausing about half a second between questions. Clients start
within the first 30 seconds. The origin is made slow and far on purpose:
everything it sends is held to 50 Mbit/s in total and arrives 100 ms late.
Nodes talk to each other at the machine's full speed. "Origin only" is the
same program with sharing switched off (`--no-sharing`): every node
fetches only from the origin. Three repeats of everything, except origin
only at 20 clients, which is **one** run (it takes five minutes).

**What the chart shows.** For each run, the middle client's total wait:
opening the eight tables plus its 22 answers, pauses not counted.

| Clients | Origin only | Swarm | Swarm, lowest to highest run | Swarm compared with origin only |
|---:|---:|---:|---:|---:|
| 1 | 16.7 s | 16.8 s | 16.6 to 17.0 s | the same |
| 2 | 21.3 s | 10.7 s | 8.9 to 14.6 s | 2.0 times faster |
| 5 | 45.2 s | 5.3 s | 1.1 to 6.4 s | 8.6 times faster |
| 10 | 102.7 s | 2.1 s | 1.1 to 4.2 s | 50 times faster |
| 20 | 227.8 s (one run) | 1.3 s | 1.3 to 2.0 s | about 170 times faster |

4,136 questions were asked in all. Every answer matched the answer DuckDB
gives from the files on disk, and no block failed its check.

### What the runs say

- **Origin only rises steeply**, as the hypothesis says a server-bound
  system should: 16.7 s alone, 227.8 s with 20 clients.
- **The swarm line falls at every step**: 16.8, 10.7, 5.3, 2.1, 1.3 s.
  With 20 clients the middle client is about 13 times faster than a
  client alone.
- **The far origin sent 81 MB in every swarm run, whatever the number of
  clients.** One client reads 81 MB of the 95 MB to answer the 22
  questions, so every block left the origin exactly once, in all 15 runs.
  Without sharing it sent 81 MB per client: 1,624 MB for 20.

| Clients | Origin sent, swarm | Origin sent, origin only | Share of all bytes that came from other nodes |
|---:|---:|---:|---:|
| 1 | 81 MB | 81 MB | 0% |
| 2 | 81 MB | 162 MB | 50% |
| 5 | 81 MB | 406 MB | 80% |
| 10 | 81 MB | 812 MB | 90% |
| 20 | 81 MB | 1,624 MB | 95% |

- **The repeats still differ at 2 to 10 clients** (1.1 to 6.4 s at 5
  clients). Which client starts first, and how soon after it the middle
  one starts, decides how much is already there. The direction is the
  same in every repeat; the exact figures are not pinned down by three.

### Who does not get faster: the first client to arrive

![With sharing, up close: the first client to arrive gets no help, the rest do](charts/real_orders22_swarm.svg)

The first client to arrive finds nobody to share with. It fetches from
the far origin, like a client alone, and waits about as long: 16.1 s in
a swarm of 2, 14.0 s of 5, 15.1 s of 10, 15.5 s of 20, against 16.8 s
alone. (It is a little faster because the clients that arrive behind it
fetch some blocks it has not reached yet, and it takes those from them.)
Every client after it is helped. So in each run the slowest client still
waits about 15 s; what falls is the wait of everyone else.

This is the same thing the simulator showed (above, "When the line falls
and when it cannot"): a client gets faster only where a client
that joined before it is a better source than the origin.

### What changed between the two measurements

The first measurement (below) had the swarm line falling to 5 clients and
then rising: 17.8 s at 10 clients, 45.8 s at 20. The cause was measured
then: clients that start together all want the same blocks before anyone
holds them, the directory says "nobody has it", and each asks the far
origin. At 20 clients the origin sent 401 MB where 81 MB would do.

The fix: the directory also names nodes that are still **fetching** a
block, and a node asked for a block it is fetching holds the request and
answers when the block arrives. A neighbour then waits for the copy next
door and does not ask the far origin again.

| Clients | Swarm before the fix | Swarm after | Origin sent before | Origin sent after |
|---:|---:|---:|---:|---:|
| 1 | 16.7 s | 16.8 s | 81 MB | 81 MB |
| 2 | 11.7 s | 10.7 s | 90 MB | 81 MB |
| 5 | 9.5 s | 5.3 s | 116 MB | 81 MB |
| 10 | 17.8 s | 2.1 s | 198 MB | 81 MB |
| 20 | 45.8 s (one run) | 1.3 s | 401 MB | 81 MB |

The origin-only side was run again as well and came out the same as the
first time (16.7, 21.3, 45.1, 102.5, 227.8 s then; 16.7, 21.3, 45.2,
102.7, 227.8 s now), so the two measurements can be compared.

### The first measurement, before the fix

![The first measurement, before the cold-start fix](charts/real_orders22_first.svg)

Same setup, same seeds, the code as it was when DuckDB could first read
through a node
(`results/real_orders22_first/`). Three repeats for 1 to 10 clients, one run
at 20.

| Clients | Origin only | Swarm | Swarm, lowest to highest run |
|---:|---:|---:|---:|
| 1 | 16.7 s | 16.7 s | 16.6 to 16.9 s |
| 2 | 21.3 s | 11.7 s | 8.9 to 19.4 s |
| 5 | 45.1 s | 9.5 s | 1.1 to 10.8 s |
| 10 | 102.5 s | 17.8 s | 8.7 to 26.1 s |
| 20 (one run) | 227.8 s | 45.8 s | |

The swarm was about five times faster than origin only at 10 and 20
clients, but slower than a client alone at 20. The brief's test was met
up to 5 clients and not past it.

**A check made at the time:** the same 10 clients arriving one after
another over 400 seconds instead of 30 (one run,
`results/real_orders22_spaced/runs.csv`). The origin sent 81 MB, every block
once. The first client waited 16.6 s and each of the nine after it 1.0 to
1.1 s. That showed the repeat sends came from clients starting together,
and gave the figure to aim for. After the fix, clients that start
together get close to it: 1.3 s at 20 clients.

### The middle question hides all of this

The middle (median) time for a single question is about 0.04 s in every
case, swarm or not, 1 client or 20. After a client's first few questions
its own DuckDB and its own node already hold most of what the later
questions need, so most questions fetch nothing. The waiting is all in the
few questions that fetch. That is why these charts show a client's total
wait and not the median question, which is what the simulator charts show.
The brief asked for "median query time"; on this workload that number
cannot tell the two systems apart, so I am reporting it here and not
drawing it.

| Clients | First question, origin only | First question, swarm |
|---:|---:|---:|
| 1 | 2.8 s | 2.8 s |
| 2 | 8.4 s | 5.1 s |
| 5 | 21.3 s | 3.3 s |
| 10 | 53.7 s | 0.3 s |
| 20 | 104.1 s | 0.1 s |

(The middle client's first question, middle of the repeats.)

### What this does not cover

- **This is the setting that suits the idea**: data far away and slow,
  readers next to each other. With the origin next door the swarm gains
  nothing (measured in the simulator and in the first DuckDB runs). The result says
  the hypothesis holds *here*, not everywhere.
- **One machine.** The "far" origin is the same machine with its sending
  slowed down and delayed. Real distance also loses and reorders packets;
  this does not. The nodes are separate programs in other tests
  (`examples/orders22/separate.py`), but in this run they share one program
  (`chorusdb local`).
- **No 50 clients.** The brief's chart goes to 50. This machine has four
  cores and 15 GB, which is not enough for 50 DuckDB processes.
- **One origin-only run at 20 clients**, three of everything else.
- **A cold start only.** Every client arrives within 30 seconds and asks
  each question once. That is the hard case for the swarm; a team that
  has been working for an hour is easier and is not in this chart.
- **Small data:** 95 MB. Nothing here says how 100 GB behaves.
- **Nobody leaves, nothing changes.** No node stops and no new version is
  published during a run. (Both are tested for correctness elsewhere, not
  for speed.)
- **One origin speed.** 50 Mbit/s and 100 ms were picked once, before the
  first measurement, and not tuned. A faster origin shrinks the gap.

### Reproducing it

```bash
cargo build --release
python3 -m venv venv && venv/bin/pip install duckdb
venv/bin/python examples/orders22/bench.py --chorusdb target/release/chorusdb \
    --out results/real_orders22/runs_1_to_10.csv --clients 1,2,5,10 --seeds 1,2,3 --ramp 30
venv/bin/python examples/orders22/bench.py --chorusdb target/release/chorusdb \
    --out results/real_orders22/runs_20_swarm.csv --clients 20 --seeds 1,2,3 --ramp 30 --port 8400 --arms swarm
venv/bin/python examples/orders22/bench.py --chorusdb target/release/chorusdb \
    --out results/real_orders22/runs_20_origin_only.csv --clients 20 --seeds 1 --ramp 30 --port 9400 --arms baseline
cargo run --release -p chorusdb-experiments --bin chart_real
```

About 33 minutes on this machine. Unlike the simulator runs, these are
timed on a real clock and will not repeat to the digit. The first
measurement's chart is drawn with
`chart_real results/real_orders22_first docs/charts/real_orders22_first.svg "<title>"`.

---

## Do agents repeat each other's questions?

![Agents on the same job read the same data, but rarely ask the same question](charts/agent_questions.svg)

This is the measurement to make before building any sharing of
computed answers between nodes. The idea being tested: when
a group of agents works on one dataset, an agent often asks what another
agent has already asked, so the answer could be handed over in place of
the data. The line set beforehand: if fewer than roughly 10 to 15% of
questions are repeats from another machine, do not build it.

**The result is under that line, and it contradicts the idea as it was
designed.** The agents repeated each other's work almost completely, but
not their questions.

### What was run

- Two groups of ten agents. Each agent had its own `chorusdb` node with its
  own cache, the origin was slowed to 50 Mbit/s and 100 ms as in the
  section above, and the agents of a group started at the same moment.
- **Same job:** all ten got the same open job, word for word ("where does
  the company's revenue come from and where is it at risk; find the five
  most important facts").
- **Split job:** one business review cut into ten topics, one per agent
  (revenue over time, geography, customers, products, discounts, delivery,
  returns, suppliers, order handling, margin).
- The data is the Orders-22 rows (93 MB of Parquet, 8 tables) under plain
  business names. Agents wrote their own SQL and could ask up to 20
  questions each. Nobody was told what was being measured.
- 217 questions were answered (158 and 59); 3 more statements failed with
  an error and are not counted. Everything is in
  `results/agent_questions/`; the method is in `examples/agents/`.

### What the runs say

| | Same job, 10 agents | One job split in 10 |
|---|---|---|
| Questions answered | 158 (13 to 18 per agent) | 59 (4 to 9 per agent) |
| Another agent already had the answer when it was asked: same statement | **1 (0.6%)** | **0** |
| ... same rows in the answer, however it was worded | 6 (3.8%) | 0 |
| Another agent asked it at any time during the job: same statement | 5 (3.2%) | 0 |
| ... same rows in the answer | 15 (9.5%) | 0 |
| Bytes the nodes would not have fetched with a store of answers | 0.3% (761 to 759 MB) | 0% |
| Bytes of blocks the questions needed, each agent counted | 761 MB | 548 MB |
| The same, each block counted once | 80 MB | 76 MB |
| **Share of the data needed by more than one agent** | **89.5%** | **86.2%** |
| Sent by the far origin / by other nodes | 80 MB / 681 MB | 76 MB / 472 MB |
| All answers together | 31 KB | 19 KB |

1. **A store of answers keyed by the question would have been used once
   in 158 questions.** Counting
   every question any other agent asked at any time, it is 3.2%; counting
   every answer with the same rows whatever the SQL said, which is the
   most any exact store of answers could reach, 9.5%. With the job split
   into topics, nothing was repeated at all, by any count.
2. **The agents did ask the same things.** All ten agents on the same job
   opened with revenue by year. They wrote it as six different statements
   that gave five different tables: one counts lines, one counts orders,
   one divides by a million, two add a column for returns. An answer store
   sees six questions. All ten reports ended with the same five findings
   (flat revenue of 9.4 to 9.5 billion a year, no concentration, a quarter
   of revenue returned, 63% of lines late, a third of customers who never
   ordered).
3. **What they shared was the data, and block sharing already uses that.**
   Nine tenths of the bytes the questions needed were needed by more than
   one agent. The far origin sent every block once, 80 MB, and the nodes
   passed the other 681 MB among themselves. The ten opening questions
   each needed the same 54 MB and each got its answer in about 9 seconds,
   which is what the far link takes to send 54 MB once.
4. **They asked at the same moment.** The ten openers started within 1.1
   seconds of each other, so even identical statements found no answer
   ready: of the 5 statement repeats, 4 were asked while the first asker
   was still waiting. A store of answers would also have to let a node
   wait for an answer someone else is computing.
5. **Where the waiting went.** The same-job group waited 148 seconds in
   all; with the data at hand the same questions take 30 seconds. So four
   fifths of the waiting was for data, and most of that was the ten
   opening questions.

### What this means for sharing answers

- **Reusing answers by exact question: not worth building for
  agents that write their own SQL.** Measured under the line set
  beforehand in both groups.
- **Asking a neighbour to compute is not settled by this
  measurement,** because it needs no repeat. Its case is a reader that
  needs little from a large dataset its neighbours hold. Here the dataset
  is small and nobody held it at the start, so there was no neighbour to
  ask in the seconds that mattered.
- **The repetition that exists is in meaning, not in text.** To use it, a
  store would have to recognise that two different statements want the
  same numbers. That is a much harder thing than reuse by exact question, and this
  measurement does not say how much it would catch. A cheaper way to the
  same end is to stop the statements from differing: summary tables
  published with the data, or a small fixed vocabulary of
  measures and groupings that agents ask through.

### What this does not cover

- One run of each group, ten agents each. The split group asked only 59
  questions.
- All twenty agents were instances of one language model with the same
  instructions. Another model, or agents with different instructions,
  may word things more alike or less.
- The data is synthetic and nearly uniform: no region, product or year
  stands out, which is why every agent found the same bland facts. Real
  data could pull agents apart or toward the same striking fact.
- Free SQL only. Dashboards and reporting tools send the same statement
  from every machine; published figures for such workloads show many
  repeats ([an analysis of the Amazon Redshift fleet, VLDB
  2024](https://www.vldb.org/pvldb/vol17/p3694-saxena.pdf)), and this
  measurement says nothing
  against them.
- "Same rows" is exact: an answer that could have been worked out from
  another agent's answer (the same numbers with a column more or less) is
  not counted. So 9.5% is the ceiling for exact reuse, not for every
  clever kind.
- Agents were allowed 20 questions and used fewer. Longer jobs may differ.
- Swarm, nodes and agents were on one machine, as everywhere in this file.

### Reproducing it

`examples/agents/README.md` has the commands. The analysis runs every
distinct question once more on a fresh node to learn which blocks it
needs; the sum over the agents (761 MB and 548 MB) came out equal to what
the nodes' own counters showed during the runs, to the megabyte.

