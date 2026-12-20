//! End-to-end behaviour of origin, coordinator and clients on the simulator.

mod common;

use chorusdb_core::Scalar;
use chorusdb_engine::datagen::{generate_sales, Dataset, SalesSpec};
use chorusdb_net::sim::{NodeSpec, Sim};
use chorusdb_net::{Micros, MILLI, SECOND};
use chorusdb_node::cache::EvictionPolicy;
use chorusdb_node::client::{Announce, ClientReport, Task, Update, Via, Workload};
use chorusdb_node::cluster::{build, Handles, Tuning};
use chorusdb_node::origin::Admission;
use common::{add_to_quantity, dataset, reference, templates};

/// The origin's link in these tests, and when it says "busy".
fn origin_spec() -> NodeSpec {
    NodeSpec::mbit(200, 1000, 10, 1000)
}

fn admission() -> Admission {
    Admission { uplink: origin_spec().up, busy_after: 60 * MILLI }
}

fn client_spec(i: usize) -> NodeSpec {
    NodeSpec::mbit(20, 100, 5 + 3 * i as u64, 1000)
}

/// Each client runs `rounds` passes over all templates, in a rotated order.
fn workloads(n: usize, rounds: usize, stagger: Micros) -> Vec<Workload> {
    let t = templates();
    (0..n)
        .map(|i| Workload {
            start_at: stagger * i as u64,
            templates: t.clone(),
            steps: (0..rounds * t.len()).map(|k| (200 * MILLI, Task::Query { template: (k + i) % t.len() })).collect(),
            writes: Vec::new(),
        })
        .collect()
}

fn run(ds: &Dataset, tuning: Tuning, work: Vec<Workload>) -> (Handles, Sim) {
    run_with(ds, tuning, origin_spec(), admission(), work)
}

fn run_with(
    ds: &Dataset,
    tuning: Tuning,
    origin: NodeSpec,
    admission: Admission,
    work: Vec<Workload>,
) -> (Handles, Sim) {
    run_on(ds, tuning, origin, admission, client_spec, work)
}

/// Like `run_with`, with the clients' links given by `client`.
fn run_on(
    ds: &Dataset,
    tuning: Tuning,
    origin: NodeSpec,
    admission: Admission,
    client: fn(usize) -> NodeSpec,
    work: Vec<Workload>,
) -> (Handles, Sim) {
    let n = work.len();
    let (nodes, handles) = build(ds, 99, tuning, admission, work);
    let mut sim = Sim::new();
    let mut specs = vec![origin, NodeSpec::mbit(100, 100, 10, 1000)];
    specs.extend((0..n).map(client));
    for (spec, node) in specs.into_iter().zip(nodes) {
        sim.add_node(spec, node);
    }
    sim.run();
    (handles, sim)
}

fn reports(h: &Handles) -> Vec<ClientReport> {
    h.clients.iter().map(|c| c.lock().unwrap().clone()).collect()
}

#[test]
fn swarm_answers_match_the_reference_and_peers_carry_data() {
    let ds = dataset();
    let want = reference(&ds, &ds.manifest, &[]);
    let (h, _) = run(&ds, Tuning::swarm(u64::MAX), workloads(5, 2, 2 * SECOND));
    let reports = reports(&h);
    let mut from_peers = 0;
    let mut from_origin = 0;
    for r in &reports {
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert!(r.done);
        assert_eq!(r.queries.len(), 10);
        for q in &r.queries {
            assert!(q.ok);
            assert_eq!(q.version, 1);
            assert_eq!(q.digest, want[q.template as usize], "template {}", q.template);
            assert!(q.end > q.start);
        }
        assert_eq!(r.stats.verify_failures, 0);
        from_peers += r.stats.bytes_from_peers;
        from_origin += r.stats.bytes_from_origin;
    }
    // Later clients find most chunks on earlier ones.
    assert!(from_peers > from_origin, "peers {from_peers} origin {from_origin}");
    assert_eq!(h.origin.lock().unwrap().bytes_served, from_origin);
    let served: u64 = reports.iter().map(|r| r.stats.bytes_served).sum();
    assert_eq!(served, from_peers);
    // The first client had nobody to ask.
    assert_eq!(reports[0].queries[0].bytes_from_peers, 0);
    // A second pass over the same templates is answered from the local cache.
    for r in &reports {
        for q in &r.queries[5..] {
            assert_eq!(q.chunks_fetched, 0);
        }
    }
}

#[test]
fn baseline_uses_only_the_origin_and_gives_the_same_answers() {
    let ds = dataset();
    let want = reference(&ds, &ds.manifest, &[]);
    let (h, _) = run(&ds, Tuning::baseline(u64::MAX), workloads(4, 1, SECOND));
    for r in reports(&h) {
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert_eq!(r.queries.len(), 5);
        for q in &r.queries {
            assert_eq!(q.digest, want[q.template as usize]);
            assert_eq!(q.bytes_from_peers, 0);
        }
        assert_eq!(r.stats.bytes_from_peers, 0);
        assert_eq!(r.stats.bytes_served, 0);
        assert_eq!(r.stats.lookups, 0);
        assert_eq!(r.stats.gossip_sent, 0);
    }
    let c = h.coordinator.lock().unwrap();
    assert_eq!(c.received.get("WhoHas"), None);
    assert_eq!(c.received.get("Have"), None);
    assert_eq!(c.received.get("Join"), None);
    assert_eq!(c.received.get("GetHead"), Some(&20));
}

#[test]
fn a_lone_client_of_the_revised_swarm_is_exactly_as_fast_as_the_baseline() {
    let ds = dataset();
    let want = reference(&ds, &ds.manifest, &[]);
    let budget = ds.chunk_bytes() / 5;
    let (base, _) = run(&ds, Tuning::baseline(budget), workloads(1, 3, 0));
    let (revised, _) = run(&ds, Tuning::revised(budget), workloads(1, 3, 0));
    let (base, revised) = (&reports(&base)[0], &reports(&revised)[0]);
    assert!(revised.errors.is_empty(), "{:?}", revised.errors);
    assert_eq!(revised.queries.len(), 15);
    for (i, (b, r)) in base.queries.iter().zip(&revised.queries).enumerate() {
        assert_eq!(r.digest, want[r.template as usize]);
        assert_eq!(r.bytes_from_peers, 0);
        assert_eq!(r.chunks_fetched, b.chunks_fetched);
        if i == 0 {
            // A swarm client fetches the manifest when it joins; a baseline
            // client fetches it as part of its first query.
            assert_eq!(b.bytes_from_origin - r.bytes_from_origin, ds.manifest_blob.len() as u64);
        } else {
            // Same chunks, all from the origin, in the same time.
            assert_eq!(r.bytes_from_origin, b.bytes_from_origin);
            assert_eq!(r.end - r.start, b.end - b.start, "query {i}");
        }
    }
    // The origin had room every time, and nothing was asked for twice.
    assert_eq!(revised.stats.busy_received, 0);
    assert_eq!(revised.stats.missing_received, 0);
    assert_eq!(revised.stats.bytes_from_origin, base.stats.bytes_from_origin);
}

#[test]
fn the_revised_swarm_uses_the_origin_while_it_is_idle() {
    let ds = dataset();
    let want = reference(&ds, &ds.manifest, &[]);
    // The origin's link is far larger than the demand, so it never refuses
    // and clients never need each other.
    let (h, _) = run(&ds, Tuning::revised(u64::MAX), workloads(5, 2, 2 * SECOND));
    for r in reports(&h) {
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert_eq!(r.queries.len(), 10);
        for q in &r.queries {
            assert_eq!(q.digest, want[q.template as usize]);
        }
        assert_eq!(r.stats.busy_received, 0);
        assert_eq!(r.stats.bytes_from_peers, 0);
    }
    assert_eq!(h.origin.lock().unwrap().busy, 0);
}

#[test]
fn when_the_origin_says_busy_the_revised_swarm_turns_to_peers() {
    let ds = dataset();
    let want = reference(&ds, &ds.manifest, &[]);
    // An origin with a 1 Mbit/s link that calls itself busy once 60 ms of
    // sending is queued: about one chunk at a time.
    let slow = NodeSpec::mbit(1, 1000, 10, 1000);
    let admission = Admission { uplink: slow.up, busy_after: 60 * MILLI };
    let tuning = Tuning::revised(u64::MAX);
    let (h, sim) = run_with(&ds, tuning, slow, admission, workloads(6, 2, SECOND));
    let reports = reports(&h);
    let mut busy = 0;
    let mut from_peers = 0;
    let mut from_origin = 0;
    for r in &reports {
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert!(r.done);
        assert_eq!(r.queries.len(), 10);
        for q in &r.queries {
            assert!(q.ok);
            assert_eq!(q.digest, want[q.template as usize], "template {}", q.template);
        }
        assert_eq!(r.stats.verify_failures, 0);
        busy += r.stats.busy_received;
        from_peers += r.stats.bytes_from_peers;
        from_origin += r.stats.bytes_from_origin;
        // A refused client backs off: it is refused at most once per
        // transfer slot per back-off period (100 ms at the shortest).
        let periods = sim.now() / (100 * MILLI) + 1;
        assert!(r.stats.busy_received <= tuning.max_parallel as u64 * periods);
    }
    let o = h.origin.lock().unwrap();
    assert!(busy > 0);
    assert_eq!(o.busy, busy);
    assert_eq!(o.bytes_served, from_origin);
    // Both sources were used: the origin for what nobody else had yet, and
    // other clients for most of the rest.
    assert!(from_origin > 0);
    assert!(from_peers > from_origin, "peers {from_peers} origin {from_origin}");
}

#[test]
fn runs_are_reproducible() {
    let ds = dataset();
    for tuning in [Tuning::swarm(600_000), Tuning::revised(600_000), Tuning::soonest(600_000)] {
        let go = || {
            let (h, sim) = run(&ds, tuning, workloads(6, 2, 300 * MILLI));
            let queries: Vec<_> = reports(&h).into_iter().flat_map(|r| r.queries).collect();
            (queries, sim.now(), sim.stats().events)
        };
        let a = go();
        let b = go();
        assert_eq!(a.0, b.0);
        assert_eq!((a.1, a.2), (b.1, b.2));
    }
}

#[test]
fn a_small_budget_forces_eviction_but_never_a_wrong_answer() {
    let ds = dataset();
    let want = reference(&ds, &ds.manifest, &[]);
    // The table is about 2 MB; allow each client roughly a fifth of it.
    let budget = ds.chunk_bytes() / 5;
    for policy in [EvictionPolicy::ReplicationFirst, EvictionPolicy::Lru] {
        let tuning = Tuning { eviction: policy, ..Tuning::swarm(budget) };
        let (h, _) = run(&ds, tuning, workloads(5, 3, 500 * MILLI));
        let mut evictions = 0;
        for r in reports(&h) {
            assert!(r.errors.is_empty(), "{:?}", r.errors);
            assert_eq!(r.queries.len(), 15);
            for q in &r.queries {
                assert_eq!(q.digest, want[q.template as usize]);
            }
            evictions += r.stats.evictions;
        }
        assert!(evictions > 0);
        // The directory forgets what clients drop: pairs never go negative
        // and stay within what the caches can hold.
        let pairs = h.coordinator.lock().unwrap().directory_pairs;
        assert!(pairs < 5 * 160 + 5, "{pairs}");
    }
}

#[test]
fn a_write_reaches_every_client_and_no_query_mixes_versions() {
    write_reaches_every_client(Tuning::swarm(u64::MAX));
}

#[test]
fn a_write_reaches_every_client_of_the_revised_swarm_too() {
    write_reaches_every_client(Tuning::revised(u64::MAX));
}

fn write_reaches_every_client(tuning: Tuning) {
    let ds = dataset();
    // The value to change: quantity of row 1234 (group 0), "10 becomes 11"
    // style. The new value also moves the chunk's max.
    let row = 1_234u64;
    let (new_value, new_blob, v2) = add_to_quantity(&ds, row, 100);
    let want_v1 = reference(&ds, &ds.manifest, &[]);
    let want_v2 = reference(&ds, &v2, std::slice::from_ref(&new_blob));
    assert_ne!(want_v1[2], want_v2[2]); // max(quantity) over the first days changes
    assert_eq!(want_v1[0], want_v2[0]); // a query on other rows does not

    let mut work = workloads(6, 6, 100 * MILLI);
    let write_at = 4 * SECOND;
    work[3].writes.push((write_at, Update { row, column: "quantity".into(), value: Scalar::I64(new_value) }));
    let (h, _) = run(&ds, tuning, work);
    let reports = reports(&h);

    let w = &reports[3].writes;
    assert_eq!(w.len(), 1);
    assert!(w[0].ok, "{:?}", reports[3].errors);
    assert_eq!(w[0].version, 2);
    assert_eq!(w[0].chunk_bytes, new_blob.len() as u64);
    let committed_at = w[0].end;
    assert!(committed_at > write_at);

    let o = h.origin.lock().unwrap();
    assert_eq!((o.puts, o.confirmed, o.refused), (2, 1, 0));
    let c = h.coordinator.lock().unwrap();
    assert_eq!((c.committed, c.version), (1, 2));

    let mut saw_v1 = 0;
    let mut saw_v2 = 0;
    for (i, r) in reports.iter().enumerate() {
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert_eq!(r.queries.len(), 30);
        let mut last_version = 0;
        for q in &r.queries {
            // Every result equals the reference for exactly the version it
            // says it ran on: no query mixed the two.
            let want = if q.version == 1 { &want_v1 } else { &want_v2 };
            assert!(q.version == 1 || q.version == 2);
            assert_eq!(q.digest, want[q.template as usize], "client {i} template {}", q.template);
            // Versions never go backwards on a client.
            assert!(q.version >= last_version);
            last_version = q.version;
            // A query issued after the commit sees the new version (pull).
            if q.start >= committed_at {
                assert_eq!(q.version, 2);
            }
            if q.version == 1 {
                saw_v1 += 1;
            } else {
                saw_v2 += 1;
            }
        }
        assert_eq!(last_version, 2, "client {i} never read the new value");
        assert_eq!(r.heads.last().unwrap().version, 2);
    }
    assert!(saw_v1 > 0 && saw_v2 > 0);
    // Gossip did reach at least one client before its next pull.
    assert!(reports.iter().any(|r| r.heads.iter().any(|e| e.version == 2 && e.via == Via::Gossip)));
    assert_eq!(reports[3].heads.last().unwrap().via, Via::OwnWrite);
}

#[test]
fn two_writers_racing_both_succeed_in_some_order() {
    let ds = dataset();
    let mut work = workloads(3, 1, 0);
    let at = 3 * SECOND;
    work[0].writes.push((at, Update { row: 10, column: "quantity".into(), value: Scalar::I64(77) }));
    work[1].writes.push((at, Update { row: 30_000, column: "region".into(), value: Scalar::Str("north".into()) }));
    let (h, _) = run(&ds, Tuning::swarm(u64::MAX), work);
    let reports = reports(&h);
    let (a, b) = (&reports[0].writes[0], &reports[1].writes[0]);
    assert!(a.ok && b.ok, "{:?} {:?}", reports[0].errors, reports[1].errors);
    // Optimistic concurrency: one got version 2, the other was told "stale",
    // redid its work on version 2 and got version 3.
    let mut versions = [a.version, b.version];
    versions.sort();
    assert_eq!(versions, [2, 3]);
    assert_eq!(a.retries + b.retries, 1);
    let c = h.coordinator.lock().unwrap();
    assert_eq!((c.committed, c.stale, c.version), (2, 1, 3));
}

#[test]
fn a_write_with_the_wrong_type_fails_cleanly() {
    let ds = dataset();
    let mut work = workloads(2, 1, 0);
    work[0].writes.push((SECOND, Update { row: 5, column: "quantity".into(), value: Scalar::F64(1.5) }));
    work[1].writes.push((SECOND, Update { row: 10_000_000, column: "quantity".into(), value: Scalar::I64(1) }));
    let (h, _) = run(&ds, Tuning::swarm(u64::MAX), work);
    let reports = reports(&h);
    for r in &reports[..2] {
        assert_eq!(r.writes.len(), 1);
        assert!(!r.writes[0].ok);
        assert_eq!(r.errors.len(), 1);
        assert!(r.done);
    }
    assert_eq!(h.coordinator.lock().unwrap().version, 1);
}

// ---------------------------------------------------- the soonest-source rule

/// Total query time, bytes from the origin and bytes from other clients over
/// a whole run, after checking every answer against the reference.
fn totals(ds: &Dataset, h: &Handles) -> (u64, u64, u64) {
    let want = reference(ds, &ds.manifest, &[]);
    let mut out = (0, 0, 0);
    for r in reports(h) {
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert!(r.done);
        assert_eq!(r.stats.verify_failures, 0);
        for q in &r.queries {
            assert!(q.ok);
            assert_eq!(q.digest, want[q.template as usize], "template {}", q.template);
            out.0 += q.end - q.start;
        }
        out.1 += r.stats.bytes_from_origin;
        out.2 += r.stats.bytes_from_peers;
    }
    out
}

fn peers_first_lru(budget: u64) -> Tuning {
    Tuning { eviction: EvictionPolicy::Lru, ..Tuning::swarm(budget) }
}

#[test]
fn a_lone_client_with_the_soonest_rule_is_as_fast_as_the_baseline() {
    let ds = dataset();
    let budget = ds.chunk_bytes() / 5;
    let (base, _) = run(&ds, Tuning::baseline(budget), workloads(1, 6, 0));
    let (soonest, _) = run(&ds, Tuning::soonest(budget), workloads(1, 6, 0));
    totals(&ds, &soonest);
    let (base, soonest) = (&reports(&base)[0], &reports(&soonest)[0]);
    assert_eq!(soonest.queries.len(), 30);
    for (i, (b, s)) in base.queries.iter().zip(&soonest.queries).enumerate() {
        assert_eq!(s.chunks_fetched, b.chunks_fetched);
        // Nobody else exists: everything comes from the origin, and (after
        // the first query, where the two fetch the manifest at different
        // moments) as fast as without a swarm, give or take a millisecond.
        assert_eq!(s.bytes_from_peers, 0);
        if i > 0 {
            assert!(s.end - s.start <= b.end - b.start + MILLI, "query {i}");
        }
    }
    assert_eq!(soonest.stats.busy_received, 0);
    assert_eq!(soonest.stats.bytes_from_origin, base.stats.bytes_from_origin);
}

#[test]
fn with_a_far_origin_the_soonest_rule_fetches_from_other_clients() {
    let ds = dataset();
    let budget = ds.chunk_bytes() / 5;
    // The origin is 100 ms away; the clients are 1 to 3 ms away on fast links.
    let far = NodeSpec::mbit(100, 1000, 100, 1000);
    let admission = Admission { uplink: far.up, busy_after: 60 * MILLI };
    let near: fn(usize) -> NodeSpec = |i| NodeSpec::mbit(1000, 1000, 1 + (i as u64 % 3), 1000);
    let go = |tuning| {
        let (h, _) = run_on(&ds, tuning, far, admission, near, workloads(8, 6, SECOND));
        totals(&ds, &h)
    };
    let soonest = go(Tuning::soonest(budget));
    let origin_while_idle = go(Tuning::revised(budget));
    let peers_first = go(peers_first_lru(budget));
    // "Origin while idle" never leaves the far origin; the soonest rule
    // does, and is about as fast as asking other clients first.
    assert_eq!(origin_while_idle.2, 0);
    assert!(soonest.2 > 0);
    assert!(soonest.0 * 10 < origin_while_idle.0 * 9, "{soonest:?} {origin_while_idle:?}");
    assert!(soonest.0 * 100 <= peers_first.0 * 105, "{soonest:?} {peers_first:?}");
}

#[test]
fn with_an_idle_origin_nearby_the_soonest_rule_mostly_uses_it() {
    let ds = dataset();
    let budget = ds.chunk_bytes() / 5;
    let go = |tuning| {
        let (h, _) = run(&ds, tuning, workloads(8, 6, SECOND));
        totals(&ds, &h)
    };
    let soonest = go(Tuning::soonest(budget));
    let peers_first = go(peers_first_lru(budget));
    // Other clients have 20 Mbit/s uplinks; the origin has 200 Mbit/s and
    // is idle. Asking other clients first is the slow choice here.
    assert!(peers_first.2 > peers_first.1);
    assert!(soonest.1 > soonest.2, "{soonest:?}");
    assert!(soonest.0 * 100 < peers_first.0 * 85, "{soonest:?} {peers_first:?}");
}

#[test]
fn a_write_reaches_every_client_with_the_soonest_rule_too() {
    write_reaches_every_client(Tuning::soonest(u64::MAX));
}

#[test]
fn reporting_in_batches_gives_the_same_answers_with_fewer_messages() {
    let ds = dataset();
    let budget = ds.chunk_bytes() / 5;
    // (query time, origin bytes, peer bytes), reports received, "not here" answers
    let go = |tuning| {
        let (h, _) = run(&ds, tuning, workloads(8, 6, SECOND));
        let t = totals(&ds, &h);
        let c = h.coordinator.lock().unwrap();
        let told = ["Have", "Dropped"].iter().map(|k| c.received.get(k).copied().unwrap_or(0)).sum::<u64>();
        let missing: u64 = reports(&h).iter().map(|r| r.stats.missing_sent).sum();
        (t, told, missing)
    };
    let batched = |within| Tuning { announce: Announce::Batched { within }, ..Tuning::soonest(budget) };
    let each = go(Tuning::soonest(budget));
    let per_question = go(batched(Micros::MAX));
    let within_100ms = go(batched(100 * MILLI));
    // Every answer is right in all three (checked in `totals`) and other
    // clients still carry data.
    assert!(per_question.0 .2 > 0 && within_100ms.0 .2 > 0, "{per_question:?} {within_100ms:?}");
    // One report per question: the directory hears at most twice per
    // question (8 clients, 30 questions each), plus once per client for
    // the manifest.
    assert!(per_question.1 <= 2 * 8 * 30 + 8, "{per_question:?}");
    assert!(per_question.1 * 2 < each.1, "{per_question:?} {each:?}");
    // A report at least every 100 ms sits between the two.
    assert!(within_100ms.1 < each.1, "{within_100ms:?} {each:?}");
    assert!(within_100ms.1 >= per_question.1, "{within_100ms:?} {per_question:?}");
    // The price is a directory that lags: it may name a client that has
    // just evicted the chunk. That stays rare.
    assert!(per_question.2 <= each.2 + 8 * 30 / 10, "{per_question:?} {each:?}");
    assert!(within_100ms.2 <= each.2 + 8 * 30 / 10, "{within_100ms:?} {each:?}");
}

// ------------------------------------------------- sharing fetches under way

/// Every client runs the same questions in the same order, starting at the
/// same moment: as many clients as possible want the same chunk at once.
fn same_for_all(n: usize, rounds: usize) -> Vec<Workload> {
    let t = templates();
    (0..n)
        .map(|_| Workload {
            start_at: 0,
            templates: t.clone(),
            steps: (0..rounds * t.len()).map(|k| (200 * MILLI, Task::Query { template: k % t.len() })).collect(),
            writes: Vec::new(),
        })
        .collect()
}

#[test]
fn when_all_start_at_once_a_chunk_leaves_the_far_origin_about_once() {
    // Chunks large enough to be bulk transfers, which share a link's speed.
    let ds = generate_sales(&SalesSpec { rows: 200_000, rows_per_group: 16_384, days: 100, seed: 5 });
    // A slow origin 100 ms away (10 Mbit/s: its line is what everyone waits
    // for); the clients are 1 to 3 ms from each other on fast links.
    let far = NodeSpec::mbit(10, 1000, 100, 1000);
    let admission = Admission { uplink: far.up, busy_after: 60 * MILLI };
    let near: fn(usize) -> NodeSpec = |i| NodeSpec::mbit(1000, 1000, 1 + (i as u64 % 3), 1000);
    let go = |tuning, n| {
        let (h, _) = run_on(&ds, tuning, far, admission, near, same_for_all(n, 1));
        let waited: u64 = reports(&h).iter().map(|r| r.stats.waited_for_fetcher).sum();
        let gave_up: u64 = reports(&h).iter().map(|r| r.stats.gave_up_on_peer).sum();
        (totals(&ds, &h), waited, gave_up)
    };
    let (alone, _, _) = go(Tuning::sharing_fetches(u64::MAX), 1);
    let (before, _, _) = go(Tuning::soonest(u64::MAX), 10);
    let (after, waited, gave_up) = go(Tuning::sharing_fetches(u64::MAX), 10);
    eprintln!("alone {alone:?}\nbefore {before:?}\nafter {after:?} waited {waited} gave up {gave_up}");
    // One client alone needs `alone.1` bytes from the origin. Ten clients
    // asking for the same chunks at the same moment used to pull several
    // times that; now a chunk on its way to one is not asked for again.
    assert!(before.1 > 3 * alone.1, "{before:?} {alone:?}");
    assert!(after.1 * 10 <= alone.1 * 13, "{after:?} {alone:?}");
    assert!(waited > 0);
    assert_eq!(gave_up, 0);
    // And the ten together wait far less than they did.
    assert!(after.0 * 3 < before.0, "{after:?} {before:?}");
}

#[test]
fn sharing_fetches_changes_nothing_for_a_client_alone_or_an_idle_origin_nearby() {
    let ds = dataset();
    let budget = ds.chunk_bytes() / 5;
    let go = |tuning, n| {
        let (h, _) = run(&ds, tuning, workloads(n, 6, SECOND));
        totals(&ds, &h)
    };
    // Alone: the same bytes from the same place, and the same time to
    // within a thousandth (the directory's answers are a few bytes longer).
    let (alone, alone_before) = (go(Tuning::sharing_fetches(budget), 1), go(Tuning::soonest(budget), 1));
    assert_eq!((alone.1, alone.2), (alone_before.1, alone_before.2));
    assert!(alone.0.abs_diff(alone_before.0) * 1000 < alone_before.0, "{alone:?} {alone_before:?}");
    let (soonest, sharing) = (go(Tuning::soonest(budget), 8), go(Tuning::sharing_fetches(budget), 8));
    eprintln!("soonest {soonest:?}\nsharing {sharing:?}");
    assert!(sharing.0 * 100 <= soonest.0 * 105, "{sharing:?} {soonest:?}");
}
