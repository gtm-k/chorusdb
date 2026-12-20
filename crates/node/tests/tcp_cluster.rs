//! The end-to-end check on real sockets: an origin, a coordinator and four
//! clients, each on its own localhost TCP port, run queries and one write.
//! The node code is byte-for-byte the code the simulator runs.

mod common;

use std::thread;
use std::time::{Duration, Instant};

use chorusdb_core::Scalar;
use chorusdb_net::tcp;
use chorusdb_net::MILLI;
use chorusdb_node::client::{Task, Update, Via, Workload};
use chorusdb_node::cluster::{build, Tuning};
use chorusdb_node::origin::Admission;
use common::{add_to_quantity, dataset, reference, templates};

#[test]
fn six_nodes_on_localhost_tcp_agree_on_every_answer() {
    let busy = six_nodes(Tuning::swarm(u64::MAX), Admission::default());
    assert_eq!(busy, 0);
}

/// The same check for the revised swarm, with an origin that calls itself
/// busy after about one chunk, so both `GetIfIdle` answers travel over real
/// sockets.
#[test]
fn six_nodes_of_the_revised_swarm_agree_on_every_answer_over_tcp() {
    let admission = Admission { uplink: 125_000, busy_after: 60 * MILLI };
    let busy = six_nodes(Tuning::revised(u64::MAX), admission);
    assert!(busy > 0, "the origin never said busy");
}

/// The soonest-source rule over real sockets: here the timings it learns
/// from are wall-clock times, not simulated ones.
#[test]
fn six_nodes_with_the_soonest_rule_agree_on_every_answer_over_tcp() {
    let admission = Admission { uplink: 125_000, busy_after: 60 * MILLI };
    six_nodes(Tuning::soonest(u64::MAX), admission);
}

/// Run the check and return how often the origin answered `Busy`.
fn six_nodes(tuning: Tuning, admission: Admission) -> u64 {
    let ds = dataset();
    let row = 1_234u64;
    let (new_value, new_blob, v2) = add_to_quantity(&ds, row, 100);
    let want_v1 = reference(&ds, &ds.manifest, &[]);
    let want_v2 = reference(&ds, &v2, std::slice::from_ref(&new_blob));
    assert_ne!(want_v1[2], want_v2[2]);

    // Four clients, 40 queries each with 20 ms of think time, joining 40 ms
    // apart. Client 1 changes one value early in the run.
    let t = templates();
    let clients = 4;
    let mut work: Vec<Workload> = (0..clients)
        .map(|i| Workload {
            start_at: 40 * MILLI * i as u64,
            templates: t.clone(),
            steps: (0..40).map(|k| (20 * MILLI, Task::Query { template: (k + i) % t.len() })).collect(),
            writes: Vec::new(),
        })
        .collect();
    work[1].writes.push((100 * MILLI, Update { row, column: "quantity".into(), value: Scalar::I64(new_value) }));

    let (nodes, h) = build(&ds, 7, tuning, admission, work);
    let cluster = tcp::spawn(nodes).expect("bind localhost sockets");
    assert_eq!(cluster.addrs().len(), clients + 2);

    let deadline = Instant::now() + Duration::from_secs(120);
    while !h.clients.iter().all(|c| c.lock().unwrap().done) {
        assert!(Instant::now() < deadline, "clients did not finish in time");
        thread::sleep(Duration::from_millis(5));
    }
    let traffic = cluster.shutdown();

    let mut from_peers = 0;
    let mut busy_received = 0;
    let (mut saw_v1, mut saw_v2) = (0, 0);
    for (i, c) in h.clients.iter().enumerate() {
        let r = c.lock().unwrap();
        assert!(r.errors.is_empty(), "client {i}: {:?}", r.errors);
        assert_eq!(r.queries.len(), 40);
        let mut last_version = 0;
        for q in &r.queries {
            assert!(q.ok);
            // Each answer equals the reference for exactly the version the
            // query says it ran on: no query mixed two versions.
            let want = match q.version {
                1 => &want_v1,
                2 => &want_v2,
                v => panic!("unexpected version {v}"),
            };
            assert_eq!(q.digest, want[q.template as usize], "client {i} template {}", q.template);
            assert!(q.version >= last_version, "versions never go backwards");
            last_version = q.version;
            if q.version == 1 {
                saw_v1 += 1;
            } else {
                saw_v2 += 1;
            }
        }
        assert_eq!(last_version, 2, "client {i} never read the new value");
        assert_eq!(r.stats.verify_failures, 0);
        from_peers += r.stats.bytes_from_peers;
        busy_received += r.stats.busy_received;
    }
    assert!(saw_v1 > 0 && saw_v2 > 0, "v1 {saw_v1} v2 {saw_v2}");
    assert!(from_peers > 0, "clients fetched chunks from each other");

    let writer = h.clients[1].lock().unwrap();
    assert_eq!(writer.writes.len(), 1);
    assert!(writer.writes[0].ok);
    assert_eq!(writer.writes[0].version, 2);
    assert_eq!(writer.heads.last().unwrap().via, Via::OwnWrite);

    let origin = h.origin.lock().unwrap();
    assert_eq!((origin.puts, origin.confirmed, origin.refused), (2, 1, 0));
    let coordinator = h.coordinator.lock().unwrap();
    assert_eq!((coordinator.committed, coordinator.version), (1, 2));

    for (id, t) in traffic.iter().enumerate() {
        assert_eq!(t.bad_connections, 0, "node {id}");
        assert_eq!(t.send_failures, 0, "node {id}");
        assert!(t.sent_msgs > 0 && t.recv_msgs > 0, "node {id}");
    }
    assert_eq!(origin.busy, busy_received);
    eprintln!(
        "tcp check: {} queries ({saw_v1} on v1, {saw_v2} on v2), {from_peers} bytes from peers, {} bytes from the origin ({} busy answers), coordinator moved {} bytes in {} messages",
        saw_v1 + saw_v2,
        origin.bytes_served,
        origin.busy,
        traffic[1].sent_bytes + traffic[1].recv_bytes,
        traffic[1].sent_msgs + traffic[1].recv_msgs,
    );
    // The coordinator carries metadata only: no chunk ever passes through it.
    assert!(traffic[1].sent_bytes + traffic[1].recv_bytes < 400_000, "{:?}", traffic[1]);
    origin.busy
}
