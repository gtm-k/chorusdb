//! A whole swarm inside one program, on this machine.
//!
//! One origin, one coordinator and any number of nodes, each on its own
//! real TCP port, each node with its own HTTP door. It exists to try
//! ChorusDB out and to test it end to end. Every block is held in memory.
//! (For one program per machine see [`crate::serve`] and [`crate::node`].)

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use chorusdb_core::{PublicKey, Signer};
use chorusdb_net::tcp::{self, Link, TcpCluster};
use chorusdb_net::{Node, MILLI};
use chorusdb_node::client::{Client, ClientReport, Workload};
use chorusdb_node::cluster::{client_id, Tuning, COORDINATOR, ORIGIN};
use chorusdb_node::coordinator::{Coordinator, CoordinatorStats};
use chorusdb_node::origin::{Admission, Origin, OriginStats};
use chorusdb_node::{shared, Shared};

use crate::node::{client_config, taking, DoorOptions, NodeDoor};
use crate::publish::Published;
use crate::{listen_on, random_seed};

/// How a local swarm is set up.
pub struct Options {
    /// Number of nodes (each with its own door).
    pub nodes: usize,
    /// Each node's cache limit in bytes.
    pub cache_bytes: u64,
    /// The first door's port; node `i` listens on `first_port + i`.
    /// 0 lets the operating system choose every port.
    pub first_port: u16,
    /// How long a reader waits for the node before giving up.
    pub timeout: Duration,
    /// `false`: nodes fetch from the origin only and never from each other
    /// (the baseline a swarm is compared with).
    pub sharing: bool,
    /// `true` (the default): a block that is already on its way to one node
    /// is not asked of the origin again by the next. `false`: as first
    /// built and measured, for comparison.
    pub share_fetches: bool,
    /// Make the origin slow and distant, to see on one machine what a far
    /// origin does. `None`: the origin is as fast as the machine allows.
    pub origin_link: Option<Link>,
}

impl Options {
    /// `nodes` nodes that share, each keeping up to `cache_bytes`, doors on
    /// ports chosen by the operating system, a fast origin.
    pub fn new(nodes: usize, cache_bytes: u64) -> Options {
        Options {
            nodes,
            cache_bytes,
            first_port: 0,
            timeout: Duration::from_secs(120),
            sharing: true,
            share_fetches: true,
            origin_link: None,
        }
    }
}

/// One node of a local swarm.
pub struct LocalNode {
    /// Where its door listens.
    pub http: SocketAddr,
    /// What the node has done so far.
    pub report: Shared<ClientReport>,
    door: NodeDoor,
}

impl LocalNode {
    /// Requests answered, body bytes sent and requests refused by the door.
    pub fn http_counts(&self) -> (u64, u64, u64) {
        self.door.counts()
    }
}

/// A running local swarm.
pub struct LocalSwarm {
    cluster: TcpCluster,
    /// The nodes, in order.
    pub nodes: Vec<LocalNode>,
    /// The origin's counters.
    pub origin: Shared<OriginStats>,
    /// The coordinator's counters.
    pub coordinator: Shared<CoordinatorStats>,
    /// The key heads are checked against.
    pub key: PublicKey,
}

/// Start a swarm serving `published`.
///
/// Ensures: on success the origin holds every blob of `published`, the
/// coordinator's first head names its catalog, and each node's door is
/// accepting connections on `127.0.0.1`.
pub fn start(published: &Published, options: &Options) -> io::Result<LocalSwarm> {
    let signer = Signer::from_seed(random_seed()?);
    let key = signer.public_key();
    let mut seeds = [0u8; 32];
    seeds.copy_from_slice(&random_seed()?);
    let seed_at = |i: usize| u64::from_le_bytes(seeds[8 * (i % 4)..8 * (i % 4) + 8].try_into().unwrap()) ^ i as u64;

    let origin_stats = shared(OriginStats::default());
    // An origin that knows its link is slow tells nodes "busy" once it has
    // 60 ms of sending queued, as in the experiments.
    let admission = match options.origin_link {
        Some(link) if link.rate > 0 => Admission { uplink: link.rate, busy_after: 60 * MILLI },
        _ => Admission::default(),
    };
    let mut origin = Origin::with_admission(origin_stats.clone(), admission);
    for blob in published.blobs.values() {
        origin.store(blob.clone());
    }
    let coordinator_stats = shared(CoordinatorStats::default());
    let mut coordinator =
        Coordinator::new(signer, published.catalog.name(), ORIGIN, seed_at(0), coordinator_stats.clone());
    let share_fetches = options.sharing && options.share_fetches;
    if share_fetches {
        coordinator = coordinator.naming_fetchers();
    }
    assert_eq!((ORIGIN, COORDINATOR), (0, 1), "nodes are spawned in address order");

    // The rule measured in the experiments: ask whichever source has been
    // answering soonest; report to the directory in batches.
    let tuning = match (options.sharing, share_fetches) {
        (true, true) => Tuning::sharing_fetches(options.cache_bytes),
        (true, false) => Tuning::soonest(options.cache_bytes),
        (false, _) => Tuning::baseline(options.cache_bytes),
    };
    let mut nodes: Vec<Box<dyn Node>> = vec![Box::new(origin), Box::new(coordinator)];
    let mut reports = Vec::new();
    for i in 0..options.nodes {
        let report = shared(ClientReport::default());
        let cfg = client_config(&tuning, key, seed_at(i + 1));
        nodes.push(Box::new(Client::new(cfg, Workload::default(), report.clone())));
        reports.push(report);
    }
    let mut links = vec![None; nodes.len()];
    links[ORIGIN as usize] = options.origin_link;
    let cluster = tcp::spawn_with_links(nodes, links)?;

    let mut local = Vec::new();
    for (i, report) in reports.into_iter().enumerate() {
        let port = if options.first_port == 0 { 0 } else { options.first_port + i as u16 };
        let listener = listen_on(SocketAddr::from((Ipv4Addr::LOCALHOST, port)), "--port P")?;
        let door = cluster.door(client_id(i)).expect("the node was just spawned");
        let door_options = DoorOptions {
            label: format!("node {}", i + 1),
            timeout: options.timeout,
            taking: taking(options.sharing, key, options.cache_bytes),
            keep_reading: false,
            source: None,
        };
        let door = NodeDoor::open(listener, door, report.clone(), door_options)?;
        local.push(LocalNode { http: door.addr(), report, door });
    }
    Ok(LocalSwarm { cluster, nodes: local, origin: origin_stats, coordinator: coordinator_stats, key })
}

impl LocalSwarm {
    /// Stop the doors and every node.
    pub fn shutdown(self) {
        for node in self.nodes {
            node.door.stop();
        }
        self.cluster.shutdown();
    }
}
