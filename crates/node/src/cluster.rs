//! Assemble one origin, one coordinator and any number of clients.
//!
//! The nodes come back in address order — origin, coordinator, then the
//! clients — ready to be placed on either network.

use chorusdb_core::{PublicKey, Signer};
use chorusdb_engine::datagen::Dataset;
use chorusdb_engine::Rng;
use chorusdb_net::{Node, NodeId};

use crate::cache::EvictionPolicy;
use crate::client::{Announce, Client, ClientConfig, ClientReport, SourcePolicy, Workload};
use crate::coordinator::{Coordinator, CoordinatorStats};
use crate::origin::{Admission, Origin, OriginStats};
use crate::{shared, Shared};

/// The origin's address.
pub const ORIGIN: NodeId = 0;
/// The coordinator's address.
pub const COORDINATOR: NodeId = 1;

/// The address of client number `i` (counting from 0).
pub fn client_id(i: usize) -> NodeId {
    2 + i as NodeId
}

/// Client settings that are the same for every client in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tuning {
    /// Swarm (`true`) or origin-only baseline (`false`).
    pub peer_sharing: bool,
    /// Where swarm clients look for blobs.
    pub source: SourcePolicy,
    /// Cache budget in bytes.
    pub budget_bytes: u64,
    /// Eviction policy.
    pub eviction: EvictionPolicy,
    /// Replica count at which a chunk counts as well-replicated.
    pub well_replicated: u32,
    /// Most transfers in flight per client.
    pub max_parallel: usize,
    /// Most transfers in flight from one peer.
    pub max_per_peer: usize,
    /// Gossip fan-out.
    pub gossip_fanout: usize,
    /// When clients tell the directory about chunks stored and evicted.
    pub announce: Announce,
    /// Clients share fetches that are under way, and the directory keeps
    /// track of them (`ClientConfig::share_fetches`).
    pub share_fetches: bool,
    /// Clients give up on a client that does not answer in time
    /// (`ClientConfig::deadlines`).
    pub deadlines: bool,
}

impl Tuning {
    /// The swarm as briefed, with the given cache budget.
    pub fn swarm(budget_bytes: u64) -> Tuning {
        Tuning {
            peer_sharing: true,
            source: SourcePolicy::PeersFirst,
            budget_bytes,
            eviction: EvictionPolicy::ReplicationFirst,
            well_replicated: 3,
            max_parallel: 6,
            max_per_peer: 2,
            gossip_fanout: 3,
            announce: Announce::EachChunk,
            share_fetches: false,
            deadlines: false,
        }
    }

    /// The origin-only baseline: same clients, peer sharing off. With no
    /// replica information the cache falls back to least-recently-used.
    pub fn baseline(budget_bytes: u64) -> Tuning {
        Tuning { peer_sharing: false, eviction: EvictionPolicy::Lru, ..Tuning::swarm(budget_bytes) }
    }

    /// The swarm with the two changes made after experiment A: clients use
    /// the origin while it has spare capacity (and other clients once it
    /// says it is busy), and caches drop the least recently used chunk.
    pub fn revised(budget_bytes: u64) -> Tuning {
        Tuning { source: SourcePolicy::OriginWhileIdle, eviction: EvictionPolicy::Lru, ..Tuning::swarm(budget_bytes) }
    }

    /// The swarm with one source rule in place of the two fixed orders:
    /// every request goes to the source expected to answer it soonest.
    /// Least-recently-used eviction, as in the revised swarm.
    pub fn soonest(budget_bytes: u64) -> Tuning {
        Tuning { source: SourcePolicy::Soonest, ..Tuning::revised(budget_bytes) }
    }

    /// As [`Tuning::soonest`], and a chunk that is already on its way to one
    /// client is not asked of the origin again by the next: the directory
    /// names clients that are fetching a chunk, and a client takes such a
    /// client's copy when that is expected sooner than the origin's or the
    /// origin is busy. Clients also give up on a client that does not
    /// answer in time.
    pub fn sharing_fetches(budget_bytes: u64) -> Tuning {
        Tuning { share_fetches: true, deadlines: true, ..Tuning::soonest(budget_bytes) }
    }
}

/// What the observer of a run can read afterwards (or during it).
pub struct Handles {
    /// The origin's counters.
    pub origin: Shared<OriginStats>,
    /// The coordinator's counters.
    pub coordinator: Shared<CoordinatorStats>,
    /// One report per client, in address order.
    pub clients: Vec<Shared<ClientReport>>,
    /// The coordinator's public key.
    pub key: PublicKey,
}

/// Build the nodes for one run.
///
/// The coordinator's key and every client's tie-breaking seed are derived
/// from `seed`, so a run is reproducible. (A real deployment would generate
/// the key from a secure random source.)
pub fn build(
    dataset: &Dataset,
    seed: u64,
    tuning: Tuning,
    admission: Admission,
    workloads: Vec<Workload>,
) -> (Vec<Box<dyn Node>>, Handles) {
    let mut rng = Rng::for_stream(seed, 0xC0FFEE);
    let mut key_seed = [0u8; 32];
    for part in key_seed.chunks_mut(8) {
        part.copy_from_slice(&rng.next_u64().to_le_bytes());
    }
    let signer = Signer::from_seed(key_seed);
    let key = signer.public_key();

    let origin_stats = shared(OriginStats::default());
    let mut origin = Origin::with_admission(origin_stats.clone(), admission);
    origin.load(dataset);

    let coordinator_stats = shared(CoordinatorStats::default());
    let mut coordinator =
        Coordinator::new(signer, dataset.manifest_blob.name(), ORIGIN, rng.next_u64(), coordinator_stats.clone());
    if tuning.share_fetches {
        coordinator = coordinator.naming_fetchers();
    }

    let mut nodes: Vec<Box<dyn Node>> = vec![Box::new(origin), Box::new(coordinator)];
    let mut reports = Vec::with_capacity(workloads.len());
    for workload in workloads {
        let report = shared(ClientReport::default());
        let cfg = ClientConfig {
            origin: ORIGIN,
            coordinator: COORDINATOR,
            coordinator_key: key,
            peer_sharing: tuning.peer_sharing,
            source: tuning.source,
            budget_bytes: tuning.budget_bytes,
            eviction: tuning.eviction,
            well_replicated: tuning.well_replicated,
            max_parallel: tuning.max_parallel,
            max_per_peer: tuning.max_per_peer,
            gossip_fanout: tuning.gossip_fanout,
            announce: tuning.announce,
            seed: rng.next_u64(),
            tables: true,
            share_fetches: tuning.share_fetches,
            deadlines: tuning.deadlines,
            check_every: 0,
            blocks_elsewhere: false,
        };
        nodes.push(Box::new(Client::new(cfg, workload, report.clone())));
        reports.push(report);
    }
    (nodes, Handles { origin: origin_stats, coordinator: coordinator_stats, clients: reports, key })
}
