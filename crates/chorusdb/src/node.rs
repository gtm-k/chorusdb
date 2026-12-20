//! One node as a program of its own.
//!
//! A node joins a swarm knowing two things: the address of the coordinator
//! and the key heads are signed with. It asks the registry at that address
//! for an id, and from then on finds every other node through it. Readers
//! on its machine reach it through an HTTP door ([`crate::http`]).
//!
//! With a cache folder the node keeps its blocks on disk and offers them
//! again after a restart; without one it keeps them in memory.
//!
//! If the swarm leaves its files at a web address, the node learns that
//! address when it joins and fetches blocks from there instead of from
//! the origin ([`crate::source`]).

use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use chorusdb_core::PublicKey;
use chorusdb_net::registry::{self, Remote};
use chorusdb_net::tcp::{self, Door, Endpoint, Setup, TcpTraffic};
use chorusdb_net::{Node, NodeId, MILLI};
use chorusdb_node::client::{Announce, Client, ClientConfig, ClientReport, Workload};
use chorusdb_node::cluster::{Tuning, COORDINATOR, ORIGIN};
use chorusdb_node::{shared, Shared};

use crate::disk::Disk;
use crate::http::{self, Context, HttpStats, Server};
use crate::listen_on;
use crate::reader::Reader;
use crate::source::{self, Places, SourceStats};
use crate::web::Address;

/// How a node is set up.
pub struct NodeOptions {
    /// The coordinator's address (the registry answers there too).
    pub join: SocketAddr,
    /// The key heads are checked against.
    pub key: PublicKey,
    /// Where the door for readers listens.
    pub http: SocketAddr,
    /// Where the node listens for other nodes.
    pub listen: SocketAddr,
    /// Keep blocks in this folder. `None`: in memory.
    pub cache: Option<PathBuf>,
    /// Most bytes of blocks kept.
    pub cache_bytes: u64,
    /// How long a reader waits for the node before giving up.
    pub timeout: Duration,
    /// `false`: fetch from the origin only, never from other nodes.
    pub sharing: bool,
    /// The web address the swarm's files are read from. `None`: ask the
    /// swarm when joining (most swarms have none: their origin holds the
    /// blocks).
    pub source: Option<String>,
}

impl NodeOptions {
    /// A node that joins at `join`, keeps up to 1 GiB in memory, and lets
    /// the operating system choose its ports (the door on this machine
    /// only).
    pub fn new(join: SocketAddr, key: PublicKey) -> NodeOptions {
        NodeOptions {
            join,
            key,
            http: SocketAddr::from(([127, 0, 0, 1], 0)),
            listen: SocketAddr::from(([0, 0, 0, 0], 0)),
            cache: None,
            cache_bytes: 1 << 30,
            timeout: Duration::from_secs(600),
            sharing: true,
            source: None,
        }
    }
}

/// The settings every node of a swarm that serves files runs with: ask
/// whichever source has been answering soonest, and report to the
/// directory in batches (the rule measured in the experiments).
pub fn client_config(tuning: &Tuning, key: PublicKey, seed: u64) -> ClientConfig {
    ClientConfig {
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
        announce: Announce::Batched { within: 100 * MILLI },
        seed,
        tables: false,
        share_fetches: tuning.share_fetches,
        deadlines: tuning.deadlines,
    }
}

/// What a node that reads its blocks from a web address shows of that.
#[derive(Clone)]
pub struct SourceView {
    /// The address.
    pub address: String,
    /// Where blocks lie there, as far as the node knows.
    pub places: Arc<Places>,
    /// What was fetched there.
    pub stats: Arc<SourceStats>,
}

fn source_text(view: &SourceView) -> String {
    let stats = &view.stats;
    let mut text = format!(
        "files are read from: {}\n\
         bytes fetched from that address (counted with the origin's above): {}\n\
         blocks that address could not supply: {}\n",
        view.address,
        stats.bytes.load(Ordering::Relaxed),
        stats.failed.load(Ordering::Relaxed),
    );
    if let Some(why) = stats.last_error() {
        text.push_str(&format!("last problem there: {why}\n"));
    }
    text
}

fn status_text(label: &str, report: &Shared<ClientReport>, stats: &HttpStats, source: Option<&SourceView>) -> String {
    let r = report.lock().unwrap();
    let version = r.heads.last().map_or(0, |h| h.version);
    let source = source.map(source_text).unwrap_or_default();
    format!(
        "chorusdb {label}\n\
         current version: {version}\n\
         requests answered: {}\n\
         bytes sent to readers: {}\n\
         bytes fetched from other nodes: {}\n\
         bytes fetched from the origin: {}\n\
         bytes sent to other nodes: {}\n\
         blocks taken from a node that was still fetching them: {}\n\
         requests to other nodes given up on: {}\n\
         times the origin said it was busy: {}\n\
         blocks that failed their check: {}\n\
         blocks lost from the cache folder and fetched again: {}\n\
         {source}\
         addresses: /latest/<path> and /v/<version>/<path>\n",
        stats.requests.load(Ordering::Relaxed),
        stats.body_bytes.load(Ordering::Relaxed),
        r.stats.bytes_from_peers,
        r.stats.bytes_from_origin,
        r.stats.bytes_served,
        r.stats.waited_for_fetcher,
        r.stats.gave_up_on_peer,
        r.stats.busy_received,
        r.stats.verify_failures,
        r.stats.lost_from_store,
    )
}

/// The door of one node: where readers on its machine ask for files.
pub struct NodeDoor {
    ctx: Arc<Context>,
    server: Server,
}

impl NodeDoor {
    /// Open a door on `listener` for the node behind `door`. `label` names
    /// the node on its status page.
    pub fn open(
        listener: TcpListener,
        door: Door,
        report: Shared<ClientReport>,
        label: String,
        timeout: Duration,
    ) -> io::Result<NodeDoor> {
        NodeDoor::open_reading(listener, door, report, label, timeout, None)
    }

    /// As [`NodeDoor::open`], for a node that may read its blocks from a
    /// web address: with `source`, the door tells the node where the
    /// blocks of each file lie there, and shows what was fetched there.
    pub fn open_reading(
        listener: TcpListener,
        door: Door,
        report: Shared<ClientReport>,
        label: String,
        timeout: Duration,
        source: Option<SourceView>,
    ) -> io::Result<NodeDoor> {
        let mut reader = Reader::new(door, timeout);
        if let Some(view) = &source {
            reader = reader.noting(view.places.clone(), view.stats.clone());
        }
        let ctx = Arc::new_cyclic(|me: &std::sync::Weak<Context>| {
            let me = me.clone();
            Context {
                reader,
                stats: HttpStats::default(),
                status: Box::new(move || match me.upgrade() {
                    Some(ctx) => status_text(&label, &report, &ctx.stats, source.as_ref()),
                    None => String::new(),
                }),
            }
        });
        let server = http::serve(listener, ctx.clone())?;
        Ok(NodeDoor { ctx, server })
    }

    /// Where the door listens.
    pub fn addr(&self) -> SocketAddr {
        self.server.addr()
    }

    /// Requests answered, body bytes sent and requests refused.
    pub fn counts(&self) -> (u64, u64, u64) {
        let s = &self.ctx.stats;
        (s.requests.load(Ordering::Relaxed), s.body_bytes.load(Ordering::Relaxed), s.refused.load(Ordering::Relaxed))
    }

    /// Stop accepting readers.
    pub fn stop(self) {
        self.server.stop();
    }
}

/// A running node.
pub struct RunningNode {
    /// The id the registry gave it.
    pub id: NodeId,
    /// Where its door listens.
    pub http: SocketAddr,
    /// Where it listens for other nodes.
    pub listen: SocketAddr,
    /// Blocks found in the cache folder at the start.
    pub found_in_cache: usize,
    /// What the node has done so far.
    pub report: Shared<ClientReport>,
    /// The web address the node reads its blocks from, if the swarm
    /// leaves its files at one.
    pub source: Option<String>,
    door: NodeDoor,
    endpoint: Endpoint,
}

/// Start a node.
///
/// Ensures: on success the node has an id from the registry at
/// `options.join`, is listening for other nodes, and its door is
/// accepting readers. It joins the swarm on its own thread; a reader that
/// asks before it has heard of a version is told so.
pub fn start(options: &NodeOptions) -> io::Result<RunningNode> {
    // Where the files are read from, if not from the origin: as told, or
    // as the swarm says. The swarm also says whether to ask the origin
    // before fetching there.
    let note = registry::note(options.join)?.unwrap_or_default();
    let (said, ask_first) = source::told(&note);
    let address = options.source.as_deref().or(said).map(Address::parse).transpose().map_err(|why| {
        io::Error::new(io::ErrorKind::InvalidInput, format!("the swarm's files cannot be read: {why}"))
    })?;

    let listener = listen_on(options.listen, "--listen HOST:PORT")?;
    let listen = listener.local_addr()?;
    // Before joining: a node that cannot open its readers' address must
    // not leave its name in the swarm's address book.
    let readers = listen_on(options.http, "--http HOST:PORT")?;
    let (id, book) = Remote::join(options.join, listen.port())?;

    let tuning = match options.sharing {
        true => Tuning::sharing_fetches(options.cache_bytes),
        false => Tuning::baseline(options.cache_bytes),
    };
    let seed = u64::from_le_bytes(crate::random_seed()?[..8].try_into().expect("eight bytes"));
    let cfg = client_config(&tuning, options.key, seed);
    let report = shared(ClientReport::default());
    let mut found_in_cache = 0;
    let client = match &options.cache {
        Some(dir) => {
            // A lost block can be fetched again, so the cache does not wait
            // for the disk.
            let disk = Disk::open(dir, false)?;
            found_in_cache = disk.len();
            Client::with_store(cfg, Workload::default(), report.clone(), Box::new(disk))
        }
        None => Client::new(cfg, Workload::default(), report.clone()),
    };
    // With a web address, the node's requests to the origin for blocks of
    // files go there instead; as many at a time as it would send the origin.
    let mut node: Box<dyn Node> = Box::new(client);
    let mut view = None;
    let mut results = None;
    if let Some(address) = &address {
        let diverted = source::divert(node, ORIGIN, address, tuning.max_parallel, ask_first);
        view = Some(SourceView { address: address.to_string(), places: diverted.places, stats: diverted.stats });
        results = Some(diverted.results);
        node = Box::new(diverted.node);
    }
    let setup = Setup { id, listener, book: Arc::new(book), link: None, registry: None };
    let endpoint = tcp::start(node, setup)?;
    if let Some(results) = results {
        results.deliver_through(endpoint.door());
    }
    let door =
        NodeDoor::open_reading(readers, endpoint.door(), report.clone(), format!("node {id}"), options.timeout, view)?;
    let source = address.map(|address| address.to_string());
    Ok(RunningNode { id, http: door.addr(), listen, found_in_cache, report, source, door, endpoint })
}

impl RunningNode {
    /// Requests answered, body bytes sent and requests refused by the door.
    pub fn http_counts(&self) -> (u64, u64, u64) {
        self.door.counts()
    }

    /// Stop the door and the node.
    pub fn shutdown(self) -> TcpTraffic {
        self.door.stop();
        self.endpoint.shutdown()
    }
}
