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
//! the origin ([`crate::source`]). If that address is a private bucket, the
//! node signs in there with this machine's own key, and only when it was
//! started with [`NodeOptions::sign_in`] ([`crate::sign_in`]).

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
use crate::http::{self, Context, HttpStats, Server, Taking};
use crate::listen_on;
use crate::reader::Reader;
use crate::sign_in::SignIn;
use crate::source::{self, Note, Places, SourceStats};
use crate::web::{Address, Site};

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
    /// Sign in at that address with this machine's own key.
    pub sign_in: bool,
    /// The region to sign in for. `None`: as the swarm says, else as the
    /// address or the environment says.
    pub region: Option<String>,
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
            sign_in: false,
            region: None,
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

/// What a node of the swarm with the key `swarm` takes in from programs on
/// its machine: files of up to half the `cache_bytes` it may keep, so that
/// one file cannot drive out all it has. Nothing, if it does not share.
pub fn taking(sharing: bool, swarm: PublicKey, cache_bytes: u64) -> Option<Taking> {
    sharing.then_some(Taking { swarm, most: cache_bytes / 2 })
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
    /// Where the key is kept this machine signs in with, if it does.
    pub key_from: Option<String>,
}

fn source_text(view: &SourceView) -> String {
    let stats = &view.stats;
    let mut text = format!(
        "files are read from: {}{}\n\
         bytes fetched from that address (counted with the origin's above): {}\n\
         blocks that address could not supply: {}\n",
        view.address,
        view.key_from.as_ref().map(|kept| format!(" (signing in with the key from {kept})")).unwrap_or_default(),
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
         files handed over on this machine: {}\n\
         bytes handed over on this machine: {}\n\
         {source}\
         addresses: /latest/<path>, /v/<version>/<path> and /file/<hash>/<name>\n",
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
        stats.files_taken.load(Ordering::Relaxed),
        stats.bytes_taken.load(Ordering::Relaxed),
    )
}

/// The door of one node: where readers on its machine ask for files.
pub struct NodeDoor {
    ctx: Arc<Context>,
    server: Server,
}

impl NodeDoor {
    /// Open a door on `listener` for the node behind `door`. `label` names
    /// the node on its status page. `taking` says what it takes in from
    /// programs on this machine.
    pub fn open(
        listener: TcpListener,
        door: Door,
        report: Shared<ClientReport>,
        label: String,
        timeout: Duration,
        taking: Option<Taking>,
    ) -> io::Result<NodeDoor> {
        NodeDoor::open_reading(listener, door, report, label, timeout, taking, None)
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
        taking: Option<Taking>,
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
                taking,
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
    /// Where the key is kept this node signs in with there, if it does.
    pub key_from: Option<String>,
    door: NodeDoor,
    endpoint: Endpoint,
}

/// Where the files are read from, if not from the origin: as told, or as
/// the swarm says. The swarm also says whether to ask the origin before
/// fetching there (the second value), and whether to sign in.
fn files_at(options: &NodeOptions) -> io::Result<Option<(Site, bool)>> {
    let wrong = |why: String| io::Error::new(io::ErrorKind::InvalidInput, why);
    let note = registry::note(options.join)?.as_deref().and_then(Note::read);
    let Some(text) = options.source.as_deref().or(note.as_ref().map(|note| note.address.as_str())) else {
        if options.sign_in {
            return Err(wrong(
                "--sign-in is for a swarm whose files stay in a private bucket, and this is none".into(),
            ));
        }
        return Ok(None);
    };
    let address = Address::parse(text).map_err(|why| wrong(format!("the swarm's files cannot be read: {why}")))?;
    let note = note.unwrap_or_default();
    let sign_in = sign_in_at(&address, options.sign_in, options.region.as_deref(), &note, options.source.is_some())
        .map_err(wrong)?;
    Ok(Some((Site { address, sign_in }, note.ask_first)))
}

/// How this machine signs in at `address`, the one `note` names or (`other`)
/// one that was named here in its place.
///
/// Ensures: `Ok(Some(_))` only if `wanted`. The address is the swarm's
/// choice, the key is this machine's: they are put together only when the
/// person who started this program said so. If the swarm says its address
/// needs signing in and nobody said so here, the error tells what to do.
pub fn sign_in_at(
    address: &Address,
    wanted: bool,
    region: Option<&str>,
    note: &Note,
    other: bool,
) -> Result<Option<Arc<SignIn>>, String> {
    if !wanted {
        if note.sign_in && !other {
            return Err(format!(
                "the files are in a private bucket, {address}. To read it with this machine's own key, say --sign-in"
            ));
        }
        return match region {
            Some(_) => Err("--region goes with --sign-in".into()),
            None => Ok(None),
        };
    }
    let region = region.or(note.region.as_deref().filter(|_| !other));
    SignIn::from_this_machine(address.name(), region).map(|sign_in| Some(Arc::new(sign_in)))
}

/// Start a node.
///
/// Ensures: on success the node has an id from the registry at
/// `options.join`, is listening for other nodes, and its door is
/// accepting readers. It joins the swarm on its own thread; a reader that
/// asks before it has heard of a version is told so.
pub fn start(options: &NodeOptions) -> io::Result<RunningNode> {
    let site = files_at(options)?;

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
    let (mut source, mut key_from) = (None, None);
    if let Some((site, ask_first)) = site {
        source = Some(site.address.to_string());
        key_from = site.sign_in.as_ref().map(|sign_in| sign_in.key_from());
        let diverted = source::divert(node, ORIGIN, site, tuning.max_parallel, ask_first);
        view = Some(SourceView {
            address: source.clone().unwrap_or_default(),
            places: diverted.places,
            stats: diverted.stats,
            key_from: key_from.clone(),
        });
        results = Some(diverted.results);
        node = Box::new(diverted.node);
    }
    let setup = Setup { id, listener, book: Arc::new(book), link: None, registry: None };
    let endpoint = tcp::start(node, setup)?;
    if let Some(results) = results {
        results.deliver_through(endpoint.door());
    }
    let taking = taking(options.sharing, options.key, options.cache_bytes);
    let label = format!("node {id}");
    let door = NodeDoor::open_reading(readers, endpoint.door(), report.clone(), label, options.timeout, taking, view)?;
    Ok(RunningNode { id, http: door.addr(), listen, found_in_cache, report, source, key_from, door, endpoint })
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
