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
//! When the main system (the program that serves the swarm) goes out, a
//! node goes on: it reads from the other nodes, and what it holds itself
//! ([`chorusdb_node::client`]). For that it asks from time to time who the
//! others are, and writes that into its cache folder, so that it can even
//! be started again meanwhile ([`crate::kept`]).
//!
//! If the swarm leaves its files at a web address, the node learns that
//! address when it joins and fetches blocks from there instead of from
//! the origin ([`crate::source`]). If that address is a private bucket, the
//! node signs in there with this machine's own key, and only when it was
//! started with [`NodeOptions::sign_in`] ([`crate::sign_in`]).

use std::fmt;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use chorusdb_core::PublicKey;
use chorusdb_net::registry::{self, Remote};
use chorusdb_net::tcp::{self, Door, Endpoint, Setup, TcpTraffic};
use chorusdb_net::{Micros, Node, NodeId, MILLI, SECOND};
use chorusdb_node::client::{Announce, Client, ClientConfig, ClientReport, Workload};
use chorusdb_node::cluster::{Tuning, COORDINATOR, ORIGIN};
use chorusdb_node::{shared, Shared};

use crate::disk::Disk;
use crate::http::{self, Context, HttpStats, Server, Taking};
use crate::kept::{noting_heads, Keeper, Keeping, Kept};
use crate::listen_on;
use crate::reader::Reader;
use crate::sign_in::SignIn;
use crate::source::{self, Note, Places, SourceStats};
use crate::web::{Address, Site};

/// A node asks for the newest version when it has heard nothing from the main
/// system for this long, so that it knows it (and holds its list of files)
/// when the main system goes out.
const CHECK_EVERY: Micros = 10 * SECOND;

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
    /// While the main system cannot be reached, answer for the newest
    /// version with the newest one this node knows, instead of saying that
    /// it cannot tell.
    pub keep_reading: bool,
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
            keep_reading: false,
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
        check_every: 0,
        blocks_elsewhere: false,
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
    let main = match (r.cut_off, r.in_touch) {
        (false, _) => "in reach".to_string(),
        (true, 0) => "out of reach, and so are the other nodes".to_string(),
        (true, n) => format!("out of reach; other nodes this one is in touch with: {n}"),
    };
    format!(
        "chorusdb {label}\n\
         current version: {version}\n\
         main system: {main}\n\
         requests answered: {}\n\
         bytes sent to readers: {}\n\
         bytes fetched from other nodes: {}\n\
         bytes fetched from the origin: {}\n\
         bytes sent to other nodes: {}\n\
         blocks taken from a node that was still fetching them: {}\n\
         requests to other nodes given up on: {}\n\
         times the other nodes were asked who has a block: {}\n\
         times the main system went out of reach: {}\n\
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
        r.stats.asked_around,
        r.stats.cut_offs,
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

/// How a node's door is set up.
pub struct DoorOptions {
    /// Names the node on its status page.
    pub label: String,
    /// How long a reader waits for the node before giving up.
    pub timeout: Duration,
    /// What the door takes in from programs on this machine.
    pub taking: Option<Taking>,
    /// See [`NodeOptions::keep_reading`].
    pub keep_reading: bool,
    /// For a node that reads its blocks from a web address: the door tells
    /// the node where the blocks of each file lie there, and shows what was
    /// fetched there.
    pub source: Option<SourceView>,
}

impl NodeDoor {
    /// Open a door on `listener` for the node behind `door`.
    pub fn open(
        listener: TcpListener,
        door: Door,
        report: Shared<ClientReport>,
        options: DoorOptions,
    ) -> io::Result<NodeDoor> {
        let DoorOptions { label, timeout, taking, keep_reading, source } = options;
        let mut reader = Reader::new(door, timeout).keep_reading(keep_reading);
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
    /// The main system could not be reached: the node started from its cache
    /// folder. Then: what it started from.
    pub alone: Option<Alone>,
    door: NodeDoor,
    keeper: Keeper,
    endpoint: Endpoint,
}

/// What a node started from that could not reach the main system.
#[derive(Clone, Debug)]
pub struct Alone {
    /// Why it could not be reached.
    pub why: String,
    /// The newest version the node knows (0: none).
    pub version: u64,
    /// How many other nodes it knows an address of.
    pub nodes: usize,
}

impl fmt::Display for Alone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cannot be reached ({}). This node goes on from its cache folder, with version {} and {} other nodes",
            self.why, self.version, self.nodes
        )
    }
}

/// Where the files are read from, if not from the origin: as told, or as
/// the swarm says in its `note`. The swarm also says whether to ask the
/// origin before fetching there (the second value), and whether to sign in.
fn files_at(options: &NodeOptions, note: Option<&str>) -> io::Result<Option<(Site, bool)>> {
    let wrong = |why: String| io::Error::new(io::ErrorKind::InvalidInput, why);
    let note = note.and_then(Note::read);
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

/// Listen for other nodes at the address asked for. If any port will do, at
/// the one of the last run if that is free: there the others still find
/// this node if they cannot ask the main system.
fn listen_for_nodes(address: SocketAddr, last: Option<u16>) -> io::Result<TcpListener> {
    if let Some(port) = last.filter(|_| address.port() == 0) {
        if let Ok(listener) = TcpListener::bind(SocketAddr::new(address.ip(), port)) {
            return Ok(listener);
        }
    }
    listen_on(address, "--listen HOST:PORT")
}

/// Start a node.
///
/// Ensures: on success the node has an id, is listening for other nodes, and
/// its door is accepting readers. It joins the swarm on its own thread; a
/// reader that asks before it has heard of a version is told so.
///
/// If nothing answers at `options.join`, the node starts from its cache
/// folder ([`RunningNode::alone`]), provided that it has been in this swarm
/// before. It joins when the main system is back.
pub fn start(options: &NodeOptions) -> io::Result<RunningNode> {
    let kept = options.cache.as_ref().and_then(|dir| Kept::load(dir, &options.key));
    let said = registry::note(options.join);
    // Set if the main system cannot be reached and there is enough to go on.
    let mut out = None;
    let note = match (said, &kept) {
        (Ok(note), _) => note,
        (Err(e), Some(kept)) if !kept.heads.is_empty() => {
            out = Some(in_words(&e));
            kept.note.clone()
        }
        (Err(e), _) => return Err(cannot_join(options, e)),
    };
    let kept = kept.unwrap_or_default();
    let site = files_at(options, note.as_deref())?;

    let listener = listen_for_nodes(options.listen, kept.port)?;
    let listen = listener.local_addr()?;
    // Before joining: a node that cannot open its readers' address must
    // not leave its name in the swarm's address book.
    let readers = listen_on(options.http, "--http HOST:PORT")?;
    let random = crate::random_seed()?;
    let joined = match out {
        None => Remote::join(options.join, listen.port()).map_err(|e| {
            // It went out this very moment.
            if kept.heads.is_empty() {
                return cannot_join(options, e);
            }
            out = Some(in_words(&e));
            e
        }),
        Some(_) => Err(io::ErrorKind::NotConnected.into()),
    };
    let (id, book) = match joined {
        Err(_) if out.is_some() => {
            let chosen = u32::from_le_bytes(random[8..12].try_into().expect("four bytes"));
            Remote::on_its_own(options.join, listen.port(), chosen)
        }
        joined => joined?,
    };

    let tuning = match options.sharing {
        true => Tuning::sharing_fetches(options.cache_bytes),
        // (Even with nobody to turn to, a reader is told when the main
        // system cannot be reached.)
        false => Tuning { deadlines: true, ..Tuning::baseline(options.cache_bytes) },
    };
    let seed = u64::from_le_bytes(random[..8].try_into().expect("eight bytes"));
    let mut cfg = client_config(&tuning, options.key, seed);
    cfg.check_every = CHECK_EVERY;
    cfg.blocks_elsewhere = site.is_some();
    let report = shared(ClientReport::default());
    let watched = report.clone();
    // Where the main system is, `join` says, whatever an earlier run knew: it
    // may have moved.
    let main = (COORDINATOR, options.join, 0);
    let book = book
        .asking_only_the_registry_for([ORIGIN, COORDINATOR])
        .remembering(kept.nodes.iter().copied().filter(|(id, _, _)| *id != COORDINATOR).chain([main]))
        .unless(move || watched.lock().unwrap().cut_off);
    let book = Arc::new(book);

    let mut found_in_cache = 0;
    let mut client = match &options.cache {
        Some(dir) => {
            // A lost block can be fetched again, so the cache does not wait
            // for the disk.
            let disk = Disk::open(dir, false)?;
            found_in_cache = disk.len();
            Client::with_store(cfg, Workload::default(), report.clone(), Box::new(disk))
                .noting(noting_heads(dir.clone()))
        }
        None => Client::new(cfg, Workload::default(), report.clone()),
    };
    let alone = out.map(|why| {
        let known = |head: &chorusdb_core::SignedHead| head.claimed().version;
        Alone { why, version: kept.heads.iter().map(known).max().unwrap_or(0), nodes: others(&kept) }
    });
    client = client.knowing(&kept.heads);
    if alone.is_some() {
        client = client.carrying_on(kept.nodes.iter().map(|(id, _, _)| *id).collect());
    }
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
    let setup = Setup { id, listener, book: book.clone(), link: None, registry: None };
    let endpoint = tcp::start(node, setup)?;
    if let Some(results) = results {
        results.deliver_through(endpoint.door());
    }
    let keeping = Keeping {
        book,
        door: endpoint.door(),
        report: report.clone(),
        dir: options.cache.clone(),
        key: options.key,
        fixed: Kept { join: Some(options.join), port: Some(listen.port()), note, ..Kept::default() },
    };
    let keeper = Keeper::start(keeping, alone.is_some());
    let door = DoorOptions {
        label: format!("node {id}"),
        timeout: options.timeout,
        taking: taking(options.sharing, options.key, options.cache_bytes),
        keep_reading: options.keep_reading,
        source: view,
    };
    let door = NodeDoor::open(readers, endpoint.door(), report.clone(), door)?;
    let http = door.addr();
    Ok(RunningNode { id, http, listen, found_in_cache, report, source, key_from, alone, door, keeper, endpoint })
}

/// How many nodes besides the origin and the coordinator are in `kept`.
fn others(kept: &Kept) -> usize {
    kept.nodes.iter().filter(|(id, _, _)| *id != ORIGIN && *id != COORDINATOR).count()
}

/// Why the main system could not be asked.
fn in_words(e: &io::Error) -> String {
    match e.kind() {
        // What a time limit running out is called depends on the system.
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => "it does not answer".into(),
        _ => e.to_string(),
    }
}

/// Nothing answers where the main system should be, and there is nothing to
/// go on without it.
fn cannot_join(options: &NodeOptions, e: io::Error) -> io::Error {
    let why = match &options.cache {
        Some(dir) => format!(
            "{} holds nothing yet to start from without it: a node has to have joined once with this cache folder",
            dir.display()
        ),
        None => "to start without it, a node needs the cache folder (--cache) of an earlier run".into(),
    };
    io::Error::new(e.kind(), format!("cannot reach the main system at {}: {}. {why}", options.join, in_words(&e)))
}

impl RunningNode {
    /// Requests answered, body bytes sent and requests refused by the door.
    pub fn http_counts(&self) -> (u64, u64, u64) {
        self.door.counts()
    }

    /// Stop the door and the node.
    pub fn shutdown(self) -> TcpTraffic {
        self.door.stop();
        self.keeper.stop();
        self.endpoint.shutdown()
    }
}
