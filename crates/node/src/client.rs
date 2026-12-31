//! The client: runs queries on its own compute, fetches chunks from other
//! clients and from the origin (which first is set by [`SourcePolicy`]),
//! and serves what it caches.
//!
//! ## One query
//!
//! 1. Pull the head from the coordinator and verify its signature.
//! 2. Fix the query to that one version; fetch its manifest if not held.
//! 3. Plan on the manifest: which chunks are needed.
//! 4. Pin the chunks already cached; fetch the rest (directory lookup, then a
//!    peer, else the origin). Every arriving blob is verified against its
//!    name before it is stored.
//! 5. Execute over the pinned chunks; wait for the modelled CPU time.
//! 6. Unpin; trim the cache to its budget.
//!
//! A query reads only chunks named by the manifest fixed in step 2, so it can
//! never mix two versions, whatever arrives in the meantime.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use chorusdb_core::chunk::{self, StrColumn};
use chorusdb_core::head::adopt;
use chorusdb_core::{Adopt, ChunkEntry, Column, Hash, Head, Manifest, PublicKey, Scalar, SignedHead, VerifiedBlob};
use chorusdb_engine::{Plan, Query, Rng};
use chorusdb_net::{LocalRequest, Message, Micros, Net, Node, NodeId, Work, MILLI, SECOND};

use crate::cache::{Cache, EvictionPolicy};
use crate::speed::{Smoothed, Speed};
use crate::store::Store;
use crate::Shared;

/// Where a swarm client looks for a blob it does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourcePolicy {
    /// As briefed. Ask the directory who holds the blob, fetch from one of
    /// those clients, and use the origin only when no client has it.
    PeersFirst,
    /// Ask the origin (with `GetIfIdle`) and the directory at the same time.
    /// The origin serves while it has spare capacity; when it answers `Busy`
    /// the client turns to the clients the directory named, and leaves the
    /// origin alone for as long as the origin asked. The origin is asked
    /// with a plain `Get`, which it cannot refuse, only when no client has
    /// the blob.
    OriginWhileIdle,
    /// One rule in place of the two fixed orders above: send each request to
    /// the source expected to answer it soonest. The client times its own
    /// fetches and keeps, for the origin and for every client it has fetched
    /// from, an estimate of latency and rate ([`crate::speed::Speed`]). A
    /// blob goes to the origin at once if that is expected to beat waiting
    /// for the directory's answer and fetching from a client; otherwise the
    /// client waits for the answer and picks the soonest of the origin and
    /// the clients named. The origin is still asked with `GetIfIdle` and may
    /// still say `Busy`, exactly as in `OriginWhileIdle`.
    Soonest,
}

/// When a client tells the directory which chunks it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announce {
    /// One message for every chunk stored and every eviction, at once. As
    /// first built: another client can find a chunk the moment it arrives.
    EachChunk,
    /// Chunks stored and evicted are reported together: when the question
    /// being answered ends, or `within` microseconds after the first chunk
    /// not yet reported, whichever comes first. Each report is at most one
    /// `Have` and one `Dropped`. The directory lags by up to `within`: a
    /// chunk just fetched cannot be found by others until the report, and a
    /// chunk just evicted is still listed until then (a client asking for
    /// it gets `Missing` and tries elsewhere). With `within` at
    /// `Micros::MAX` there is one report per question. Manifests and the
    /// blobs of a write are still announced at once.
    Batched {
        /// The longest a stored or evicted chunk goes unreported.
        within: Micros,
    },
}

/// How a client is set up.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Address of the origin.
    pub origin: NodeId,
    /// Address of the coordinator (also the directory).
    pub coordinator: NodeId,
    /// Key used to check heads.
    pub coordinator_key: PublicKey,
    /// `true`: swarm (peers first, advertise, gossip). `false`: baseline
    /// (origin only, no directory, no gossip; local cache still on).
    pub peer_sharing: bool,
    /// Where to look for blobs (only matters with `peer_sharing`).
    pub source: SourcePolicy,
    /// Cache budget in bytes.
    pub budget_bytes: u64,
    /// Eviction policy.
    pub eviction: EvictionPolicy,
    /// Replica count at which a chunk counts as well-replicated.
    pub well_replicated: u32,
    /// Most transfers in flight at once.
    pub max_parallel: usize,
    /// Most transfers in flight from any one peer.
    pub max_per_peer: usize,
    /// How many peers a new head is pushed to.
    pub gossip_fanout: usize,
    /// When to tell the directory about chunks stored and evicted.
    pub announce: Announce,
    /// Seed for this client's tie-breaking.
    pub seed: u64,
    /// `true` (the prototype): the head names a table manifest, which this
    /// client fetches and reads with its own engine. `false`: the head names
    /// a catalog of files (`chorusdb_core::files`); this client fetches only
    /// the blobs it is asked for through [`Local`] and never looks inside
    /// them.
    pub tables: bool,
    /// Share fetches that are under way (needs a directory that answers
    /// with `Sources`, and [`SourcePolicy::Soonest`]). A blob that no client
    /// holds yet but another client is already fetching is asked of that
    /// client when its copy is expected sooner than the origin's, or when
    /// the origin says it is busy. In turn, a request for a blob this
    /// client is itself fetching is held and answered when the blob
    /// arrives, not refused.
    pub share_fetches: bool,
    /// Give up on a client or directory that has not answered in good time
    /// and try the next source. Off, requests wait for ever (the simulator
    /// never loses a message; a real network does).
    pub deadlines: bool,
}

/// Called once with the answer to a [`Local`] request.
pub type Reply<T> = Box<dyn FnOnce(T) + Send>;

/// What the program a client runs in can ask of it (see
/// [`Node::on_local`]).
pub enum Local {
    /// Hold every one of these blobs, then hand them over in the order
    /// given. A size, where given, is checked on arrival. The answer is an
    /// error if the origin does not have one of them. Blobs fetched this way
    /// are verified, kept and offered to other clients like any chunk.
    Need {
        /// Name and, if known, size of each blob.
        blobs: Vec<(Hash, Option<u32>)>,
        /// Called with the blobs, in the order asked for.
        reply: Reply<Result<Vec<VerifiedBlob>, String>>,
    },
    /// The newest head this client has adopted (`None` before the first).
    /// With `fresh`, the coordinator is asked first: the pull check.
    Head {
        /// Ask the coordinator before answering.
        fresh: bool,
        /// Called with the head.
        reply: Reply<Option<Head>>,
    },
    /// Keep this blob and offer it to other clients, as if it had been
    /// fetched. It comes from a program on this client's machine that made
    /// it, not from another client: that is how a new file is there for the
    /// neighbours before (or without) going through the origin. It is
    /// evicted like any other chunk.
    Keep {
        /// The blob. Its type says that its name is the hash of its bytes.
        blob: VerifiedBlob,
        /// Called once it is in the cache and the directory has been sent
        /// word of it.
        reply: Reply<()>,
    },
}

/// A [`Local::Need`] not yet answered.
struct Need {
    names: Vec<Hash>,
    waiting: BTreeSet<Hash>,
    pinned: Vec<Hash>,
    /// Times a blob that was held turned out to be gone at hand-over.
    lost: u32,
    reply: Reply<Result<Vec<VerifiedBlob>, String>>,
}

/// Change one value: set `column` of table row `row` to `value`.
#[derive(Clone, Debug, PartialEq)]
pub struct Update {
    /// Row number, counting from 0.
    pub row: u64,
    /// Column name.
    pub column: String,
    /// New value; must have the column's type.
    pub value: Scalar,
}

/// Something a client is asked to do.
#[derive(Clone, Debug, PartialEq)]
pub enum Task {
    /// Run query template number `template`.
    Query { template: usize },
    /// Change one value.
    Write(Update),
}

/// What a client does during a run.
#[derive(Clone, Debug, Default)]
pub struct Workload {
    /// When the client joins.
    pub start_at: Micros,
    /// The query templates tasks refer to.
    pub templates: Arc<Vec<Query>>,
    /// Tasks run one after another: wait `think`, then run the task.
    pub steps: Vec<(Micros, Task)>,
    /// Writes issued at absolute times, independent of `steps`.
    pub writes: Vec<(Micros, Update)>,
}

/// One finished query.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryRecord {
    /// The client that ran it.
    pub client: NodeId,
    /// Position in that client's sequence.
    pub seq: u32,
    /// Template number.
    pub template: u32,
    /// When it was issued.
    pub start: Micros,
    /// When the result was ready.
    pub end: Micros,
    /// The one version it ran against.
    pub version: u64,
    /// Digest of the result rows.
    pub digest: Hash,
    /// Distinct chunks the plan needed.
    pub chunks_needed: u32,
    /// Of those, how many had to be fetched.
    pub chunks_fetched: u32,
    /// Bytes of the chunks needed.
    pub bytes_needed: u64,
    /// Bytes fetched from the origin for this query (chunks and manifest).
    pub bytes_from_origin: u64,
    /// Bytes fetched from peers for this query (chunks and manifest).
    pub bytes_from_peers: u64,
    /// Row groups read.
    pub groups_scanned: u32,
    /// Row groups in the table.
    pub groups_total: u32,
    /// False if the query failed (see `ClientReport::errors`).
    pub ok: bool,
}

/// One finished write.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteRecord {
    /// The client that wrote.
    pub client: NodeId,
    /// When it was issued.
    pub start: Micros,
    /// When the signed head came back.
    pub end: Micros,
    /// The version it created (0 if it failed).
    pub version: u64,
    /// Times it had to redo the work because another write got there first.
    pub retries: u32,
    /// Size of the new chunk.
    pub chunk_bytes: u64,
    /// Size of the new manifest.
    pub manifest_bytes: u64,
    /// False if it failed.
    pub ok: bool,
}

/// How a client came to know a head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Via {
    /// In the coordinator's welcome.
    Join,
    /// From the pull check before a query.
    Pull,
    /// Pushed by another client.
    Gossip,
    /// It made the write itself.
    OwnWrite,
}

/// A client adopted a newer head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadEvent {
    /// When.
    pub at: Micros,
    /// The version adopted.
    pub version: u64,
    /// How it learned of it.
    pub via: Via,
}

/// Counters kept by a client.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClientStats {
    /// Bytes received from the origin (chunks and manifests).
    pub bytes_from_origin: u64,
    /// Bytes received from peers (chunks and manifests).
    pub bytes_from_peers: u64,
    /// Of the two above, bytes that were manifests.
    pub manifest_bytes: u64,
    /// Of the manifest bytes, those that came from peers.
    pub manifest_bytes_from_peers: u64,
    /// Blobs sent to peers.
    pub blobs_served: u64,
    /// Bytes sent to peers.
    pub bytes_served: u64,
    /// Requests answered "I do not have it".
    pub missing_sent: u64,
    /// Requests this client made that were answered "I do not have it".
    pub missing_received: u64,
    /// Blobs that failed verification.
    pub verify_failures: u64,
    /// Directory lookups sent.
    pub lookups: u64,
    /// Chunks evicted.
    pub evictions: u64,
    /// Bytes evicted.
    pub evicted_bytes: u64,
    /// Head announcements sent.
    pub gossip_sent: u64,
    /// Head announcements received.
    pub gossip_received: u64,
    /// Heads rejected (bad signature or conflicting).
    pub heads_rejected: u64,
    /// Largest cache size seen, in bytes.
    pub peak_cache_bytes: u64,
    /// `GetIfIdle` requests the origin answered with `Busy`.
    pub busy_received: u64,
    /// Requests sent to a client that was still fetching the blob itself.
    pub waited_for_fetcher: u64,
    /// Requests from other clients held until the blob arrived here.
    pub requests_held: u64,
    /// Requests to a client given up on because no answer came in time, or
    /// because the client went away.
    pub gave_up_on_peer: u64,
    /// Chunks the cache listed that its store could not give back intact
    /// (a file on disk was removed or damaged). They are fetched again.
    pub lost_from_store: u64,
}

/// Everything a client reports about a run.
#[derive(Clone, Debug, Default)]
pub struct ClientReport {
    /// Finished queries, in order.
    pub queries: Vec<QueryRecord>,
    /// Finished writes, in order.
    pub writes: Vec<WriteRecord>,
    /// Heads adopted, in order.
    pub heads: Vec<HeadEvent>,
    /// Counters.
    pub stats: ClientStats,
    /// Failures, as text.
    pub errors: Vec<String>,
    /// True once every scripted step and scheduled write has finished.
    pub done: bool,
}

const TOKEN_START: u64 = 0;
const TOKEN_STEP: u64 = 1;
const TOKEN_COMPUTE: u64 = 2;
const TOKEN_WRITE: u64 = 3;
const TOKEN_REPORT: u64 = 4;
const TOKEN_DEADLINE: u64 = 5;
const TOKEN_REJOIN: u64 = 6;
const TOKEN_PUMP: u64 = 7;
const TOKEN_HEAD: u64 = 8;
const TOKEN_LOOKUP: u64 = 9;

fn token(kind: u64, arg: u64) -> u64 {
    kind | (arg << 8)
}

/// A write gives up after this many "someone else got there first" answers.
const MAX_WRITE_RETRIES: u32 = 8;

/// After the origin says `Busy`, a client leaves it alone for at least this
/// long, and for twice as long after each further refusal in a row.
const ORIGIN_BACKOFF_MIN: Micros = 100 * MILLI;
/// The longest a client leaves a busy origin alone before trying it again.
const ORIGIN_BACKOFF_MAX: Micros = 3_200 * MILLI;
/// The least time a client that holds a blob is given to deliver it.
const HOLDER_PATIENCE_MIN: Micros = 5 * SECOND;
/// How long to wait for a directory answer, including any rejoin.
const LOOKUP_PATIENCE: Micros = 5 * SECOND;
/// The least time a client that is still fetching a blob is given.
const FETCHER_PATIENCE_MIN: Micros = 15 * SECOND;
/// A client is given this many times the expected time before it is given
/// up on.
const PATIENCE_FACTOR: u64 = 4;
/// After a client failed to deliver in time it is not asked again for this
/// long.
const AVOID_FOR: Micros = 30 * SECOND;
/// How long a client waits before it tries again to reach a coordinator or
/// an origin that could not be reached.
const RETRY_AFTER: Micros = 2 * SECOND;
/// A lost coordinator response must not block later file reads indefinitely.
const HEAD_PATIENCE: Micros = 30 * SECOND;
/// Size assumed for a blob whose size is not known in advance (a manifest).
const TYPICAL_BLOB: u64 = 100_000;
/// How fast the smoothed share of "some client has it" answers moves.
const HIT_WEIGHT: f64 = 1.0 / 16.0;
/// How fast the smoothed wait for a directory answer moves.
const DIRECTORY_WEIGHT: f64 = 0.25;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Chunk,
    Manifest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WantState {
    /// Needs a directory lookup.
    NeedLookup,
    /// Lookup sent, waiting for the answer.
    LookupSent,
    /// Ready to be requested from a source.
    Ready,
    /// Requested from this node.
    Asked(NodeId),
}

/// A blob this client is trying to obtain.
struct Want {
    kind: Kind,
    size: Option<u32>,
    state: WantState,
    /// Peers believed to hold it that have not been tried yet.
    candidates: Vec<NodeId>,
    /// Replica count reported by the directory.
    replicas: u32,
    /// The directory has answered, timed out or is not used.
    looked_up: bool,
    /// The origin has answered `Busy` for this blob.
    origin_busy: bool,
    /// The origin has answered that it cannot supply this blob. It is not
    /// asked for it again: the blob is given up once no client is left
    /// to try.
    origin_failed: bool,
    /// The request in flight is a `GetIfIdle`.
    if_idle: bool,
    /// When the directory was first asked about this blob.
    lookup_at: Micros,
    /// When the request in flight was sent.
    asked_at: Micros,
    /// Bytes this request added to what is on order from its source.
    asked_own: u64,
    /// Bytes on order from that source once this request was sent.
    asked_total: u64,
    /// Clients that were fetching it when the directory answered, with when
    /// each asked the directory (by this client's clock), oldest first.
    fetchers: Vec<(NodeId, Micros)>,
    /// The request in flight is to a client that was still fetching the
    /// blob. Such a request is not a transfer yet: it does not count
    /// towards the limits on transfers, and how long it takes says nothing
    /// about that client's speed.
    waiting_for_fetcher: bool,
    /// When the request in flight is given up on (0: never).
    deadline: Micros,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Head,
    Manifest,
    Chunks,
    Compute,
    Put,
    Commit,
}

/// The new blobs of a write in progress.
struct Pending {
    chunk: VerifiedBlob,
    manifest_blob: VerifiedBlob,
    manifest: Arc<Manifest>,
    unstored: BTreeSet<Hash>,
}

/// The operation in progress.
struct Op {
    id: u64,
    task: Task,
    from_script: bool,
    seq: u32,
    started: Micros,
    phase: Phase,
    version: u64,
    manifest_hash: Hash,
    manifest: Option<Arc<Manifest>>,
    plan: Option<Plan>,
    pinned: Vec<Hash>,
    waiting: BTreeSet<Hash>,
    chunks_needed: u32,
    chunks_fetched: u32,
    bytes_needed: u64,
    bytes_origin: u64,
    bytes_peers: u64,
    fetched_bytes: u64,
    digest: Option<Hash>,
    groups_scanned: u32,
    retries: u32,
    pending: Option<Pending>,
}

/// The newest version whose manifest this client holds.
struct Current {
    /// Every chunk name that version references.
    refs: BTreeSet<Hash>,
}

/// Only requests already waiting when a pull went out can use its answer.
struct HeadPull {
    readers: usize,
    operation: bool,
    sent: Micros,
}

/// The client node.
pub struct Client {
    cfg: ClientConfig,
    workload: Workload,
    report: Shared<ClientReport>,
    rng: Rng,
    me: NodeId,

    signed_head: Option<SignedHead>,
    head: Option<Head>,
    manifests: BTreeMap<Hash, (VerifiedBlob, Arc<Manifest>)>,
    current: Option<Current>,
    cache: Cache,

    wants: BTreeMap<Hash, Want>,
    active: usize,
    active_per_source: BTreeMap<NodeId, usize>,
    /// Bytes asked of each source and not yet answered.
    on_order: BTreeMap<NodeId, u64>,
    /// What this client has measured about each source it has asked.
    speed: BTreeMap<NodeId, Speed>,
    /// The same, over all clients it has asked: what to expect of a client
    /// it has not asked before.
    peer_speed: Speed,
    /// Smoothed wait for a directory answer, in microseconds.
    directory_wait: Smoothed,
    /// One timer covers every outstanding directory lookup.
    lookup_timer: bool,
    /// Smoothed share of looked-up blobs that some client held.
    hit: Smoothed,
    /// Chunks stored or evicted since the directory was last told
    /// ([`Announce::Batched`] only).
    untold: BTreeSet<Hash>,
    /// A timer for the next report is running.
    report_due: bool,
    peers: BTreeSet<NodeId>,
    /// Until this time the origin is not sent `GetIfIdle`.
    origin_busy_until: Micros,
    /// How long the origin was last left alone (0: it has not refused since
    /// it last served a `GetIfIdle`).
    origin_backoff: Micros,

    /// Requests from other clients for blobs this client is still fetching:
    /// answered when the blob arrives ([`ClientConfig::share_fetches`]).
    held: BTreeMap<Hash, Vec<NodeId>>,
    /// Clients not to ask until the given time: they failed to deliver.
    avoid: BTreeMap<NodeId, Micros>,
    /// The origin could not be reached: it is not asked before this time.
    origin_down_until: Micros,
    /// A timer to join the coordinator again is running.
    rejoin_due: bool,

    /// Local requests for blobs that are still being fetched.
    needs: Vec<Need>,
    /// Local requests waiting for the coordinator's answer to `GetHead`.
    head_waiters: VecDeque<Reply<Option<Head>>>,
    head_pull: Option<HeadPull>,
    /// Count interrupted pulls. Their replies can arrive after a reconnect.
    head_epoch: u64,
    head_timer: bool,

    queue: VecDeque<(Task, bool)>,
    op: Option<Op>,
    next_step: usize,
    script_done: bool,
    writes_left: usize,
    op_counter: u64,
    seq: u32,
}

impl Client {
    /// A client that will run `workload` and write what happens to `report`.
    /// Its cache is kept in memory.
    pub fn new(cfg: ClientConfig, workload: Workload, report: Shared<ClientReport>) -> Client {
        let cache = Cache::new(cfg.budget_bytes);
        Client::with_cache(cfg, workload, report, cache)
    }

    /// As [`Client::new`], with the cache kept in `store`. What fits the
    /// current budget is offered to other clients as soon as this one joins.
    /// Only for clients that serve files (`tables: false`): the built-in
    /// query engine reads chunks from memory.
    pub fn with_store(
        cfg: ClientConfig,
        workload: Workload,
        report: Shared<ClientReport>,
        store: Box<dyn Store>,
    ) -> Client {
        let mut cache = Cache::with_store(cfg.budget_bytes, store);
        // The budget may have been reduced since the last run.
        cache.evict(cfg.eviction, cfg.well_replicated, None);
        Client::with_cache(cfg, workload, report, cache)
    }

    fn with_cache(cfg: ClientConfig, workload: Workload, report: Shared<ClientReport>, cache: Cache) -> Client {
        let rng = Rng::new(cfg.seed);
        let writes_left = workload.writes.len();
        Client {
            cfg,
            workload,
            report,
            rng,
            me: 0,
            signed_head: None,
            head: None,
            manifests: BTreeMap::new(),
            current: None,
            cache,
            wants: BTreeMap::new(),
            active: 0,
            active_per_source: BTreeMap::new(),
            on_order: BTreeMap::new(),
            speed: BTreeMap::new(),
            peer_speed: Speed::new(),
            directory_wait: Smoothed::starting_at(0.0),
            lookup_timer: false,
            hit: Smoothed::starting_at(1.0),
            untold: BTreeSet::new(),
            report_due: false,
            peers: BTreeSet::new(),
            origin_busy_until: 0,
            origin_backoff: 0,
            held: BTreeMap::new(),
            avoid: BTreeMap::new(),
            origin_down_until: 0,
            rejoin_due: false,
            needs: Vec::new(),
            head_waiters: VecDeque::new(),
            head_pull: None,
            head_epoch: 0,
            head_timer: false,
            queue: VecDeque::new(),
            op: None,
            next_step: 0,
            script_done: false,
            writes_left,
            op_counter: 0,
            seq: 0,
        }
    }

    fn stat(&self, f: impl FnOnce(&mut ClientStats)) {
        f(&mut self.report.lock().unwrap().stats);
    }

    // ----------------------------------------------------------------- head

    /// Keep one pull in flight. Readers arriving later share the next pull:
    /// the coordinator may already have sent its answer to this one.
    fn pull_head(&mut self, net: &mut dyn Net) {
        if self.head_pull.is_some() || self.rejoin_due {
            return;
        }
        let readers = self.head_waiters.len();
        let operation = self.op.as_ref().is_some_and(|op| op.phase == Phase::Head);
        if readers > 0 || operation {
            self.head_pull = Some(HeadPull { readers, operation, sent: net.now() });
            if self.cfg.deadlines && readers > 0 && !self.head_timer {
                self.head_timer = true;
                net.set_timer(HEAD_PATIENCE, token(TOKEN_HEAD, 0));
            }
            // A single outstanding pull is unambiguous until the first
            // interruption. After that, require the coordinator to echo
            // our epoch so even very late replies cannot satisfy a retry.
            let msg = match self.head_epoch {
                0 => Message::GetHead,
                epoch => Message::GetHeadFor { epoch },
            };
            net.send(self.cfg.coordinator, msg);
        }
    }

    fn pulled_head(&mut self, head: SignedHead, net: &mut dyn Net) {
        let Some(pull) = self.head_pull.take() else { return };
        self.observe_head(head, None, Via::Pull, net);
        for reply in self.head_waiters.drain(..pull.readers) {
            reply(self.head);
        }
        if pull.operation {
            self.op_on_head(net);
        }
        self.pull_head(net);
    }

    /// Share one timer across consecutive pulls, including retries.
    fn expire_head(&mut self, net: &mut dyn Net) {
        self.head_timer = false;
        let Some(pull) = &self.head_pull else { return };
        let elapsed = net.now().saturating_sub(pull.sent);
        if elapsed < HEAD_PATIENCE {
            self.head_timer = true;
            net.set_timer(HEAD_PATIENCE - elapsed, token(TOKEN_HEAD, 0));
            return;
        }
        for reply in self.head_waiters.drain(..pull.readers) {
            reply(None);
        }
        self.head_pull = None;
        self.head_epoch += 1;
        self.pull_head(net);
    }

    /// Consider a signed head from anywhere. Returns true if it was adopted.
    fn observe_head(&mut self, signed: SignedHead, from: Option<NodeId>, via: Via, net: &mut dyn Net) -> bool {
        match adopt(self.head.as_ref(), &signed, &self.cfg.coordinator_key) {
            Adopt::Newer(head) => {
                self.signed_head = Some(signed);
                self.head = Some(head);
                self.report.lock().unwrap().heads.push(HeadEvent { at: net.now(), version: head.version, via });
                match self.manifests.get(&head.manifest) {
                    Some((_, m)) => {
                        let m = m.clone();
                        self.set_current(m, net);
                    }
                    // Fetch the new manifest now, so the next query need not wait for it.
                    None if self.cfg.tables => self.want(head.manifest, Kind::Manifest, None),
                    None => {}
                }
                if self.cfg.peer_sharing {
                    let mut targets: Vec<NodeId> = self.peers.iter().copied().filter(|p| Some(*p) != from).collect();
                    self.rng.shuffle(&mut targets);
                    targets.truncate(self.cfg.gossip_fanout);
                    for t in &targets {
                        net.send(*t, Message::HeadAnnounce { head: signed });
                    }
                    let n = targets.len() as u64;
                    self.stat(|s| s.gossip_sent += n);
                }
                true
            }
            Adopt::NotNewer => false,
            Adopt::Conflict | Adopt::Invalid => {
                self.stat(|s| s.heads_rejected += 1);
                false
            }
        }
    }

    /// The manifest of the newest head is now held.
    fn set_current(&mut self, manifest: Arc<Manifest>, net: &mut dyn Net) {
        let refs: BTreeSet<Hash> = manifest.chunk_names().into_iter().collect();
        self.current = Some(Current { refs });
        self.prune_manifests(net);
    }

    /// Forget manifests that are neither the newest head's nor the running
    /// operation's.
    fn prune_manifests(&mut self, net: &mut dyn Net) {
        let keep_head = self.head.map(|h| h.manifest);
        let keep_op = self.op.as_ref().map(|o| o.manifest_hash);
        let drop: Vec<Hash> =
            self.manifests.keys().copied().filter(|h| Some(*h) != keep_head && Some(*h) != keep_op).collect();
        if drop.is_empty() {
            return;
        }
        for h in &drop {
            self.manifests.remove(h);
        }
        if self.cfg.peer_sharing {
            net.send(self.cfg.coordinator, Message::Dropped { names: drop });
        }
    }

    // ------------------------------------------------------------- fetching

    fn want(&mut self, name: Hash, kind: Kind, size: Option<u32>) {
        let held = match kind {
            Kind::Chunk => self.cache.contains(&name),
            Kind::Manifest => self.manifests.contains_key(&name),
        };
        if held || self.wants.contains_key(&name) {
            return;
        }
        let state = if self.cfg.peer_sharing { WantState::NeedLookup } else { WantState::Ready };
        self.wants.insert(
            name,
            Want {
                kind,
                size,
                state,
                candidates: Vec::new(),
                replicas: 0,
                looked_up: !self.cfg.peer_sharing,
                origin_busy: false,
                origin_failed: false,
                if_idle: false,
                lookup_at: 0,
                asked_at: 0,
                asked_own: 0,
                asked_total: 0,
                fetchers: Vec::new(),
                waiting_for_fetcher: false,
                deadline: 0,
            },
        );
    }

    fn active_from(&self, source: NodeId) -> usize {
        self.active_per_source.get(&source).copied().unwrap_or(0)
    }

    /// A request to `source` that put `bytes` on order has been answered.
    fn release(&mut self, source: NodeId, bytes: u64) {
        self.active = self.active.saturating_sub(1);
        if let Some(n) = self.active_per_source.get_mut(&source) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.active_per_source.remove(&source);
            }
        }
        if let Some(b) = self.on_order.get_mut(&source) {
            *b = b.saturating_sub(bytes);
            if *b == 0 {
                self.on_order.remove(&source);
            }
        }
    }

    /// Send the request for `name` to `source` and note when, and how much
    /// was then on order from that source.
    fn ask(&mut self, name: Hash, source: NodeId, if_idle: bool, net: &mut dyn Net) {
        let own = self.wants.get(&name).map_or(TYPICAL_BLOB, |w| w.size.map_or(TYPICAL_BLOB, u64::from));
        let on_order = self.on_order.entry(source).or_insert(0);
        *on_order += own;
        let total = *on_order;
        let patience = if self.cfg.deadlines && source != self.cfg.origin {
            (PATIENCE_FACTOR * self.expect(source, 0)).max(HOLDER_PATIENCE_MIN)
        } else {
            0
        };
        if let Some(w) = self.wants.get_mut(&name) {
            w.candidates.retain(|p| *p != source);
            w.fetchers.retain(|(p, _)| *p != source);
            w.state = WantState::Asked(source);
            w.if_idle = if_idle;
            w.asked_at = net.now();
            w.asked_own = own;
            w.asked_total = total;
            w.waiting_for_fetcher = false;
            w.deadline = if patience > 0 { net.now() + patience } else { 0 };
        }
        self.active += 1;
        *self.active_per_source.entry(source).or_insert(0) += 1;
        if patience > 0 {
            net.set_timer(patience, token(TOKEN_DEADLINE, 0));
        }
        if if_idle {
            net.send(source, Message::GetIfIdle { name });
        } else {
            net.send(source, Message::Get { name });
        }
    }

    /// Ask `peer`, which is still fetching `name` itself, to send it when it
    /// has it. `expected` is how long that is thought to take.
    fn ask_fetcher(&mut self, name: Hash, peer: NodeId, expected: u64, net: &mut dyn Net) {
        let patience = if self.cfg.deadlines { (PATIENCE_FACTOR * expected).max(FETCHER_PATIENCE_MIN) } else { 0 };
        let now = net.now();
        if let Some(w) = self.wants.get_mut(&name) {
            w.fetchers.retain(|(p, _)| *p != peer);
            w.state = WantState::Asked(peer);
            w.if_idle = false;
            w.asked_at = now;
            w.asked_own = 0;
            w.asked_total = 0;
            w.waiting_for_fetcher = true;
            w.deadline = if patience > 0 { now + patience } else { 0 };
        }
        if patience > 0 {
            net.set_timer(patience, token(TOKEN_DEADLINE, 0));
        }
        self.stat(|s| s.waited_for_fetcher += 1);
        net.send(peer, Message::Get { name });
    }

    /// The fetching client expected to deliver a blob of `size` bytes
    /// soonest, and in how many microseconds. A client that asked the
    /// directory at time `t` is taken to need as long as this client's own
    /// fetch from the origin would, counted from `t`, and then to pass the
    /// blob on at its usual speed.
    fn soonest_fetcher(&self, w: &Want, size: u64, now: Micros) -> Option<(NodeId, u64)> {
        if !self.cfg.share_fetches {
            return None;
        }
        let origin_alone = self.speed.get(&self.cfg.origin).and_then(|s| s.predict(size)).unwrap_or(0);
        let mut best: Option<(NodeId, u64)> = None;
        for (p, since) in &w.fetchers {
            let remaining = origin_alone.saturating_sub(now.saturating_sub(*since));
            let t = remaining + self.expect(*p, size);
            if best.is_none_or(|(_, b)| t < b) {
                best = Some((*p, t));
            }
        }
        best
    }

    /// `peer` did not deliver: do not ask it for anything for a while.
    fn give_up_on(&mut self, peer: NodeId, now: Micros) {
        self.avoid.insert(peer, now + AVOID_FOR);
        for w in self.wants.values_mut() {
            w.candidates.retain(|p| *p != peer);
            w.fetchers.retain(|(p, _)| *p != peer);
        }
    }

    /// The request for `name` in flight to client `peer` will not be
    /// answered: free its place and try the next source.
    fn abandon(&mut self, name: Hash, peer: NodeId, net: &mut dyn Net) {
        let Some(w) = self.wants.get_mut(&name) else { return };
        if w.state != WantState::Asked(peer) {
            return;
        }
        let (counted, own) = (!w.waiting_for_fetcher, w.asked_own);
        w.waiting_for_fetcher = false;
        w.deadline = 0;
        if counted {
            self.release(peer, own);
        }
        self.stat(|s| s.gave_up_on_peer += 1);
        self.source_failed(name, peer, net);
    }

    /// Give up on every request to a client whose time has run out.
    fn check_deadlines(&mut self, net: &mut dyn Net) {
        let now = net.now();
        let late: Vec<(Hash, NodeId, bool)> = self
            .wants
            .iter()
            .filter_map(|(name, w)| match w.state {
                WantState::Asked(p) if w.deadline != 0 && w.deadline <= now => Some((*name, p, w.waiting_for_fetcher)),
                _ => None,
            })
            .collect();
        for (name, peer, was_fetching) in late {
            // A client that holds a blob and does not send it is not to be
            // relied on; one that was still fetching it may only be slow.
            if !was_fetching {
                self.give_up_on(peer, now);
            }
            self.abandon(name, peer, net);
        }
    }

    /// Answer the requests held for `name`: with the blob, or "I do not
    /// have it" if it never arrived.
    fn answer_held(&mut self, name: Hash, bytes: Option<Arc<[u8]>>, net: &mut dyn Net) {
        let Some(waiting) = self.held.remove(&name) else { return };
        for peer in waiting {
            match &bytes {
                Some(bytes) => {
                    let len = bytes.len() as u64;
                    self.cache.note_served(&name, peer);
                    self.stat(|s| {
                        s.blobs_served += 1;
                        s.bytes_served += len;
                    });
                    net.send(peer, Message::Blob { name, bytes: bytes.clone() });
                }
                None => {
                    self.stat(|s| s.missing_sent += 1);
                    net.send(peer, Message::Missing { name });
                }
            }
        }
    }

    /// Record how long `source` took to answer a request that was sent with
    /// `on_order` bytes outstanding from it.
    fn timed(&mut self, source: NodeId, on_order: u64, took: Micros) {
        self.speed.entry(source).or_default().observe(on_order, took);
        if source != self.cfg.origin {
            self.peer_speed.observe(on_order, took);
        }
    }

    /// Microseconds until `source` is expected to deliver a blob of `size`
    /// bytes asked for now. A source never asked before is expected to do
    /// as well as the average client asked so far; if none has been asked,
    /// zero, so that it gets tried.
    fn expect(&self, source: NodeId, size: u64) -> u64 {
        let on_order = self.on_order.get(&source).copied().unwrap_or(0) + size;
        let own = self.speed.get(&source).and_then(|s| s.predict(on_order));
        match own {
            Some(t) => t,
            None if source == self.cfg.origin => 0,
            None => self.peer_speed.predict(on_order).unwrap_or(0),
        }
    }

    /// A lookup can run alongside an origin request. On rejoining, repeat
    /// every unanswered lookup without disturbing a transfer in flight.
    fn look_up(&mut self, net: &mut dyn Net, rejoining: bool) {
        let mut lookups = Vec::new();
        let now = net.now();
        for (name, w) in &mut self.wants {
            if w.state == WantState::NeedLookup {
                w.state = WantState::LookupSent;
                w.lookup_at = now;
            } else if !rejoining || w.looked_up {
                continue;
            }
            lookups.push(*name);
        }
        if !lookups.is_empty() {
            self.stat(|s| s.lookups += 1);
            net.send(self.cfg.coordinator, Message::WhoHas { names: lookups });
            if self.cfg.deadlines && !self.lookup_timer {
                self.lookup_timer = true;
                net.set_timer(LOOKUP_PATIENCE, token(TOKEN_LOOKUP, 0));
            }
        }
    }

    /// A lost directory answer is like an empty list of sources. Leave
    /// an origin transfer in flight alone, or fall back to it if possible.
    fn expire_lookups(&mut self, net: &mut dyn Net) {
        let now = net.now();
        let mut next = Micros::MAX;
        let mut lost = Vec::new();
        for (name, w) in &mut self.wants {
            if w.looked_up || w.state == WantState::NeedLookup {
                continue;
            }
            let elapsed = now.saturating_sub(w.lookup_at);
            if elapsed < LOOKUP_PATIENCE {
                next = next.min(LOOKUP_PATIENCE - elapsed);
                continue;
            }
            w.looked_up = true;
            if w.state == WantState::LookupSent {
                if w.origin_failed {
                    lost.push(*name);
                } else {
                    w.state = WantState::Ready;
                }
            }
        }
        self.lookup_timer = next != Micros::MAX;
        if self.lookup_timer {
            net.set_timer(next, token(TOKEN_LOOKUP, 0));
        }
        for name in lost {
            self.lost(name, net);
        }
    }

    /// Send any directory lookups that are due and start as many transfers as
    /// the limits allow, choosing each source by the configured policy.
    fn pump_fetch(&mut self, net: &mut dyn Net) {
        self.look_up(net, false);
        if self.cfg.peer_sharing && self.cfg.source == SourcePolicy::Soonest {
            return self.pump_soonest(net);
        }

        while self.active < self.cfg.max_parallel {
            // May the origin be asked with `GetIfIdle` right now? Not while
            // it asked to be left alone, and after a refusal only one
            // request at a time until it serves one again.
            let origin_up = net.now() >= self.origin_down_until;
            let origin_open = origin_up
                && self.cfg.peer_sharing
                && self.cfg.source == SourcePolicy::OriginWhileIdle
                && net.now() >= self.origin_busy_until
                && (self.origin_backoff == 0 || !self.wants.values().any(|w| w.if_idle));
            // (blob, source, ask with `GetIfIdle`)
            let mut chosen: Option<(Hash, NodeId, bool)> = None;
            for (name, w) in &self.wants {
                let waiting_for_directory = match w.state {
                    WantState::Ready => false,
                    WantState::LookupSent => true,
                    WantState::NeedLookup | WantState::Asked(_) => continue,
                };
                // The origin while it has room: no need to wait for the
                // directory's answer.
                if origin_open && !w.origin_busy && !w.origin_failed {
                    chosen = Some((*name, self.cfg.origin, true));
                    break;
                }
                if waiting_for_directory {
                    continue;
                }
                // No client has it (or none is left to try): the origin must
                // serve it.
                if w.candidates.is_empty() {
                    if !origin_up {
                        continue;
                    }
                    chosen = Some((*name, self.cfg.origin, false));
                    break;
                }
                // The listed peer we are asking least right now; the list was
                // shuffled on arrival, so ties are broken at random.
                let best = w
                    .candidates
                    .iter()
                    .filter(|p| self.active_from(**p) < self.cfg.max_per_peer)
                    .min_by_key(|p| self.active_from(**p));
                if let Some(p) = best {
                    chosen = Some((*name, *p, false));
                    break;
                }
                // Every listed peer is busy with us already: wait for one.
            }
            let Some((name, source, if_idle)) = chosen else { break };
            self.ask(name, source, if_idle, net);
        }
    }

    /// Start as many transfers as the limits allow, sending each request to
    /// the source expected to answer it soonest ([`SourcePolicy::Soonest`]).
    fn pump_soonest(&mut self, net: &mut dyn Net) {
        let origin = self.cfg.origin;
        loop {
            // Is there room for another transfer? A request to a client that
            // is still fetching the blob is not one, and needs no room.
            let room = self.active < self.cfg.max_parallel;
            if !room && !self.cfg.share_fetches {
                break;
            }
            let now = net.now();
            // As in `OriginWhileIdle`: not while the origin asked to be left
            // alone, and after a refusal one request at a time.
            let origin_up = now >= self.origin_down_until;
            let origin_open = origin_up
                && now >= self.origin_busy_until
                && (self.origin_backoff == 0 || !self.wants.values().any(|w| w.if_idle));
            // (blob, source, ask with `GetIfIdle`)
            let mut chosen: Option<(Hash, NodeId, bool)> = None;
            // (blob, client still fetching it, expected wait)
            let mut waiting: Option<(Hash, NodeId, u64)> = None;
            // A blob the origin could not supply, with no client left to try.
            let mut lost: Option<Hash> = None;
            for (name, w) in &self.wants {
                let size = w.size.map_or(TYPICAL_BLOB, u64::from);
                let may_ask_origin = origin_open && !w.origin_busy && !w.origin_failed;
                match w.state {
                    WantState::NeedLookup | WantState::Asked(_) => continue,
                    WantState::LookupSent => {
                        // The directory has not answered. Ask the origin now
                        // only if that is expected to beat waiting for the
                        // answer and then fetching from whoever it names
                        // (or from the origin after all, if it names nobody).
                        if !room || !may_ask_origin {
                            continue;
                        }
                        let from_origin = self.expect(origin, size) as f64;
                        let answer_in = (self.directory_wait.get() - now.saturating_sub(w.lookup_at) as f64).max(0.0);
                        let from_a_client = self.peer_speed.predict(size).unwrap_or(0) as f64;
                        let hit = self.hit.get().clamp(0.0, 1.0);
                        let by_waiting = answer_in + hit * from_a_client + (1.0 - hit) * from_origin;
                        if from_origin <= by_waiting {
                            chosen = Some((*name, origin, true));
                            break;
                        }
                    }
                    WantState::Ready => {
                        if w.candidates.is_empty() {
                            // No client holds it, but one may be fetching
                            // it: take its copy if that is expected sooner
                            // than the origin's, or if the origin is busy.
                            if let Some((peer, via)) = self.soonest_fetcher(w, size, now) {
                                if room && may_ask_origin && self.expect(origin, size) < via {
                                    chosen = Some((*name, origin, true));
                                } else {
                                    waiting = Some((*name, peer, via));
                                }
                                break;
                            }
                            if w.origin_failed {
                                lost = Some(*name);
                                break;
                            }
                            if !room || !origin_up {
                                continue;
                            }
                            // No client has it (or none is left to try): the
                            // origin must serve it.
                            chosen = Some((*name, origin, false));
                            break;
                        }
                        if !room {
                            continue;
                        }
                        // The soonest client that may be asked now, and the
                        // soonest of all (some are already serving us as
                        // many requests as one client is given at a time).
                        let mut free: Option<(u64, usize, NodeId)> = None;
                        let mut any: Option<u64> = None;
                        for p in &w.candidates {
                            let t = self.expect(*p, size);
                            if any.is_none_or(|a| t < a) {
                                any = Some(t);
                            }
                            let busy_with_us = self.active_from(*p);
                            if busy_with_us < self.cfg.max_per_peer
                                && free.is_none_or(|(ft, fa, _)| (t, busy_with_us) < (ft, fa))
                            {
                                free = Some((t, busy_with_us, *p));
                            }
                        }
                        let from_origin = self.expect(origin, size);
                        let pick = match (free, may_ask_origin) {
                            (Some((t, _, _)), true) if from_origin < t => Some((from_origin, origin, true)),
                            (Some((t, _, p)), _) => Some((t, p, false)),
                            (None, true) => Some((from_origin, origin, true)),
                            (None, false) => None,
                        };
                        // A client that is busy with us may still be the
                        // soonest, its queue included: then wait for it.
                        if let Some((t, source, if_idle)) = pick {
                            if any.is_some_and(|a| a < t) {
                                continue;
                            }
                            chosen = Some((*name, source, if_idle));
                            break;
                        }
                    }
                }
            }
            if let Some(name) = lost {
                self.lost(name, net);
                continue;
            }
            if let Some((name, peer, via)) = waiting {
                self.ask_fetcher(name, peer, via, net);
                continue;
            }
            let Some((name, source, if_idle)) = chosen else { break };
            self.ask(name, source, if_idle, net);
        }
    }

    fn on_holders(&mut self, entries: Vec<chorusdb_net::HolderEntry>, now: Micros) {
        let entries = entries
            .into_iter()
            .map(|e| chorusdb_net::SourceEntry {
                name: e.name,
                replicas: e.replicas,
                holders: e.holders,
                fetching: Vec::new(),
            })
            .collect();
        self.on_sources(entries, now);
    }

    fn on_sources(&mut self, mut entries: Vec<chorusdb_net::SourceEntry>, now: Micros) {
        if !self.avoid.is_empty() {
            // Leave out clients that failed to deliver a short while ago.
            self.avoid.retain(|_, until| *until > now);
            for e in &mut entries {
                e.holders.retain(|h| !self.avoid.contains_key(h));
                e.fetching.retain(|(f, _)| !self.avoid.contains_key(f));
            }
        }
        let mut waited: Option<Micros> = None;
        for e in entries {
            for h in &e.holders {
                if *h != self.me {
                    self.peers.insert(*h);
                }
            }
            if let Some(w) = self.wants.get_mut(&e.name) {
                // The blob may already have been asked of the origin; the
                // answer is kept in case the origin turns out to be busy.
                let expected = !w.looked_up && !matches!(w.state, WantState::NeedLookup | WantState::Ready);
                if expected {
                    let mut holders: Vec<NodeId> = e.holders.into_iter().filter(|h| *h != self.me).collect();
                    waited = Some(waited.unwrap_or(0).max(now.saturating_sub(w.lookup_at)));
                    self.hit.nudge(if holders.is_empty() { 0.0 } else { 1.0 }, HIT_WEIGHT);
                    self.rng.shuffle(&mut holders);
                    w.candidates = holders;
                    w.fetchers = e
                        .fetching
                        .iter()
                        .filter(|(f, _)| *f != self.me)
                        .map(|(f, age_ms)| (*f, now.saturating_sub(*age_ms as Micros * MILLI)))
                        .collect();
                    w.replicas = e.replicas;
                    w.looked_up = true;
                    if w.state == WantState::LookupSent {
                        w.state = WantState::Ready;
                    }
                }
            }
        }
        if let Some(t) = waited {
            self.directory_wait.observe(t as f64, DIRECTORY_WEIGHT);
        }
    }

    /// The origin declined a `GetIfIdle`: use other clients for this blob,
    /// and do not ask the origin that way again until it said to.
    fn on_busy(&mut self, name: Hash, retry_after_ms: u32, net: &mut dyn Net) {
        let origin = self.cfg.origin;
        let Some(w) = self.wants.get_mut(&name) else { return };
        if w.state != WantState::Asked(origin) {
            return;
        }
        w.origin_busy = true;
        w.if_idle = false;
        w.state = if w.looked_up { WantState::Ready } else { WantState::LookupSent };
        let (asked_at, asked_own) = (w.asked_at, w.asked_own);
        self.release(origin, asked_own);
        let now = net.now();
        // A refusal carries no bytes: it shows the round trip alone.
        self.timed(origin, 0, now.saturating_sub(asked_at));
        // Several refusals of one burst count once: only a refusal of a
        // request sent after the last wait was over lengthens the next wait.
        if now >= self.origin_busy_until {
            self.origin_backoff = if self.origin_backoff == 0 {
                ORIGIN_BACKOFF_MIN
            } else {
                (self.origin_backoff * 2).min(ORIGIN_BACKOFF_MAX)
            };
        }
        let wait = self.origin_backoff.max(retry_after_ms as Micros * 1000);
        self.origin_busy_until = self.origin_busy_until.max(now + wait);
        self.stat(|s| s.busy_received += 1);
    }

    /// `source` could not supply `name` (said so, or sent bytes that failed
    /// verification). Try the next source. If that was the origin, a client
    /// may still hold the blob or be fetching it: those are tried, and the
    /// blob is given up when none is left.
    ///
    /// (The origin lacks a blob when it belongs to a version it no longer
    /// keeps. Where a swarm's blocks are kept at a web address, "the
    /// origin cannot supply it" also stands for "this node could not read
    /// it there", which says nothing about what other nodes hold.)
    ///
    /// Ensures: a blob is given up at the origin's second such answer for
    /// it at the latest, so this cannot go round for ever.
    fn source_failed(&mut self, name: Hash, source: NodeId, net: &mut dyn Net) {
        if source != self.cfg.origin {
            if let Some(w) = self.wants.get_mut(&name) {
                w.state = WantState::Ready;
            }
            return;
        }
        if let Some(w) = self.wants.get_mut(&name) {
            let others_to_try = !w.looked_up || !w.candidates.is_empty() || !w.fetchers.is_empty();
            if !w.origin_failed && others_to_try {
                w.origin_failed = true;
                w.if_idle = false;
                w.state = if w.looked_up { WantState::Ready } else { WantState::LookupSent };
                return;
            }
        }
        self.lost(name, net);
    }

    /// Nobody can supply `name`: whatever waits for it fails.
    fn lost(&mut self, name: Hash, net: &mut dyn Net) {
        self.wants.remove(&name);
        self.answer_held(name, None, net);
        let depends = self
            .op
            .as_ref()
            .is_some_and(|op| op.waiting.contains(&name) || (op.phase == Phase::Manifest && op.manifest_hash == name));
        if depends {
            self.fail_op(&format!("origin could not supply {name:?}"), net);
        }
        let mut i = 0;
        while i < self.needs.len() {
            if self.needs[i].waiting.contains(&name) {
                let need = self.needs.swap_remove(i);
                self.release_pins(&need.pinned, net);
                (need.reply)(Err(format!("the origin does not have {name:?}")));
            } else {
                i += 1;
            }
        }
    }

    fn on_blob(&mut self, from: NodeId, name: Hash, bytes: Arc<[u8]>, net: &mut dyn Net) {
        let (kind, size, replicas, if_idle, asked_at, asked_own, asked_total, counted) = match self.wants.get_mut(&name)
        {
            Some(w) if w.state == WantState::Asked(from) => {
                let counted = !w.waiting_for_fetcher;
                w.waiting_for_fetcher = false;
                w.deadline = 0;
                (w.kind, w.size, w.replicas, w.if_idle, w.asked_at, w.asked_own, w.asked_total, counted)
            }
            _ => return, // not asked for: ignore
        };
        if counted {
            self.release(from, asked_own);
            self.timed(from, asked_total, net.now().saturating_sub(asked_at));
        }
        if if_idle {
            self.origin_backoff = 0; // the origin has room again
        }
        // Verify before anything else touches the bytes.
        let blob = match VerifiedBlob::verify(name, bytes) {
            Ok(b) if size.is_none_or(|s| s as usize == b.len()) => b,
            _ => {
                self.stat(|s| s.verify_failures += 1);
                self.source_failed(name, from, net);
                return;
            }
        };
        self.wants.remove(&name);
        let held_for_others = self.held.contains_key(&name).then(|| blob.share());
        let len = blob.len() as u64;
        let from_origin = from == self.cfg.origin;
        self.stat(|s| {
            if from_origin {
                s.bytes_from_origin += len;
            } else {
                s.bytes_from_peers += len;
            }
            if kind == Kind::Manifest {
                s.manifest_bytes += len;
                if !from_origin {
                    s.manifest_bytes_from_peers += len;
                }
            }
        });
        match kind {
            Kind::Chunk => self.store_chunk(blob, replicas, from_origin, net),
            Kind::Manifest => self.store_manifest(blob, from_origin, net),
        }
        if held_for_others.is_some() {
            self.answer_held(name, held_for_others, net);
        }
    }

    fn store_chunk(&mut self, blob: VerifiedBlob, replicas: u32, from_origin: bool, net: &mut dyn Net) {
        let name = blob.name();
        let len = blob.len() as u64;
        self.cache.insert(blob, replicas);
        // cache = seed: offer it to others
        self.chunks_changed(vec![name], true, net);
        let mut ready = false;
        if let Some(op) = self.op.as_mut() {
            if op.phase == Phase::Chunks && op.waiting.remove(&name) {
                self.cache.pin(&name);
                op.pinned.push(name);
                op.chunks_fetched += 1;
                op.fetched_bytes += len;
                if from_origin {
                    op.bytes_origin += len;
                } else {
                    op.bytes_peers += len;
                }
                ready = op.waiting.is_empty();
            }
        }
        let mut complete = Vec::new();
        let mut i = 0;
        while i < self.needs.len() {
            if self.needs[i].waiting.remove(&name) {
                self.cache.pin(&name);
                self.needs[i].pinned.push(name);
                if self.needs[i].waiting.is_empty() {
                    complete.push(self.needs.swap_remove(i));
                    continue;
                }
            }
            i += 1;
        }
        self.enforce_budget(net);
        for need in complete {
            self.hand_over(need, net);
        }
        if ready {
            self.op_ready(net);
        }
    }

    /// A local request for blobs: pin what is held, fetch the rest.
    fn local_need(
        &mut self,
        blobs: Vec<(Hash, Option<u32>)>,
        reply: Reply<Result<Vec<VerifiedBlob>, String>>,
        net: &mut dyn Net,
    ) {
        let names: Vec<Hash> = blobs.iter().map(|b| b.0).collect();
        let mut need = Need { names, waiting: BTreeSet::new(), pinned: Vec::new(), lost: 0, reply };
        let mut seen = BTreeSet::new();
        for (name, size) in blobs {
            if !seen.insert(name) {
                continue; // named twice: one pin, one fetch
            }
            if self.cache.pin(&name) {
                need.pinned.push(name);
            } else {
                self.want(name, Kind::Chunk, size);
                need.waiting.insert(name);
            }
        }
        if need.waiting.is_empty() {
            self.hand_over(need, net);
        } else {
            self.needs.push(need);
        }
    }

    /// Take in a blob a program on this machine made ([`Local::Keep`]).
    fn keep(&mut self, blob: VerifiedBlob, net: &mut dyn Net) {
        let name = blob.name();
        // Held already: it counts as used just now. It is read back first. If
        // the cache folder has lost it, it is not held, and is stored anew.
        if self.load(&name, net).is_some() {
            self.cache.pin(&name);
            self.cache.unpin(&name);
        }
        // Wanted, and nobody has been asked for it yet: no need to ask. (A
        // request already sent ends when its answer comes. At worst the blob
        // is fetched although it is here, if that answer is "busy".)
        if self.wants.get(&name).is_some_and(|w| !matches!(w.state, WantState::Asked(_))) {
            self.wants.remove(&name);
        }
        let held_for_others = self.held.contains_key(&name).then(|| blob.share());
        self.store_chunk(blob, 0, false, net);
        if held_for_others.is_some() {
            self.answer_held(name, held_for_others, net);
        }
    }

    /// A chunk from the cache. If the cache listed it but its store cannot
    /// give it back intact, the directory is told this client no longer
    /// holds it.
    fn load(&mut self, name: &Hash, net: &mut dyn Net) -> Option<VerifiedBlob> {
        let listed = self.cache.contains(name);
        let blob = self.cache.load(name);
        if listed && blob.is_none() {
            self.stat(|s| s.lost_from_store += 1);
            self.chunks_changed(vec![*name], false, net);
        }
        blob
    }

    /// Answer a local request whose blobs are all held and pinned. If one
    /// of them turns out to be gone from the store, it is fetched again
    /// first (and after three such rounds the request fails).
    fn hand_over(&mut self, mut need: Need, net: &mut dyn Net) {
        let mut blobs = Vec::with_capacity(need.names.len());
        let mut gone = BTreeSet::new();
        for name in &need.names {
            match self.load(name, net) {
                Some(blob) => blobs.push(blob),
                None => {
                    gone.insert(*name);
                }
            }
        }
        if gone.is_empty() || need.lost >= 3 {
            self.release_pins(&need.pinned, net);
            let all = gone.is_empty().then_some(blobs);
            (need.reply)(all.ok_or_else(|| String::from("a block could not be read back from this node's store")));
            return;
        }
        need.lost += 1;
        need.pinned.retain(|name| !gone.contains(name));
        for name in gone {
            self.want(name, Kind::Chunk, None);
            need.waiting.insert(name);
        }
        self.needs.push(need);
    }

    fn store_manifest(&mut self, blob: VerifiedBlob, from_origin: bool, net: &mut dyn Net) {
        let name = blob.name();
        let len = blob.len() as u64;
        let manifest = match Manifest::decode(&blob) {
            Ok(m) => Arc::new(m),
            Err(e) => {
                // Correctly named bytes that are not a manifest: the head
                // points at garbage. Nothing can be read at this version.
                let waiting =
                    self.op.as_ref().is_some_and(|op| op.phase == Phase::Manifest && op.manifest_hash == name);
                if waiting {
                    self.fail_op(&format!("manifest {name:?} is invalid: {e:?}"), net);
                }
                return;
            }
        };
        let wanted_by_op = self.op.as_ref().is_some_and(|op| op.phase == Phase::Manifest && op.manifest_hash == name);
        let is_head = self.head.is_some_and(|h| h.manifest == name);
        if !wanted_by_op && !is_head {
            return; // superseded while in flight
        }
        self.manifests.insert(name, (blob, manifest.clone()));
        if self.cfg.peer_sharing {
            net.send(self.cfg.coordinator, Message::Have { names: vec![name] });
        }
        if is_head {
            self.set_current(manifest.clone(), net);
        }
        if wanted_by_op {
            if let Some(op) = self.op.as_mut() {
                op.manifest = Some(manifest);
                op.fetched_bytes += len;
                if from_origin {
                    op.bytes_origin += len;
                } else {
                    op.bytes_peers += len;
                }
            }
            self.op_plan(net);
        }
    }

    /// A read can pin a whole window larger than the cache. Trim the
    /// excess as soon as those bytes are no longer needed, even on error.
    fn release_pins(&mut self, names: &[Hash], net: &mut dyn Net) {
        for name in names {
            self.cache.unpin(name);
        }
        if self.cache.used() > self.cache.budget() {
            self.enforce_budget(net);
        }
    }

    fn enforce_budget(&mut self, net: &mut dyn Net) {
        let used = self.cache.used();
        self.stat(|s| s.peak_cache_bytes = s.peak_cache_bytes.max(used));
        if used <= self.cache.budget() {
            return;
        }
        let before = used;
        let evicted =
            self.cache.evict(self.cfg.eviction, self.cfg.well_replicated, self.current.as_ref().map(|c| &c.refs));
        if evicted.is_empty() {
            return;
        }
        let freed = before - self.cache.used();
        let n = evicted.len() as u64;
        self.stat(|s| {
            s.evictions += n;
            s.evicted_bytes += freed;
        });
        self.chunks_changed(evicted, false, net);
    }

    /// Tell the directory that the chunks `names` were stored (`stored`) or
    /// evicted: now, or with the rest when the current question ends,
    /// depending on [`ClientConfig::announce`].
    fn chunks_changed(&mut self, names: Vec<Hash>, stored: bool, net: &mut dyn Net) {
        if !self.cfg.peer_sharing || names.is_empty() {
            return;
        }
        match self.cfg.announce {
            Announce::EachChunk => {
                let msg = if stored { Message::Have { names } } else { Message::Dropped { names } };
                net.send(self.cfg.coordinator, msg);
            }
            Announce::Batched { within } => {
                self.untold.extend(names);
                if self.op.is_none() {
                    // Nothing under way to wait for: say it now.
                    self.tell_directory(net);
                } else if within != Micros::MAX && !self.report_due {
                    self.report_due = true;
                    net.set_timer(within, token(TOKEN_REPORT, 0));
                }
            }
        }
    }

    /// Send the directory what it has not been told: for every chunk stored
    /// or evicted since the last time, whether this client holds it now.
    fn tell_directory(&mut self, net: &mut dyn Net) {
        if self.untold.is_empty() {
            return;
        }
        let (have, dropped): (Vec<Hash>, Vec<Hash>) =
            std::mem::take(&mut self.untold).into_iter().partition(|n| self.cache.contains(n));
        if !have.is_empty() {
            net.send(self.cfg.coordinator, Message::Have { names: have });
        }
        if !dropped.is_empty() {
            net.send(self.cfg.coordinator, Message::Dropped { names: dropped });
        }
    }

    // ----------------------------------------------------------- operations

    fn start_next_op(&mut self, net: &mut dyn Net) {
        if self.op.is_some() {
            return;
        }
        let Some((task, from_script)) = self.queue.pop_front() else { return };
        self.op_counter += 1;
        let seq = self.seq;
        if matches!(task, Task::Query { .. }) {
            self.seq += 1;
        }
        self.op = Some(Op {
            id: self.op_counter,
            task,
            from_script,
            seq,
            started: net.now(),
            phase: Phase::Head,
            version: 0,
            manifest_hash: Hash([0; 32]),
            manifest: None,
            plan: None,
            pinned: Vec::new(),
            waiting: BTreeSet::new(),
            chunks_needed: 0,
            chunks_fetched: 0,
            bytes_needed: 0,
            bytes_origin: 0,
            bytes_peers: 0,
            fetched_bytes: 0,
            digest: None,
            groups_scanned: 0,
            retries: 0,
            pending: None,
        });
        // Pull: check the head before every operation.
        self.pull_head(net);
    }

    /// The head is known: fix the operation to that version.
    fn op_on_head(&mut self, net: &mut dyn Net) {
        let Some(head) = self.head else {
            return self.fail_op("no valid head", net);
        };
        let held = self.manifests.get(&head.manifest).map(|(_, m)| m.clone());
        let Some(op) = self.op.as_mut() else { return };
        op.version = head.version;
        op.manifest_hash = head.manifest;
        match held {
            Some(m) => {
                op.manifest = Some(m);
                self.op_plan(net);
            }
            None => {
                op.phase = Phase::Manifest;
                self.want(head.manifest, Kind::Manifest, None);
            }
        }
    }

    /// The manifest is held: work out which chunks are needed.
    fn op_plan(&mut self, net: &mut dyn Net) {
        let Some(op) = self.op.as_mut() else { return };
        let Some(manifest) = op.manifest.clone() else { return };
        // (name, size) of every chunk the operation reads
        let needed: Result<Vec<(Hash, u32)>, String> = match &op.task {
            Task::Query { template } => match self.workload.templates.get(*template) {
                None => Err(format!("no query template {template}")),
                Some(q) => match chorusdb_engine::plan(&manifest, q) {
                    Ok(p) => {
                        let chunks = p.chunks(&manifest).iter().map(|c| (c.name, c.bytes)).collect();
                        op.plan = Some(p);
                        Ok(chunks)
                    }
                    Err(e) => Err(format!("plan failed: {e:?}")),
                },
            },
            Task::Write(u) => {
                let slot = manifest
                    .locate_row(u.row)
                    .and_then(|(g, _)| manifest.column_index(&u.column).map(|c| (g, c)))
                    .and_then(|(g, c)| manifest.entry(g, c));
                match slot {
                    Some(e) => Ok(vec![(e.name, e.bytes)]),
                    None => Err(format!("no such row or column: {} / {}", u.row, u.column)),
                }
            }
        };
        let needed = match needed {
            Ok(n) => n,
            Err(e) => return self.fail_op(&e, net),
        };
        let mut seen = BTreeSet::new();
        let mut to_fetch = Vec::new();
        for (name, bytes) in needed {
            if !seen.insert(name) {
                continue; // identical chunks share a name
            }
            op.chunks_needed += 1;
            op.bytes_needed += bytes as u64;
            if self.cache.pin(&name) {
                op.pinned.push(name);
            } else {
                op.waiting.insert(name);
                to_fetch.push((name, bytes));
            }
        }
        if to_fetch.is_empty() {
            self.op_ready(net);
        } else {
            op.phase = Phase::Chunks;
            for (name, bytes) in to_fetch {
                self.want(name, Kind::Chunk, Some(bytes));
            }
        }
    }

    /// Every chunk is pinned: run the query, or build the write.
    fn op_ready(&mut self, net: &mut dyn Net) {
        let Some(op) = self.op.as_mut() else { return };
        let Some(manifest) = op.manifest.clone() else { return };
        if let Task::Write(update) = &op.task {
            let update = update.clone();
            return self.build_write(&manifest, &update, net);
        }
        let Some(plan) = op.plan.as_ref() else { return };
        match chorusdb_engine::execute(&manifest, plan, &self.cache) {
            Ok(result) => {
                let work = Work {
                    hash_bytes: op.fetched_bytes,
                    decode_bytes: result.stats.bytes_read,
                    scan_values: result.stats.values_scanned,
                };
                op.digest = Some(result.digest());
                op.groups_scanned = result.stats.groups_scanned as u32;
                op.phase = Phase::Compute;
                net.set_timer(net.cpu_time(work), token(TOKEN_COMPUTE, op.id));
            }
            Err(e) => self.fail_op(&format!("execute failed: {e:?}"), net),
        }
    }

    fn finish_query(&mut self, id: u64, net: &mut dyn Net) {
        if !self.op.as_ref().is_some_and(|op| op.id == id && op.phase == Phase::Compute) {
            return;
        }
        let Some(op) = self.op.take() else { return };
        let record = self.query_record(&op, net.now(), true);
        self.report.lock().unwrap().queries.push(record);
        self.end_op(op, net);
    }

    fn query_record(&self, op: &Op, end: Micros, ok: bool) -> QueryRecord {
        QueryRecord {
            client: self.me,
            seq: op.seq,
            template: match op.task {
                Task::Query { template } => template as u32,
                Task::Write(_) => u32::MAX,
            },
            start: op.started,
            end,
            version: op.version,
            digest: op.digest.unwrap_or(Hash([0; 32])),
            chunks_needed: op.chunks_needed,
            chunks_fetched: op.chunks_fetched,
            bytes_needed: op.bytes_needed,
            bytes_from_origin: op.bytes_origin,
            bytes_from_peers: op.bytes_peers,
            groups_scanned: op.groups_scanned,
            groups_total: op.plan.as_ref().map_or(0, |p| p.groups_total as u32),
            ok,
        }
    }

    fn fail_op(&mut self, why: &str, net: &mut dyn Net) {
        let Some(op) = self.op.take() else { return };
        {
            let mut r = self.report.lock().unwrap();
            r.errors.push(format!("client {} at {} us: {}", self.me, net.now(), why));
            match &op.task {
                Task::Query { .. } => {
                    let rec = self.query_record(&op, net.now(), false);
                    r.queries.push(rec);
                }
                Task::Write(_) => r.writes.push(WriteRecord {
                    client: self.me,
                    start: op.started,
                    end: net.now(),
                    version: 0,
                    retries: op.retries,
                    chunk_bytes: 0,
                    manifest_bytes: 0,
                    ok: false,
                }),
            }
        }
        self.end_op(op, net);
    }

    fn end_op(&mut self, op: Op, net: &mut dyn Net) {
        for name in &op.pinned {
            self.cache.unpin(name);
        }
        if matches!(op.task, Task::Write(_)) && !op.from_script {
            self.writes_left = self.writes_left.saturating_sub(1);
        }
        self.prune_manifests(net);
        self.enforce_budget(net);
        self.tell_directory(net);
        if op.from_script {
            self.schedule_step(net);
        }
    }

    fn schedule_step(&mut self, net: &mut dyn Net) {
        match self.workload.steps.get(self.next_step) {
            Some((think, _)) => net.set_timer(*think, token(TOKEN_STEP, 0)),
            None => self.script_done = true,
        }
    }

    // --------------------------------------------------------------- writes

    /// Make the new chunk and the new manifest and hand them to the origin.
    fn build_write(&mut self, manifest: &Arc<Manifest>, update: &Update, net: &mut dyn Net) {
        let built = (|| -> Result<Pending, String> {
            let (g, offset) = manifest.locate_row(update.row).ok_or("row out of range")?;
            let c = manifest.column_index(&update.column).ok_or("unknown column")?;
            let entry = manifest.entry(g, c).ok_or("no entry")?;
            let blob = self.cache.get(&entry.name).ok_or("chunk not cached")?;
            let i = offset as usize;
            let col = match (chunk::decode(blob).map_err(|e| format!("{e:?}"))?, &update.value) {
                (Column::I64(mut v), Scalar::I64(x)) => {
                    v[i] = *x;
                    Column::I64(v)
                }
                (Column::F64(mut v), Scalar::F64(x)) if !x.is_nan() => {
                    v[i] = *x;
                    Column::F64(v)
                }
                (Column::Str(s), Scalar::Str(x)) => {
                    let mut values: Vec<&str> = (0..s.len()).map(|k| s.get(k).unwrap_or_default()).collect();
                    values[i] = x.as_str();
                    Column::Str(StrColumn::from_values(&values))
                }
                _ => return Err("value has the wrong type for the column".to_string()),
            };
            // A new chunk with a new name; the old chunk is not touched.
            let bytes = chunk::encode(&col).map_err(|e| format!("{e:?}"))?;
            let stats = chunk::stats(&col).map_err(|e| format!("{e:?}"))?;
            let chunk_blob = VerifiedBlob::seal(Arc::from(bytes));
            let new_entry =
                ChunkEntry { name: chunk_blob.name(), bytes: chunk_blob.len() as u32, min: stats.min, max: stats.max };
            // A new manifest that reuses every other chunk.
            let next = manifest.with_replaced_chunk(g, c, new_entry).map_err(|e| format!("{e:?}"))?;
            let manifest_blob = VerifiedBlob::seal(Arc::from(next.encode()));
            let unstored = [chunk_blob.name(), manifest_blob.name()].into_iter().collect();
            Ok(Pending { chunk: chunk_blob, manifest_blob, manifest: Arc::new(next), unstored })
        })();
        match built {
            Err(e) => self.fail_op(&format!("write failed: {e}"), net),
            Ok(pending) => {
                // The origin must hold the new data before the head can move.
                net.send(self.cfg.origin, Message::Put { bytes: pending.chunk.share(), by: None });
                net.send(self.cfg.origin, Message::Put { bytes: pending.manifest_blob.share(), by: None });
                if let Some(op) = self.op.as_mut() {
                    op.phase = Phase::Put;
                    op.pending = Some(pending);
                }
            }
        }
    }

    fn on_stored(&mut self, name: Hash, net: &mut dyn Net) {
        let Some(op) = self.op.as_mut() else { return };
        if op.phase != Phase::Put {
            return;
        }
        let Some(pending) = op.pending.as_mut() else { return };
        pending.unstored.remove(&name);
        if pending.unstored.is_empty() {
            op.phase = Phase::Commit;
            net.send(
                self.cfg.coordinator,
                Message::Commit { base_version: op.version, manifest: pending.manifest_blob.name(), by: None },
            );
        }
    }

    fn on_committed(&mut self, head: SignedHead, net: &mut dyn Net) {
        let ours = self.op.as_ref().is_some_and(|op| {
            op.phase == Phase::Commit
                && op.pending.as_ref().is_some_and(|p| p.manifest_blob.name() == head.claimed().manifest)
        });
        if !ours {
            return;
        }
        let Some(mut op) = self.op.take() else { return };
        let Some(pending) = op.pending.take() else { return };
        let chunk_bytes = pending.chunk.len() as u64;
        let manifest_bytes = pending.manifest_blob.len() as u64;
        // Hold the new blobs before adopting, so the head finds its manifest.
        let names = vec![pending.chunk.name(), pending.manifest_blob.name()];
        self.cache.insert(pending.chunk, 0);
        self.manifests.insert(pending.manifest_blob.name(), (pending.manifest_blob, pending.manifest));
        if self.cfg.peer_sharing {
            net.send(self.cfg.coordinator, Message::Have { names });
        }
        let adopted = self.observe_head(head, None, Via::OwnWrite, net);
        self.report.lock().unwrap().writes.push(WriteRecord {
            client: self.me,
            start: op.started,
            end: net.now(),
            version: if adopted { head.claimed().version } else { 0 },
            retries: op.retries,
            chunk_bytes,
            manifest_bytes,
            ok: adopted,
        });
        self.end_op(op, net);
    }

    fn on_stale(&mut self, head: SignedHead, net: &mut dyn Net) {
        self.observe_head(head, None, Via::Pull, net);
        let Some(op) = self.op.as_mut() else { return };
        if op.phase != Phase::Commit {
            return;
        }
        op.retries += 1;
        if op.retries > MAX_WRITE_RETRIES {
            return self.fail_op("write lost the race too many times", net);
        }
        // Start again on the newer version.
        for name in std::mem::take(&mut op.pinned) {
            self.cache.unpin(&name);
        }
        op.waiting.clear();
        op.pending = None;
        op.manifest = None;
        op.plan = None;
        op.chunks_needed = 0;
        op.bytes_needed = 0;
        op.phase = Phase::Head;
        self.op_on_head(net);
    }

    // ------------------------------------------------- joining and rejoining

    /// Tell the directory about every chunk in the cache: after joining
    /// with a store that already held some, and after joining again.
    fn announce_all(&mut self, net: &mut dyn Net) {
        let names = self.cache.names();
        for part in names.chunks(chorusdb_net::protocol::MAX_NAMES) {
            net.send(self.cfg.coordinator, Message::Have { names: part.to_vec() });
        }
        self.untold.clear();
    }

    /// Join the coordinator again after it could not be reached: it may
    /// have forgotten this client. Questions it never answered are asked
    /// again.
    fn rejoin(&mut self, net: &mut dyn Net) {
        if self.cfg.peer_sharing {
            net.send(self.cfg.coordinator, Message::Join);
            self.announce_all(net);
            self.look_up(net, true);
        }
        self.pull_head(net);
    }

    // ---------------------------------------------------------------- serve

    fn on_get(&mut self, from: NodeId, name: Hash, net: &mut dyn Net) {
        if from != self.cfg.origin && from != self.cfg.coordinator {
            self.peers.insert(from);
        }
        let blob = match self.load(&name, net) {
            Some(b) => Some(b.share()),
            None => self.manifests.get(&name).map(|(b, _)| b.share()),
        };
        match blob {
            Some(bytes) => {
                let len = bytes.len() as u64;
                self.cache.note_served(&name, from);
                self.stat(|s| {
                    s.blobs_served += 1;
                    s.bytes_served += len;
                });
                net.send(from, Message::Blob { name, bytes });
            }
            // Being fetched right now: answer when it is here. (Not if the
            // asker is the one this client is waiting for: one of the two
            // has to go elsewhere.)
            None if self.cfg.share_fetches
                && self.wants.get(&name).is_some_and(|w| w.state != WantState::Asked(from)) =>
            {
                let waiting = self.held.entry(name).or_default();
                if !waiting.contains(&from) {
                    waiting.push(from);
                    self.stat(|s| s.requests_held += 1);
                }
            }
            None => {
                self.stat(|s| s.missing_sent += 1);
                net.send(from, Message::Missing { name });
            }
        }
    }

    fn update_done(&mut self) {
        let done = self.script_done && self.op.is_none() && self.queue.is_empty() && self.writes_left == 0;
        if done {
            let mut r = self.report.lock().unwrap();
            if !r.done {
                r.done = true;
            }
        }
    }
}

impl Node for Client {
    fn on_start(&mut self, net: &mut dyn Net) {
        self.me = net.me();
        net.set_timer(self.workload.start_at, token(TOKEN_START, 0));
        for (i, (at, _)) in self.workload.writes.iter().enumerate() {
            net.set_timer(*at, token(TOKEN_WRITE, i as u64));
        }
    }

    fn on_timer(&mut self, tok: u64, net: &mut dyn Net) {
        let (kind, arg) = (tok & 0xFF, tok >> 8);
        match kind {
            TOKEN_START => {
                if self.cfg.peer_sharing {
                    net.send(self.cfg.coordinator, Message::Join);
                    if !self.cache.is_empty() {
                        self.announce_all(net);
                    }
                }
                self.schedule_step(net);
            }
            TOKEN_STEP => {
                if let Some((_, task)) = self.workload.steps.get(self.next_step).cloned() {
                    self.next_step += 1;
                    self.queue.push_back((task, true));
                }
            }
            TOKEN_COMPUTE => self.finish_query(arg, net),
            TOKEN_WRITE => {
                if let Some((_, update)) = self.workload.writes.get(arg as usize).cloned() {
                    self.queue.push_back((Task::Write(update), false));
                }
            }
            TOKEN_REPORT => {
                self.report_due = false;
                self.tell_directory(net);
            }
            TOKEN_DEADLINE => self.check_deadlines(net),
            TOKEN_LOOKUP => self.expire_lookups(net),
            TOKEN_HEAD => self.expire_head(net),
            TOKEN_REJOIN => {
                self.rejoin_due = false;
                self.rejoin(net);
            }
            // Nothing to do here: every timer ends by starting what can start.
            TOKEN_PUMP => {}
            _ => {}
        }
        self.start_next_op(net);
        self.pump_fetch(net);
        self.update_done();
    }

    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
        match msg {
            Message::Welcome { head, peers } => {
                self.peers.extend(peers.into_iter().filter(|p| *p != self.me));
                self.observe_head(head, None, Via::Join, net);
            }
            Message::HeadIs { head } if from == self.cfg.coordinator && self.head_epoch == 0 => {
                self.pulled_head(head, net);
            }
            Message::HeadFor { epoch, head } if from == self.cfg.coordinator && epoch == self.head_epoch => {
                self.pulled_head(head, net);
            }
            Message::HeadAnnounce { head } => {
                self.peers.insert(from);
                self.stat(|s| s.gossip_received += 1);
                self.observe_head(head, Some(from), Via::Gossip, net);
            }
            Message::Holders { entries } if from == self.cfg.coordinator => self.on_holders(entries, net.now()),
            Message::Sources { entries } if from == self.cfg.coordinator => self.on_sources(entries, net.now()),
            // A client answers both forms alike: only the origin has a rule
            // for saying busy.
            Message::Get { name } | Message::GetIfIdle { name } => self.on_get(from, name, net),
            Message::Blob { name, bytes } => self.on_blob(from, name, bytes, net),
            Message::Busy { name, retry_after_ms } if from == self.cfg.origin => {
                self.on_busy(name, retry_after_ms, net)
            }
            Message::Missing { name } => {
                let asked = self.wants.get_mut(&name).filter(|w| w.state == WantState::Asked(from)).map(|w| {
                    let counted = !w.waiting_for_fetcher;
                    w.waiting_for_fetcher = false;
                    w.deadline = 0;
                    (w.asked_at, w.asked_own, counted)
                });
                if let Some((asked_at, asked_own, counted)) = asked {
                    if counted {
                        self.release(from, asked_own);
                        self.timed(from, 0, net.now().saturating_sub(asked_at));
                    }
                    self.stat(|s| s.missing_received += 1);
                    self.source_failed(name, from, net);
                }
            }
            Message::Stored { name } if from == self.cfg.origin => self.on_stored(name, net),
            Message::Committed { head } if from == self.cfg.coordinator => self.on_committed(head, net),
            Message::Stale { head } if from == self.cfg.coordinator => self.on_stale(head, net),
            Message::Rejected { .. }
                if from == self.cfg.coordinator && self.op.as_ref().is_some_and(|op| op.phase == Phase::Commit) =>
            {
                self.fail_op("coordinator rejected the write", net);
            }
            _ => {}
        }
        self.start_next_op(net);
        self.pump_fetch(net);
        self.update_done();
    }

    fn on_local(&mut self, request: LocalRequest, net: &mut dyn Net) {
        let Ok(request) = request.downcast::<Local>() else { return };
        match *request {
            Local::Need { blobs, reply } => self.local_need(blobs, reply, net),
            Local::Head { fresh: false, reply } => reply(self.head),
            Local::Head { fresh: true, reply } => {
                self.head_waiters.push_back(reply);
                self.pull_head(net);
            }
            Local::Keep { blob, reply } => {
                self.keep(blob, net);
                reply(());
            }
        }
        self.pump_fetch(net);
    }

    fn on_unreachable(&mut self, peer: NodeId, net: &mut dyn Net) {
        if peer == self.cfg.coordinator {
            // Nothing stands in for it. Try again in a while.
            if self.head_pull.take().is_some() {
                self.head_epoch += 1;
            }
            if !self.rejoin_due {
                self.rejoin_due = true;
                net.set_timer(RETRY_AFTER, token(TOKEN_REJOIN, 0));
            }
            return;
        }
        if peer == self.cfg.origin {
            // Requests to it are lost: they go to other clients where there
            // are any, and back to the origin once it has had time to return.
            let now = net.now();
            self.origin_down_until = now + RETRY_AFTER;
            let asked: Vec<(Hash, u64)> = self
                .wants
                .iter()
                .filter(|(_, w)| w.state == WantState::Asked(peer))
                .map(|(name, w)| (*name, w.asked_own))
                .collect();
            for (name, own) in asked {
                self.release(peer, own);
                if let Some(w) = self.wants.get_mut(&name) {
                    w.if_idle = false;
                    w.state = if w.looked_up { WantState::Ready } else { WantState::LookupSent };
                }
            }
            net.set_timer(RETRY_AFTER, token(TOKEN_PUMP, 0));
            self.pump_fetch(net);
            return;
        }
        self.peers.remove(&peer);
        self.held.retain(|_, waiting| {
            waiting.retain(|p| *p != peer);
            !waiting.is_empty()
        });
        self.give_up_on(peer, net.now());
        let asked: Vec<Hash> =
            self.wants.iter().filter(|(_, w)| w.state == WantState::Asked(peer)).map(|(name, _)| *name).collect();
        for name in asked {
            self.abandon(name, peer, net);
        }
        self.pump_fetch(net);
    }
}
