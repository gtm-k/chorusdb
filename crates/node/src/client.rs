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
//!
//! ## Without the coordinator
//!
//! A client that serves files goes on when it cannot reach the coordinator
//! and the origin. It is then *cut off*. It takes itself to be so at once
//! when a connection to the coordinator breaks or is refused, and after
//! [`SILENCE`] when a question gets no answer. While it is cut off:
//!
//! * it knocks at the coordinator every [`RETRY_AFTER`]. Any message from it
//!   ends the state;
//! * in place of the directory it asks its neighbours who has a blob
//!   ([`Message::WhoHas`]). Each answers for itself alone;
//! * it compares heads with its neighbours and moves up to the newest. The
//!   signature is what makes a head worth having, not who passes it on;
//! * a blob that no neighbour has, and that the origin cannot be asked for,
//!   is given up on in seconds, not waited for.
//!
//! What it needs for that it has ready before ([`ClientConfig::check_every`]):
//! the newest head with its catalog, and who the other clients are
//! ([`Local::Neighbours`]). What it cannot do: learn of a version that none
//! of its neighbours has, and make a new one.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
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
    /// Be ready to go on without the coordinator (only with `deadlines` and
    /// without `tables`): hold the catalog of the newest head, and ask for
    /// that head whenever nothing has been heard from the coordinator for
    /// this long. 0: fetch and ask only what is asked for.
    pub check_every: Micros,
}

/// Called once with the answer to a [`Local`] request.
pub type Reply<T> = Box<dyn FnOnce(T) + Send>;

/// Called with the signed heads a client is to be started with the next time
/// ([`Client::noting`]): the one it goes by, then newer ones it knows of.
pub type OnKnown = Box<dyn FnMut(&[SignedHead]) + Send>;

/// Why a blob could not be had.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// The origin does not have it, nor does any other client.
    Nobody(Hash),
    /// The coordinator and the origin cannot be reached, and none of the
    /// `asked` clients that answered has it.
    CutOff {
        /// The blob.
        name: Hash,
        /// How many other clients said that they do not have it.
        asked: usize,
    },
    /// This client's own store could not give it back, several times over.
    Store,
}

impl fmt::Display for Lost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Lost::Nobody(name) => write!(f, "the origin does not have {name:?}"),
            Lost::CutOff { asked: 0, .. } => {
                write!(f, "this node does not have it, and neither the main system nor any other node can be reached")
            }
            Lost::CutOff { asked: 1, .. } => {
                write!(f, "the main system cannot be reached, and the one other node in reach does not have it either")
            }
            Lost::CutOff { asked, .. } => {
                write!(f, "the main system cannot be reached, and none of the {asked} other nodes in reach has it")
            }
            Lost::Store => write!(f, "a block could not be read back from this node's store"),
        }
    }
}

/// The answer to [`Local::Head`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Newest {
    /// The newest head this client can answer for (`None`: it has heard of
    /// none). While it is cut off: the newest whose catalog it holds, if it
    /// holds one at all, and there may be a newer one elsewhere.
    pub head: Option<Head>,
    /// This client holds that head's catalog.
    pub held: bool,
    /// The coordinator cannot be reached, so nobody has confirmed that
    /// `head` is the newest there is.
    pub out: Option<Out>,
    /// The coordinator has been asked, and says that another head is the
    /// newest: one of this version. It is no newer than `head`, so the
    /// coordinator has forgotten that one (its folder was put back to an
    /// older state), and has not confirmed it either.
    pub other: Option<u64>,
}

impl Newest {
    /// The head to name to a reader who asks for the newest version, and
    /// whether the coordinator has confirmed that it is. One that is not
    /// confirmed is for those who want to `keep_reading`, and only if its
    /// catalog is held: a version that cannot be read is no answer, and the
    /// one that can may be older.
    pub fn to_name(&self, keep_reading: bool) -> Option<(Head, bool)> {
        let confirmed = self.out.is_none() && self.other.is_none();
        self.head.filter(|_| confirmed || (keep_reading && self.held)).map(|head| (head, confirmed))
    }
}

/// The coordinator cannot be reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Out {
    /// For how long, in microseconds.
    pub since: Micros,
    /// For so long that it is not just being started again.
    pub settled: bool,
}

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
        reply: Reply<Result<Vec<VerifiedBlob>, Lost>>,
    },
    /// The newest head this client has adopted. With `fresh`, the
    /// coordinator is asked first: the pull check. If that cannot be
    /// reached, the answer comes at once and says so. If neither `out` nor
    /// `other` is set, the head is the one the coordinator has just named.
    Head {
        /// Ask the coordinator before answering.
        fresh: bool,
        /// Called with the head.
        reply: Reply<Newest>,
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
    /// Does this client hold every one of these blobs now?
    Holds {
        /// Their names.
        names: Vec<Hash>,
        /// Called with the answer.
        reply: Reply<bool>,
    },
    /// This blob, if it is held, has just been of use (what it says is kept
    /// by whoever read it, so it is not read here again).
    Used(Hash),
    /// Every other client the program knows an address of, in place of the
    /// ones it named before. They are asked when the coordinator cannot be.
    Neighbours(Vec<NodeId>),
}

/// A [`Local::Need`] not yet answered.
struct Need {
    names: Vec<Hash>,
    waiting: BTreeSet<Hash>,
    pinned: Vec<Hash>,
    /// Times a blob that was held turned out to be gone at hand-over.
    lost: u32,
    reply: Reply<Result<Vec<VerifiedBlob>, Lost>>,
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
    /// It was kept from an earlier run ([`Client::knowing`]).
    Saved,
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
    /// Times this client asked its neighbours who has a blob, in place of
    /// the directory or after it.
    pub asked_around: u64,
    /// Times the coordinator was lost.
    pub cut_offs: u64,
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
    /// The coordinator cannot be reached.
    pub cut_off: bool,
    /// Other clients this one is in touch with.
    pub in_touch: usize,
    /// The newest signed head, and the newest whose catalog is held if that
    /// is another ([`Client::knowing`]).
    pub known: Vec<SignedHead>,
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
const TOKEN_SILENCE: u64 = 10;
const TOKEN_AROUND: u64 = 11;
const TOKEN_KNOCK: u64 = 12;
const TOKEN_PROBE: u64 = 13;
const TOKEN_CHECK: u64 = 14;
const TOKEN_READY: u64 = 15;
const TOKEN_ORIGIN: u64 = 16;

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
/// The least and the most time a client that holds a blob is given to deliver
/// it. (It gets more while bytes of the answer keep coming in.)
const HOLDER_PATIENCE_MIN: Micros = 5 * SECOND;
const HOLDER_PATIENCE_QUIET: Micros = 20 * SECOND;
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
/// A coordinator, an origin (while the coordinator is out) or a neighbour
/// asked who has a blob is taken to be out of reach when it has not been
/// heard from for this long after a question. A coordinator that was
/// refused is given this long to be started again before readers are told.
pub const SILENCE: Micros = 3 * SECOND;
/// When neither the origin nor the coordinator has been heard from for this
/// long while the origin has a request, the coordinator is asked whether it
/// is there. (An origin may take its time over a blob; the coordinator
/// answers at once.)
const ORIGIN_QUIET: Micros = SECOND;
/// When the coordinator is there, but the origin has not sent a byte for this
/// long after a request, the request or its answer is taken to be lost.
const ORIGIN_PATIENCE: Micros = 30 * SECOND;
/// A client is not given more than this, whatever is expected of it and even
/// if bytes of its answer keep coming in.
const HOLDER_PATIENCE_MAX: Micros = 120 * SECOND;
/// Before a blob is given up on, the neighbours are asked once more if their
/// answers are older than this, or if one of them that had it is gone since:
/// but not more often than [`MOST_AGAIN`].
const ANSWERS_AGE: Micros = SECOND;
const MOST_AGAIN: u32 = 3;
/// Most neighbours asked who has a blob.
const MOST_ASKED: usize = 128;
/// Of those that did not answer last time, how many are asked again (and
/// not waited for).
const QUIET_ASKED: usize = 8;
/// At each knock at the coordinator: how many neighbours that have not been
/// heard from are greeted, and how many of the others.
const GREET_QUIET: usize = 16;
const GREET_OTHERS: usize = 3;
/// A new head's catalog is fetched this much later, so that a quick series
/// of versions does not make every client fetch every catalog.
const READY_AFTER: Micros = SECOND;
/// Most heads remembered that this client does not hold the catalogs of.
const MOST_NEWER: usize = 16;
/// Size assumed for a blob whose size is not known in advance (a manifest).
const TYPICAL_BLOB: u64 = 100_000;
/// How fast the smoothed share of "some client has it" answers moves.
const HIT_WEIGHT: f64 = 1.0 / 16.0;
/// How fast the smoothed wait for a directory answer moves.
const DIRECTORY_WEIGHT: f64 = 0.25;

/// How long a client is given that is expected to take `expected`.
fn patience(expected: u64, least: Micros, most: Micros) -> Micros {
    PATIENCE_FACTOR.saturating_mul(expected).clamp(least, most)
}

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

/// The coordinator names the head `named` as the newest. Does that mean that
/// it does not know of the head `own`, which it has signed, any more?
fn forgotten(own: &Head, named: Head) -> bool {
    named.version <= own.version && named != *own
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
    /// The request in flight is to the origin, but answered from somewhere
    /// else ([`Net::elsewhere`]): it does not matter to it whether the origin
    /// can be reached.
    elsewhere: bool,
    /// When the request in flight is given up on (0: never).
    deadline: Micros,
    /// The neighbours have been asked about it ([`Client::ask_around`]).
    asked_around: bool,
    /// They are being asked right now.
    asking_around: bool,
    /// How often they have been asked once more.
    asked_again: u32,
    /// One that said it has it, or was sending it, is gone since.
    source_gone: bool,
    /// Those of them that said that they do not have it.
    denied: BTreeSet<NodeId>,
    /// Neighbours that said they have it and then did not send it: their
    /// word on it does not count any more.
    failed: BTreeSet<NodeId>,
}

impl Want {
    /// The origin does not have it, and all this client does is wait for
    /// another one that tries to get it. Whoever asks this client for it is
    /// told that it does not have it: if several wait like that, they may be
    /// waiting for each other in a circle.
    fn only_waits(&self) -> bool {
        self.origin_failed && self.waiting_for_fetcher
    }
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
    /// The newest head this client knew of when it asked. The coordinator
    /// has signed that, so it knows of it too, unless it has gone back.
    knew: Option<Head>,
    /// Asked because the origin has not been heard from since then.
    origin_quiet_since: Option<Micros>,
}

/// The coordinator cannot be reached.
#[derive(Clone, Copy)]
struct CutOff {
    /// Nothing has been heard from it since.
    since: Micros,
    /// When this client took it to be out of reach.
    noticed: Micros,
    /// Readers may be told from then on. Before, it may only be starting
    /// again.
    settled_at: Micros,
    /// No blob is given up on before then.
    grace_until: Micros,
    /// The origin has been asked and did not answer, or refused.
    origin_out: bool,
    /// The last knock was neither answered nor refused.
    unanswered: bool,
}

/// One question to the neighbours: who has these blobs?
struct Round {
    question: Vec<Hash>,
    /// Those that no later round asks about.
    names: BTreeSet<Hash>,
    waiting: BTreeSet<NodeId>,
    /// Those that were asked a second time, because a connection to or from
    /// them ended meanwhile.
    again: BTreeSet<NodeId>,
    asked_at: Micros,
}

/// The newest head whose catalog this client holds.
struct Ready {
    signed: SignedHead,
    head: Head,
    /// The catalog is pinned in the cache.
    pinned: bool,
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

    cut_off: Option<CutOff>,
    /// It is to start without the coordinator ([`Client::carrying_on`]).
    starts_cut_off: bool,
    /// Signed heads of an earlier run, until the coordinator is heard from.
    kept: Vec<SignedHead>,
    /// The head it went by when an earlier run ended, as long as it does not
    /// hold the catalog of that one or a newer one. It goes by no older one.
    floor: Option<SignedHead>,
    /// The newest head this client has from the coordinator itself, was
    /// started with while that was out, or has named to a reader. It never
    /// goes back behind that one. A newer head it has only heard of from
    /// other clients, or found in its cache folder.
    goes_by: Option<Head>,
    /// The newest head it has named to a reader. While the coordinator is out
    /// it can name one that is older than `goes_by`, if it does not hold the
    /// catalog of that, but none that is older than this.
    told: Option<Head>,
    /// Heads of those other clients that the coordinator, asked later, did
    /// not know of (the last few).
    disowned: VecDeque<Head>,
    /// When something was last heard from the coordinator and the origin.
    coordinator_heard: Micros,
    /// When the coordinator last said which head is the newest.
    head_heard: Micros,
    origin_heard: Micros,
    /// When this client asked to join and has had no answer.
    join_sent: Option<Micros>,
    /// When the timer that watches for the coordinator's silence is due.
    silence_due: Option<Micros>,
    /// The timer that watches the requests to the origin is running.
    origin_timer: bool,
    /// A confirmation of the newest head is due although nobody asks.
    check_due: bool,
    /// Counts the times the coordinator was lost: timers set for an earlier
    /// time are ignored.
    knocks: u64,
    /// Other clients the program knows an address of.
    neighbours: BTreeSet<NodeId>,
    /// Those of them that were asked something and did not answer. They
    /// are asked, but not waited for, until they are heard from.
    quiet: BTreeSet<NodeId>,
    /// Other clients heard from since (and, while this one is cut off, since
    /// then).
    in_touch: BTreeSet<NodeId>,
    /// When something was last heard from each of them.
    heard_at: BTreeMap<NodeId, Micros>,
    rounds: Vec<Round>,
    around_timer: bool,
    ready: Option<Ready>,
    /// Genuine heads newer than that one, oldest first. This client does not
    /// hold their catalogs.
    newer: Vec<(Head, SignedHead)>,
    ready_due: bool,
    grace_timer: u64,
    on_known: Option<OnKnown>,

    /// Local requests for blobs that are still being fetched.
    needs: Vec<Need>,
    /// Local requests waiting for the coordinator's answer to `GetHead`.
    head_waiters: VecDeque<Reply<Newest>>,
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
            cut_off: None,
            starts_cut_off: false,
            kept: Vec::new(),
            floor: None,
            goes_by: None,
            told: None,
            disowned: VecDeque::new(),
            coordinator_heard: 0,
            head_heard: 0,
            origin_heard: 0,
            join_sent: None,
            silence_due: None,
            origin_timer: false,
            check_due: false,
            knocks: 0,
            neighbours: BTreeSet::new(),
            quiet: BTreeSet::new(),
            in_touch: BTreeSet::new(),
            heard_at: BTreeMap::new(),
            rounds: Vec::new(),
            around_timer: false,
            ready: None,
            newer: Vec::new(),
            ready_due: false,
            grace_timer: 0,
            on_known: None,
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

    /// Call `on_known` with the signed heads this client knows (the newest,
    /// and the newest it holds the catalog of) each time they change, before
    /// it answers anyone with them. Handed to the client after a
    /// restart ([`Client::knowing`]), they make sure that it never answers
    /// with an older one while the coordinator is out.
    pub fn noting(mut self, on_known: OnKnown) -> Client {
        self.on_known = Some(on_known);
        self
    }

    /// The signed heads from an earlier run ([`Client::noting`]). They count
    /// until the coordinator is first heard from: if it goes out before
    /// that, this client goes by them.
    ///
    /// Ensures: a head not signed with the coordinator's key is not used.
    pub fn knowing(mut self, kept: &[SignedHead]) -> Client {
        self.kept = kept.iter().copied().filter(|s| s.verify(&self.cfg.coordinator_key).is_ok()).collect();
        self.kept.sort_by_key(|signed| signed.claimed().version);
        self.floor = self.kept.first().copied();
        if let Some(signed) = self.floor {
            self.note_head(signed.claimed(), signed);
        }
        self
    }

    /// Start without the coordinator, which cannot be reached, from the
    /// heads of an earlier run ([`Client::knowing`]) and with these
    /// `neighbours`.
    pub fn carrying_on(mut self, neighbours: Vec<NodeId>) -> Client {
        self.starts_cut_off = true;
        self.adopt_kept(0);
        self.neighbours.extend(neighbours);
        self
    }

    /// Go by the heads of an earlier run.
    fn adopt_kept(&mut self, now: Micros) {
        let kept = std::mem::take(&mut self.kept);
        for signed in &kept {
            if let Adopt::Newer(head) = adopt(self.head.as_ref(), signed, &self.cfg.coordinator_key) {
                self.head = Some(head);
                self.signed_head = Some(*signed);
                // (Whoever starts it while the coordinator is there wants it
                // to go by that, even if it takes a while to answer.)
                if self.starts_cut_off {
                    self.go_by(head);
                }
                self.report.lock().unwrap().heads.push(HeadEvent { at: now, version: head.version, via: Via::Saved });
            }
            self.note_head(signed.claimed(), *signed);
        }
        if !kept.is_empty() {
            self.hold_ready();
            self.known_changed();
        }
    }

    fn stat(&self, f: impl FnOnce(&mut ClientStats)) {
        f(&mut self.report.lock().unwrap().stats);
    }

    // ----------------------------------------------------------------- head

    /// Keep one pull in flight. Readers arriving later share the next pull:
    /// the coordinator may already have sent its answer to this one.
    fn pull_head(&mut self, net: &mut dyn Net) {
        if self.head_pull.is_some() || self.rejoin_due || self.cut_off.is_some() {
            return;
        }
        let readers = self.head_waiters.len();
        let operation = self.op.as_ref().is_some_and(|op| op.phase == Phase::Head);
        let check = std::mem::take(&mut self.check_due);
        if readers > 0 || operation || check {
            let knew = self.head;
            self.head_pull = Some(HeadPull { readers, operation, sent: net.now(), knew, origin_quiet_since: None });
            if self.cfg.deadlines && (readers > 0 || check) && !self.head_timer {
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
            self.watch_coordinator(net);
        }
    }

    /// What this client answers when it is asked for the newest head.
    fn newest(&self, now: Micros) -> Newest {
        let ready = self.ready.as_ref().map(|r| r.head);
        let head = match self.cut_off {
            None => self.head,
            Some(_) => ready.or(self.head),
        };
        let out = |cut: CutOff| Out { since: now.saturating_sub(cut.since), settled: now >= cut.settled_at };
        Newest { head, held: head.is_some() && head == ready, out: self.cut_off.map(out), other: None }
    }

    /// From now on this client goes back behind `head` no more.
    fn go_by(&mut self, head: Head) {
        if self.goes_by.is_none_or(|last| last.version < head.version) {
            self.goes_by = Some(head);
        }
    }

    /// Answer the first `n` of those who asked for the newest head.
    fn tell_readers(&mut self, n: usize, newest: Newest) {
        for reply in self.head_waiters.drain(..n).collect::<Vec<_>>() {
            self.tell(reply, newest);
        }
    }

    fn tell(&mut self, reply: Reply<Newest>, newest: Newest) {
        if let Some((head, _)) = newest.to_name(true) {
            self.go_by(head);
            if self.told.is_none_or(|last| last.version < head.version) {
                self.told = Some(head);
            }
        }
        reply(newest);
    }

    /// The coordinator has answered the question for the newest head.
    ///
    /// Ensures: readers are told that a head is confirmed only if it is the
    /// very one the coordinator named, and this client knew of no newer one
    /// when it asked. (One that came in from another client meanwhile may be
    /// newer still. The next question will show.)
    fn pulled_head(&mut self, signed: SignedHead, net: &mut dyn Net) {
        let Some(pull) = self.head_pull.take() else { return };
        let named = signed.verify(&self.cfg.coordinator_key).ok();
        let mut confirmed = named.is_some_and(|named| !pull.knew.is_some_and(|knew| forgotten(&knew, named)));
        if let Some(named) =
            named.filter(|named| !confirmed && !self.goes_by.is_some_and(|own| forgotten(&own, *named)))
        {
            // Other clients have spoken of a newer one, and that is all: the
            // coordinator's word counts for more.
            self.disown_newer_than(named);
            confirmed = true;
        }
        self.observe_head(signed, None, Via::Pull, net);
        let ready = self.ready.as_ref().map(|r| r.head);
        let newest = match named.filter(|_| confirmed) {
            Some(named) => Newest { head: Some(named), held: ready == Some(named), out: None, other: None },
            None => {
                let head = ready.or(self.head);
                let held = head.is_some() && head == ready;
                Newest { head, held, out: None, other: Some(signed.claimed().version) }
            }
        };
        self.tell_readers(pull.readers, newest);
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
        let readers = pull.readers;
        self.tell_readers(readers, Newest { head: None, held: false, out: None, other: None });
        self.head_pull = None;
        self.head_epoch += 1;
        self.pull_head(net);
    }

    /// Forget every head that is not `named` or older.
    fn disown_newer_than(&mut self, named: Head) {
        self.disown(|head| forgotten(head, named));
    }

    /// Forget the heads of which `goes` is true, and do not take them from
    /// other clients again.
    fn disown(&mut self, goes: impl Fn(&Head) -> bool) {
        let stays = |head: &Head| !goes(head);
        let ready = self.ready.as_ref().map(|ready| ready.head);
        let known = self.head.into_iter().chain(ready).chain(self.newer.iter().map(|(head, _)| *head));
        let gone: Vec<Head> = known.filter(|head| !stays(head)).collect();
        for head in gone {
            if !self.disowned.contains(&head) {
                self.disowned.push_back(head);
            }
        }
        while self.disowned.len() > MOST_NEWER {
            self.disowned.pop_front();
        }
        self.newer.retain(|(head, _)| stays(head));
        self.floor = self.floor.filter(|floor| stays(&floor.claimed()));
        if self.head.is_some_and(|head| !stays(&head)) {
            (self.head, self.signed_head) = (None, None);
        }
        if ready.is_some_and(|head| !stays(&head)) {
            if let Some(last) = self.ready.take().filter(|last| last.pinned) {
                self.cache.unpin(&last.head.manifest);
            }
        }
    }

    /// Consider a signed head from anywhere. Returns true if it was adopted.
    fn observe_head(&mut self, signed: SignedHead, from: Option<NodeId>, via: Via, net: &mut dyn Net) -> bool {
        if via == Via::Gossip && self.disowned.contains(&signed.claimed()) {
            return false;
        }
        if matches!(via, Via::Join | Via::Pull) {
            self.head_heard = net.now();
            if let Ok(head) = signed.verify(&self.cfg.coordinator_key) {
                match self.goes_by {
                    // The coordinator has the last word, even if it has gone
                    // back since the earlier run.
                    None => self.disown_newer_than(head),
                    Some(own) if forgotten(&own, head) => {}
                    // (A newer one may have been made since it said this.
                    // Another one with the same number was not.)
                    Some(_) => self.disown(|other| other.version == head.version && *other != head),
                }
                self.go_by(head);
                self.disowned.retain(|other| *other != head);
            }
        }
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
                if self.carries_on() {
                    self.note_head(head, signed);
                    self.known_changed();
                    self.get_ready_soon(net);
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
                elsewhere: false,
                deadline: 0,
                asked_around: false,
                asking_around: false,
                asked_again: 0,
                source_gone: false,
                denied: BTreeSet::new(),
                failed: BTreeSet::new(),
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
        // The origin is waited for, unless there is reason to think that it
        // is out of reach like the coordinator.
        let elsewhere = net.elsewhere(source, &name);
        let bounded = source != self.cfg.origin || (self.cut_off.is_some() && !elsewhere);
        let patience = if self.cfg.deadlines && bounded {
            patience(self.expect(source, 0), HOLDER_PATIENCE_MIN, HOLDER_PATIENCE_QUIET)
        } else {
            0
        };
        if let Some(w) = self.wants.get_mut(&name) {
            w.candidates.retain(|p| *p != source);
            w.fetchers.retain(|(p, _)| *p != source);
            w.state = WantState::Asked(source);
            w.if_idle = if_idle;
            w.elsewhere = elsewhere;
            w.asked_at = net.now();
            w.asked_own = own;
            w.asked_total = total;
            w.waiting_for_fetcher = false;
            w.deadline = if patience > 0 { net.now() + patience } else { 0 };
        }
        self.active += 1;
        *self.active_per_source.entry(source).or_insert(0) += 1;
        if source == self.cfg.origin {
            self.watch_origin(net);
        }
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
        let patience =
            if self.cfg.deadlines { patience(expected, FETCHER_PATIENCE_MIN, HOLDER_PATIENCE_MAX) } else { 0 };
        let now = net.now();
        if let Some(w) = self.wants.get_mut(&name) {
            w.fetchers.retain(|(p, _)| *p != peer);
            w.state = WantState::Asked(peer);
            w.if_idle = false;
            w.elsewhere = false;
            w.asked_at = now;
            w.asked_own = 0;
            w.asked_total = 0;
            w.waiting_for_fetcher = true;
            w.deadline = if patience > 0 { now + patience } else { 0 };
            if w.only_waits() {
                self.answer_held(name, None, net);
            }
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
        let late: Vec<(Hash, NodeId, Micros, bool)> = self
            .wants
            .iter()
            .filter_map(|(name, w)| match w.state {
                WantState::Asked(p) if w.deadline != 0 && w.deadline <= now => {
                    Some((*name, p, w.asked_at, w.waiting_for_fetcher))
                }
                _ => None,
            })
            .collect();
        let mut origin_silent = false;
        for (name, peer, asked_at, was_fetching) in late {
            if peer == self.cfg.origin {
                match self.cut_off {
                    Some(_) => origin_silent = true,
                    // The coordinator is back since: the origin gets the
                    // time it needs.
                    None => {
                        if let Some(w) = self.wants.get_mut(&name) {
                            w.deadline = 0;
                        }
                    }
                }
                continue;
            }
            // A client that holds a blob and does not send it is not to be
            // relied on; one that was still fetching it may only be slow.
            self.abandon(name, peer, net);
            if was_fetching {
                continue;
            }
            self.give_up_on(peer, now);
            if self.heard_at.get(&peer).is_some_and(|at| *at > asked_at) {
                // It is there, but does not send what it says it has. Until
                // it may be asked again, its word does not count.
                self.abandon_all(peer, net);
            } else if self.carries_on() {
                self.not_answering(peer, net);
            }
        }
        if origin_silent {
            self.origin_silent(net);
        }
    }

    /// Bytes from `peer` keep coming in: it is slow, not gone.
    fn more_time(&mut self, peer: NodeId, net: &mut dyn Net) {
        let now = net.now();
        let mut extended = false;
        for w in self.wants.values_mut() {
            if w.state == WantState::Asked(peer) && w.deadline != 0 {
                let until = (now + HOLDER_PATIENCE_MIN).min(w.asked_at + HOLDER_PATIENCE_MAX);
                if until > w.deadline {
                    w.deadline = until;
                    extended = true;
                }
            }
        }
        if extended {
            net.set_timer(HOLDER_PATIENCE_MIN, token(TOKEN_DEADLINE, 0));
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
            } else if std::mem::take(&mut w.asking_around) {
                // Not all of the neighbours have answered: should it come to
                // that, they are asked again.
                w.asked_around = false;
                w.lookup_at = now;
            }
            lookups.push(*name);
        }
        if self.cut_off.is_some() {
            return self.ask_around(lookups, net);
        }
        if !lookups.is_empty() {
            self.stat(|s| s.lookups += 1);
            net.send(self.cfg.coordinator, Message::WhoHas { names: lookups });
            self.watch_coordinator(net);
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
        if self.cut_off.is_some() {
            self.settle(net);
        }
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
                    if !self.can_ask_origin(name, net) {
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
            // alone, and after a refusal one request at a time. While this
            // client is cut off, only if the origin is heard from (or not
            // needed).
            let origin_there = now >= self.origin_down_until
                && self.cut_off.is_none_or(|cut| !cut.origin_out && self.origin_heard > cut.noticed);
            let origin_open =
                now >= self.origin_busy_until && (self.origin_backoff == 0 || !self.wants.values().any(|w| w.if_idle));
            // (blob, source, ask with `GetIfIdle`)
            let mut chosen: Option<(Hash, NodeId, bool)> = None;
            // (blob, client still fetching it, expected wait)
            let mut waiting: Option<(Hash, NodeId, u64)> = None;
            // A blob the origin could not supply, with no client left to try.
            let mut lost: Option<Hash> = None;
            for (name, w) in &self.wants {
                let size = w.size.map_or(TYPICAL_BLOB, u64::from);
                let may_ask_origin = || {
                    let open = origin_open && !w.origin_busy && !w.origin_failed;
                    open && (origin_there || net.elsewhere(origin, name))
                };
                match w.state {
                    WantState::NeedLookup | WantState::Asked(_) => continue,
                    WantState::LookupSent => {
                        // The directory has not answered. Ask the origin now
                        // only if that is expected to beat waiting for the
                        // answer and then fetching from whoever it names
                        // (or from the origin after all, if it names nobody).
                        if !room || !may_ask_origin() {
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
                                if room && may_ask_origin() && self.expect(origin, size) < via {
                                    chosen = Some((*name, origin, true));
                                } else {
                                    waiting = Some((*name, peer, via));
                                }
                                break;
                            }
                            if w.origin_failed {
                                if w.asking_around {
                                    continue; // a neighbour may have it
                                }
                                lost = Some(*name);
                                break;
                            }
                            if !room || !self.can_ask_origin(name, net) {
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
                        let pick = match (free, may_ask_origin()) {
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
                    // A neighbour may have said that it has it already.
                    holders.retain(|h| !w.candidates.contains(h));
                    w.candidates.extend(holders);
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
                if self.cut_off.is_some() {
                    w.failed.insert(source);
                }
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

    /// Nobody can supply `name`: whatever waits for it fails. But if the
    /// neighbours have not been asked, they are first: one of them may have
    /// it that the directory does not know of, because it is cut off.
    fn lost(&mut self, name: Hash, net: &mut dyn Net) {
        let mut why = Lost::Nobody(name);
        if let Some(w) = self.wants.get_mut(&name) {
            if w.asking_around {
                (w.origin_failed, w.if_idle) = (true, false);
                w.state = if w.looked_up { WantState::Ready } else { WantState::LookupSent };
                return;
            }
            if !w.asked_around && self.cfg.peer_sharing && self.cfg.deadlines && !self.cfg.tables {
                w.origin_failed = true;
                w.if_idle = false;
                w.state = WantState::Ready;
                return self.ask_around(vec![name], net);
            }
            if self.cut_off.is_some() && !w.origin_failed {
                why = Lost::CutOff { name, asked: w.denied.len() };
            }
        }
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
                (need.reply)(Err(why));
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
                if self.carries_on() && from != self.cfg.origin {
                    self.give_up_on(from, net.now());
                }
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
        if self.newer.iter().any(|(head, _)| head.manifest == name) {
            self.hold_ready();
        }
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
        reply: Reply<Result<Vec<VerifiedBlob>, Lost>>,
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
                if let Some(w) = self.wants.get_mut(&name).filter(|w| w.origin_failed) {
                    // It may have been published since the origin was asked.
                    (w.origin_failed, w.asked_around) = (false, w.asking_around);
                }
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
            (need.reply)(all.ok_or(Lost::Store));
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
        // While it is cut off there is nobody to tell. The directory hears of
        // everything held here when the coordinator is back.
        if !self.cfg.peer_sharing || names.is_empty() || self.cut_off.is_some() {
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
        if self.cut_off.is_some() {
            self.untold.clear();
        }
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

    // ---------------------------------------------- without the coordinator

    /// Does this client go on when the coordinator cannot be reached?
    fn carries_on(&self) -> bool {
        self.cfg.deadlines && !self.cfg.tables
    }

    /// A question has gone out to the coordinator: notice if it stays
    /// silent.
    fn watch_coordinator(&mut self, net: &mut dyn Net) {
        if self.carries_on() && self.cut_off.is_none() {
            self.check_silence_in(SILENCE, net);
        }
    }

    /// One timer is enough, unless a later one is due sooner.
    fn check_silence_in(&mut self, delay: Micros, net: &mut dyn Net) {
        let due = net.now() + delay;
        if self.silence_due.is_none_or(|set| due < set) {
            self.silence_due = Some(due);
            net.set_timer(delay, token(TOKEN_SILENCE, 0));
        }
    }

    fn check_silence(&mut self, net: &mut dyn Net) {
        if self.silence_due.is_none_or(|due| net.now() < due) {
            return; // one that a sooner one has taken the place of
        }
        self.silence_due = None;
        if self.cut_off.is_some() {
            return;
        }
        let asked = |w: &Want| !w.looked_up && !w.asking_around && w.state != WantState::NeedLookup;
        let looking = |w: &Want| asked(w).then_some(w.lookup_at);
        let oldest = self.wants.values().filter_map(looking).chain(self.join_sent);
        let quiet_since = |pull: &HeadPull| pull.origin_quiet_since.filter(|since| self.origin_heard <= *since);
        let pulled = self.head_pull.as_ref().map(|pull| quiet_since(pull).unwrap_or(pull.sent));
        let Some(oldest) = oldest.chain(pulled).min() else { return };
        // It answers in the order it was asked, so whatever was heard since
        // shows that it is there.
        let since = oldest.max(self.coordinator_heard);
        let silent = net.now().saturating_sub(since);
        if silent >= SILENCE {
            self.lose_coordinator(since, true, net);
        } else {
            self.check_silence_in(SILENCE - silent, net);
        }
    }

    /// Since when has the origin owed an answer and not been heard from?
    /// (Not counting blobs that come from elsewhere.)
    fn origin_quiet_since(&self) -> Option<Micros> {
        let asked = |w: &&Want| w.state == WantState::Asked(self.cfg.origin) && !w.elsewhere;
        let oldest = self.wants.values().filter(asked).map(|w| w.asked_at).min()?;
        Some(oldest.max(self.origin_heard))
    }

    /// A request has gone out to the origin. It gets the time it needs, but
    /// if it is quiet, see whether the coordinator is still there.
    fn watch_origin(&mut self, net: &mut dyn Net) {
        if self.carries_on() && self.cut_off.is_none() && !self.origin_timer {
            self.origin_timer = true;
            net.set_timer(ORIGIN_QUIET, token(TOKEN_ORIGIN, 0));
        }
    }

    fn check_origin(&mut self, net: &mut dyn Net) {
        self.origin_timer = false;
        if self.cut_off.is_some() {
            return;
        }
        let Some(since) = self.origin_quiet_since() else { return };
        self.origin_timer = true;
        if net.now().saturating_sub(since) >= ORIGIN_PATIENCE {
            net.set_timer(ORIGIN_QUIET, token(TOKEN_ORIGIN, 0));
            return self.origin_silent(net);
        }
        let since = since.max(self.coordinator_heard);
        let quiet = net.now().saturating_sub(since);
        if quiet < ORIGIN_QUIET {
            return net.set_timer(ORIGIN_QUIET - quiet, token(TOKEN_ORIGIN, 0));
        }
        net.set_timer(ORIGIN_QUIET, token(TOKEN_ORIGIN, 0));
        if self.head_pull.is_none() {
            self.check_due = true;
            self.pull_head(net);
            if let Some(pull) = &mut self.head_pull {
                pull.origin_quiet_since = Some(since);
                self.check_silence_in(SILENCE.saturating_sub(quiet).max(ORIGIN_QUIET), net);
            }
        }
    }

    /// The coordinator cannot be reached: nothing has been heard from it
    /// since `since`. `silent`: it did not answer, rather than refuse.
    fn lose_coordinator(&mut self, since: Micros, silent: bool, net: &mut dyn Net) {
        if self.cut_off.is_some() {
            return;
        }
        let now = net.now();
        let mut cut = CutOff {
            since,
            noticed: now,
            settled_at: since + SILENCE,
            grace_until: since + SILENCE,
            origin_out: false,
            unanswered: silent,
        };
        self.adopt_kept(now);
        if std::mem::take(&mut self.starts_cut_off) {
            // The program has tried to reach it already.
            cut.settled_at = now;
        }
        self.cut_off = Some(cut);
        {
            let mut report = self.report.lock().unwrap();
            report.cut_off = true;
            report.stats.cut_offs += 1;
        }
        // Whatever it still says to earlier questions answers no later one.
        self.head_epoch += 1;
        self.head_pull = None;
        self.join_sent = None;
        self.untold.clear();
        self.in_touch.clear();
        self.show_in_touch();
        self.tell_readers(self.head_waiters.len(), self.newest(now));
        // Who has what, the neighbours have to say now. Those the coordinator
        // named may be out of reach as well.
        let names = self.wants.iter_mut().filter(|(_, w)| !w.asking_around && w.state != WantState::NeedLookup);
        let names = names.map(|(name, w)| {
            w.candidates.clear();
            w.fetchers.clear();
            *name
        });
        let names = names.collect();
        self.greet(usize::MAX, usize::MAX, net);
        self.ask_around(names, net);
        // The origin may be gone as well, without a word.
        if silent && self.origin_quiet_since().is_some_and(|since| now.saturating_sub(since) >= SILENCE) {
            self.origin_silent(net);
        }
        let mut asked = false;
        for w in self.wants.values_mut().filter(|w| matches!(w.state, WantState::Asked(_)) && !w.elsewhere) {
            w.deadline = now + HOLDER_PATIENCE_MIN;
            asked = true;
        }
        if asked {
            net.set_timer(HOLDER_PATIENCE_MIN, token(TOKEN_DEADLINE, 0));
        }
        self.knocks += 1;
        net.set_timer(SILENCE, token(TOKEN_PROBE, self.knocks));
        self.knock(net);
    }

    /// See whether the coordinator and the origin are back.
    fn knock(&mut self, net: &mut dyn Net) {
        let Some(cut) = self.cut_off.as_mut() else { return };
        // The last knock may have gone into a connection that is dead. A new
        // one gets through as soon as the link is back.
        if std::mem::replace(&mut cut.unanswered, true) {
            net.reset(self.cfg.coordinator);
        }
        let origin_out = cut.origin_out;
        let hello = if self.cfg.peer_sharing { Message::Join } else { Message::GetHead };
        net.send(self.cfg.coordinator, hello);
        if origin_out {
            net.reset(self.cfg.origin);
        }
        // The smallest question it answers.
        net.send(self.cfg.origin, Message::Check { names: Vec::new() });
        net.set_timer(RETRY_AFTER, token(TOKEN_KNOCK, self.knocks));
    }

    /// The coordinator has been heard from again: tell it everything it may
    /// have missed or forgotten, and ask it what is still open.
    fn back(&mut self, net: &mut dyn Net) {
        self.cut_off = None;
        self.report.lock().unwrap().cut_off = false;
        self.origin_down_until = 0;
        if self.cfg.peer_sharing {
            self.announce_all(net);
            self.look_up(net, true);
        } else {
            // (Its welcome tells the others.)
            self.check_due = true;
        }
        self.pull_head(net);
        self.watch_origin(net);
    }

    /// `from` has sent a message: it can be reached.
    fn heard(&mut self, from: NodeId, net: &mut dyn Net) {
        if from == self.cfg.coordinator {
            self.coordinator_heard = net.now();
            self.kept.clear();
            if self.cut_off.is_some() {
                self.back(net);
            }
        } else if from == self.cfg.origin {
            self.origin_heard = net.now();
            if let Some(cut) = self.cut_off.as_mut() {
                cut.origin_out = false;
                self.origin_down_until = 0;
            }
        } else if from != self.me {
            if self.quiet.remove(&from) {
                self.avoid.remove(&from);
            }
            self.peers.insert(from);
            self.heard_at.insert(from, net.now());
            if self.in_touch.insert(from) {
                self.show_in_touch();
                if self.cut_off.is_some() {
                    // Perhaps this one has what the others do not.
                    for w in self.wants.values_mut().filter(|w| w.state == WantState::Ready) {
                        w.asked_around = false;
                    }
                }
            }
        }
    }

    /// `neighbour` did not answer: it is not waited for again until it is
    /// heard from.
    fn not_answering(&mut self, neighbour: NodeId, net: &mut dyn Net) {
        self.quiet.insert(neighbour);
        self.peers.remove(&neighbour);
        self.in_touch.remove(&neighbour);
        self.show_in_touch();
        net.reset(neighbour);
        // What it has been asked for is lost with the connection.
        self.abandon_all(neighbour, net);
    }

    /// `peer` will not answer any of the requests in flight to it.
    fn abandon_all(&mut self, peer: NodeId, net: &mut dyn Net) {
        for w in self.wants.values_mut() {
            w.source_gone |= w.state == WantState::Asked(peer) || w.candidates.contains(&peer);
        }
        let asked: Vec<Hash> =
            self.wants.iter().filter(|(_, w)| w.state == WantState::Asked(peer)).map(|(name, _)| *name).collect();
        for name in asked {
            self.abandon(name, peer, net);
            if let Some(w) = self.wants.get_mut(&name) {
                w.failed.remove(&peer); // it was not refused
            }
        }
    }

    fn show_in_touch(&self) {
        self.report.lock().unwrap().in_touch = self.in_touch.len();
    }

    fn origin_out(&self) -> bool {
        self.cut_off.is_some_and(|cut| cut.origin_out)
    }

    /// Is there a point in asking the origin for this blob now?
    fn can_ask_origin(&self, name: &Hash, net: &dyn Net) -> bool {
        let there = net.now() >= self.origin_down_until && !self.origin_out();
        there || net.elsewhere(self.cfg.origin, name)
    }

    /// The origin cannot be reached. Requests to it are lost: they go to
    /// other clients where there are any, and back to the origin once it has
    /// had time to return.
    fn origin_gone(&mut self, net: &mut dyn Net) {
        self.origin_down_until = net.now() + RETRY_AFTER;
        if let Some(cut) = &mut self.cut_off {
            cut.origin_out = true;
        }
        let origin = self.cfg.origin;
        let asked: Vec<(Hash, u64)> = self
            .wants
            .iter()
            // One being read elsewhere is still on its way.
            .filter(|(_, w)| w.state == WantState::Asked(origin) && !w.elsewhere)
            .map(|(name, w)| (*name, w.asked_own))
            .collect();
        for (name, own) in asked {
            self.release(origin, own);
            if let Some(w) = self.wants.get_mut(&name) {
                w.if_idle = false;
                w.deadline = 0;
                w.state = if w.looked_up { WantState::Ready } else { WantState::LookupSent };
            }
        }
        net.set_timer(RETRY_AFTER, token(TOKEN_PUMP, 0));
    }

    /// A moment after the coordinator was lost: who else has not answered?
    fn take_stock(&mut self, net: &mut dyn Net) {
        let Some(cut) = self.cut_off else { return };
        if !cut.origin_out && self.origin_heard <= cut.noticed {
            self.origin_silent(net);
        }
        let away: Vec<NodeId> = self.neighbours.difference(&self.in_touch).copied().collect();
        for neighbour in away {
            self.not_answering(neighbour, net);
        }
    }

    /// The origin has not answered in time.
    fn origin_silent(&mut self, net: &mut dyn Net) {
        net.reset(self.cfg.origin);
        self.origin_gone(net);
    }

    /// Say hello to neighbours, and compare heads with them: to up to
    /// `quiet` that have not been heard from, and to `others`.
    fn greet(&mut self, quiet: usize, others: usize, net: &mut dyn Net) {
        if !self.cfg.peer_sharing {
            return;
        }
        let (mut here, mut away): (Vec<NodeId>, Vec<NodeId>) =
            self.neighbours.union(&self.peers).filter(|n| **n != self.me).partition(|n| self.in_touch.contains(n));
        self.rng.shuffle(&mut here);
        self.rng.shuffle(&mut away);
        here.truncate(others.min(MOST_ASKED));
        away.truncate(quiet.min(MOST_ASKED));
        for neighbour in here.into_iter().chain(away) {
            if self.quiet.contains(&neighbour) {
                net.reset(neighbour);
            }
            for head in self.signed_head.into_iter().chain(self.ready_if_older()) {
                net.send(neighbour, Message::HeadAnnounce { head });
            }
            net.send(neighbour, Message::GetHead);
        }
    }

    /// Another client has shown the head `signed`.
    fn compare_heads(&mut self, from: NodeId, signed: SignedHead, net: &mut dyn Net) {
        let theirs = signed.claimed().version;
        self.observe_head(signed, Some(from), Via::Gossip, net);
        if !self.carries_on() {
            return;
        }
        // An older one than the newest known may still be of use: one whose
        // catalog can be had, if that of the newest cannot.
        let of_use = |ready: &Ready| ready.head.version < theirs;
        if self.cut_off.is_some()
            && !self.disowned.contains(&signed.claimed())
            && self.ready.as_ref().is_none_or(of_use)
            && self.newer.iter().all(|(head, _)| head.version != theirs)
        {
            if let Ok(head) = signed.verify(&self.cfg.coordinator_key) {
                self.note_head(head, signed);
                self.get_ready();
            }
        }
        if let Some(mine) = self.signed_head.filter(|mine| mine.claimed().version > theirs) {
            net.send(from, Message::HeadAnnounce { head: mine });
        }
    }

    /// Ask the neighbours who has the blobs `names`. Each answers for
    /// itself. The first to say yes is enough to go on; the others count as
    /// further sources. Whoever has not answered after [`SILENCE`] is not
    /// waited for again until it is heard from.
    fn ask_around(&mut self, names: Vec<Hash>, net: &mut dyn Net) {
        if names.is_empty() {
            return;
        }
        let now = net.now();
        self.avoid.retain(|_, until| *until > now);
        // (One that does not share has nobody to ask.)
        let known = self.neighbours.union(&self.peers).copied().filter(|n| *n != self.me && self.cfg.peer_sharing);
        let (mut quiet, mut here): (Vec<NodeId>, Vec<NodeId>) = known
            .filter(|n| self.quiet.contains(n) || !self.avoid.contains_key(n))
            .partition(|n| self.quiet.contains(n));
        self.rng.shuffle(&mut here);
        self.rng.shuffle(&mut quiet);
        here.truncate(MOST_ASKED);
        quiet.truncate(QUIET_ASKED);
        self.stat(|s| s.asked_around += 1);
        for part in names.chunks(chorusdb_net::protocol::MAX_NAMES) {
            for name in part {
                for round in &mut self.rounds {
                    round.names.remove(name);
                }
                if let Some(w) = self.wants.get_mut(name) {
                    w.asked_around = true;
                    w.asking_around = true;
                    w.source_gone = false;
                    w.denied.clear();
                    w.looked_up = false;
                    w.lookup_at = now;
                    if !matches!(w.state, WantState::Asked(_)) {
                        w.state = WantState::LookupSent;
                    }
                }
            }
            for neighbour in here.iter().chain(&quiet) {
                net.send(*neighbour, Message::WhoHas { names: part.to_vec() });
            }
            let round = Round {
                question: part.to_vec(),
                names: part.iter().copied().collect(),
                waiting: here.iter().copied().collect(),
                again: BTreeSet::new(),
                asked_at: now,
            };
            if round.waiting.is_empty() {
                self.end_round(round);
                continue;
            }
            self.rounds.push(round);
            if !self.around_timer {
                self.around_timer = true;
                net.set_timer(SILENCE, token(TOKEN_AROUND, 0));
            }
        }
    }

    /// Every neighbour asked has answered or been given up on.
    fn end_round(&mut self, round: Round) {
        for name in round.names {
            // (After a return of the coordinator, that is asked instead.)
            let Some(w) = self.wants.get_mut(&name).filter(|w| w.asking_around) else { continue };
            w.asking_around = false;
            w.looked_up = true;
            if w.state == WantState::LookupSent {
                w.state = WantState::Ready;
            }
        }
    }

    fn end_finished_rounds(&mut self) {
        let (finished, going): (Vec<Round>, Vec<Round>) =
            std::mem::take(&mut self.rounds).into_iter().partition(|round| round.waiting.is_empty());
        self.rounds = going;
        for round in finished {
            self.end_round(round);
        }
    }

    /// A neighbour has said which of the blobs asked about it has.
    fn on_neighbours_word(&mut self, from: NodeId, entries: Vec<chorusdb_net::HolderEntry>) {
        let Some(asked) = entries.first().map(|e| (e.name, entries.len())) else { return };
        let trusted = !self.avoid.contains_key(&from);
        for e in entries {
            let Some(w) = self.wants.get_mut(&e.name) else { continue };
            // Only for itself: who else has it, it has not been asked.
            if !e.holders.contains(&from) {
                w.denied.insert(from);
            } else if trusted
                && !w.failed.contains(&from)
                && w.state != WantState::Asked(from)
                && !w.candidates.contains(&from)
            {
                // (The others are still listened to: this one may fail.)
                w.candidates.push(from);
                w.replicas += 1;
                w.looked_up = true;
                if w.state == WantState::LookupSent {
                    w.state = WantState::Ready;
                }
            }
        }
        // (An answer names the same blobs as the question.)
        for round in self.rounds.iter_mut().filter(|r| (r.question[0], r.question.len()) == asked) {
            round.waiting.remove(&from);
        }
        self.end_finished_rounds();
    }

    fn expire_rounds(&mut self, net: &mut dyn Net) {
        let now = net.now();
        let mut silent = BTreeSet::new();
        let mut next = Micros::MAX;
        for round in &mut self.rounds {
            let elapsed = now.saturating_sub(round.asked_at);
            if elapsed >= SILENCE {
                silent.append(&mut round.waiting);
            } else {
                next = next.min(SILENCE - elapsed);
            }
        }
        for neighbour in silent {
            // One that is sending a block has its hands full.
            if self.active_from(neighbour) == 0 {
                self.not_answering(neighbour, net);
            }
        }
        self.end_finished_rounds();
        self.around_timer = !self.rounds.is_empty();
        if self.around_timer {
            net.set_timer(next, token(TOKEN_AROUND, 0));
        }
    }

    /// While this client is cut off: ask around for blobs that have no
    /// source left, and give up on those nobody has.
    fn settle(&mut self, net: &mut dyn Net) {
        let sourceless = |w: &Want| {
            w.state == WantState::Ready && !w.asking_around && w.candidates.is_empty() && w.fetchers.is_empty()
        };
        let now = net.now();
        if self.cfg.peer_sharing {
            for w in self.wants.values_mut().filter(|w| sourceless(w) && w.asked_around) {
                let outdated = w.source_gone || now.saturating_sub(w.lookup_at) >= ANSWERS_AGE;
                if outdated && w.asked_again < MOST_AGAIN {
                    w.asked_again += 1;
                    w.asked_around = false;
                }
            }
            let unasked = self.wants.iter().filter(|(_, w)| sourceless(w) && !w.asked_around);
            let names = unasked.map(|(name, _)| *name).collect();
            self.ask_around(names, net);
        }
        let Some(cut) = self.cut_off else { return };
        let given_up: Vec<Hash> = self
            .wants
            .iter()
            .filter(|(name, w)| sourceless(w) && cut.origin_out && !net.elsewhere(self.cfg.origin, name))
            .map(|(name, _)| *name)
            .collect();
        if given_up.is_empty() {
            return;
        }
        if now < cut.grace_until {
            // One timer is enough for each time the coordinator is lost.
            if std::mem::replace(&mut self.grace_timer, self.knocks) != self.knocks {
                net.set_timer(cut.grace_until - now, token(TOKEN_PUMP, 0));
            }
            return;
        }
        for name in given_up {
            self.lost(name, net);
        }
    }

    /// Fetch the catalog of the newest head: at once if this client is cut
    /// off, for it may lose its neighbours too, and else in a moment.
    fn get_ready_soon(&mut self, net: &mut dyn Net) {
        if self.cut_off.is_some() {
            self.get_ready();
        } else if self.cfg.check_every > 0 && !self.ready_due {
            self.ready_due = true;
            net.set_timer(READY_AFTER, token(TOKEN_READY, 0));
        }
    }

    /// While cut off, the catalogs of older heads will do as well: nobody in
    /// reach may have the newest.
    fn get_ready(&mut self) {
        self.hold_ready();
        let from = if self.cut_off.is_some() { 0 } else { self.newer.len().saturating_sub(1) };
        for i in from..self.newer.len() {
            self.want(self.newer[i].0.manifest, Kind::Chunk, None);
        }
    }

    /// `signed` is the genuine `head`, and may be the newest whose catalog
    /// this client gets to hold. It is not if this client has gone by a
    /// newer one, in this run or in the one before.
    fn note_head(&mut self, head: Head, signed: SignedHead) {
        let version = head.version;
        if self.ready.as_ref().is_some_and(|ready| version <= ready.head.version)
            || self.floor.is_some_and(|floor| version < floor.claimed().version)
            || self.told.is_some_and(|told| forgotten(&told, head))
            || self.newer.iter().any(|(head, _)| head.version == version)
        {
            return;
        }
        self.newer.push((head, signed));
        self.newer.sort_unstable_by_key(|(head, _)| head.version);
        if self.newer.len() > MOST_NEWER {
            self.newer.remove(0);
        }
        self.hold_ready();
    }

    /// Of the newer heads whose catalog is held, the newest is the one to go
    /// by from now on. Its catalog is kept from being evicted, in place of
    /// the last one's.
    fn hold_ready(&mut self) {
        while let Some(i) = self.newer.iter().rposition(|(head, _)| self.cache.contains(&head.manifest)) {
            let (head, signed) = self.newer[i];
            // (If the store has lost it, it is not listed again.)
            let Some(catalog) = self.cache.load(&head.manifest) else { continue };
            self.newer.drain(..=i);
            self.floor = None;
            // One that would fill the cache has to take its chances.
            let pinned = catalog.len() as u64 <= self.cache.budget() / 4 && self.cache.pin(&head.manifest);
            if let Some(last) = self.ready.replace(Ready { signed, head, pinned }).filter(|last| last.pinned) {
                self.cache.unpin(&last.head.manifest);
            }
            self.known_changed();
        }
    }

    /// The signed head this client answers with while it is cut off, if that
    /// is not the newest it knows of.
    fn ready_if_older(&self) -> Option<SignedHead> {
        self.ready.as_ref().map(|ready| ready.signed).filter(|signed| Some(*signed) != self.signed_head)
    }

    fn known_changed(&mut self) {
        let goes_by = self.ready.as_ref().map(|ready| ready.signed).or(self.floor);
        let mut known: Vec<SignedHead> = goes_by.into_iter().collect();
        for signed in self.kept.iter().copied().chain(self.signed_head) {
            if !known.contains(&signed) {
                known.push(signed);
            }
        }
        if let Some(on_known) = self.on_known.as_mut() {
            on_known(&known);
        }
        self.report.lock().unwrap().known = known;
    }

    /// Stay ready: ask for the newest head if the coordinator has not said
    /// for a while which that is, and see that its catalog is held.
    fn check(&mut self, net: &mut dyn Net) {
        net.set_timer(self.cfg.check_every, token(TOKEN_CHECK, 0));
        if self.cut_off.is_none() {
            if net.now().saturating_sub(self.head_heard) >= self.cfg.check_every / 2 {
                self.check_due = true;
                self.pull_head(net);
            }
            self.get_ready();
        }
    }

    // ---------------------------------------------------------------- serve

    /// Another client asks which of these blobs this one has.
    fn on_who_has(&self, from: NodeId, names: Vec<Hash>, net: &mut dyn Net) {
        let entries = names
            .into_iter()
            .map(|name| {
                let held = self.cache.contains(&name);
                let holders = if held { vec![self.me] } else { Vec::new() };
                chorusdb_net::HolderEntry { name, replicas: u32::from(held), holders }
            })
            .collect();
        net.send(from, Message::Holders { entries });
    }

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
            // has to go elsewhere. The same goes for a longer circle.)
            None if self.cfg.share_fetches
                && self.wants.get(&name).is_some_and(|w| w.state != WantState::Asked(from) && !w.only_waits()) =>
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
                if self.starts_cut_off && self.carries_on() {
                    self.lose_coordinator(net.now(), false, net);
                } else if self.cfg.peer_sharing {
                    net.send(self.cfg.coordinator, Message::Join);
                    self.join_sent = Some(net.now());
                    self.watch_coordinator(net);
                    if !self.cache.is_empty() {
                        self.announce_all(net);
                    }
                }
                if self.carries_on() && self.cfg.check_every > 0 {
                    net.set_timer(self.cfg.check_every, token(TOKEN_CHECK, 0));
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
            TOKEN_SILENCE => self.check_silence(net),
            TOKEN_ORIGIN => self.check_origin(net),
            TOKEN_AROUND => self.expire_rounds(net),
            TOKEN_KNOCK if arg == self.knocks && self.cut_off.is_some() => {
                self.knock(net);
                self.greet(GREET_QUIET, GREET_OTHERS, net);
                self.get_ready();
            }
            TOKEN_PROBE if arg == self.knocks => self.take_stock(net),
            TOKEN_CHECK => self.check(net),
            TOKEN_READY => {
                self.ready_due = false;
                self.get_ready();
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
        let serving = from == self.cfg.coordinator || from == self.cfg.origin;
        if self.carries_on() {
            if from == self.me {
                return; // an address of an earlier run of this very program
            }
            // (An answer from elsewhere does not show that the origin is there.)
            let elsewhere = match &msg {
                Message::Blob { name, .. } | Message::Missing { name } => {
                    self.wants.get(name).is_some_and(|w| w.elsewhere && w.state == WantState::Asked(from))
                }
                _ => false,
            };
            if !elsewhere {
                self.heard(from, net);
            }
        }
        match msg {
            Message::Welcome { head, peers } if from == self.cfg.coordinator => {
                self.join_sent = None;
                if peers.contains(&self.me) && self.cfg.peer_sharing {
                    self.announce_all(net);
                }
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
                if serving {
                    self.observe_head(head, Some(from), Via::Gossip, net);
                } else {
                    self.compare_heads(from, head, net);
                }
            }
            Message::HeadIs { head } if !serving && self.carries_on() => self.compare_heads(from, head, net),
            Message::GetHead if !serving && self.carries_on() => {
                if let Some(head) = self.signed_head {
                    net.send(from, Message::HeadIs { head });
                }
                if let Some(head) = self.ready_if_older().filter(|_| self.cut_off.is_some()) {
                    net.send(from, Message::HeadAnnounce { head });
                }
            }
            Message::WhoHas { names } if !serving && self.carries_on() => self.on_who_has(from, names, net),
            Message::Holders { entries } if !serving && self.carries_on() => self.on_neighbours_word(from, entries),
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
            Local::Head { fresh, reply } if !fresh || self.cut_off.is_some() => {
                self.tell(reply, self.newest(net.now()));
            }
            Local::Head { reply, .. } => {
                self.head_waiters.push_back(reply);
                self.pull_head(net);
            }
            Local::Keep { blob, reply } => {
                self.keep(blob, net);
                reply(());
            }
            Local::Holds { names, reply } => reply(names.iter().all(|name| self.cache.contains(name))),
            Local::Used(name) => {
                if self.cache.pin(&name) {
                    self.cache.unpin(&name);
                }
            }
            Local::Neighbours(ids) => {
                let serving = [self.cfg.origin, self.cfg.coordinator, self.me];
                let new: BTreeSet<NodeId> = ids.into_iter().filter(|id| !serving.contains(id)).collect();
                for gone in self.neighbours.difference(&new).filter(|id| !self.in_touch.contains(id)) {
                    // It has another id by now, or has been away for long.
                    self.peers.remove(gone);
                    self.heard_at.remove(gone);
                    for round in &mut self.rounds {
                        round.waiting.remove(gone);
                    }
                }
                self.neighbours = new;
                self.end_finished_rounds();
                self.quiet.retain(|id| self.neighbours.contains(id));
                if self.cut_off.is_some() {
                    self.greet(GREET_QUIET, 0, net);
                }
            }
        }
        self.pump_fetch(net);
    }

    fn on_unreachable(&mut self, peer: NodeId, net: &mut dyn Net) {
        if peer == self.cfg.coordinator {
            if self.carries_on() {
                match &mut self.cut_off {
                    // It refused, so the next knock will not go into a
                    // connection that is dead.
                    Some(cut) => cut.unanswered = false,
                    None => self.lose_coordinator(net.now(), false, net),
                }
                return self.pump_fetch(net);
            }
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
            self.origin_gone(net);
            return self.pump_fetch(net);
        }
        // While the coordinator is out, a neighbour that was here a moment ago
        // is worth another question: perhaps only the connection has ended.
        // One that refuses is not there.
        let was_here = self.in_touch.remove(&peer) && self.cut_off.is_some();
        self.abandon_all(peer, net);
        self.give_up_on(peer, net.now());
        if was_here {
            self.avoid.remove(&peer);
        } else {
            self.peers.remove(&peer);
        }
        if self.carries_on() {
            self.show_in_touch();
            if !was_here {
                self.quiet.insert(peer);
            }
            // If it was here, the question or its answer may be lost with the
            // connection: it is asked once more.
            for round in self.rounds.iter_mut().filter(|round| round.waiting.contains(&peer)) {
                if was_here && round.again.insert(peer) {
                    net.send(peer, Message::WhoHas { names: round.question.clone() });
                } else {
                    round.waiting.remove(&peer);
                }
            }
            self.end_finished_rounds();
        }
        // What it waits for here it still gets. That one message to it was
        // lost may be old news, and its request may have come since. If this
        // client forgot about that, the other would wait for it in vain.
        self.pump_fetch(net);
    }

    fn on_progress(&mut self, peer: NodeId, net: &mut dyn Net) {
        if peer == self.cfg.origin {
            self.origin_heard = net.now();
        } else if peer == self.cfg.coordinator {
            self.coordinator_heard = net.now();
        } else {
            self.heard(peer, net);
        }
        self.more_time(peer, net);
    }
}
