//! The origin: holds every chunk and manifest of every retained version.
//!
//! It is the safety net. It answers "send X", accepts uploads from writers,
//! and tells the coordinator whether it holds everything a new manifest lists
//! (and that the manifest's statistics are true) before the coordinator signs
//! that manifest into a head.
//!
//! Whose uploads it keeps is set with [`Origin::allowing`]: by default
//! anyone's, otherwise only those of the writers on a list, each of which
//! signs the name of every blob it sends (`chorusdb_core::writer`). Without
//! that, anyone who can reach the origin could fill its disk.
//!
//! ## Blocks kept elsewhere
//!
//! A swarm can read its files from a place that already holds them, such
//! as a web address every node can reach ([`Origin::with_blocks_elsewhere`]).
//! The origin then holds only what says how the files are made up: the
//! list of files of each version and each file's list of blocks. It is
//! still the safety net for those. For the blocks themselves the safety
//! net is that other place, and every node checks each block against its
//! name whoever sent it.
//!
//! That other place cannot say "busy" (next section), so the origin says
//! it in its stead. A node asks the origin with `GetIfIdle` before it
//! fetches a block there. The origin answers `Busy` by the same rule as
//! for its own sending, with [`Admission::uplink`] standing for what that
//! place can send, or `Missing`: "not here, fetch it where the files are".
//! It then counts a block's worth of sending against that node, as if it
//! had sent the block itself. A node that fetches a block there without
//! asking (nobody else can have it) sends a plain `Get` so that this
//! block is counted too; the answer is `Missing` again. Without a known
//! capacity (`uplink` zero) the answer is always `Missing`.
//!
//! ## Saying "busy"
//!
//! A plain `Get` is always served. A client that could also fetch from other
//! clients asks with `GetIfIdle` instead, and the origin may answer `Busy`.
//! It decides with a leaky bucket: every blob it sends adds its size to a
//! backlog that drains at the origin's upload capacity. The origin is busy
//! for a client when the backlog it owes to *other* clients would take
//! longer than [`Admission::busy_after`] to send. A client's own queue is no
//! reason to send it away: it would wait behind its own requests anywhere.
//! So the origin serves at full capacity, never makes one client wait long
//! behind another when it could go elsewhere, and tells clients when to stop
//! relying on it.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use chorusdb_core::{
    chunk, may_upload, Catalog, ColumnType, FileList, Hash, Manifest, PublicKey, Scalar, VerifiedBlob, Writers,
};
use chorusdb_engine::datagen::Dataset;
use chorusdb_net::protocol::MAX_BLOB;
use chorusdb_net::{Message, Micros, Net, Node, NodeId};

use crate::store::{Memory, Store};
use crate::Shared;

/// Counters kept by the origin.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OriginStats {
    /// Blobs sent in answer to `Get`.
    pub blobs_served: u64,
    /// Bytes of those blobs.
    pub bytes_served: u64,
    /// `Get` requests for something it does not hold.
    pub missing: u64,
    /// Blobs accepted from writers.
    pub puts: u64,
    /// Bytes of those blobs.
    pub put_bytes: u64,
    /// `Confirm` requests answered yes.
    pub confirmed: u64,
    /// `Confirm` requests answered no.
    pub refused: u64,
    /// `GetIfIdle` requests answered `Busy`.
    pub busy: u64,
    /// Blobs that could not be kept (the store refused them).
    pub put_failures: u64,
    /// Blobs not kept because the sender is not allowed to make changes.
    pub puts_refused: u64,
    /// Requests for a block kept elsewhere that were answered "not here"
    /// and counted as a fetch at that other place (counted in `missing`
    /// too).
    pub sent_elsewhere: u64,
}

/// When the origin answers `Busy` to `GetIfIdle`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Admission {
    /// The origin's upload capacity in bytes per second. Zero means the
    /// origin never says busy.
    pub uplink: u64,
    /// The origin is busy for a client while the bytes it still has to send
    /// to other clients would take longer than this.
    pub busy_after: Micros,
}

/// What the origin has established about a chunk by looking at its bytes.
struct Facts {
    ty: ColumnType,
    rows: u32,
    min: Scalar,
    max: Scalar,
}

/// The origin node.
pub struct Origin {
    blobs: Box<dyn Store>,
    /// Whose uploads are kept, and this swarm's key (the name writers sign
    /// their uploads for). `None`: anyone's.
    writers: Option<(Shared<Writers>, PublicKey)>,
    /// Type, row count and true min/max of each chunk, computed once from its
    /// bytes (or taken from the trusted initial load).
    facts: BTreeMap<Hash, Facts>,
    stats: Shared<OriginStats>,
    admission: Admission,
    /// Estimated bytes accepted for sending to each client and not yet sent,
    /// times one million (so draining by `uplink * microseconds` is exact).
    /// Clients with nothing queued are not listed.
    backlog: BTreeMap<NodeId, u128>,
    /// The sum of `backlog`.
    backlog_total: u128,
    /// When `backlog` was last brought up to date.
    backlog_at: Micros,
    /// The blocks of files are kept somewhere else: a version of files is
    /// confirmed without them. The number is how many bytes a block is
    /// taken to have when counting what nodes fetch there.
    blocks_elsewhere: Option<u64>,
}

impl Origin {
    /// An empty origin that never says busy.
    pub fn new(stats: Shared<OriginStats>) -> Origin {
        Origin::with_admission(stats, Admission::default())
    }

    /// An empty origin that answers `GetIfIdle` according to `admission`.
    pub fn with_admission(stats: Shared<OriginStats>, admission: Admission) -> Origin {
        Origin::with_store(stats, admission, Box::new(Memory::new()))
    }

    /// An origin that keeps its blobs in `store` (which may already hold
    /// some) and answers `GetIfIdle` according to `admission`.
    pub fn with_store(stats: Shared<OriginStats>, admission: Admission, store: Box<dyn Store>) -> Origin {
        Origin {
            blobs: store,
            writers: None,
            facts: BTreeMap::new(),
            stats,
            admission,
            backlog: BTreeMap::new(),
            backlog_total: 0,
            backlog_at: 0,
            blocks_elsewhere: None,
        }
    }

    /// The blocks of this swarm's files are kept somewhere else, where
    /// every node can read them. A version of files is confirmed when the
    /// origin holds its list of files and the list of blocks of each file;
    /// the blocks themselves are not asked for.
    ///
    /// What this gives up: the origin can no longer say that every block
    /// of a version exists. Whether the other place holds the bytes the
    /// lists name is found out by the node that reads them, which checks
    /// each block against its name and refuses one that differs.
    ///
    /// `block` is how many bytes a block of a file usually has. A request
    /// for a blob the origin does not hold is then taken as a node about
    /// to fetch a block at that other place, and is answered `Busy` or
    /// `Missing` as the module text says.
    pub fn with_blocks_elsewhere(mut self, block: u64) -> Origin {
        self.blocks_elsewhere = Some(block);
        self
    }

    /// Keep uploads only from `writers`, signed for the swarm whose
    /// coordinator signs with `swarm`. (Without this: from anyone.)
    pub fn allowing(mut self, writers: Shared<Writers>, swarm: PublicKey) -> Origin {
        self.writers = Some((writers, swarm));
        self
    }

    /// Bring the backlog estimate up to `now`. What was sent since the last
    /// update is taken off every client's queue in proportion to its length
    /// (the uplink is shared between the transfers in flight).
    fn drain(&mut self, now: Micros) {
        let elapsed = now.saturating_sub(self.backlog_at);
        self.backlog_at = now;
        let sent = self.admission.uplink as u128 * elapsed as u128;
        if sent >= self.backlog_total {
            self.backlog.clear();
            self.backlog_total = 0;
            return;
        }
        if sent == 0 {
            return;
        }
        let (before, after) = (self.backlog_total, self.backlog_total - sent);
        // Exact unless the total backlog passes about 18 TB, where the
        // product would overflow; then divide first and lose a little.
        self.backlog.retain(|_, queued| {
            *queued = match queued.checked_mul(after) {
                Some(product) => product / before,
                None => *queued / before * after,
            };
            *queued > 0
        });
        self.backlog_total = self.backlog.values().sum();
    }

    /// If the upload backlog owed to clients other than `from` is longer
    /// than the admission limit, answer `Busy` and say so.
    ///
    /// Requires: the backlog is up to date ([`Origin::drain`]).
    fn busy_for(&mut self, from: NodeId, name: Hash, net: &mut dyn Net) -> bool {
        let uplink = self.admission.uplink as u128;
        let limit = uplink * self.admission.busy_after as u128;
        let own = self.backlog.get(&from).copied().unwrap_or(0);
        let others = self.backlog_total - own;
        if uplink == 0 || others <= limit {
            return false;
        }
        // Tell the client when the others' backlog should be down to half
        // the limit (if nothing more is asked for meanwhile).
        let wait_micros = (others - limit / 2) / uplink;
        let retry_after_ms = (wait_micros / 1000 + 1).min(u32::MAX as u128) as u32;
        self.stats.lock().unwrap().busy += 1;
        net.send(from, Message::Busy { name, retry_after_ms });
        true
    }

    /// Count `bytes` as accepted for sending to `to`.
    ///
    /// Requires: the backlog is up to date ([`Origin::drain`]).
    fn owe(&mut self, to: NodeId, bytes: u64) {
        let queued = bytes as u128 * 1_000_000;
        *self.backlog.entry(to).or_insert(0) += queued;
        self.backlog_total += queued;
    }

    /// Answer a request for `name`. With `if_idle`, answer `Busy` instead
    /// when the upload backlog owed to other clients is longer than the
    /// admission limit.
    fn serve(&mut self, from: NodeId, name: Hash, if_idle: bool, net: &mut dyn Net) {
        // Size first: saying "busy" should not cost a read of the blob.
        let Some(size) = self.blobs.size(&name) else {
            // With the blocks elsewhere, this is a node about to fetch
            // one there. Asked "if you are not busy": is that place busy
            // with other nodes? Either way the fetch is counted, as a
            // block this origin sent would be.
            if let Some(block) = self.blocks_elsewhere {
                self.drain(net.now());
                if if_idle && self.busy_for(from, name, net) {
                    return;
                }
                self.owe(from, block);
                self.stats.lock().unwrap().sent_elsewhere += 1;
            }
            self.stats.lock().unwrap().missing += 1;
            net.send(from, Message::Missing { name });
            return;
        };
        self.drain(net.now());
        if if_idle && self.busy_for(from, name, net) {
            return;
        }
        let Some(blob) = self.blobs.get(&name) else {
            // Listed but unreadable, or no longer what its name says.
            self.stats.lock().unwrap().missing += 1;
            net.send(from, Message::Missing { name });
            return;
        };
        debug_assert_eq!(blob.len() as u64, size);
        let bytes = blob.share();
        self.owe(from, bytes.len() as u64);
        {
            let mut s = self.stats.lock().unwrap();
            s.blobs_served += 1;
            s.bytes_served += bytes.len() as u64;
        }
        net.send(from, Message::Blob { name, bytes });
    }

    /// Load the initial table. Its manifest is trusted (the generator's own
    /// tests check every chunk against it).
    pub fn load(&mut self, dataset: &Dataset) {
        let m = &dataset.manifest;
        self.blobs.put(&dataset.manifest_blob);
        for c in &dataset.chunks {
            self.blobs.put(c);
        }
        for group in m.groups() {
            for (spec, entry) in m.columns().iter().zip(&group.chunks) {
                self.facts.insert(
                    entry.name,
                    Facts { ty: spec.ty, rows: group.rows, min: entry.min.clone(), max: entry.max.clone() },
                );
            }
        }
    }

    /// Keep one blob, of any kind. Used to load files cut into blocks
    /// (`chorusdb_core::files`), which the origin serves without looking inside.
    pub fn store(&mut self, blob: VerifiedBlob) {
        self.blobs.put(&blob);
    }

    /// Number of blobs held.
    pub fn len(&self) -> usize {
        self.blobs.list().len()
    }

    /// True if nothing is held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Check a saved file catalog before offering it to readers. Use the
    /// same checks here as when confirming a new publication.
    pub fn holds_catalog(&mut self, name: &Hash) -> bool {
        let Some(blob) = self.blobs.get(name) else { return false };
        blob.len() <= MAX_BLOB && Catalog::decode(&blob).is_ok_and(|catalog| self.confirm_catalog(&catalog))
    }

    /// Does the origin hold the list of every file in `catalog`, and every
    /// block each list names, at the size the list implies? With the
    /// blocks kept elsewhere: the list of every file.
    ///
    /// Block bytes are not read: a block's name is the hash of its bytes
    /// and was checked when the block was stored, and it is checked again
    /// by every node that receives it.
    fn confirm_catalog(&mut self, catalog: &Catalog) -> bool {
        for file in catalog.files() {
            let Some(list_blob) = self.blobs.get(&file.list) else { return false };
            if list_blob.len() > MAX_BLOB {
                return false;
            }
            let Ok(list) = FileList::decode(&list_blob) else { return false };
            if list.len() != file.len {
                return false;
            }
            if self.blocks_elsewhere.is_some() {
                continue;
            }
            for (i, block) in list.blocks().iter().enumerate() {
                if self.blobs.size(block) != list.block_len(i).map(u64::from) {
                    return false;
                }
            }
        }
        true
    }

    /// Does the origin hold `manifest` and every chunk it lists, and does
    /// every entry state the chunk's true size, type, row count, min and max?
    ///
    /// Chunk bytes are checked against their names by construction (every
    /// stored blob is a `VerifiedBlob`); this adds the check that the
    /// statistics readers will use to skip chunks are true.
    // The early returns make the map's entry API awkward here.
    #[allow(clippy::map_entry)]
    fn confirm(&mut self, manifest: &Hash) -> bool {
        let Some(blob) = self.blobs.get(manifest) else { return false };
        // A version of served files names a catalog, not a table manifest.
        if let Ok(catalog) = Catalog::decode(&blob) {
            return self.confirm_catalog(&catalog);
        }
        let Ok(m) = Manifest::decode(&blob) else { return false };
        for (g, group) in m.groups().iter().enumerate() {
            for (c, spec) in m.columns().iter().enumerate() {
                let entry = &group.chunks[c];
                let Some(chunk_blob) = self.blobs.get(&entry.name) else { return false };
                let chunk_blob = &chunk_blob;
                if m.check_blob(g, c, chunk_blob).is_err() {
                    return false;
                }
                if !self.facts.contains_key(&entry.name) {
                    // First time this chunk is seen: derive the facts from its bytes.
                    let Ok(col) = chunk::decode(chunk_blob) else { return false };
                    let Ok(st) = chunk::stats(&col) else { return false };
                    self.facts.insert(entry.name, Facts { ty: col.ty(), rows: st.rows, min: st.min, max: st.max });
                }
                let f = &self.facts[&entry.name];
                let same = |a: &Scalar, b: &Scalar| a.compare(b) == Some(Ordering::Equal);
                if f.ty != spec.ty || f.rows != group.rows || !same(&f.min, &entry.min) || !same(&f.max, &entry.max) {
                    return false;
                }
            }
        }
        true
    }
}

impl Node for Origin {
    fn on_start(&mut self, _net: &mut dyn Net) {}

    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
        match msg {
            Message::Get { name } => self.serve(from, name, false, net),
            Message::GetIfIdle { name } => self.serve(from, name, true, net),
            Message::Put { bytes, by } => {
                // The name is worked out here, from the bytes received:
                // the proof must be for exactly these bytes.
                let blob = VerifiedBlob::seal(bytes);
                let name = blob.name();
                if let Some((writers, swarm)) = &self.writers {
                    if let Err(why) = may_upload(&writers.lock().unwrap(), swarm, &name, by.as_ref()) {
                        self.stats.lock().unwrap().puts_refused += 1;
                        net.send(from, Message::NotAllowed { why });
                        return;
                    }
                }
                {
                    let mut s = self.stats.lock().unwrap();
                    s.puts += 1;
                    s.put_bytes += blob.len() as u64;
                }
                if self.blobs.put(&blob) {
                    net.send(from, Message::Stored { name });
                } else {
                    // Not kept: the writer hears nothing and its commit, if
                    // it tries one, is refused for lack of this blob.
                    self.stats.lock().unwrap().put_failures += 1;
                }
            }
            Message::Check { names } => {
                let names = names.into_iter().filter(|n| !self.blobs.available(n)).collect();
                net.send(from, Message::Lacking { names });
            }
            Message::Confirm { manifest } => {
                let ok = self.confirm(&manifest);
                {
                    let mut s = self.stats.lock().unwrap();
                    if ok {
                        s.confirmed += 1;
                    } else {
                        s.refused += 1;
                    }
                }
                net.send(from, Message::Confirmed { manifest, ok });
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, _token: u64, _net: &mut dyn Net) {}
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chorusdb_net::{Work, MILLI, SECOND};

    use super::*;
    use crate::shared;

    /// A network that records what is sent and has a clock the test sets.
    struct FakeNet {
        now: Micros,
        sent: Vec<Message>,
    }

    impl Net for FakeNet {
        fn me(&self) -> NodeId {
            0
        }
        fn now(&self) -> Micros {
            self.now
        }
        fn send(&mut self, _to: NodeId, msg: Message) {
            self.sent.push(msg);
        }
        fn set_timer(&mut self, _after: Micros, _token: u64) {}
        fn cpu_time(&self, _work: Work) -> Micros {
            0
        }
    }

    /// Two clients.
    const A: NodeId = 7;
    const B: NodeId = 8;

    /// An origin holding one blob of `len` bytes; returns the blob's name.
    fn origin_with_blob(admission: Admission, len: usize) -> (Origin, Shared<OriginStats>, Hash, FakeNet) {
        let stats = shared(OriginStats::default());
        let mut origin = Origin::with_admission(stats.clone(), admission);
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        let bytes: Arc<[u8]> = Arc::from(vec![42u8; len]);
        let name = VerifiedBlob::seal(bytes.clone()).name();
        origin.on_message(A, Message::Put { bytes, by: None }, &mut net);
        assert!(matches!(net.sent.pop(), Some(Message::Stored { .. })));
        (origin, stats, name, net)
    }

    /// Send one request from `from` at time `at` and return the answer.
    fn ask(origin: &mut Origin, net: &mut FakeNet, from: NodeId, at: Micros, msg: Message) -> Message {
        net.now = at;
        origin.on_message(from, msg, net);
        net.sent.pop().expect("the origin answers every request")
    }

    fn served(answer: &Message) -> bool {
        matches!(answer, Message::Blob { .. })
    }

    fn busy(answer: &Message) -> Option<u32> {
        match answer {
            Message::Busy { retry_after_ms, .. } => Some(*retry_after_ms),
            _ => None,
        }
    }

    /// One megabyte per second; busy when more than 100 ms of sending
    /// (100,000 bytes) is queued for other clients.
    fn tight() -> Admission {
        Admission { uplink: 1_000_000, busy_after: 100 * MILLI }
    }

    #[test]
    fn without_an_uplink_figure_the_origin_never_says_busy() {
        let (mut origin, stats, name, mut net) = origin_with_blob(Admission::default(), 60_000);
        for i in 0..200 {
            let from = if i % 2 == 0 { A } else { B };
            assert!(served(&ask(&mut origin, &mut net, from, 0, Message::GetIfIdle { name })));
        }
        let s = *stats.lock().unwrap();
        assert_eq!((s.blobs_served, s.bytes_served, s.busy), (200, 200 * 60_000, 0));
    }

    #[test]
    fn a_client_is_never_refused_because_of_its_own_queue() {
        let (mut origin, stats, name, mut net) = origin_with_blob(tight(), 60_000);
        for _ in 0..50 {
            assert!(served(&ask(&mut origin, &mut net, A, 0, Message::GetIfIdle { name })));
        }
        assert_eq!(stats.lock().unwrap().busy, 0);
    }

    #[test]
    fn says_busy_while_others_are_queued_and_serves_again_once_that_drains() {
        let (mut origin, stats, name, mut net) = origin_with_blob(tight(), 60_000);
        let get = Message::GetIfIdle { name };
        // A queues 60,000 bytes: under the limit of 100,000, so B is served.
        assert!(served(&ask(&mut origin, &mut net, A, 0, get.clone())));
        assert!(served(&ask(&mut origin, &mut net, B, 0, get.clone())));
        // A long time later everything has been sent.
        let t = 10_000 * MILLI;
        // A queues 120,000 bytes: over the limit, so B is refused. A's queue
        // is down to half the limit (50,000) after 70 ms.
        assert!(served(&ask(&mut origin, &mut net, A, t, get.clone())));
        assert!(served(&ask(&mut origin, &mut net, A, t, get.clone())));
        let answer = ask(&mut origin, &mut net, B, t, get.clone());
        assert_eq!(busy(&answer), Some(71));
        assert!(matches!(answer, Message::Busy { name: n, .. } if n == name));
        // A refusal adds nothing to anyone's queue: 19 ms later 101,000
        // bytes are left for A (B refused), 20 ms later exactly 100,000.
        assert!(busy(&ask(&mut origin, &mut net, B, t + 19 * MILLI, get.clone())).is_some());
        assert!(served(&ask(&mut origin, &mut net, B, t + 20 * MILLI, get.clone())));
        // Now B has 60,000 queued, under the limit, so A is served too.
        assert!(served(&ask(&mut origin, &mut net, A, t + 20 * MILLI, get)));
        let s = *stats.lock().unwrap();
        assert_eq!((s.blobs_served, s.busy), (6, 2));
    }

    #[test]
    fn what_is_sent_comes_off_every_queue_in_proportion() {
        let (mut origin, _, name, mut net) = origin_with_blob(tight(), 60_000);
        // A queues 180,000 bytes and B 60,000 (plain requests, never refused).
        for from in [A, A, A, B] {
            assert!(served(&ask(&mut origin, &mut net, from, 0, Message::Get { name })));
        }
        // After 120 ms half of the 240,000 has been sent: 90,000 left for A
        // and 30,000 for B. A third client sees 120,000 queued: busy.
        net.now = 120 * MILLI;
        origin.drain(net.now);
        assert_eq!(origin.backlog[&A], 90_000 * 1_000_000);
        assert_eq!(origin.backlog[&B], 30_000 * 1_000_000);
        assert_eq!(origin.backlog_total, 120_000 * 1_000_000);
        // B sees only A's 90,000 (served); A sees only B's 30,000 (served).
        assert!(busy(&ask(&mut origin, &mut net, 9, 120 * MILLI, Message::GetIfIdle { name })).is_some());
        assert!(served(&ask(&mut origin, &mut net, B, 120 * MILLI, Message::GetIfIdle { name })));
        assert!(served(&ask(&mut origin, &mut net, A, 120 * MILLI, Message::GetIfIdle { name })));
        // Once everything is sent the queues are forgotten.
        origin.drain(10_000 * MILLI);
        assert!(origin.backlog.is_empty());
        assert_eq!(origin.backlog_total, 0);
    }

    #[test]
    fn a_plain_get_is_never_refused_but_does_fill_the_queue() {
        let (mut origin, stats, name, mut net) = origin_with_blob(tight(), 60_000);
        for _ in 0..5 {
            assert!(served(&ask(&mut origin, &mut net, A, 0, Message::Get { name })));
        }
        // 300,000 bytes queued for A; down to 50,000 after 250 ms.
        assert_eq!(busy(&ask(&mut origin, &mut net, B, 0, Message::GetIfIdle { name })), Some(251));
        // B is still served when it asks plainly.
        assert!(served(&ask(&mut origin, &mut net, B, 0, Message::Get { name })));
        let s = *stats.lock().unwrap();
        assert_eq!((s.blobs_served, s.busy), (6, 1));
    }

    #[test]
    fn a_blob_the_origin_does_not_hold_is_missing_busy_or_not() {
        let (mut origin, stats, name, mut net) = origin_with_blob(tight(), 60_000);
        let unknown = VerifiedBlob::seal(Arc::from(vec![1u8; 10])).name();
        for _ in 0..3 {
            ask(&mut origin, &mut net, A, 0, Message::Get { name });
        }
        assert!(busy(&ask(&mut origin, &mut net, B, 0, Message::GetIfIdle { name })).is_some());
        assert!(matches!(
            ask(&mut origin, &mut net, B, 0, Message::GetIfIdle { name: unknown }),
            Message::Missing { .. }
        ));
        assert!(matches!(ask(&mut origin, &mut net, B, 0, Message::Get { name: unknown }), Message::Missing { .. }));
        assert_eq!(stats.lock().unwrap().missing, 2);
    }
    /// A catalog of one file of three blocks (the last one short), with the
    /// blobs that make it up: blocks, file list, catalog.
    fn one_file() -> (VerifiedBlob, VerifiedBlob, Vec<VerifiedBlob>) {
        use chorusdb_core::FileEntry;
        let blocks: Vec<VerifiedBlob> = [(1u8, 100usize), (2, 100), (3, 40)]
            .iter()
            .map(|(b, n)| VerifiedBlob::seal(Arc::from(vec![*b; *n])))
            .collect();
        let list = FileList::new(240, 100, blocks.iter().map(|b| b.name()).collect()).unwrap();
        let list_blob = VerifiedBlob::seal(Arc::from(list.encode()));
        let catalog =
            Catalog::new(vec![FileEntry { path: "a.parquet".into(), len: 240, list: list_blob.name() }]).unwrap();
        (VerifiedBlob::seal(Arc::from(catalog.encode())), list_blob, blocks)
    }

    fn confirmed(origin: &mut Origin, net: &mut FakeNet, manifest: Hash) -> bool {
        origin.on_message(1, Message::Confirm { manifest }, net);
        match net.sent.pop() {
            Some(Message::Confirmed { manifest: m, ok }) if m == manifest => ok,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_catalog_is_confirmed_only_when_every_list_and_block_is_held() {
        let (catalog, list, blocks) = one_file();
        let stats = shared(OriginStats::default());
        let mut origin = Origin::new(stats.clone());
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        // Nothing held, then piece by piece: no until the last piece is in.
        assert!(!confirmed(&mut origin, &mut net, catalog.name()));
        origin.store(catalog.clone());
        assert!(!confirmed(&mut origin, &mut net, catalog.name()));
        origin.store(list.clone());
        assert!(!confirmed(&mut origin, &mut net, catalog.name()));
        origin.store(blocks[0].clone());
        origin.store(blocks[2].clone());
        assert!(!confirmed(&mut origin, &mut net, catalog.name()));
        origin.store(blocks[1].clone());
        assert!(confirmed(&mut origin, &mut net, catalog.name()));
        let s = *stats.lock().unwrap();
        assert_eq!((s.confirmed, s.refused), (1, 4));
    }

    #[test]
    fn a_catalog_whose_file_length_disagrees_with_its_list_is_refused() {
        use chorusdb_core::FileEntry;
        let (_, list, blocks) = one_file();
        let lying = Catalog::new(vec![FileEntry { path: "a.parquet".into(), len: 241, list: list.name() }]).unwrap();
        let lying = VerifiedBlob::seal(Arc::from(lying.encode()));
        let mut origin = Origin::new(shared(OriginStats::default()));
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        for b in blocks.into_iter().chain([list.clone(), lying.clone()]) {
            origin.store(b);
        }
        assert!(!confirmed(&mut origin, &mut net, lying.name()));
        // Nor where the blocks are kept elsewhere.
        let mut elsewhere = Origin::new(shared(OriginStats::default())).with_blocks_elsewhere(1 << 20);
        elsewhere.store(list);
        elsewhere.store(lying.clone());
        assert!(!confirmed(&mut elsewhere, &mut net, lying.name()));
    }

    #[test]
    fn with_the_blocks_elsewhere_a_catalog_needs_its_lists_and_no_blocks() {
        let (catalog, list, blocks) = one_file();
        let mut origin = Origin::new(shared(OriginStats::default())).with_blocks_elsewhere(1 << 20);
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        assert!(!confirmed(&mut origin, &mut net, catalog.name()));
        origin.store(catalog.clone());
        assert!(!confirmed(&mut origin, &mut net, catalog.name()), "the file's list is still needed");
        origin.store(list.clone());
        assert!(confirmed(&mut origin, &mut net, catalog.name()));
        // It serves what it holds and says so about what it does not.
        origin.on_message(A, Message::Get { name: list.name() }, &mut net);
        assert!(served(&net.sent.pop().unwrap()));
        origin.on_message(A, Message::Get { name: blocks[0].name() }, &mut net);
        assert_eq!(net.sent.pop(), Some(Message::Missing { name: blocks[0].name() }));
    }

    #[test]
    fn with_the_blocks_elsewhere_the_origin_says_busy_for_the_place_that_holds_them() {
        // The other place sends 1 MB a second; 60 ms of sending owed to
        // other nodes is the limit, as for an origin's own link.
        let admission = Admission { uplink: 1_000_000, busy_after: 60 * MILLI };
        let stats = shared(OriginStats::default());
        let mut origin = Origin::with_admission(stats.clone(), admission).with_blocks_elsewhere(500_000);
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        let (x, y) = (Hash::of(b"a block"), Hash::of(b"another block"));
        let go = |name| Message::Missing { name };

        // Nobody is fetching: A may. So may A again: its own queue is no
        // reason to send it away.
        assert_eq!(ask(&mut origin, &mut net, A, 0, Message::GetIfIdle { name: x }), go(x));
        assert_eq!(ask(&mut origin, &mut net, A, 0, Message::GetIfIdle { name: y }), go(y));
        // B is told to go elsewhere while A's two blocks (1 s of sending)
        // are on their way, and when to ask again.
        let wait = busy(&ask(&mut origin, &mut net, B, 0, Message::GetIfIdle { name: x })).expect("busy");
        assert!((900..=1000).contains(&wait), "{wait} ms");
        // A request that cannot be refused is not: the node has nowhere
        // else to go. It is counted like the others.
        assert_eq!(ask(&mut origin, &mut net, B, 0, Message::Get { name: x }), go(x));
        assert!(busy(&ask(&mut origin, &mut net, B, 0, Message::GetIfIdle { name: y })).is_some());
        assert!(busy(&ask(&mut origin, &mut net, A, 0, Message::GetIfIdle { name: x })).is_some(), "B's block");
        // When all three blocks (1.5 s of sending) have had time to
        // arrive, B may.
        assert!(busy(&ask(&mut origin, &mut net, B, SECOND, Message::GetIfIdle { name: y })).is_some());
        assert_eq!(ask(&mut origin, &mut net, B, 2 * SECOND, Message::GetIfIdle { name: y }), go(y));
        // And now A is the one to wait.
        assert!(busy(&ask(&mut origin, &mut net, A, 2 * SECOND, Message::GetIfIdle { name: y })).is_some());
        let s = *stats.lock().unwrap();
        assert_eq!((s.sent_elsewhere, s.busy, s.missing, s.blobs_served), (4, 5, 4, 0));

        // With no capacity given, nobody is ever told to go elsewhere.
        let mut origin = Origin::new(shared(OriginStats::default())).with_blocks_elsewhere(500_000);
        for from in [A, B, A, B] {
            assert_eq!(ask(&mut origin, &mut net, from, 0, Message::GetIfIdle { name: x }), go(x));
        }
    }

    #[test]
    fn check_names_exactly_the_blobs_not_held() {
        let (catalog, list, blocks) = one_file();
        let mut origin = Origin::new(shared(OriginStats::default()));
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        origin.store(blocks[0].clone());
        origin.store(list.clone());
        let names = vec![blocks[0].name(), blocks[1].name(), list.name(), catalog.name()];
        origin.on_message(A, Message::Check { names }, &mut net);
        assert_eq!(net.sent.pop(), Some(Message::Lacking { names: vec![blocks[1].name(), catalog.name()] }));
    }

    #[test]
    fn only_a_listed_writers_blobs_are_kept() {
        use chorusdb_core::{Refused, Signer};

        let stats = shared(OriginStats::default());
        let swarm = Signer::from_seed([1; 32]).public_key();
        let (writer, stranger) = (Signer::from_seed([2; 32]), Signer::from_seed([3; 32]));
        let writers = shared(Writers::listed([writer.public_key()]));
        let mut origin = Origin::new(stats.clone()).allowing(writers.clone(), swarm);
        let mut net = FakeNet { now: 0, sent: Vec::new() };
        let bytes: Arc<[u8]> = Arc::from(vec![42u8; 1000]);
        let name = VerifiedBlob::seal(bytes.clone()).name();
        let other: Arc<[u8]> = Arc::from(vec![43u8; 1000]);
        let mut put = |origin: &mut Origin, bytes: &Arc<[u8]>, by| {
            origin.on_message(A, Message::Put { bytes: bytes.clone(), by }, &mut net);
            net.sent.pop().expect("an upload is answered")
        };

        assert_eq!(put(&mut origin, &bytes, None), Message::NotAllowed { why: Refused::Unsigned });
        let strangers = Some(stranger.sign_upload(&swarm, &name));
        assert_eq!(put(&mut origin, &bytes, strangers), Message::NotAllowed { why: Refused::NotListed });
        // A listed writer's proof, but for other bytes than the ones sent.
        let mine = Some(writer.sign_upload(&swarm, &name));
        assert_eq!(put(&mut origin, &other, mine), Message::NotAllowed { why: Refused::BadSignature });
        // And one made for another swarm.
        let elsewhere = Some(writer.sign_upload(&Signer::from_seed([9; 32]).public_key(), &name));
        assert_eq!(put(&mut origin, &bytes, elsewhere), Message::NotAllowed { why: Refused::BadSignature });
        assert!(origin.is_empty(), "nothing refused was kept");
        let s = *stats.lock().unwrap();
        assert_eq!((s.puts, s.put_bytes, s.puts_refused), (0, 0, 4));

        assert_eq!(put(&mut origin, &bytes, mine), Message::Stored { name });
        assert_eq!(origin.len(), 1);
        // Sent again by someone who saw it: the same blob, kept once.
        assert_eq!(put(&mut origin, &bytes, mine), Message::Stored { name });
        assert_eq!(origin.len(), 1);

        // Off the list: no more.
        *writers.lock().unwrap() = Writers::listed([]);
        let more = Some(writer.sign_upload(&swarm, &VerifiedBlob::seal(other.clone()).name()));
        assert_eq!(put(&mut origin, &other, more), Message::NotAllowed { why: Refused::NotListed });
        assert_eq!(origin.len(), 1);

        // Reading needs no proof.
        origin.on_message(B, Message::Get { name }, &mut net);
        assert!(matches!(net.sent.pop(), Some(Message::Blob { .. })));
        origin.on_message(B, Message::Check { names: vec![name] }, &mut net);
        assert_eq!(net.sent.pop(), Some(Message::Lacking { names: vec![] }));
    }
}
