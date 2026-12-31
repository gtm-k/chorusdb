//! The coordinator: orders writes, signs the head, and is the directory.
//!
//! It handles metadata only. It never receives, stores or forwards chunk
//! bytes; before signing a new head it asks the origin whether the origin
//! holds everything the new manifest lists.
//!
//! It signs a head for someone else's change only if that someone may make
//! changes ([`Coordinator::allowing`]): by default anyone, otherwise the
//! writers on a list, each of which proves its request with a signature
//! (`chorusdb_core::writer`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use chorusdb_core::head::{commit, CommitError};
use chorusdb_core::{may_commit, Hash, Head, PublicKey, Refused, SignedHead, Signer, Writers};
use chorusdb_engine::Rng;
use chorusdb_net::{HolderEntry, Message, Micros, Net, Node, NodeId, SourceEntry, SECOND};

use crate::{shared, Shared};

/// Counters kept by the coordinator.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CoordinatorStats {
    /// Messages received, by kind.
    pub received: BTreeMap<&'static str, u64>,
    /// Writes accepted.
    pub committed: u64,
    /// Writes refused because their base version was old.
    pub stale: u64,
    /// Writes refused because the origin did not hold the data.
    pub rejected: u64,
    /// Writes refused because the writer is not allowed to make changes.
    pub not_allowed: u64,
    /// Chunk names asked about in `WhoHas`.
    pub names_looked_up: u64,
    /// Of those, how many had at least one holder to offer.
    pub names_with_holder: u64,
    /// Current number of (chunk, holder) pairs in the directory.
    pub directory_pairs: u64,
    /// Current version.
    pub version: u64,
    /// The clients that have joined and have not gone since.
    pub members: BTreeSet<NodeId>,
}

/// How long the directory goes on expecting a client that asked about a
/// chunk to end up holding it.
const FETCHING_FOR: Micros = 60 * SECOND;
/// Most clients remembered that were counted as gone.
const MOST_GONE: usize = 4096;
/// Most fetching clients named per chunk in one answer.
const MAX_FETCHERS: usize = 4;

/// Called with each newly signed head and the writer that asked for it,
/// if it proved who it is; false refuses the write.
type OnCommit = Box<dyn FnMut(&SignedHead, Option<&PublicKey>) -> bool + Send>;

/// The coordinator node.
pub struct Coordinator {
    signer: Signer,
    /// The public half of `signer`: the swarm's name in writers' proofs.
    key: PublicKey,
    /// Who may make changes. Shared, so that the program this node runs in
    /// can change the list while it runs.
    writers: Shared<Writers>,
    head: SignedHead,
    current: Head,
    origin: NodeId,
    members: BTreeSet<NodeId>,
    /// Members that were counted as gone since. A lost message is enough for
    /// that, so one may still be there, and is told when it is heard from.
    /// (With a number that says who went first.)
    gone: BTreeMap<NodeId, u64>,
    departures: u64,
    directory: BTreeMap<Hash, BTreeSet<NodeId>>,
    /// Writes waiting for the origin's answer: manifest -> (the node that
    /// asked, base version, the writer that proved it asked).
    pending: BTreeMap<Hash, Vec<(NodeId, u64, Option<PublicKey>)>>,
    rng: Rng,
    max_holders: usize,
    max_peers: usize,
    /// Answer `WhoHas` with `Sources`: also name clients that asked about a
    /// chunk a short while ago and have not reported holding it yet.
    name_fetchers: bool,
    /// chunk -> clients expected to hold it soon, oldest first, with when
    /// each asked.
    fetching: BTreeMap<Hash, Vec<(NodeId, Micros)>>,
    /// The same pairs in the order they were noted, for forgetting them.
    asked: VecDeque<(Micros, Hash, NodeId)>,
    /// Called with every new head, right after it is signed.
    on_commit: Option<OnCommit>,
    stats: Shared<CoordinatorStats>,
}

impl Coordinator {
    /// A coordinator whose first head points at `genesis_manifest`.
    pub fn new(
        signer: Signer,
        genesis_manifest: Hash,
        origin: NodeId,
        seed: u64,
        stats: Shared<CoordinatorStats>,
    ) -> Coordinator {
        Coordinator::resume(signer, Head::genesis(genesis_manifest), origin, seed, stats)
    }

    /// A coordinator that carries on from `current`: one that was stopped
    /// and started again with the same key. Its directory starts empty;
    /// clients fill it as they join again.
    ///
    /// Requires: `current` is the newest head ever signed with this key.
    /// (Signing an older version again would be refused by every client
    /// that has seen a newer one.)
    pub fn resume(
        signer: Signer,
        current: Head,
        origin: NodeId,
        seed: u64,
        stats: Shared<CoordinatorStats>,
    ) -> Coordinator {
        let head = signer.sign(current);
        stats.lock().unwrap().version = current.version;
        Coordinator {
            key: signer.public_key(),
            signer,
            writers: shared(Writers::Anyone),
            head,
            current,
            origin,
            members: BTreeSet::new(),
            gone: BTreeMap::new(),
            departures: 0,
            directory: BTreeMap::new(),
            pending: BTreeMap::new(),
            rng: Rng::new(seed),
            max_holders: 8,
            max_peers: 16,
            name_fetchers: false,
            fetching: BTreeMap::new(),
            asked: VecDeque::new(),
            on_commit: None,
            stats,
        }
    }

    /// The current signed head.
    pub fn head(&self) -> SignedHead {
        self.head
    }

    /// Call `f` with every new head, right after it is signed and before
    /// anyone is told, so that a program can write it down first; and with
    /// the key of the writer that asked for it, if the writer proved who
    /// it is. If `f` returns false the head is thrown away and the write is
    /// refused: a head that could be lost in a restart is never shown to
    /// anyone, because the version number signed after the restart would
    /// be the same one with different contents.
    pub fn on_commit(mut self, f: OnCommit) -> Coordinator {
        self.on_commit = Some(f);
        self
    }

    /// Take changes only from `writers`. (Without this: from anyone.)
    ///
    /// The list is looked at twice for every change: when the request
    /// arrives, with the writer's proof, and again at the moment the head
    /// is signed. A writer taken off the list in between gets no head.
    pub fn allowing(mut self, writers: Shared<Writers>) -> Coordinator {
        self.writers = writers;
        self
    }

    /// Make the directory also keep track of who is fetching what.
    ///
    /// A client that asks who holds a chunk is about to fetch it. With this
    /// on, the directory remembers the asker for a while and names it to
    /// later askers as a client that will hold the chunk soon, so that a
    /// chunk already on its way to one client need not be asked of the
    /// origin again. Answers are then [`Message::Sources`].
    pub fn naming_fetchers(mut self) -> Coordinator {
        self.name_fetchers = true;
        self
    }

    /// Forget clients that asked more than [`FETCHING_FOR`] ago.
    fn forget_old_fetchers(&mut self, now: Micros) {
        while let Some(&(at, name, node)) = self.asked.front() {
            if at + FETCHING_FOR > now {
                break;
            }
            self.asked.pop_front();
            if let Some(list) = self.fetching.get_mut(&name) {
                list.retain(|(n, t)| !(*n == node && *t == at));
                if list.is_empty() {
                    self.fetching.remove(&name);
                }
            }
        }
    }

    /// `node` no longer counts as fetching `name`.
    fn not_fetching(&mut self, name: &Hash, node: NodeId) {
        if let Some(list) = self.fetching.get_mut(name) {
            list.retain(|(n, _)| *n != node);
            if list.is_empty() {
                self.fetching.remove(name);
            }
        }
    }

    /// The key clients use to check heads.
    pub fn public_key(&self) -> PublicKey {
        self.key
    }

    /// Tell `writer` that it may not change this swarm.
    fn refuse(&mut self, writer: NodeId, why: Refused, net: &mut dyn Net) {
        self.stats.lock().unwrap().not_allowed += 1;
        net.send(writer, Message::NotAllowed { why });
    }

    fn admit(&mut self, client: NodeId) {
        self.gone.remove(&client);
        if self.members.insert(client) {
            self.stats.lock().unwrap().members.insert(client);
        }
    }

    /// Up to `max` elements of `set` other than `exclude`, chosen at random,
    /// plus how many there were in total.
    fn sample(&mut self, set: &BTreeSet<NodeId>, exclude: NodeId, max: usize) -> (Vec<NodeId>, u32) {
        let mut all: Vec<NodeId> = set.iter().copied().filter(|n| *n != exclude).collect();
        let total = all.len() as u32;
        if all.len() > max {
            self.rng.shuffle(&mut all);
            all.truncate(max);
        }
        (all, total)
    }
}

impl Node for Coordinator {
    fn on_start(&mut self, _net: &mut dyn Net) {}

    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
        *self.stats.lock().unwrap().received.entry(msg.kind()).or_insert(0) += 1;
        if self.gone.contains_key(&from) && !matches!(msg, Message::Join) {
            self.admit(from);
            net.send(from, Message::Welcome { head: self.head, peers: vec![from] });
        }
        match msg {
            Message::Join => {
                let members = std::mem::take(&mut self.members);
                let (peers, _) = self.sample(&members, from, self.max_peers);
                self.members = members;
                self.admit(from);
                net.send(from, Message::Welcome { head: self.head, peers });
            }
            Message::GetHead => net.send(from, Message::HeadIs { head: self.head }),
            Message::GetHeadFor { epoch } => net.send(from, Message::HeadFor { epoch, head: self.head }),
            Message::WhoHas { names } if self.name_fetchers => {
                let now = net.now();
                self.forget_old_fetchers(now);
                let mut entries = Vec::with_capacity(names.len());
                let mut with_holder = 0;
                for name in &names {
                    let (holders, replicas) = match self.directory.remove(name) {
                        Some(set) => {
                            let out = self.sample(&set, from, self.max_holders);
                            self.directory.insert(*name, set);
                            out
                        }
                        None => (Vec::new(), 0),
                    };
                    if !holders.is_empty() {
                        with_holder += 1;
                    }
                    let list = self.fetching.entry(*name).or_default();
                    let fetching = list
                        .iter()
                        .filter(|(n, _)| *n != from)
                        .take(MAX_FETCHERS)
                        .map(|(n, at)| (*n, (now.saturating_sub(*at) / 1000).min(u32::MAX as u64) as u32))
                        .collect();
                    // The asker is about to fetch it.
                    if !list.iter().any(|(n, _)| *n == from) {
                        list.push((from, now));
                        self.asked.push_back((now, *name, from));
                    }
                    entries.push(SourceEntry { name: *name, replicas, holders, fetching });
                }
                {
                    let mut s = self.stats.lock().unwrap();
                    s.names_looked_up += names.len() as u64;
                    s.names_with_holder += with_holder;
                }
                net.send(from, Message::Sources { entries });
            }
            Message::WhoHas { names } => {
                let mut entries = Vec::with_capacity(names.len());
                let mut with_holder = 0;
                for name in &names {
                    let (holders, replicas) = match self.directory.remove(name) {
                        Some(set) => {
                            let out = self.sample(&set, from, self.max_holders);
                            self.directory.insert(*name, set);
                            out
                        }
                        None => (Vec::new(), 0),
                    };
                    if !holders.is_empty() {
                        with_holder += 1;
                    }
                    entries.push(HolderEntry { name: *name, replicas, holders });
                }
                {
                    let mut s = self.stats.lock().unwrap();
                    s.names_looked_up += names.len() as u64;
                    s.names_with_holder += with_holder;
                }
                net.send(from, Message::Holders { entries });
            }
            Message::Have { names } => {
                let mut added = 0;
                for name in names {
                    if self.name_fetchers {
                        self.not_fetching(&name, from);
                    }
                    if self.directory.entry(name).or_default().insert(from) {
                        added += 1;
                    }
                }
                self.stats.lock().unwrap().directory_pairs += added;
            }
            Message::Dropped { names } => {
                let mut removed = 0;
                for name in names {
                    if let Some(set) = self.directory.get_mut(&name) {
                        if set.remove(&from) {
                            removed += 1;
                        }
                        if set.is_empty() {
                            self.directory.remove(&name);
                        }
                    }
                }
                self.stats.lock().unwrap().directory_pairs -= removed;
            }
            Message::Commit { base_version, manifest, by } => {
                // Who is asking comes first: someone who may not make
                // changes costs the origin nothing.
                let allowed =
                    may_commit(&self.writers.lock().unwrap(), &self.key, base_version, &manifest, by.as_ref());
                let writer = match allowed {
                    Ok(writer) => writer,
                    Err(why) => return self.refuse(from, why, net),
                };
                if base_version != self.current.version {
                    self.stats.lock().unwrap().stale += 1;
                    net.send(from, Message::Stale { head: self.head });
                    return;
                }
                let waiting = self.pending.entry(manifest).or_default();
                waiting.push((from, base_version, writer));
                if waiting.len() == 1 {
                    net.send(self.origin, Message::Confirm { manifest });
                }
            }
            Message::Confirmed { manifest, ok } if from == self.origin => {
                for (writer, base_version, by) in self.pending.remove(&manifest).unwrap_or_default() {
                    if !ok {
                        self.stats.lock().unwrap().rejected += 1;
                        net.send(writer, Message::Rejected { manifest });
                        continue;
                    }
                    // The list may have changed while the origin was
                    // answering: nobody taken off it gets a head.
                    if !self.writers.lock().unwrap().admits(by.as_ref()) {
                        let why = if by.is_some() { Refused::NotListed } else { Refused::Unsigned };
                        self.refuse(writer, why, net);
                        continue;
                    }
                    // The rule is applied now, at signing time: another write
                    // may have been accepted while the origin was answering.
                    match commit(&self.current, base_version, manifest) {
                        Ok(next) => {
                            let signed = self.signer.sign(next);
                            if self.on_commit.as_mut().is_some_and(|f| !f(&signed, by.as_ref())) {
                                self.stats.lock().unwrap().rejected += 1;
                                net.send(writer, Message::Rejected { manifest });
                                continue;
                            }
                            self.current = next;
                            self.head = signed;
                            let mut s = self.stats.lock().unwrap();
                            s.committed += 1;
                            s.version = next.version;
                            drop(s);
                            net.send(writer, Message::Committed { head: self.head });
                        }
                        Err(CommitError::Stale { .. }) => {
                            self.stats.lock().unwrap().stale += 1;
                            net.send(writer, Message::Stale { head: self.head });
                        }
                        Err(CommitError::VersionOverflow) => {
                            self.stats.lock().unwrap().rejected += 1;
                            net.send(writer, Message::Rejected { manifest });
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, _token: u64, _net: &mut dyn Net) {}

    /// A member has gone: stop naming it as a source or as a peer.
    fn on_unreachable(&mut self, peer: NodeId, _net: &mut dyn Net) {
        if !self.members.remove(&peer) {
            return;
        }
        self.stats.lock().unwrap().members.remove(&peer);
        self.departures += 1;
        self.gone.insert(peer, self.departures);
        if self.gone.len() > MOST_GONE {
            let first = self.gone.iter().min_by_key(|(_, at)| **at).map(|(id, _)| *id);
            first.and_then(|id| self.gone.remove(&id));
        }
        let mut removed = 0;
        self.directory.retain(|_, set| {
            if set.remove(&peer) {
                removed += 1;
            }
            !set.is_empty()
        });
        self.stats.lock().unwrap().directory_pairs -= removed;
        self.fetching.retain(|_, list| {
            list.retain(|(n, _)| *n != peer);
            !list.is_empty()
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use chorusdb_core::Proof;
    use chorusdb_net::Work;

    use super::*;

    #[derive(Default)]
    struct FakeNet {
        sent: Vec<(NodeId, Message)>,
    }

    impl Net for FakeNet {
        fn me(&self) -> NodeId {
            1
        }
        fn now(&self) -> Micros {
            0
        }
        fn send(&mut self, to: NodeId, msg: Message) {
            self.sent.push((to, msg));
        }
        fn set_timer(&mut self, _after: Micros, _token: u64) {}
        fn cpu_time(&self, _work: Work) -> Micros {
            0
        }
    }

    const ORIGIN: NodeId = 0;
    const WRITER: NodeId = 9;

    /// One write of `manifest` on top of `base`, with the origin saying it
    /// holds the data. Returns what the writer was told.
    fn write(c: &mut Coordinator, base: u64, manifest: Hash) -> Message {
        write_by(c, base, manifest, None)
    }

    /// The same, with the writer's proof (or none).
    fn write_by(c: &mut Coordinator, base: u64, manifest: Hash, by: Option<Proof>) -> Message {
        let mut net = FakeNet::default();
        c.on_message(WRITER, Message::Commit { base_version: base, manifest, by }, &mut net);
        // A write on an old base is refused without asking the origin.
        if net.sent.last() == Some(&(ORIGIN, Message::Confirm { manifest })) {
            net.sent.pop();
            c.on_message(ORIGIN, Message::Confirmed { manifest, ok: true }, &mut net);
        }
        let (to, answer) = net.sent.pop().expect("the writer is answered");
        assert_eq!(to, WRITER);
        answer
    }

    #[test]
    fn a_coordinator_resumes_where_the_saved_head_left_off() {
        let signer = || Signer::from_seed([7; 32]);
        let key = signer().public_key();
        let (m1, m2, m3) = (Hash::of(b"1"), Hash::of(b"2"), Hash::of(b"3"));
        let saved: Arc<Mutex<Vec<SignedHead>>> = Arc::default();
        let log = saved.clone();
        let mut first = Coordinator::new(signer(), m1, ORIGIN, 1, shared(CoordinatorStats::default())).on_commit(
            Box::new(move |head, _| {
                log.lock().unwrap().push(*head);
                true
            }),
        );
        assert!(matches!(write(&mut first, 1, m2), Message::Committed { head } if head.claimed().version == 2));
        let last = *saved.lock().unwrap().last().unwrap();
        assert_eq!(last, first.head());

        // A new program, given the head that was saved.
        let stats = shared(CoordinatorStats::default());
        let mut second = Coordinator::resume(signer(), last.verify(&key).unwrap(), ORIGIN, 2, stats.clone());
        assert_eq!(second.head(), last, "the same head, signed the same way");
        assert_eq!(stats.lock().unwrap().version, 2);
        assert!(matches!(write(&mut second, 1, m3), Message::Stale { .. }));
        assert!(matches!(write(&mut second, 2, m3), Message::Committed { head } if head.claimed().version == 3));
    }

    #[test]
    fn a_client_counted_as_gone_is_told_when_it_is_heard_from() {
        let stats = shared(CoordinatorStats::default());
        let mut c =
            Coordinator::new(Signer::from_seed([7; 32]), Hash::of(b"1"), ORIGIN, 1, stats.clone()).naming_fetchers();
        let (mut net, blob, holders) =
            (FakeNet::default(), Hash::of(b"blob"), |net: &mut FakeNet| match net.sent.pop() {
                Some((8, Message::Sources { entries })) => entries[0].holders.clone(),
                other => panic!("{other:?}"),
            });
        let have = || Message::Have { names: vec![blob] };
        let ask = || Message::WhoHas { names: vec![blob] };
        c.on_message(7, Message::Join, &mut net);
        c.on_message(7, have(), &mut net);
        c.on_message(8, ask(), &mut net);
        assert_eq!(holders(&mut net), [7]);
        // A message to it was lost.
        c.on_unreachable(7, &mut net);
        c.on_message(8, ask(), &mut net);
        assert_eq!(holders(&mut net), [0; 0]);
        assert!(stats.lock().unwrap().members.is_empty());
        net.sent.clear();
        c.on_message(7, Message::GetHead, &mut net);
        let head = c.head();
        assert_eq!(net.sent[0], (7, Message::Welcome { head, peers: vec![7] }), "it finds itself named");
        assert_eq!(net.sent[1..], [(7, Message::HeadIs { head })]);
        assert_eq!(stats.lock().unwrap().members, [7].into());
        // Once. And neither one that joins again nor one that never joined
        // is told such a thing.
        net.sent.clear();
        c.on_message(7, Message::GetHead, &mut net);
        c.on_message(8, Message::GetHead, &mut net);
        c.on_unreachable(8, &mut net);
        c.on_message(8, Message::GetHead, &mut net);
        c.on_unreachable(7, &mut net);
        c.on_message(7, Message::Join, &mut net);
        let answers: Vec<&Message> = net.sent.iter().map(|(_, msg)| msg).collect();
        let is = Message::HeadIs { head };
        assert_eq!(answers, [&is, &is, &is, &Message::Welcome { head, peers: vec![] }]);
        // Of very many that went, the last ones are remembered, whatever
        // their ids.
        for id in (100..100 + MOST_GONE as NodeId).chain([7]) {
            c.on_message(id, Message::Join, &mut net);
            c.on_unreachable(id, &mut net);
        }
        for (id, told) in [(7, 2), (100, 1), (101, 2)] {
            net.sent.clear();
            c.on_message(id, Message::GetHead, &mut net);
            assert_eq!(net.sent.len(), told, "node {id}");
        }
    }

    #[test]
    fn a_head_that_cannot_be_saved_is_never_shown() {
        let stats = shared(CoordinatorStats::default());
        let (m1, m2) = (Hash::of(b"1"), Hash::of(b"2"));
        let mut c = Coordinator::new(Signer::from_seed([7; 32]), m1, ORIGIN, 1, stats.clone())
            .on_commit(Box::new(|_, _| false));
        let before = c.head();
        assert_eq!(write(&mut c, 1, m2), Message::Rejected { manifest: m2 });
        assert_eq!(c.head(), before);
        let counted = stats.lock().unwrap().clone();
        assert_eq!((counted.rejected, counted.committed), (1, 0));
        let mut net = FakeNet::default();
        c.on_message(WRITER, Message::GetHead, &mut net);
        assert_eq!(net.sent.pop(), Some((WRITER, Message::HeadIs { head: before })));
        c.on_message(WRITER, Message::GetHeadFor { epoch: 42 }, &mut net);
        assert_eq!(net.sent.pop(), Some((WRITER, Message::HeadFor { epoch: 42, head: before })));
    }

    /// Each accepted version, and the writer that proved it asked for it.
    type MadeBy = Arc<Mutex<Vec<(u64, Option<PublicKey>)>>>;

    /// A coordinator that takes changes only from the writer with seed 2,
    /// the list it goes by, and who each accepted version was made by.
    fn closed() -> (Coordinator, Shared<Writers>, Shared<CoordinatorStats>, MadeBy) {
        let stats = shared(CoordinatorStats::default());
        let writers = shared(Writers::listed([Signer::from_seed([2; 32]).public_key()]));
        let made_by = MadeBy::default();
        let log = made_by.clone();
        let c = Coordinator::new(Signer::from_seed([7; 32]), Hash::of(b"1"), ORIGIN, 1, stats.clone())
            .allowing(writers.clone())
            .on_commit(Box::new(move |head, by| {
                log.lock().unwrap().push((head.claimed().version, by.copied()));
                true
            }));
        (c, writers, stats, made_by)
    }

    #[test]
    fn only_a_listed_writer_gets_a_head_signed() {
        let (mut c, _, stats, made_by) = closed();
        let swarm = c.public_key();
        let (writer, stranger) = (Signer::from_seed([2; 32]), Signer::from_seed([3; 32]));
        let m2 = Hash::of(b"2");
        let before = c.head();

        // No proof; a stranger's proof; a listed writer's proof of another request.
        assert_eq!(write_by(&mut c, 1, m2, None), Message::NotAllowed { why: Refused::Unsigned });
        let strangers = Some(stranger.sign_commit(&swarm, 1, &m2));
        assert_eq!(write_by(&mut c, 1, m2, strangers), Message::NotAllowed { why: Refused::NotListed });
        let for_another = Some(writer.sign_commit(&swarm, 1, &Hash::of(b"other")));
        assert_eq!(write_by(&mut c, 1, m2, for_another), Message::NotAllowed { why: Refused::BadSignature });
        let for_another_swarm = Some(writer.sign_commit(&Signer::from_seed([9; 32]).public_key(), 1, &m2));
        assert_eq!(write_by(&mut c, 1, m2, for_another_swarm), Message::NotAllowed { why: Refused::BadSignature });
        assert_eq!(c.head(), before, "nothing changed");
        assert_eq!(stats.lock().unwrap().not_allowed, 4);

        // The listed writer's own request.
        let mine = Some(writer.sign_commit(&swarm, 1, &m2));
        assert!(matches!(write_by(&mut c, 1, m2, mine), Message::Committed { head } if head.claimed().version == 2));
        assert_eq!(*made_by.lock().unwrap(), vec![(2, Some(writer.public_key()))]);

        // The same request sent again by someone who saw it: the base is old now.
        assert!(matches!(write_by(&mut c, 1, m2, mine), Message::Stale { .. }));
        assert_eq!(stats.lock().unwrap().committed, 1);
    }

    #[test]
    fn someone_not_allowed_is_told_so_without_the_origin_being_asked() {
        let (mut c, _, _, _) = closed();
        let mut net = FakeNet::default();
        // Even on an old base: who is asking is looked at first.
        for base in [0, 1] {
            c.on_message(WRITER, Message::Commit { base_version: base, manifest: Hash::of(b"2"), by: None }, &mut net);
        }
        let refusal = (WRITER, Message::NotAllowed { why: Refused::Unsigned });
        assert_eq!(net.sent, vec![refusal.clone(), refusal]);
    }

    #[test]
    fn a_writer_taken_off_the_list_while_the_origin_answers_gets_no_head() {
        let (mut c, writers, stats, made_by) = closed();
        let (writer, m2) = (Signer::from_seed([2; 32]), Hash::of(b"2"));
        let by = Some(writer.sign_commit(&c.public_key(), 1, &m2));
        let before = c.head();
        let mut net = FakeNet::default();
        c.on_message(WRITER, Message::Commit { base_version: 1, manifest: m2, by }, &mut net);
        assert_eq!(net.sent.pop(), Some((ORIGIN, Message::Confirm { manifest: m2 })));
        *writers.lock().unwrap() = Writers::listed([]);
        c.on_message(ORIGIN, Message::Confirmed { manifest: m2, ok: true }, &mut net);
        assert_eq!(net.sent.pop(), Some((WRITER, Message::NotAllowed { why: Refused::NotListed })));
        assert_eq!(c.head(), before);
        assert!(made_by.lock().unwrap().is_empty());
        assert_eq!(stats.lock().unwrap().not_allowed, 1);
    }

    #[test]
    fn a_swarm_open_to_anyone_still_notes_who_signed() {
        let stats = shared(CoordinatorStats::default());
        let made_by = MadeBy::default();
        let log = made_by.clone();
        let mut c = Coordinator::new(Signer::from_seed([7; 32]), Hash::of(b"1"), ORIGIN, 1, stats).on_commit(Box::new(
            move |head, by| {
                log.lock().unwrap().push((head.claimed().version, by.copied()));
                true
            },
        ));
        let writer = Signer::from_seed([2; 32]);
        let (m2, m3) = (Hash::of(b"2"), Hash::of(b"3"));
        assert!(matches!(write_by(&mut c, 1, m2, None), Message::Committed { .. }));
        let by = Some(writer.sign_commit(&c.public_key(), 2, &m3));
        assert!(matches!(write_by(&mut c, 2, m3, by), Message::Committed { .. }));
        assert_eq!(*made_by.lock().unwrap(), vec![(2, None), (3, Some(writer.public_key()))]);
    }
}
