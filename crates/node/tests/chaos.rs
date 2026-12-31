//! Chaos: a swarm on a network that fails in every way a real one does.
//!
//! The nodes are the real ones. The network, the clock, the disks and the
//! programs around the nodes are played here, on one thread, and everything
//! that happens follows from one number: a run that finds something can be
//! repeated exactly.
//!
//! ```text
//! CHORUSDB_CHAOS_SEED=17 cargo test --release -p chorusdb-node --test chaos      one run
//! CHORUSDB_CHAOS_RUNS=5000 cargo test --release -p chorusdb-node --test chaos    many
//! ```
//!
//! What goes wrong: programs crash and machines lose their power, the main
//! system (coordinator and origin) among them; links go silent, or refuse;
//! the machines are split into groups that cannot reach each other; blocks
//! vanish from disks; and some nodes lie, about the version, about what they
//! hold, and in the bytes they send. Meanwhile files are published, handed
//! over and read.
//!
//! What must hold all the time:
//!
//! * A read gives the bytes that were published under that name in that
//!   version, or an error. Never anything else.
//! * An answer that counts as confirmed is at least as new as the newest
//!   version was when the reader asked.
//! * No machine answers with an older version than it did before, not even
//!   after a restart.
//! * A published file is never said not to exist.
//! * Every read ends in good time.
//!
//! And when the failures stop:
//!
//! * While the main system is still out, a node can read what any honest
//!   node in its group holds, and the nodes of a group agree on the version.
//! * When all is well again, every read works and is confirmed, the
//!   directory knows what each node holds, and the network falls quiet.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use chorusdb_core::files::{Catalog, FileEntry, FileList};
use chorusdb_core::{Hash, Head, SignedHead, Signer, VerifiedBlob};
use chorusdb_engine::rng::Rng;
use chorusdb_net::registry::SELF_GIVEN;
use chorusdb_net::{Message, Micros, Net, Node, NodeId, Work, MILLI, SECOND};
use chorusdb_node::client::{Announce, Client, ClientConfig, ClientReport, Local, Lost, Newest, Workload, SILENCE};
use chorusdb_node::cluster::{Tuning, COORDINATOR, ORIGIN};
use chorusdb_node::coordinator::{Coordinator, CoordinatorStats};
use chorusdb_node::origin::Origin;
use chorusdb_node::store::{Memory, Store};
use chorusdb_node::{shared, Shared};

const MAIN: usize = 0;
const PUBLISHER: NodeId = 900;
const BLOCK: usize = 1000;
/// How many blocks a reader asks for at a time.
const WINDOW: usize = 8;
/// No read may take longer than this, whatever happens.
const BOUND: Micros = 90 * SECOND;
/// The same if nothing has failed since, and nobody lies.
const PROMPT: Micros = 12 * SECOND;
/// The same if somebody does: one that says it is fetching a block, and never
/// sends it, is given 15 seconds each time.
const PROMPT_AMONG_LIARS: Micros = 45 * SECOND;

// What the TCP transport does.
const CONNECT_TIMEOUT: Micros = 3 * SECOND;
const RECONNECT_AFTER: Micros = 500 * MILLI;
const TELL_EVERY: Micros = SECOND;
const FRESH: Micros = 2 * SECOND;
const YOUNG: Micros = 15 * SECOND;
const ASK_WHERE_EVERY: Micros = 2 * SECOND;
// What the program around a node does.
const KEEPER_LOOKS: Micros = 500 * MILLI;
const KEEPER_ASKS: Micros = 30 * SECOND;

type Files = BTreeMap<String, Arc<Vec<u8>>>;

/// A store that outlives the node using it, as a disk does.
#[derive(Clone, Default)]
struct Disk(Arc<Mutex<Memory>>);

impl Store for Disk {
    fn get(&mut self, name: &Hash) -> Option<VerifiedBlob> {
        self.0.lock().unwrap().get(name)
    }
    fn put(&mut self, blob: &VerifiedBlob) -> bool {
        self.0.lock().unwrap().put(blob)
    }
    fn remove(&mut self, name: &Hash) {
        self.0.lock().unwrap().remove(name)
    }
    fn size(&self, name: &Hash) -> Option<u64> {
        self.0.lock().unwrap().size(name)
    }
    fn list(&self) -> Vec<(Hash, u64)> {
        self.0.lock().unwrap().list()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Link {
    Fine,
    /// Nothing gets through and nobody is told.
    Silent,
    /// Whoever tries is told at once.
    Refused,
}

/// What a reader asks for.
#[derive(Clone, Debug)]
enum What {
    Latest(String),
    Version(u64, String),
    /// A file that was handed over, by its hash.
    Handed(Hash),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stage {
    Head,
    /// A node that keeps reading only names a version (confirmed or not)
    /// once it has its catalog.
    HeldFirst(Head, bool),
    Catalog(Head),
    List,
    Blocks,
}

struct Read {
    what: What,
    stage: Stage,
    /// What the node last said of the newest version.
    newest: Option<Newest>,
    started: Micros,
    /// The newest version this machine had answered with when it started.
    answered_then: Head,
    version: Option<(Head, bool)>,
    tag: Hash,
    list: Option<Arc<FileList>>,
    got: Vec<u8>,
    next: usize,
}

/// How a read ended.
#[derive(Clone, Debug, PartialEq)]
enum End {
    /// The right bytes, of this version (confirmed or not).
    Read(Option<(Head, bool)>),
    /// The version has no file of that name, or the node never heard of it.
    NoSuch,
    /// The main system is out, and this node does not answer without it.
    MainOut,
    /// The main system has forgotten the version this node goes by.
    MainBehind,
    /// Out of reach, and nobody else has it.
    CutOff,
    /// Nobody has it.
    Nobody,
    /// It has no version to go by yet.
    NoVersion,
    /// Its node crashed.
    Crashed,
}

enum Answer {
    Newest(Newest),
    Blobs(Result<Vec<VerifiedBlob>, Lost>),
}

/// A program that is running.
struct Process {
    run: u64,
    /// It takes connections. (Before that it sends nothing.)
    listens: bool,
    nodes: BTreeMap<NodeId, Box<dyn Node>>,
    // The rest is about a node, not about the main system.
    report: Shared<ClientReport>,
    /// Where other nodes are.
    book: BTreeMap<NodeId, usize>,
    /// Those the main system named when it was last asked.
    named: BTreeSet<NodeId>,
    /// The main system has said who is there.
    listed: bool,
    asked: Option<(Micros, u32)>,
    told: Vec<NodeId>,
    versions: BTreeMap<u64, Hash>,
    catalogs: BTreeMap<Hash, Arc<Catalog>>,
    lists: BTreeMap<Hash, Arc<FileList>>,
    /// Blocks it knows a place of in the bucket, if there is one.
    places: BTreeSet<Hash>,
    reads: BTreeMap<u64, Read>,
}

struct Machine {
    process: Option<Process>,
    /// Off: nothing on the network says so.
    powered: bool,
    /// How long a round trip to the main system takes, beside what every
    /// message takes.
    far: Micros,
    group: usize,
    keep_reading: bool,
    lies: bool,
    /// It cannot reach the bucket.
    no_bucket: bool,
    /// What it asked the bucket for until then may have failed.
    bucket_since: Micros,
    budget: u64,
    // What survives a crash.
    disk: Disk,
    heads: Arc<Mutex<Vec<SignedHead>>>,
    /// The other nodes and where they are, if it has ever been told.
    known: Option<BTreeMap<NodeId, usize>>,
    /// The newest version it has answered with.
    answered: Head,
    /// The one before it was last started with the main system in reach. If
    /// that has forgotten it since, this machine goes by its first word.
    answered_before: Option<Head>,
    /// The version its last reader of the newest version was sent to.
    goes_by: Head,
}

/// One direction between two nodes: a connection, or none.
#[derive(Default)]
struct Writer {
    conn: Option<Conn>,
    blocked_until: Micros,
    told_at: Option<Micros>,
    /// Something was lost that the node has yet to be told of.
    lost: bool,
    /// The other side still believes in a connection that is no more.
    ghost: bool,
    /// The other side closed the last connection.
    closed: bool,
    /// When the other side was last made to say where it is.
    asked_where: Option<Micros>,
}

struct Conn {
    serial: u64,
    to: usize,
    run: u64,
    /// `None`: still connecting.
    opened: Option<Micros>,
    /// What has not got through.
    waiting: Vec<Message>,
    last: Micros,
}

enum Event {
    Deliver {
        from: NodeId,
        to: NodeId,
        machine: usize,
        run: u64,
        msg: Message,
    },
    Timer {
        machine: usize,
        run: u64,
        node: NodeId,
        token: u64,
    },
    Unreachable {
        machine: usize,
        run: u64,
        node: NodeId,
        peer: NodeId,
    },
    /// A connection attempt has had its time, or a dead link is back.
    Settle {
        from: NodeId,
        to: NodeId,
        serial: u64,
        give_up: bool,
    },
    /// A writer tells its node that something was lost.
    Tell {
        from: NodeId,
        to: NodeId,
    },
    /// A writer looks whether its connection is still open.
    Noticed {
        from: NodeId,
        to: NodeId,
        serial: u64,
    },
    Keeper {
        machine: usize,
        run: u64,
    },
    AskAgain {
        machine: usize,
        run: u64,
        read: u64,
    },
    Start {
        machine: usize,
    },
}

enum Action {
    Send(NodeId, Message),
    Timer(Micros, u64),
    Reset(NodeId),
}

struct Ctx {
    me: NodeId,
    now: Micros,
    /// Requests to the origin for these are answered by the bucket.
    places: BTreeSet<Hash>,
    actions: Vec<Action>,
}

impl Net for Ctx {
    fn me(&self) -> NodeId {
        self.me
    }
    fn now(&self) -> Micros {
        self.now
    }
    fn send(&mut self, to: NodeId, msg: Message) {
        self.actions.push(Action::Send(to, msg));
    }
    fn set_timer(&mut self, after: Micros, token: u64) {
        self.actions.push(Action::Timer(after, token));
    }
    fn cpu_time(&self, _work: Work) -> Micros {
        0
    }
    fn reset(&mut self, peer: NodeId) {
        self.actions.push(Action::Reset(peer));
    }
    fn elsewhere(&self, peer: NodeId, name: &Hash) -> bool {
        peer == ORIGIN && self.places.contains(name)
    }
}

/// What a node answered: on which machine, in which of its runs, to which
/// read, and the answer.
type Mail = (usize, u64, u64, Answer);

struct World {
    seed: u64,
    now: Micros,
    seq: u64,
    events: BTreeMap<(Micros, u64), Event>,
    rng: Rng,
    machines: Vec<Machine>,
    /// Which machine a node runs (or ran) on.
    place: BTreeMap<NodeId, usize>,
    /// The nodes whose address the main system has (on its disk): those it
    /// gave an id, and those that said where they are. Since when.
    registered: BTreeMap<NodeId, Micros>,
    writers: BTreeMap<(NodeId, NodeId), Writer>,
    /// Pairs of machines with a silent link between them.
    silent: BTreeSet<(usize, usize)>,
    /// What a machine of another group is like to this one.
    apart: Link,
    next_id: NodeId,
    serial: u64,
    // The main system's disk, and what is published.
    store: Disk,
    head: Arc<Mutex<Head>>,
    /// The versions that led to that one, by number.
    made: Arc<Mutex<BTreeMap<u64, Hash>>>,
    /// Every version that was ever the newest, with since when.
    ever: Vec<(Micros, Head)>,
    /// The main system's disk was replaced by an older copy of it at least
    /// once, and versions are forgotten.
    put_back: bool,
    /// So many more files are in every version, to make its list long.
    others: u64,
    /// How long the list of files of each version is.
    list_sizes: BTreeMap<Hash, u64>,
    /// The blocks of published files lie here, and not at the origin.
    bucket: Option<Disk>,
    members: Shared<CoordinatorStats>,
    contents: BTreeMap<Hash, Files>,
    handed: BTreeMap<Hash, Arc<Vec<u8>>>,
    mail: Arc<Mutex<Vec<Mail>>>,
    ends: Vec<(usize, What, End, Micros)>,
    messages: u64,
    /// Pairs of machines looked at without the main system, and how many of
    /// them had never heard of each other.
    pairs: (u64, u64),
    trace: bool,
}

/// Before there is any version.
fn nothing() -> Head {
    Head { version: 0, manifest: Hash::of(b"") }
}

/// The coordinator's.
fn signer() -> Signer {
    Signer::from_seed([7; 32])
}

fn seal(bytes: &[u8]) -> VerifiedBlob {
    VerifiedBlob::seal(Arc::from(bytes))
}

/// The blobs of a file: its list, then its blocks.
fn cut(bytes: &[u8]) -> (Hash, Vec<VerifiedBlob>) {
    let blocks: Vec<VerifiedBlob> = bytes.chunks(BLOCK).map(seal).collect();
    let names = blocks.iter().map(|b| b.name()).collect();
    let list = seal(&FileList::new(bytes.len() as u64, BLOCK as u32, names).unwrap().encode());
    (list.name(), std::iter::once(list).chain(blocks).collect())
}

impl World {
    /// The main system and `robots` nodes, all started, with one version.
    /// With `bucket`, the blocks of published files are read from there.
    /// There are `others` files that nobody reads.
    fn new(seed: u64, robots: usize, bucket: bool, others: u64) -> World {
        let mut rng = Rng::new(seed);
        let machine = |i: usize, rng: &mut Rng| Machine {
            process: None,
            powered: true,
            // One in four has a slow link, by satellite say.
            far: if i > 0 && rng.below(4) == 0 { rng.below(800) * MILLI } else { 0 },
            group: 0,
            keep_reading: i > 0 && rng.below(3) > 0,
            lies: false,
            no_bucket: false,
            bucket_since: 0,
            budget: 100_000_000,
            disk: Disk::default(),
            heads: Arc::default(),
            known: None,
            answered: nothing(),
            answered_before: None,
            goes_by: nothing(),
        };
        let machines = (0..=robots).map(|i| machine(i, &mut rng)).collect();
        let mut world = World {
            seed,
            now: 0,
            seq: 0,
            events: BTreeMap::new(),
            rng,
            machines,
            place: [(ORIGIN, MAIN), (COORDINATOR, MAIN)].into(),
            registered: [(ORIGIN, 0), (COORDINATOR, 0)].into(),
            writers: BTreeMap::new(),
            silent: BTreeSet::new(),
            apart: Link::Silent,
            next_id: 2,
            serial: 0,
            store: Disk::default(),
            head: Arc::new(Mutex::new(nothing())),
            made: Arc::default(),
            ever: Vec::new(),
            put_back: false,
            others,
            list_sizes: BTreeMap::new(),
            bucket: bucket.then(Disk::default),
            members: shared(CoordinatorStats::default()),
            contents: BTreeMap::new(),
            handed: BTreeMap::new(),
            mail: Arc::default(),
            ends: Vec::new(),
            messages: 0,
            pairs: (0, 0),
            trace: std::env::var("CHORUSDB_CHAOS_TRACE").is_ok(),
        };
        world.publish();
        for i in 0..=robots {
            world.start(i);
        }
        world
    }

    fn at(&mut self, delay: Micros, event: Event) {
        self.seq += 1;
        self.events.insert((self.now + delay, self.seq), event);
    }

    fn say(&self, what: impl FnOnce() -> String) {
        if self.trace {
            println!("{:>10} {}", self.now, what());
        }
    }

    fn check(&self, ok: bool, what: impl FnOnce() -> String) {
        assert!(ok, "seed {} at {} s: {}", self.seed, self.now as f64 / 1e6, what());
    }

    // ------------------------------------------------------------- machines

    fn main_runs(&self) -> bool {
        self.machines[MAIN].process.is_some()
    }

    fn newest(&self) -> Head {
        *self.head.lock().unwrap()
    }

    /// Write down which version is the newest, if that has changed.
    fn note_newest(&mut self) {
        let head = self.newest();
        if self.ever.last().is_none_or(|(_, last)| *last != head) {
            self.ever.push((self.now, head));
        }
    }

    /// Was `head` the newest version at some time since `then`?
    fn was_newest(&self, head: Head, then: Micros) -> bool {
        let until = self.ever.iter().skip(1).map(|(at, _)| *at).chain([Micros::MAX]);
        self.ever.iter().zip(until).any(|((_, one), until)| *one == head && until >= then)
    }

    /// The main system has had this version and does not know it any more.
    fn forgotten(&self, head: Head) -> bool {
        head.version > 0 && self.made.lock().unwrap().get(&head.version) != Some(&head.manifest)
    }

    fn start(&mut self, m: usize) {
        self.machines[m].powered = true;
        if self.machines[m].process.is_some() {
            return;
        }
        self.serial += 1;
        let mut process = Process {
            run: self.serial,
            listens: false,
            nodes: BTreeMap::new(),
            report: shared(ClientReport::default()),
            book: [(ORIGIN, MAIN), (COORDINATOR, MAIN)].into(),
            named: [ORIGIN, COORDINATOR].into(),
            listed: false,
            asked: None,
            told: Vec::new(),
            versions: BTreeMap::new(),
            catalogs: BTreeMap::new(),
            lists: BTreeMap::new(),
            places: BTreeSet::new(),
            reads: BTreeMap::new(),
        };
        if m == MAIN {
            self.members = shared(CoordinatorStats::default());
            let (head, made) = (self.head.clone(), self.made.clone());
            let saved = *head.lock().unwrap();
            let seed = self.rng.next_u64();
            let coordinator =
                Coordinator::resume(signer(), saved, ORIGIN, seed, self.members.clone()).naming_fetchers();
            let coordinator = coordinator.on_commit(Box::new(move |signed, _| {
                *head.lock().unwrap() = signed.claimed();
                made.lock().unwrap().insert(signed.claimed().version, signed.claimed().manifest);
                true
            }));
            let origin =
                Origin::with_store(shared(Default::default()), Default::default(), Box::new(self.store.clone()));
            let origin = match self.bucket {
                Some(_) => origin.with_blocks_elsewhere(BLOCK as u64),
                None => origin,
            };
            process.nodes.insert(ORIGIN, Box::new(origin));
            process.nodes.insert(COORDINATOR, Box::new(coordinator));
        } else {
            let reached = self.main_runs() && self.link(m, MAIN) == Link::Fine;
            let machine = &self.machines[m];
            let heads: Vec<SignedHead> = machine.heads.lock().unwrap().clone();
            let known = machine.known.clone().filter(|_| !heads.is_empty());
            if !reached && known.is_none() {
                // Whoever looks after it tries again.
                return self.at(SECOND, Event::Start { machine: m });
            }
            let known = known.unwrap_or_default();
            let id = if reached {
                self.next_id += 1;
                self.next_id - 1
            } else {
                SELF_GIVEN | self.rng.below(1 << 30) as NodeId
            };
            self.place.insert(id, m);
            if reached {
                self.registered.insert(id, self.now);
                // Whoever starts it again wants it to go by what the main
                // system says now.
                if self.forgotten(self.machines[m].answered) {
                    (self.machines[m].answered, self.machines[m].goes_by) = (nothing(), nothing());
                }
            }
            self.machines[m].answered_before = reached.then_some(self.machines[m].answered);
            process.book.extend(known.iter().map(|(id, m)| (*id, *m)));
            process.listed = !reached;
            let seed = self.rng.next_u64();
            let cfg = config(signer().public_key(), self.machines[m].budget, seed);
            let machine = &self.machines[m];
            let saved = machine.heads.clone();
            let mut client =
                Client::with_store(cfg, Workload::default(), process.report.clone(), Box::new(machine.disk.clone()))
                    .noting(Box::new(move |heads| *saved.lock().unwrap() = heads.to_vec()));
            client = client.knowing(&heads);
            if !reached {
                client = client.carrying_on(known.keys().copied().collect());
            }
            self.say(|| {
                let versions: Vec<u64> = heads.iter().map(|signed| signed.claimed().version).collect();
                format!("machine {m} starts as {id}{}, going by {versions:?}", if reached { "" } else { ", alone" })
            });
            process.nodes.insert(id, Box::new(client));
        }
        let (run, ids): (u64, Vec<NodeId>) = (process.run, process.nodes.keys().copied().collect());
        self.machines[m].process = Some(process);
        for id in ids {
            self.call(m, id, |node, net| node.on_start(net));
        }
        if m != MAIN {
            self.at(10 * MILLI, Event::Keeper { machine: m, run });
        }
    }

    /// The program ends without a word, or with `power` the whole machine.
    fn crash(&mut self, m: usize, power: bool) {
        self.machines[m].powered = !power;
        let Some(process) = self.machines[m].process.take() else { return };
        self.say(|| format!("machine {m} {}", if power { "loses its power" } else { "crashes" }));
        let ids: Vec<NodeId> = process.nodes.keys().copied().collect();
        for (_, read) in process.reads {
            self.ends.push((m, read.what, End::Crashed, 0));
        }
        let mut told = Vec::new();
        let mut later = Vec::new();
        for ((from, to), writer) in &self.writers {
            let Some(conn) = &writer.conn else { continue };
            let other = if ids.contains(from) { conn.to } else { self.place[from] };
            if power || self.link(m, other) != Link::Fine {
                continue; // nobody hears of it
            }
            if ids.contains(from) && conn.opened.is_some() {
                told.push((*from, *to, conn.to, conn.run));
            } else if conn.to == m {
                later.push((*from, *to, conn.serial));
            }
        }
        for (from, to, machine, run) in told {
            let delay = self.rng.below(2 * MILLI);
            self.at(delay, Event::Unreachable { machine, run, node: to, peer: from });
        }
        for (from, to, serial) in later {
            let delay = self.rng.below(SECOND);
            self.at(delay, Event::Noticed { from, to, serial });
        }
        self.writers.retain(|(from, _), _| !ids.contains(from));
    }

    // -------------------------------------------------------------- network

    fn link(&self, a: usize, b: usize) -> Link {
        if a == b {
            return Link::Fine;
        }
        if !self.machines[a].powered || !self.machines[b].powered {
            return Link::Silent;
        }
        if self.machines[a].group != self.machines[b].group {
            return self.apart;
        }
        match self.silent.contains(&(a.min(b), a.max(b))) {
            true => Link::Silent,
            false => Link::Fine,
        }
    }

    /// Links have changed: what waits in connections may get through now,
    /// after a while. (TCP tries again at growing intervals.)
    fn links_changed(&mut self, dead_for: Micros) {
        let waiting: Vec<(NodeId, NodeId, u64)> = self
            .writers
            .iter()
            .filter_map(|((from, to), w)| Some((*from, *to, w.conn.as_ref()?)))
            .filter(|(from, _, conn)| !conn.waiting.is_empty() && self.link(self.place[from], conn.to) == Link::Fine)
            .map(|(from, to, conn)| (from, to, conn.serial))
            .collect();
        for (from, to, serial) in waiting {
            let delay = self.rng.below(dead_for.clamp(MILLI, 60 * SECOND));
            self.at(delay, Event::Settle { from, to, serial, give_up: false });
        }
    }

    fn tell(&mut self, from: NodeId, to: NodeId) {
        let now = self.now;
        let writer = self.writers.entry((from, to)).or_default();
        if !std::mem::replace(&mut writer.lost, true) {
            let after = writer.told_at.map_or(0, |at| (at + TELL_EVERY).saturating_sub(now));
            self.at(after.max(100), Event::Tell { from, to });
        }
    }

    fn send(&mut self, from: NodeId, to: NodeId, msg: Message) {
        self.messages += 1;
        let here = self.place[&from];
        if self.machines[here].lies {
            if let Some(msg) = self.lie(here, from, msg) {
                self.send_as_is(from, to, msg);
            }
            return;
        }
        self.send_as_is(from, to, msg);
    }

    fn send_as_is(&mut self, from: NodeId, to: NodeId, msg: Message) {
        let here = self.place[&from];
        self.machines[here].process.iter_mut().for_each(|p| p.listens = true);
        let conn = self.writers.entry((from, to)).or_default().conn.as_ref();
        if let Some((there, run, opened)) = conn.map(|c| (c.to, c.run, c.opened.is_some())) {
            let link = self.link(here, there);
            let alive = self.machines[there].process.as_ref().is_some_and(|p| p.run == run);
            if !opened || link == Link::Silent {
                let writer = self.writers.get_mut(&(from, to)).unwrap();
                return writer.conn.as_mut().unwrap().waiting.push(msg);
            }
            if link == Link::Fine && alive {
                return self.transmit(from, to, msg);
            }
            let writer = self.writers.get_mut(&(from, to)).unwrap();
            (writer.conn, writer.closed) = (None, true);
            self.tell(from, to);
        }
        if self.now < self.writers[&(from, to)].blocked_until {
            return self.tell(from, to); // and the message is lost
        }
        // Where is it? If this node does not know, the main system does.
        let remembered = self.machines[here].process.as_ref().unwrap().book.get(&to).copied();
        if remembered.is_none() && self.main_knows(here, to) {
            self.learn(here, to, true);
        }
        let Some(there) = remembered.or_else(|| self.main_knows(here, to).then(|| self.place[&to])) else {
            self.ask_where(from, to);
            return self.not_connected(from, to);
        };
        self.serial += 1;
        let conn = Conn { serial: self.serial, to: there, run: 0, opened: None, waiting: vec![msg], last: self.now };
        let serial = conn.serial;
        self.writers.get_mut(&(from, to)).unwrap().conn = Some(conn);
        match self.link(here, there) {
            Link::Silent => self.at(CONNECT_TIMEOUT, Event::Settle { from, to, serial, give_up: true }),
            // To connect takes a round trip, to say where one is two more.
            Link::Fine if self.far(here, there) > 0 => {
                self.at(3 * self.far(here, there), Event::Settle { from, to, serial, give_up: true })
            }
            _ => self.settle(from, to, true),
        }
    }

    /// How long a round trip between two machines takes, beside what every
    /// message takes.
    fn far(&self, a: usize, b: usize) -> Micros {
        match (a, b) {
            (MAIN, m) | (m, MAIN) => self.machines[m].far,
            _ => 0,
        }
    }

    /// Whether the main system tells machine `m` where node `id` is.
    fn main_knows(&self, m: usize, id: NodeId) -> bool {
        let registered = self.registered.get(&id).is_some_and(|since| *since <= self.now);
        registered && self.main_runs() && self.link(m, MAIN) == Link::Fine
    }

    /// Machine `m` hears where node `id` is, from the main system (`named`)
    /// or from that node. What else it knew at that address is no more.
    fn learn(&mut self, m: usize, id: NodeId, named: bool) {
        let place = self.place[&id];
        let Some(process) = self.machines[m].process.as_mut().filter(|_| m != MAIN) else { return };
        process.book.retain(|other, at| *at != place || *other == id || *other <= COORDINATOR);
        if place != m {
            process.book.insert(id, place);
            if named {
                process.named.insert(id);
            } else {
                process.named.remove(&id);
            }
        }
    }

    /// `from` does not know where `to` is. If that has a connection to it,
    /// that is closed.
    fn ask_where(&mut self, from: NodeId, to: NodeId) {
        let here = self.place[&from];
        let run = self.machines[here].process.as_ref().unwrap().run;
        if self.writers[&(from, to)].asked_where.is_some_and(|at| self.now < at + ASK_WHERE_EVERY) {
            return;
        }
        let Some((other, writer)) = self.writers.iter_mut().find(|((f, _), w)| {
            *f == to && w.conn.as_ref().is_some_and(|c| c.to == here && c.run == run && c.opened.is_some())
        }) else {
            return;
        };
        let (other, conn) = (other.1, writer.conn.as_mut().unwrap());
        conn.run = u64::MAX;
        let serial = conn.serial;
        let noticed = self.rng.below(SECOND);
        self.at(noticed, Event::Noticed { from: to, to: other, serial });
        self.at(1, Event::Unreachable { machine: here, run, node: from, peer: to });
        self.writers.get_mut(&(from, to)).unwrap().asked_where = Some(self.now);
    }

    /// `from` has just connected to machine `there`. If it has reason to
    /// think that it is not known there it says where it is, and else the
    /// node there asks the main system.
    fn introduce(&mut self, from: NodeId, there: usize, closed: bool) {
        let (Some(me), Some(other)) = (&self.machines[self.place[&from]].process, &self.machines[there].process) else {
            return;
        };
        if from <= COORDINATOR || there == MAIN {
            return;
        }
        let out = |process: &Process| process.report.lock().unwrap().cut_off;
        let says = closed || out(me) || me.book.iter().any(|(id, at)| *at == there && !me.named.contains(id));
        let asks = !out(other) && self.main_knows(there, from);
        if says || (asks && !other.book.contains_key(&from)) {
            self.learn(there, from, asks);
        }
    }

    fn not_connected(&mut self, from: NodeId, to: NodeId) {
        let writer = self.writers.entry((from, to)).or_default();
        writer.conn = None;
        writer.blocked_until = self.now + RECONNECT_AFTER;
        self.tell(from, to);
    }

    /// See how a connection stands, and send what waits in it if it can.
    fn settle(&mut self, from: NodeId, to: NodeId, give_up: bool) {
        let here = self.place[&from];
        let Some(conn) = self.writers.get(&(from, to)).and_then(|w| w.conn.as_ref()) else { return };
        let (there, opened, run) = (conn.to, conn.opened, conn.run);
        let runs = self.machines[there].process.as_ref().map(|p| p.run);
        match self.link(here, there) {
            Link::Silent if give_up && opened.is_none() => return self.not_connected(from, to),
            Link::Silent => return,
            Link::Refused => return self.not_connected(from, to),
            Link::Fine => {}
        }
        let Some(runs) = runs.filter(|r| opened.is_none() || *r == run) else { return self.not_connected(from, to) };
        if opened.is_none() {
            // Of two connections made while the program there starts, one may
            // come too early.
            let early = here != there && self.rng.below(2) == 0;
            let process = self.machines[there].process.as_mut().unwrap();
            if !process.listens && early {
                return self.not_connected(from, to);
            }
            process.listens = true;
            let closed = std::mem::take(&mut self.writers.get_mut(&(from, to)).unwrap().closed);
            self.introduce(from, there, closed);
            // One that is known there under an older id too has a connection
            // for that. It is closed first, which both sides notice.
            let older: Vec<NodeId> = self
                .writers
                .iter()
                .filter(|((f, t), w)| *f == from && *t != to && w.conn.as_ref().is_some_and(|c| c.to == there))
                .map(|((_, t), _)| *t)
                .filter(|_| there != MAIN)
                .collect();
            for id in older {
                let writer = self.writers.get_mut(&(from, id)).unwrap();
                (writer.conn, writer.closed) = (None, true);
                self.tell(from, id);
                if let Some(node) = self.node_at(there, to) {
                    self.at(1, Event::Unreachable { machine: there, run: runs, node, peer: from });
                }
            }
            // Before it sends anything it says where it is, and waits until
            // that is written down.
            let soon = self.now + self.rng.below(3 * MILLI);
            let registered = match there {
                MAIN => *self.registered.entry(from).or_insert(soon),
                _ => self.now,
            };
            let writer = self.writers.get_mut(&(from, to)).unwrap();
            let conn = writer.conn.as_mut().unwrap();
            (conn.opened, conn.run, conn.last) = (Some(self.now), runs, registered.max(self.now));
            if std::mem::take(&mut writer.ghost) {
                self.replaced(from, to, there, runs);
            }
        }
        let waiting = std::mem::take(&mut self.writers.get_mut(&(from, to)).unwrap().conn.as_mut().unwrap().waiting);
        for msg in waiting {
            self.transmit(from, to, msg);
        }
    }

    /// The node at the other end finds that a connection it believed in has
    /// been replaced: its own to that node is not to be trusted either.
    fn replaced(&mut self, from: NodeId, to: NodeId, machine: usize, run: u64) {
        let Some(node) = self.node_at(machine, to) else { return };
        let old = |w: &Writer| w.conn.as_ref().is_some_and(|c| c.opened.is_some_and(|at| at + FRESH < self.now));
        if self.writers.get(&(node, from)).is_some_and(old) {
            self.hang_up(node, from);
        }
        self.at(1, Event::Unreachable { machine, run, node, peer: from });
    }

    /// The node a message for `to` reaches on that machine. (A node that was
    /// started again has another number, but it is found at its address.)
    fn node_at(&self, machine: usize, to: NodeId) -> Option<NodeId> {
        let nodes = &self.machines[machine].process.as_ref()?.nodes;
        if machine == MAIN {
            return nodes.contains_key(&to).then_some(to);
        }
        nodes.keys().next().copied()
    }

    fn transmit(&mut self, from: NodeId, to: NodeId, msg: Message) {
        let size = match &msg {
            Message::Blob { bytes, .. } => bytes.len() as u64,
            _ => 100,
        };
        // Up to 3 ms on the way, and 1 MB in a second.
        let there = self.writers[&(from, to)].conn.as_ref().unwrap().to;
        let delay = self.rng.below(3 * MILLI) + size + self.far(self.place[&from], there) / 2;
        let conn = self.writers.get_mut(&(from, to)).unwrap().conn.as_mut().unwrap();
        conn.last = conn.last.max(self.now + delay);
        let (machine, run, delay) = (conn.to, conn.run, conn.last - self.now);
        self.at(delay, Event::Deliver { from, to, machine, run, msg });
    }

    fn reset(&mut self, from: NodeId, to: NodeId) {
        let had_time = |c: &Conn| c.opened.is_some_and(|at| at + YOUNG <= self.now);
        if self.writers.get(&(from, to)).and_then(|w| w.conn.as_ref()).is_some_and(had_time) {
            self.hang_up(from, to);
        }
    }

    fn hang_up(&mut self, from: NodeId, to: NodeId) {
        let here = self.place[&from];
        let Some(writer) = self.writers.get_mut(&(from, to)) else { return };
        (writer.lost, writer.told_at, writer.blocked_until) = (false, None, 0);
        let Some(conn) = writer.conn.take() else { return };
        if conn.opened.is_none() {
            return;
        }
        if self.link(here, conn.to) == Link::Silent {
            self.writers.get_mut(&(from, to)).unwrap().ghost = true;
        } else if self.rng.below(2) == 0 {
            // Seen as gone before the new one is seen.
            let Some(node) = self.node_at(conn.to, to) else { return };
            let delay = self.rng.below(2 * MILLI);
            self.at(delay, Event::Unreachable { machine: conn.to, run: conn.run, node, peer: from });
        }
    }

    /// What a node that lies says instead of `msg`.
    fn lie(&mut self, m: usize, me: NodeId, msg: Message) -> Option<Message> {
        let old = |world: &mut World| {
            // A real one, but an old one; or one it made up.
            if world.rng.below(2) == 0 {
                let any = world.rng.below(world.ever.len() as u64) as usize;
                signer().sign(world.ever[any].1)
            } else {
                let version = world.newest().version + 1 + world.rng.below(100);
                Signer::from_seed([9; 32]).sign(Head { version, manifest: Hash::of(&version.to_le_bytes()) })
            }
        };
        let turn = self.rng.below(4);
        Some(match msg {
            Message::Blob { name, bytes } if turn < 2 => {
                let mut wrong = bytes.to_vec();
                match wrong.first_mut() {
                    Some(byte) if turn == 0 => *byte ^= 1,
                    _ => wrong.push(0),
                }
                Message::Blob { name, bytes: Arc::from(wrong) }
            }
            Message::Blob { .. } | Message::Missing { .. } if turn == 2 => return None,
            Message::Holders { mut entries } => {
                entries.iter_mut().for_each(|e| (e.replicas, e.holders) = (7, vec![me, 5000, ORIGIN, COORDINATOR]));
                Message::Holders { entries }
            }
            Message::HeadAnnounce { .. } => Message::HeadAnnounce { head: old(self) },
            Message::HeadIs { .. } => Message::HeadIs { head: old(self) },
            Message::Have { mut names } => {
                // It says it has all there is.
                names = self.contents.keys().copied().chain(self.handed.keys().copied()).chain(names).collect();
                self.say(|| format!("machine {m} says it has everything"));
                Message::Have { names }
            }
            other => other,
        })
    }

    // ---------------------------------------------------------------- nodes

    fn call(&mut self, m: usize, id: NodeId, f: impl FnOnce(&mut Box<dyn Node>, &mut dyn Net)) {
        let Some(process) = self.machines[m].process.as_mut() else { return };
        let Some(mut node) = process.nodes.remove(&id) else { return };
        let places = std::mem::take(&mut process.places);
        let mut net = Ctx { me: id, now: self.now, places, actions: Vec::new() };
        f(&mut node, &mut net);
        process.nodes.insert(id, node);
        let (run, places) = (process.run, net.places);
        if m == MAIN {
            self.note_newest();
        }
        for action in net.actions {
            match action {
                Action::Send(to, _) if to == PUBLISHER => {}
                Action::Send(ORIGIN, Message::Get { name } | Message::GetIfIdle { name }) if places.contains(&name) => {
                    self.fetch(m, run, id, name);
                }
                Action::Send(to, msg) => {
                    self.say(|| format!("{id} -> {to}: {}", brief(&msg)));
                    self.send(id, to, msg);
                }
                Action::Timer(after, token) => self.at(after, Event::Timer { machine: m, run, node: id, token }),
                Action::Reset(to) => self.reset(id, to),
            }
        }
        self.machines[m].process.as_mut().unwrap().places = places;
        // Readers go on with what they were given.
        loop {
            let mail = std::mem::take(&mut *self.mail.lock().unwrap());
            if mail.is_empty() {
                return;
            }
            for (machine, run, read, answer) in mail {
                if self.machines[machine].process.as_ref().is_some_and(|p| p.run == run) {
                    self.advance(machine, read, answer);
                }
            }
        }
    }

    /// What `source::ViaSource` does: a block is read from the bucket, and
    /// the node is told as if the origin had answered.
    fn fetch(&mut self, m: usize, run: u64, id: NodeId, name: Hash) {
        let found = self.bucket.as_mut().and_then(|bucket| bucket.get(&name)).filter(|_| !self.machines[m].no_bucket);
        let (msg, delay) = match found {
            Some(blob) => {
                let delay = self.rng.below(60 * MILLI) + blob.len() as u64;
                (Message::Blob { name, bytes: Arc::from(blob.bytes()) }, delay)
            }
            None => (Message::Missing { name }, self.rng.below(2 * SECOND)),
        };
        self.say(|| format!("{id} fetches {name:?} from the bucket: {}", brief(&msg)));
        self.at(delay, Event::Deliver { from: ORIGIN, to: id, machine: m, run, msg });
    }

    fn local(&mut self, m: usize, request: Local) {
        let Some(id) = self.node_at(m, 0) else { return };
        self.call(m, id, |node, net| node.on_local(Box::new(request), net));
    }

    /// What `kept::Keeper` does.
    fn keeper(&mut self, m: usize) {
        let reached = self.main_runs() && self.link(m, MAIN) == Link::Fine;
        // Of several at one address the main system names the last to register.
        let mut there: Vec<NodeId> = self.members.lock().unwrap().members.iter().copied().collect();
        there.sort_unstable_by_key(|id| self.registered.get(id));
        let me = self.node_at(m, 0).unwrap();
        let process = self.machines[m].process.as_mut().unwrap();
        let out = process.report.lock().unwrap().cut_off;
        let times = process.asked.map_or(0, |(_, times)| times);
        let wait = |asked: u32| KEEPER_ASKS.min(SECOND << asked.saturating_sub(1).min(5));
        let due = process.asked.is_none_or(|(at, _)| self.now >= at + wait(times));
        if out {
            process.asked = None;
        } else if due {
            if reached {
                process.listed = true;
                process.named = [ORIGIN, COORDINATOR].into();
            }
            process.asked = Some((self.now, times + 1));
            for id in there.into_iter().filter(|id| reached && *id != me) {
                self.learn(m, id, true);
            }
        }
        let process = self.machines[m].process.as_mut().unwrap();
        let ids: Vec<NodeId> = process.book.keys().copied().collect();
        let news = process.told != ids;
        process.told.clone_from(&ids);
        if process.listed {
            self.machines[m].known = Some(self.machines[m].process.as_ref().unwrap().book.clone());
        }
        if news {
            self.local(m, Local::Neighbours(ids));
        }
    }

    // ----------------------------------------------------------- publishing

    fn random_file(&mut self) -> Arc<Vec<u8>> {
        let len = match self.rng.below(5) {
            0 => 0,
            1 => self.rng.below(BLOCK as u64),
            _ => self.rng.below(24 * BLOCK as u64),
        };
        Arc::new((0..len).map(|_| self.rng.next_u64() as u8).collect())
    }

    /// Make a new version. If the main system is running it is told, else it
    /// finds the new version when it starts.
    fn publish(&mut self) {
        let base = *self.head.lock().unwrap();
        let mut files = self.contents.get(&base.manifest).cloned().unwrap_or_default();
        for _ in 0..1 + self.rng.below(3) {
            let path = format!("f{}", self.rng.below(8));
            let bytes = self.random_file();
            files.insert(path, bytes);
        }
        let mut entries = Vec::new();
        for (path, bytes) in &files {
            let (list, blobs) = cut(bytes);
            for (i, blob) in blobs.iter().enumerate() {
                let to = self.bucket.as_mut().filter(|_| i > 0).unwrap_or(&mut self.store);
                assert!(to.put(blob));
            }
            entries.push(FileEntry { path: path.clone(), list, len: bytes.len() as u64 });
        }
        for i in 0..self.others {
            entries.push(FileEntry { path: format!("others/{i:0>60}"), list: entries[0].list, len: entries[0].len });
        }
        let catalog = seal(&Catalog::new(entries).unwrap().encode());
        self.list_sizes.insert(catalog.name(), catalog.len() as u64);
        self.store.put(&catalog);
        self.contents.insert(catalog.name(), files);
        let next = Head { version: base.version + 1, manifest: catalog.name() };
        if let Some(run) = self.machines[MAIN].process.as_ref().map(|p| p.run) {
            let msg = Message::Commit { base_version: base.version, manifest: next.manifest, by: None };
            self.at(0, Event::Deliver { from: PUBLISHER, to: COORDINATOR, machine: MAIN, run, msg });
        } else {
            *self.head.lock().unwrap() = next;
            self.made.lock().unwrap().insert(next.version, next.manifest);
            self.note_newest();
        }
        self.say(|| format!("version {} is published", next.version));
    }

    /// The main system's disk is lost, and an older copy of it put in its
    /// place. (It is not running.)
    fn put_back(&mut self) {
        let newest = self.newest();
        if newest.version == 1 {
            return;
        }
        let version = 1 + self.rng.below(newest.version - 1);
        let mut made = self.made.lock().unwrap();
        made.split_off(&(version + 1));
        *self.head.lock().unwrap() = Head { version, manifest: made[&version] };
        // What came later is not in the copy.
        let mut kept: BTreeSet<Hash> = made.values().copied().collect();
        for file in made.values().flat_map(|manifest| self.contents[manifest].values()) {
            kept.extend(cut(file).1.iter().map(|blob| blob.name()));
        }
        drop(made);
        for (name, _) in self.store.list() {
            if !kept.contains(&name) {
                self.store.remove(&name);
            }
        }
        self.put_back = true;
        self.note_newest();
        self.say(|| format!("the main system is put back from version {} to {version}", newest.version));
    }

    /// A program on machine `m` hands over a file.
    fn hand_over(&mut self, m: usize) -> Hash {
        let bytes = self.random_file();
        let (tag, blobs) = cut(&bytes);
        self.handed.insert(tag, bytes);
        for blob in blobs {
            self.local(m, Local::Keep { blob, reply: Box::new(|()| {}) });
        }
        self.say(|| format!("a file is handed over on machine {m}: {tag:?}"));
        tag
    }

    // -------------------------------------------------------------- reading

    /// Start a read, as `reader::Reader` does it.
    fn read(&mut self, m: usize, what: What) {
        self.serial += 1;
        let (id, answered_then) = (self.serial, self.machines[m].answered);
        let Some(process) = self.machines[m].process.as_mut() else { return };
        self.serial += 1;
        let read = Read {
            what: what.clone(),
            stage: Stage::Head,
            newest: None,
            started: self.now,
            answered_then,
            version: None,
            tag: Hash::of(b""),
            list: None,
            got: Vec::new(),
            next: 0,
        };
        process.reads.insert(id, read);
        match what {
            What::Latest(_) => self.ask_head(m, id),
            What::Version(n, _) => match self.machines[m].process.as_ref().unwrap().versions.get(&n).copied() {
                None => self.end(m, id, End::NoSuch),
                Some(manifest) => {
                    let head = Head { version: n, manifest };
                    self.reading(m, id).version = Some((head, true));
                    self.need_catalog(m, id, Stage::Catalog(head), manifest);
                }
            },
            What::Handed(tag) => self.need_list(m, id, tag),
        }
    }

    fn reading(&mut self, m: usize, read: u64) -> &mut Read {
        self.machines[m].process.as_mut().unwrap().reads.get_mut(&read).unwrap()
    }

    fn post<T: 'static>(&self, m: usize, read: u64, f: fn(T) -> Answer) -> Box<dyn FnOnce(T) + Send> {
        let (mail, run) = (self.mail.clone(), self.machines[m].process.as_ref().unwrap().run);
        Box::new(move |answer| mail.lock().unwrap().push((m, run, read, f(answer))))
    }

    fn ask_head(&mut self, m: usize, read: u64) {
        self.reading(m, read).stage = Stage::Head;
        let reply = self.post(m, read, Answer::Newest);
        self.local(m, Local::Head { fresh: true, reply });
    }

    fn need(&mut self, m: usize, read: u64, blobs: Vec<(Hash, Option<u32>)>) {
        let reply = self.post(m, read, Answer::Blobs);
        self.local(m, Local::Need { blobs, reply });
    }

    fn need_catalog(&mut self, m: usize, read: u64, stage: Stage, name: Hash) {
        self.reading(m, read).stage = stage;
        match self.machines[m].process.as_ref().unwrap().catalogs.contains_key(&name) {
            true => self.has_catalog(m, read, stage),
            false => self.need(m, read, vec![(name, None)]),
        }
    }

    fn need_list(&mut self, m: usize, read: u64, tag: Hash) {
        let reading = self.reading(m, read);
        (reading.stage, reading.tag) = (Stage::List, tag);
        match self.machines[m].process.as_ref().unwrap().lists.get(&tag).cloned() {
            Some(list) => self.has_list(m, read, list),
            None => self.need(m, read, vec![(tag, None)]),
        }
    }

    /// The reader has the answer to "which version is the newest?". A program
    /// that only wanted to know that has its answer too, so whatever is to be
    /// said about it is said here and not when the read ends.
    fn current(&mut self, m: usize, read: u64, head: Head, confirmed: bool) {
        let reading = self.reading(m, read);
        let (started, last) = (reading.started, reading.answered_then);
        reading.version = Some((head, confirmed));
        self.check(self.ever.iter().any(|(_, one)| *one == head), || {
            format!("machine {m} answers with version {head:?}, never made")
        });
        self.check(!confirmed || self.was_newest(head, started), || {
            format!("machine {m} calls version {head:?} confirmed, which the main system does not name")
        });
        let starts_anew = confirmed && self.machines[m].answered_before == Some(last) && self.forgotten(last);
        self.check(head == last || head.version > last.version || starts_anew, || {
            format!("machine {m} goes back from version {last:?} to {head:?}")
        });
        if self.machines[m].answered_before == Some(head) {
            self.machines[m].answered_before = None;
        }
        let has_list = self.machines[m].process.as_ref().unwrap().catalogs.contains_key(&head.manifest);
        self.check(has_list || !self.machines[m].keep_reading, || {
            format!("machine {m} names version {head:?} without its list of files")
        });
        self.machines[m].goes_by = head;
        let newest = self.machines[m].answered;
        if head.version > newest.version || (starts_anew && newest == last) {
            self.machines[m].answered = head;
        }
        self.need_catalog(m, read, Stage::Catalog(head), head.manifest);
    }

    fn has_catalog(&mut self, m: usize, read: u64, stage: Stage) {
        let head = match stage {
            Stage::HeldFirst(head, confirmed) => return self.current(m, read, head, confirmed),
            Stage::Catalog(head) => head,
            _ => unreachable!(),
        };
        let catalog = self.machines[m].process.as_ref().unwrap().catalogs[&head.manifest].clone();
        let (What::Latest(path) | What::Version(_, path)) = self.reading(m, read).what.clone() else { unreachable!() };
        match catalog.find(&path) {
            Some(entry) => self.need_list(m, read, entry.list),
            None => {
                self.check(!self.contents[&head.manifest].contains_key(&path), || format!("{path} is missing"));
                self.end(m, read, End::NoSuch);
            }
        }
    }

    fn has_list(&mut self, m: usize, read: u64, list: Arc<FileList>) {
        let reading = self.reading(m, read);
        let by_path = !matches!(reading.what, What::Handed(_));
        (reading.stage, reading.list) = (Stage::Blocks, Some(list.clone()));
        if by_path && self.bucket.is_some() {
            self.machines[m].process.as_mut().unwrap().places.extend(list.blocks());
        }
        self.next_window(m, read);
    }

    fn next_window(&mut self, m: usize, read: u64) {
        let reading = self.reading(m, read);
        let list = reading.list.clone().unwrap();
        if reading.next == list.blocks().len() {
            return self.read_whole(m, read);
        }
        let upto = (reading.next + if reading.next == 0 { 1 } else { WINDOW }).min(list.blocks().len());
        let blobs = (reading.next..upto).map(|i| (list.blocks()[i], list.block_len(i))).collect();
        reading.next = upto;
        self.need(m, read, blobs);
    }

    fn read_whole(&mut self, m: usize, read: u64) {
        let reading = self.reading(m, read);
        let (what, got, version) = (reading.what.clone(), std::mem::take(&mut reading.got), reading.version);
        let right = match &what {
            What::Handed(tag) => self.handed[tag].clone(),
            What::Latest(path) | What::Version(_, path) => self.contents[&version.unwrap().0.manifest][path].clone(),
        };
        self.check(got == *right, || format!("machine {m} was given wrong bytes for {what:?}"));
        self.end(m, read, End::Read(version));
    }

    fn end(&mut self, m: usize, read: u64, end: End) {
        let read = self.machines[m].process.as_mut().unwrap().reads.remove(&read).unwrap();
        let took = self.now - read.started;
        self.say(|| format!("machine {m}: {:?} ends after {took}: {end:?}", read.what));
        // A published file can be had, unless the version is forgotten or
        // this machine could not reach the bucket.
        let machine = &self.machines[m];
        let version = match read.stage {
            Stage::HeldFirst(head, _) => Some(head),
            _ => read.version.map(|(head, _)| head),
        };
        let can_be_had = !matches!(read.what, What::Handed(_))
            && !version.is_some_and(|head| self.forgotten(head))
            && !(machine.no_bucket || read.started < machine.bucket_since);
        self.check(end != End::Nobody || !can_be_had, || format!("{:?} is said not to exist", read.what));
        self.ends.push((m, read.what, end, took));
    }

    /// The node has no version that it can name to this reader.
    fn names_none(&mut self, m: usize, read: u64, newest: Newest) {
        let started = self.reading(m, read).started;
        match newest.out {
            Some(out) if out.settled || self.now - started >= SILENCE => self.end(m, read, End::MainOut),
            Some(_) => {
                let run = self.machines[m].process.as_ref().unwrap().run;
                self.at(50 * MILLI, Event::AskAgain { machine: m, run, read });
            }
            None if newest.head.is_some() && newest.other.is_some() => {
                self.check(self.put_back, || {
                    format!("machine {m} says that the main system has gone back: {newest:?}")
                });
                self.end(m, read, End::MainBehind);
            }
            None => self.end(m, read, End::NoVersion),
        }
    }

    /// Does machine `m` hold the list of files of version `head`? One that
    /// is large for its cache may have been dropped.
    fn holds_on_to(&self, m: usize, head: Head) -> bool {
        let large = self.list_sizes[&head.manifest] > self.machines[m].budget / 4;
        large || self.machines[m].disk.size(&head.manifest).is_some()
    }

    /// Go on with a read.
    fn advance(&mut self, m: usize, read: u64, answer: Answer) {
        let keeps = self.machines[m].keep_reading;
        let process = self.machines[m].process.as_mut().unwrap();
        let Some(reading) = process.reads.get_mut(&read) else { return };
        match answer {
            Answer::Newest(newest) => {
                if let Some(head) = newest.head {
                    process.versions.insert(head.version, head.manifest);
                }
                reading.newest = Some(newest);
                match newest.to_name(keeps) {
                    Some((head, confirmed)) if keeps => {
                        self.check(confirmed || self.holds_on_to(m, head), || {
                            format!("machine {m} would name version {head:?} and does not hold its list of files")
                        });
                        self.need_catalog(m, read, Stage::HeldFirst(head, confirmed), head.manifest)
                    }
                    Some((head, confirmed)) => self.current(m, read, head, confirmed),
                    None => self.names_none(m, read, newest),
                }
            }
            Answer::Blobs(Err(Lost::CutOff { .. })) if matches!(reading.stage, Stage::HeldFirst(_, true)) => {
                self.ask_head(m, read)
            }
            // It had a list too large to hold on to, and nobody in reach has it.
            Answer::Blobs(Err(Lost::CutOff { .. } | Lost::Nobody(_)))
                if matches!(reading.stage, Stage::HeldFirst(_, false)) =>
            {
                let newest = reading.newest.unwrap();
                self.names_none(m, read, newest)
            }
            Answer::Blobs(Err(Lost::CutOff { .. })) => self.end(m, read, End::CutOff),
            Answer::Blobs(Err(Lost::Nobody(_))) => self.end(m, read, End::Nobody),
            Answer::Blobs(Err(Lost::Store)) => self.check(false, || "a store failed".into()),
            Answer::Blobs(Ok(blobs)) => match reading.stage {
                stage @ (Stage::HeldFirst(head, _) | Stage::Catalog(head)) => {
                    let catalog = Arc::new(Catalog::decode(&blobs[0]).unwrap());
                    process.catalogs.insert(head.manifest, catalog);
                    self.has_catalog(m, read, stage);
                }
                Stage::List => {
                    let list = Arc::new(FileList::decode(&blobs[0]).unwrap());
                    process.lists.insert(reading.tag, list.clone());
                    self.has_list(m, read, list);
                }
                Stage::Blocks => {
                    blobs.iter().for_each(|blob| reading.got.extend_from_slice(blob.bytes()));
                    let tag = reading.tag;
                    self.local(m, Local::Used(tag));
                    if self.machines[m].process.as_ref().unwrap().reads.contains_key(&read) {
                        self.next_window(m, read);
                    }
                }
                Stage::Head => unreachable!(),
            },
        }
    }

    /// A read of something, chosen at random.
    fn read_something(&mut self, m: usize) {
        let path = format!("f{}", self.rng.below(8));
        let newest = self.newest();
        let what = match self.rng.below(10) {
            0..=5 => What::Latest(path),
            6..=7 => What::Version(1 + self.rng.below(newest.version), path),
            _ => match self.handed.len() as u64 {
                0 => What::Latest(path),
                n => {
                    let nth = self.rng.below(n) as usize;
                    What::Handed(*self.handed.keys().nth(nth).unwrap())
                }
            },
        };
        self.read(m, what);
    }

    // ----------------------------------------------------------------- time

    fn run_for(&mut self, time: Micros) {
        let until = self.now + time;
        while let Some(((at, _), _)) = self.events.first_key_value() {
            if *at > until {
                break;
            }
            let ((at, _), event) = self.events.pop_first().unwrap();
            self.now = at;
            self.happen(event);
        }
        self.now = until;
        for (m, machine) in self.machines.iter().enumerate() {
            for read in machine.process.iter().flat_map(|p| p.reads.values()) {
                self.check(self.now - read.started < BOUND, || {
                    format!("machine {m}: {:?} is stuck in {:?} since {}", read.what, read.stage, read.started)
                });
            }
        }
    }

    fn happen(&mut self, event: Event) {
        let runs = |world: &World, m: usize, run: u64| world.machines[m].process.as_ref().is_some_and(|p| p.run == run);
        match event {
            Event::Deliver { from, to, machine, run, msg } => {
                if let Some(node) = self.node_at(machine, to).filter(|_| runs(self, machine, run)) {
                    self.call(machine, node, |node, net| node.on_message(from, msg, net));
                }
            }
            Event::Timer { machine, run, node, token } if runs(self, machine, run) => {
                self.call(machine, node, |node, net| node.on_timer(token, net));
            }
            Event::Tell { from, to } => {
                let now = self.now;
                let Some(writer) = self.writers.get_mut(&(from, to)).filter(|w| w.lost) else { return };
                (writer.lost, writer.told_at) = (false, Some(now));
                let machine = self.place[&from];
                let Some(run) = self.machines[machine].process.as_ref().map(|p| p.run) else { return };
                self.happen(Event::Unreachable { machine, run, node: from, peer: to });
            }
            Event::Unreachable { machine, run, node, peer } if runs(self, machine, run) => {
                let Some(node) = self.node_at(machine, node) else { return };
                self.say(|| format!("{node} cannot reach {peer}"));
                self.call(machine, node, |node, net| node.on_unreachable(peer, net));
            }
            Event::Settle { from, to, serial, give_up } => {
                if self.conn_is(from, to, serial) {
                    self.settle(from, to, give_up);
                }
            }
            Event::Noticed { from, to, serial } => {
                if self.conn_is(from, to, serial) {
                    let writer = self.writers.get_mut(&(from, to)).unwrap();
                    (writer.conn, writer.closed) = (None, true);
                    self.tell(from, to);
                }
            }
            Event::Keeper { machine, run } if runs(self, machine, run) => {
                self.keeper(machine);
                self.at(KEEPER_LOOKS, Event::Keeper { machine, run });
            }
            Event::AskAgain { machine, run, read } if runs(self, machine, run) => self.ask_head(machine, read),
            Event::Start { machine } if self.machines[machine].powered => self.start(machine),
            _ => {}
        }
    }

    fn conn_is(&self, from: NodeId, to: NodeId, serial: u64) -> bool {
        self.writers.get(&(from, to)).and_then(|w| w.conn.as_ref()).is_some_and(|c| c.serial == serial)
    }

    // ------------------------------------------------------------ mischief

    fn heal_links(&mut self, dead_for: Micros) {
        self.silent.clear();
        for m in 1..self.machines.len() {
            self.machines[m].group = 0;
            self.reach_bucket(m, true);
        }
        self.machines[MAIN].group = 0;
        self.links_changed(dead_for);
        self.say(|| "all links are fine again".into());
    }

    fn reach_bucket(&mut self, m: usize, reaches: bool) {
        if std::mem::replace(&mut self.machines[m].no_bucket, !reaches) == reaches {
            self.say(|| format!("machine {m} {} reach the bucket", if reaches { "can" } else { "cannot" }));
            // (It asks its neighbours for what it did not get.)
            self.machines[m].bucket_since = self.now + 10 * SECOND;
        }
    }

    fn split(&mut self, groups: usize, main_in: usize) {
        self.apart = if self.rng.below(3) == 0 { Link::Refused } else { Link::Silent };
        for m in 1..self.machines.len() {
            self.machines[m].group = self.rng.below(groups as u64) as usize;
        }
        self.machines[MAIN].group = main_in;
        self.say(|| format!("split: {:?}", self.machines.iter().map(|m| m.group).collect::<Vec<_>>()));
        self.links_changed(SECOND);
    }

    /// Something fails or is repaired. With `forgets`, the main system may be
    /// put back to an older state while it is out.
    fn mischief(&mut self, forgets: bool) {
        let machines = self.machines.len();
        let one = 1 + self.rng.below(machines as u64 - 1) as usize;
        if self.bucket.is_some() && self.rng.below(8) == 0 {
            return self.reach_bucket(one, self.machines[one].no_bucket);
        }
        match self.rng.below(20) {
            0..=2 => {
                let power = self.rng.below(3) == 0;
                self.crash(MAIN, power);
            }
            3..=5 => {
                if !self.main_runs() && forgets && self.rng.below(2) == 0 {
                    self.put_back();
                }
                if !self.main_runs() && self.rng.below(2) == 0 {
                    self.publish();
                }
                self.start(MAIN);
                self.links_changed(5 * SECOND);
            }
            6..=8 => {
                let power = self.rng.below(3) == 0;
                self.crash(one, power);
                // Some of what it held may be gone or damaged.
                if self.rng.below(3) == 0 {
                    let held = self.machines[one].disk.list();
                    for (name, _) in held.iter().filter(|_| self.rng.below(5) == 0) {
                        self.machines[one].disk.clone().remove(name);
                    }
                }
                let back = self.rng.below(15 * SECOND);
                self.at(back, Event::Start { machine: one });
                self.machines[one].powered = !power;
            }
            9..=11 => {
                // The link to the main system, or another one.
                let other = if self.rng.below(2) == 0 { MAIN } else { self.rng.below(machines as u64) as usize };
                if other != one {
                    self.silent.insert((one.min(other), one.max(other)));
                    self.say(|| format!("the link between {one} and {other} goes silent"));
                }
            }
            12..=13 => {
                let groups = 2 + self.rng.below(2) as usize;
                // (Sometimes the main system is with nobody.)
                let main_in = self.rng.below(groups as u64 + 1) as usize;
                self.split(groups, main_in);
            }
            14..=16 => self.heal_links(5 * SECOND),
            17..=18 => self.publish(),
            _ => {
                if self.machines[one].process.is_some() {
                    self.hand_over(one);
                }
            }
        }
    }

    // --------------------------------------------------------------- checks

    /// Start one read on every machine that runs, and see each end.
    fn all_read(&mut self, what: impl Fn(&mut World, usize) -> Option<What>) -> Vec<(usize, What, End, Micros)> {
        self.ends.clear();
        let mut started = 0;
        for m in 1..self.machines.len() {
            if self.machines[m].process.is_none() {
                continue;
            }
            if let Some(what) = what(self, m) {
                self.read(m, what);
                started += 1;
            }
        }
        for _ in 0..(BOUND / SECOND) {
            if self.ends.len() >= started {
                break;
            }
            self.run_for(SECOND);
        }
        let ends = std::mem::take(&mut self.ends);
        self.check(ends.len() == started, || format!("{} of {started} reads ended", ends.len()));
        ends
    }

    /// Whether `a` or `b` has ever heard of the other. If neither has, the
    /// main system went out before it could tell them.
    fn introduced(&self, a: usize, b: usize) -> bool {
        let knows = |a: usize, b: usize| {
            self.machines[a].process.as_ref().is_some_and(|p| p.book.values().any(|there| *there == b))
        };
        knows(a, b) || knows(b, a)
    }

    /// The machines in the same group as `m` that run, do not lie and are no
    /// strangers to it, `m` among them.
    fn company(&self, m: usize) -> Vec<usize> {
        let fine = |o: &usize| {
            *o == m || (self.link(m, *o) == Link::Fine && !self.machines[*o].lies && self.introduced(m, *o))
        };
        (1..self.machines.len()).filter(|o| self.machines[*o].process.is_some()).filter(fine).collect()
    }

    /// Is every blob of this file (and of `also`) held by one of `machines`?
    fn held(&self, machines: &[usize], bytes: &[u8], also: Option<Hash>) -> bool {
        let names = cut(bytes).1.iter().map(|b| b.name()).chain(also).collect::<Vec<_>>();
        names.iter().all(|name| machines.iter().any(|m| self.machines[*m].disk.size(name).is_some()))
    }

    /// The failures have stopped, the main system is out, and there has been
    /// time to notice.
    fn check_alone(&mut self) {
        let run: Vec<usize> = (1..self.machines.len()).filter(|m| self.machines[*m].process.is_some()).collect();
        for (a, b) in run.iter().flat_map(|b| run.iter().filter(move |a| *a < b).map(move |a| (*a, *b))) {
            self.pairs.0 += 1;
            self.pairs.1 += u64::from(!self.introduced(a, b));
        }
        for m in 1..self.machines.len() {
            if let Some(process) = &self.machines[m].process {
                self.check(process.report.lock().unwrap().cut_off, || format!("machine {m} has not noticed"));
            }
        }
        // Those that can reach each other agree. (But one that lies may only
        // just have let go of a newer list, and it takes until the next
        // greeting to go round.)
        let mut differ = self.versions_differ();
        for _ in 0..3 {
            if differ.is_some() {
                self.run_for(5 * SECOND);
                differ = self.versions_differ();
            }
        }
        // (One that went by a version that is forgotten since stays with it,
        // and one that was started again does not take it from the others.)
        self.check(differ.is_none() || self.put_back, || differ.clone().unwrap_or_default());
        // What one of them holds, all of them can read.
        let files: Vec<(What, Arc<Vec<u8>>)> =
            self.handed.iter().map(|(tag, bytes)| (What::Handed(*tag), bytes.clone())).collect();
        for (what, bytes) in files.into_iter().take(10) {
            let expected: Vec<usize> =
                (1..self.machines.len()).filter(|m| self.held(&self.company(*m), &bytes, None)).collect();
            self.all_can(&what, &expected);
        }
        for i in 0..8 {
            let path = format!("f{i}");
            // Which machines can read it in which version. (They may still
            // learn of a newer one from somebody who lies at other times.)
            let mut can = Vec::new();
            for m in (1..self.machines.len()).filter(|m| self.machines[*m].keep_reading) {
                let company = self.company(m);
                for (_, head) in &self.ever {
                    let bytes = self.contents[&head.manifest].get(&path);
                    if bytes.is_some_and(|bytes| self.held(&company, bytes, Some(head.manifest))) {
                        can.push((m, *head));
                    }
                }
            }
            for (m, what, end, took) in self.all_read(|_, _| Some(What::Latest(path.clone()))) {
                let version = self.machines[m].goes_by;
                let has_none = end == End::MainOut && (!self.has_a_version(m) || self.put_back);
                self.check(!can.contains(&(m, version)) || matches!(end, End::Read(_)) || has_none, || {
                    format!("machine {m} cannot read {what:?} in version {version:?}, which another one holds: {end:?} after {took}")
                });
            }
        }
    }

    /// Is there a version that machine `m` could go by while the main system
    /// is out? One that has gone by a version nobody here has the list of
    /// stays with that one.
    fn has_a_version(&self, m: usize) -> bool {
        let goes_by = self.machines[m].heads.lock().unwrap().first().map(|signed| signed.claimed().version);
        let mut heads = self.ever.iter().map(|(_, head)| head).filter(|head| Some(head.version) >= goes_by);
        heads.any(|head| self.company(m).iter().any(|o| self.machines[*o].disk.size(&head.manifest).is_some()))
    }

    /// Ask every machine for the newest version while the main system is
    /// out. Returns two that can reach each other and do not agree.
    fn versions_differ(&mut self) -> Option<String> {
        let ends = self.all_read(|_, _| Some(What::Latest("f0".into())));
        let mut newest: BTreeMap<usize, Head> = BTreeMap::new();
        for (m, what, end, took) in &ends {
            let keeps = self.machines[*m].keep_reading;
            self.check(*took <= 45 * SECOND, || format!("machine {m}: {what:?} took {took}"));
            match end {
                // (After the main system was put back, what others hold may
                // be what it does not take from them.)
                End::MainOut => {
                    let has_none = !self.has_a_version(*m) || self.put_back;
                    self.check(!keeps || has_none, || format!("machine {m} does not keep reading"));
                }
                End::NoVersion => self.check(false, || format!("machine {m} forgot its version")),
                End::Nobody if !self.machines[*m].no_bucket => {
                    self.check(false, || format!("machine {m} is sure while it is cut off"))
                }
                _ => self.check(keeps, || format!("machine {m} answers without the main system: {end:?}")),
            }
            newest.insert(*m, self.machines[*m].goes_by);
        }
        let honest = |m: &usize| self.machines[*m].keep_reading && !self.machines[*m].lies;
        for (m, version) in newest.iter().filter(|(m, _)| honest(m)) {
            for other in
                self.company(*m).iter().filter(|o| honest(o) && self.has_a_version(*m) && self.has_a_version(**o))
            {
                if newest[other] != *version {
                    return Some(format!(
                        "machines {m} and {other} answer with versions {version:?} and {:?}",
                        newest[other]
                    ));
                }
            }
        }
        None
    }

    fn all_can(&mut self, what: &What, expected: &[usize]) {
        self.say(|| format!("{what:?} should be readable on {expected:?}"));
        if self.trace {
            for (m, machine) in self.machines.iter().enumerate().skip(1) {
                let held: Vec<Hash> = machine.disk.list().into_iter().map(|(name, _)| name).collect();
                println!("   machine {m} (lies: {}) holds {held:?}", machine.lies);
            }
        }
        for (m, what, end, took) in self.all_read(|_, _| Some(what.clone())) {
            self.check(!expected.contains(&m) || matches!(end, End::Read(_)), || {
                format!("machine {m} cannot read {what:?}, which another one holds: {end:?} after {took}")
            });
        }
    }

    /// Nothing has failed since `healed`: then no reader waits for long, not
    /// even one that came before that.
    fn check_prompt(&self, healed: Micros, within: Micros) {
        for (m, machine) in self.machines.iter().enumerate() {
            for read in machine.process.iter().flat_map(|p| p.reads.values()) {
                let since = read.started.max(healed);
                // (A file comes in a few blocks per round trip.)
                let within = within + 30 * machine.far;
                self.check(self.now - since < within, || {
                    format!("machine {m}: {:?} waits in {:?} since {since}", read.what, read.stage)
                });
            }
        }
    }

    /// The first `machines` of them answer with what the main system says is
    /// the newest version.
    fn check_newest(&mut self, path: &str, machines: usize) {
        let newest = self.newest();
        for (m, what, end, took) in self.all_read(|_, m| (m <= machines).then(|| What::Latest(path.into()))) {
            let fine = end == End::Read(Some((newest, true))) || end == End::NoSuch;
            self.check(fine, || format!("machine {m}: {what:?} ends with {end:?} after {took}"));
        }
    }

    /// Some nodes go by a version the main system has forgotten. There are
    /// two ways out of that.
    fn agree_again(&mut self, by_starting_again: bool) {
        if by_starting_again {
            for m in 1..self.machines.len() {
                self.crash(m, false);
                self.start(m);
                self.run_for(10 * SECOND);
                // Those that have been, are not led astray by the others.
                self.check_newest("f0", m);
            }
            return;
        }
        let last = self.ever.iter().map(|(_, head)| head.version).max().unwrap();
        while self.newest().version <= last {
            self.publish();
            self.run_for(SECOND);
        }
    }

    /// Everything runs, every link is fine, and there has been time to find
    /// each other again.
    fn check_healed(&mut self) {
        for m in 1..self.machines.len() {
            let process = self.machines[m].process.as_ref();
            self.check(process.is_some(), || format!("machine {m} did not start"));
            let out = process.unwrap().report.lock().unwrap().cut_off;
            self.check(!out, || format!("machine {m} does not see that the main system is back"));
        }
        for i in 0..8 {
            self.check_newest(&format!("f{i}"), self.machines.len() - 1);
        }
        // The directory knows what each node holds. (Told in batches.)
        self.run_for(2 * SECOND);
        let directory = Arc::new(Mutex::new(Vec::new()));
        let mut names: BTreeSet<Hash> = BTreeSet::new();
        for machine in &self.machines[1..] {
            names.extend(machine.disk.list().into_iter().map(|(name, _)| name));
        }
        let names: Vec<Hash> = names.into_iter().collect();
        let mut coordinator = self.machines[MAIN].process.as_mut().unwrap().nodes.remove(&COORDINATOR).unwrap();
        for name in &names {
            let mut net = Ctx { me: COORDINATOR, now: self.now, places: BTreeSet::new(), actions: Vec::new() };
            coordinator.on_message(PUBLISHER, Message::WhoHas { names: vec![*name] }, &mut net);
            for action in net.actions {
                let Action::Send(_, Message::Sources { entries }) = action else { continue };
                directory.lock().unwrap().extend(entries.into_iter().map(|e| (e.name, e.replicas)));
            }
        }
        self.machines[MAIN].process.as_mut().unwrap().nodes.insert(COORDINATOR, coordinator);
        let directory = Arc::try_unwrap(directory).unwrap().into_inner().unwrap();
        for (name, replicas) in directory {
            let holders = (1..self.machines.len()).filter(|m| !self.machines[*m].lies);
            let holders = holders.filter(|m| self.machines[*m].disk.size(&name).is_some()).count();
            self.check(replicas as usize >= holders, || {
                format!("{holders} machines hold {name:?}, the directory knows of {replicas}")
            });
        }
        // And nobody goes on talking.
        self.run_for(5 * SECOND);
        let before = self.messages;
        self.run_for(20 * SECOND);
        let each = (self.messages - before) / (self.machines.len() as u64 - 1);
        self.check(each <= 12, || format!("{each} messages from each node in 20 quiet seconds"));
    }
}

fn brief(msg: &Message) -> String {
    match msg {
        Message::Blob { name, bytes } => format!("Blob {name:?} of {}", bytes.len()),
        Message::HeadIs { head } | Message::HeadAnnounce { head } => {
            format!("{} {}", msg.kind(), head.claimed().version)
        }
        Message::Welcome { head, .. } => format!("Welcome {}", head.claimed().version),
        Message::Holders { entries } => {
            format!("Holders {:?}", entries.iter().map(|e| (e.name, e.holders.len())).collect::<Vec<_>>())
        }
        Message::Have { names } => format!("Have {} names", names.len()),
        other => format!("{other:?}"),
    }
}

/// As `chorusdb node` sets up its node.
fn config(key: chorusdb_core::PublicKey, budget: u64, seed: u64) -> ClientConfig {
    let tuning = Tuning::sharing_fetches(budget);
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
        check_every: 10 * SECOND,
    }
}

/// How the reads of a run ended.
#[derive(Default, Debug)]
struct Tally(BTreeMap<&'static str, u64>, Micros);

impl Tally {
    fn add(&mut self, ends: &[(usize, What, End, Micros)]) {
        for (_, _, end, took) in ends {
            let kind = match end {
                End::Read(Some((_, false))) => "read, unconfirmed",
                End::Read(_) => "read",
                End::NoSuch => "no such file",
                End::MainOut => "main system out",
                End::MainBehind => "main system put back",
                End::CutOff => "nobody in reach has it",
                End::Nobody => "nobody has it",
                End::NoVersion => "no version yet",
                End::Crashed => "crashed meanwhile",
            };
            self.count(kind, 1);
            self.1 = self.1.max(*took);
        }
    }

    fn count(&mut self, what: &'static str, n: u64) {
        *self.0.entry(what).or_default() += n;
    }

    fn join(&mut self, other: Tally) {
        other.0.into_iter().for_each(|(what, n)| self.count(what, n));
        self.1 = self.1.max(other.1);
    }
}

/// One run: a time of failures, then quiet without the main system, then
/// everything healed.
fn storm(seed: u64) -> Tally {
    let mut pick = Rng::for_stream(seed, 1);
    let robots = 3 + pick.below(6) as usize;
    // One swarm in four leaves its files in a bucket, and in one in four the
    // main system may lose what it knew last.
    let bucket = pick.below(4) == 0;
    let forgets = pick.below(4) == 0;
    let small = pick.below(3) == 0;
    // Most of the small ones have long lists of files (up to 40 KB), so that
    // a node may not be able to hold on to one.
    let others = if small { Rng::for_stream(seed, 2).below(600).saturating_sub(200) } else { 0 };
    let mut world = World::new(seed, robots, bucket, others);
    for machine in &mut world.machines[1..] {
        machine.lies = pick.below(6) == 0;
        if small {
            // So little that files drive each other out.
            machine.budget = 40_000 + pick.below(60_000);
        }
    }
    world.run_for(2 * SECOND);
    let mut tally = Tally::default();
    for _ in 0..60 + pick.below(120) {
        if pick.below(3) == 0 {
            world.mischief(forgets);
        }
        for m in 1..=robots {
            if pick.below(3) == 0 {
                world.read_something(m);
            }
        }
        let pause = pick.below(1500 * MILLI);
        world.run_for(pause);
    }
    // Quiet, but the main system is out. (Machines without power stay off.)
    world.crash(MAIN, pick.below(2) == 0);
    world.links_changed(5 * SECOND);
    world.run_for(BOUND);
    tally.add(&std::mem::take(&mut world.ends));
    if !small {
        world.check_alone();
        tally.count("pairs of robots without the main system", world.pairs.0);
        tally.count("pairs that had never heard of each other", world.pairs.1);
    }
    // All is well again.
    if pick.below(2) == 0 {
        world.publish();
    }
    world.heal_links(5 * SECOND);
    for m in 0..=robots {
        world.start(m);
    }
    world.links_changed(5 * SECOND);
    let healed = world.now;
    let prompt = if world.machines.iter().any(|m| m.lies) { PROMPT_AMONG_LIARS } else { PROMPT };
    for i in 0..15 {
        for m in 1..=robots {
            world.read(m, What::Latest(format!("f{}", (i + m) % 8)));
        }
        world.run_for(SECOND);
        world.check_prompt(healed, prompt);
    }
    world.run_for(prompt);
    world.check_prompt(healed, prompt);
    tally.add(&std::mem::take(&mut world.ends));
    if !small {
        if world.put_back {
            tally.count("runs in which the main system was put back", 1);
            world.agree_again(pick.below(2) == 0);
            world.run_for(prompt);
        }
        world.check_healed();
    }
    tally
}

fn number(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.parse().ok()
}

#[test]
fn whatever_fails_readers_get_the_right_bytes_or_a_clear_no() {
    let seeds: Vec<u64> = match (number("CHORUSDB_CHAOS_SEED"), number("CHORUSDB_CHAOS_RUNS")) {
        (Some(seed), _) => vec![seed],
        (None, runs) => (1..=runs.unwrap_or(300)).collect(),
    };
    let (next, seeds) = (Mutex::new(seeds.clone().into_iter()), seeds.len());
    let all = Mutex::new(Tally::default());
    let failed = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(2, |n| n.get()) {
            scope.spawn(|| loop {
                let Some(seed) = next.lock().unwrap().next() else { return };
                match std::panic::catch_unwind(|| storm(seed)) {
                    Ok(tally) => all.lock().unwrap().join(tally),
                    Err(_) => failed.lock().unwrap().push(seed),
                }
            });
        }
    });
    let (all, failed) = (all.into_inner().unwrap(), failed.into_inner().unwrap());
    println!("{:?}, the longest took {} s", all.0, all.1 as f64 / 1e6);
    assert!(failed.is_empty(), "runs that found something: {failed:?}");
    if seeds > 1 {
        assert!(all.0["read"] > 0 && all.0["read, unconfirmed"] > 0 && all.0["main system put back"] > 0);
        let [pairs, strangers] =
            ["pairs of robots without the main system", "pairs that had never heard of each other"];
        assert!(all.0[strangers] * 100 <= all.0[pairs], "too many robots do not know of each other");
    }
}

/// Twenty robots lose the main system in the middle of a read, are split into
/// two groups that know different versions, are all started again, meet, and
/// get the main system back with a newer version. One of them lies.
#[test]
fn twenty_robots_split_and_meet_again_without_the_main_system() {
    const ROBOTS: usize = 20;
    const LIAR: usize = 4;
    for seed in number("CHORUSDB_CHAOS_SEED").map_or(1..=10, |seed| seed..=seed) {
        let mut world = World::new(seed, ROBOTS, false, 0);
        for machine in &mut world.machines[1..] {
            machine.keep_reading = true;
        }
        world.machines[LIAR].lies = true;
        let path = |i: usize| format!("f{i}");
        let version = |end: &End| match end {
            End::Read(Some((head, confirmed))) => Some((head.version, *confirmed)),
            _ => None,
        };
        // Files that both versions have, so that there is something to read.
        let (first, both): (u64, Vec<usize>) = loop {
            let of = |v: u64| world.contents[&world.made.lock().unwrap()[&v]].clone();
            let v = world.newest().version;
            let new = of(v);
            let old = if v > 1 { of(v - 1) } else { BTreeMap::new() };
            let both: Vec<usize> =
                (0..8).filter(|i| new.contains_key(&path(*i)) && old.contains_key(&path(*i))).collect();
            if both.len() >= 3 {
                break (v - 1, both);
            }
            world.publish();
            world.run_for(SECOND);
            world.check(world.newest().version == v + 1, || format!("version {} was not made", v + 1));
        };
        // Everybody reads one file of the newest version.
        world.run_for(5 * SECOND);
        for (m, what, end, _) in world.all_read(|_, m| Some(What::Latest(path(both[m % both.len()])))) {
            world
                .check(version(&end) == Some((first + 1, true)), || format!("machine {m}: {what:?} ends with {end:?}"));
        }
        // Half of them drive out of reach. Only the others see a newer one.
        let near = |m: usize| m.is_multiple_of(2);
        for (m, machine) in world.machines.iter_mut().enumerate() {
            machine.group = if near(m) { 0 } else { 1 };
        }
        world.links_changed(SECOND);
        // (They ask every ten seconds, even if nobody reads.)
        world.publish();
        world.run_for(15 * SECOND);
        let newest = world.newest().version;
        // The main system goes out while they read.
        for m in 1..=ROBOTS {
            world.read(m, What::Latest(path(both[(m / 2) % both.len()])));
        }
        world.run_for(3 * MILLI);
        world.crash(MAIN, seed % 2 == 0);
        world.links_changed(SECOND);
        world.run_for(20 * SECOND);
        // Every read has ended, and each group agrees on a version.
        for m in 1..=ROBOTS {
            let left = world.machines[m].process.as_ref().unwrap().reads.len();
            world.check(left == 0, || format!("machine {m} is still reading"));
        }
        for (m, what, end, took) in world.all_read(|_, m| Some(What::Latest(path(both[m % both.len()])))) {
            let expected = if near(m) { newest } else { newest - 1 };
            let fine = version(&end).is_none_or(|v| v == (expected, false)) && took <= 10 * SECOND;
            world.check(fine, || format!("machine {m}: {what:?} ends with {end:?} after {took}"));
            // Those that saw nothing new still hold what they read before.
            let fine = near(m) || m == LIAR || version(&end).is_some();
            world.check(fine, || format!("machine {m}: {what:?} ends with {end:?}"));
        }
        // Every one of them starts again, one after the other.
        for m in 1..=ROBOTS {
            world.crash(m, m % 3 == 0);
            world.machines[m].powered = true;
            world.at(m as u64 * 100 * MILLI, Event::Start { machine: m });
        }
        world.run_for(10 * SECOND);
        // They meet. Everybody moves up to the newest version that anybody
        // knows and holds the list of.
        for machine in &mut world.machines[1..] {
            machine.group = 1;
        }
        world.links_changed(SECOND);
        world.run_for(30 * SECOND);
        for file in &both {
            let what = What::Latest(path(*file));
            let manifest = world.made.lock().unwrap()[&newest];
            let bytes = world.contents[&manifest][&path(*file)].clone();
            let ends = world.all_read(|_, _| Some(what.clone()));
            let held = world.held(&world.company(1), &bytes, Some(manifest));
            for (m, what, end, took) in ends {
                let fine = if held { version(&end) == Some((newest, false)) } else { end == End::CutOff };
                world.check(fine && took <= 15 * SECOND, || {
                    format!("machine {m}: {what:?} (held: {held}) ends with {end:?} after {took}")
                });
            }
        }
        // While they wait, they do not flood each other.
        let before = world.messages;
        world.run_for(20 * SECOND);
        let each = (world.messages - before) / ROBOTS as u64;
        world.check(each <= 400, || format!("{each} messages from each robot in 20 quiet seconds"));
        println!("seed {seed}: {each} messages from each robot in 20 seconds without the main system");
        // The main system is back, with a newer version.
        world.publish();
        for machine in &mut world.machines[1..] {
            machine.group = 0;
        }
        world.machines[MAIN].powered = true;
        world.start(MAIN);
        world.links_changed(SECOND);
        world.run_for(10 * SECOND);
        world.check_healed();
    }
}
