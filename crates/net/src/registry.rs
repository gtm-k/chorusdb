//! Finding nodes that run as separate programs.
//!
//! Nodes name each other by [`NodeId`]. A transport needs a socket address.
//! A [`Book`] turns the one into the other.
//!
//! When every node runs in one program the addresses are known up front
//! ([`Fixed`]). When each runs as its own program, one of them keeps a
//! [`Registry`]: a node that starts tells the registry which port it
//! listens on and is given an id ([`Remote::join`]); a node that wants to
//! reach another asks the registry where it is ([`Book::lookup`] on a
//! [`Remote`]). The registry answers on the same port as the node that
//! hosts it (the coordinator, in ChorusDB).
//!
//! ## On the wire
//!
//! One request per connection. All integers are little-endian.
//!
//! * register: `"SWR1" | 1 | port: u16` is answered `1 | id: u32`, or `0`
//!   if no id is left.
//! * resolve: `"SWR1" | 2 | id: u32` is answered with an address: `0`
//!   (unknown), `4 | 4 bytes | port: u16` or `6 | 16 bytes | port: u16`.
//! * everyone: `"SWR1" | 4` is answered `count: u32`, then `count` times
//!   `id: u32 | address` (as above): the nodes that are there now, so that
//!   they can find each other while this registry cannot be reached
//!   ([`Remote::everyone`]).
//! * here: `"SWR1" | 5 | id: u32 | port: u16` says that node `id` can now
//!   be reached where this request came from, at that port. The answer is
//!   `1`, or `0` if that is not believed. Every node takes this request,
//!   not only the registry: that is how nodes that are cut off from the
//!   registry learn where the others are.
//! * note: `"SWR1" | 3` is answered `len: u16 | len bytes of UTF-8`: a
//!   short text the registry's host has for every node ([`Registry::noting`];
//!   `len` is 0 if it has none). A registry from before this request existed
//!   closes the connection instead, which the asker takes as "none".
//!
//! The address kept for a node is the one its register request came from,
//! with the port it named. A request that came over the loopback address
//! is kept as "this host" (the unspecified address), and whoever resolves
//! it puts in the address by which it reaches the registry itself. So a
//! node on the registry's own machine can be found from other machines.
//!
//! A program from before "everyone" and "here" existed closes the
//! connection instead of answering them. The asker takes that as "none".
//!
//! ## Without the registry
//!
//! A [`Remote`] remembers every address it has heard of, and asks the
//! registry again only to check one that failed. While the registry is out
//! ([`Remote::unless`]) it goes by what it remembers, and tells each node it
//! connects to where it listens itself. A node that has to start while the
//! registry is out gives itself an id ([`Remote::on_its_own`]) from a range
//! the registry never hands out from, at random, so that two of them do not
//! choose the same.
//!
//! ## What it does not do
//!
//! Anyone who can reach the port can register, and an id is never checked
//! again: whoever can reach a node can also say that some other node has
//! moved. What that can do is keep a node from being found. It cannot make
//! anyone accept wrong bytes. Nodes behind address translation cannot be
//! reached. An id is never given out twice, and the registry never forgets
//! an address.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::NodeId;

/// Opens a registry request.
pub const REGISTRY_MAGIC: &[u8; 4] = b"SWR1";

/// How long a registry request may take, each way.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// The same, when there is an address to go by if it is not answered.
const CHECK_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a node may take to hear where another one listens.
const HERE_TIMEOUT: Duration = Duration::from_secs(3);

const OP_REGISTER: u8 = 1;
const OP_RESOLVE: u8 = 2;
const OP_NOTE: u8 = 3;
const OP_EVERYONE: u8 = 4;
const OP_HERE: u8 = 5;

/// Ids from here up are ones nodes gave themselves because no registry
/// could be reached. A registry hands out only smaller ones.
pub const SELF_GIVEN: NodeId = 1 << 31;

/// Most nodes named in one answer to "everyone", and most a [`Remote`]
/// remembers.
pub const MAX_EVERYONE: usize = 1024;
/// A node the registry no longer names is remembered this long.
const REMEMBERED_FOR: u64 = 24 * 60 * 60;

/// Most bytes of a registry's note.
pub const MAX_NOTE_LEN: usize = 4096;

/// Where nodes listen.
pub trait Book: Send + Sync {
    /// The address node `id` listens on, if that can be found out now.
    fn lookup(&self, id: NodeId) -> Option<SocketAddr>;
    /// A connection to the address given for `id` failed. A book that
    /// remembers answers asks again next time.
    fn forget(&self, _id: NodeId) {}
    /// Node `id` has opened a connection to this one. A book that would have
    /// to ask for its address to answer it does so now: later the one to ask
    /// may be gone.
    fn meet(&self, _id: NodeId) {}
    /// This node has just connected to the one listening at `there`, and may
    /// want to say where it can be reached itself before it sends anything.
    /// `closed`: the node there closed the connection it had, which it does
    /// if it does not know where this one listens.
    fn introduce(&self, _there: SocketAddr, _closed: bool) {}
    /// Node `id` says that it listens on `addr`. Returns whether that is
    /// taken in.
    fn told(&self, _id: NodeId, _addr: SocketAddr) -> bool {
        false
    }
}

/// Addresses known up front: node `i` listens on the `i`-th.
pub struct Fixed(pub Vec<SocketAddr>);

impl Book for Fixed {
    fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
        self.0.get(id as usize).copied()
    }
}

type Saver = Box<dyn Fn(NodeId, SocketAddr) + Send + Sync>;
type Present = Box<dyn Fn() -> Vec<NodeId> + Send + Sync>;

struct Table {
    next: Option<NodeId>,
    addrs: BTreeMap<NodeId, SocketAddr>,
    /// The node that said last that it listens at an address. Others that
    /// did are earlier runs of it.
    latest: HashMap<SocketAddr, NodeId>,
}

/// The list of who listens where, kept by one node for all.
pub struct Registry {
    table: Mutex<Table>,
    saver: Option<Saver>,
    /// Which nodes are there now. `None`: not known.
    present: Option<Present>,
    /// The first id ever handed out. Smaller ones belong to nodes that were
    /// known from the start, and those do not move.
    first_free: NodeId,
    /// A short text for every node that asks. Empty: none.
    note: String,
}

impl Registry {
    /// A registry that already knows `known`, in the order in which they
    /// registered, and hands out ids from `first_free` upwards.
    ///
    /// Ensures: no id in `known` and no id below `first_free` is ever
    /// handed out by [`Registry::register`], nor any that nodes may give
    /// themselves ([`SELF_GIVEN`]).
    pub fn new(known: impl IntoIterator<Item = (NodeId, SocketAddr)>, first_free: NodeId) -> Registry {
        let known: Vec<(NodeId, SocketAddr)> = known.into_iter().collect();
        let addrs: BTreeMap<NodeId, SocketAddr> = known.iter().copied().collect();
        let latest = known.into_iter().map(|(id, addr)| (addr, id)).collect();
        let next = match addrs.range(..SELF_GIVEN).next_back() {
            Some((&last, _)) => (last + 1).max(first_free),
            None => first_free,
        };
        let next = (next < SELF_GIVEN).then_some(next);
        Registry {
            table: Mutex::new(Table { next, addrs, latest }),
            saver: None,
            present: None,
            first_free,
            note: String::new(),
        }
    }

    /// Name the nodes `present` returns to whoever asks for everyone, and
    /// the ones known from the start. (Without this: every node that ever
    /// registered.)
    pub fn naming(mut self, present: impl Fn() -> Vec<NodeId> + Send + Sync + 'static) -> Registry {
        self.present = Some(Box::new(present));
        self
    }

    /// Give `note` to every node that asks for it ([`note`]). What it
    /// means is up to the program: ChorusDB puts the web address a swarm's
    /// data is read from here.
    ///
    /// Requires: `note` is at most [`MAX_NOTE_LEN`] bytes (a longer one is
    /// not kept).
    pub fn noting(mut self, note: &str) -> Registry {
        if note.len() <= MAX_NOTE_LEN {
            self.note = note.to_string();
        }
        self
    }

    /// Call `saver` for every node registered or moved from now on (to keep
    /// the list across a restart: hand what was saved to [`Registry::new`],
    /// the latest address of each node last).
    pub fn saving(mut self, saver: impl Fn(NodeId, SocketAddr) + Send + Sync + 'static) -> Registry {
        self.saver = Some(Box::new(saver));
        self
    }

    /// Give the node listening on `addr` an id. `None`: no id is left.
    ///
    /// Ensures: the id was never returned before and is not one given to
    /// [`Registry::new`].
    pub fn register(&self, addr: SocketAddr) -> Option<NodeId> {
        let id = {
            let mut table = self.table.lock().unwrap();
            let mut id = table.next?;
            // (Some may be taken by nodes this registry had forgotten.)
            while id < SELF_GIVEN && table.addrs.contains_key(&id) {
                id += 1;
            }
            table.next = Some(id + 1).filter(|next| *next < SELF_GIVEN);
            if id == SELF_GIVEN {
                return None;
            }
            table.addrs.insert(id, addr);
            table.latest.insert(addr, id);
            id
        };
        if let Some(saver) = &self.saver {
            saver(id, addr);
        }
        Some(id)
    }

    /// Take in that node `id` now listens on `addr`.
    ///
    /// It need not be known here: the list may have been lost, or put back to
    /// an older state, while the node went on under the id it was given.
    ///
    /// Ensures: the nodes known from the start stay where they are. For one
    /// of them this returns false and changes nothing.
    pub fn moved(&self, id: NodeId, addr: SocketAddr) -> bool {
        let changed = {
            let mut table = self.table.lock().unwrap();
            if id < self.first_free {
                return false;
            }
            table.latest.insert(addr, id);
            table.addrs.insert(id, addr) != Some(addr)
        };
        if let Some(saver) = self.saver.as_ref().filter(|_| changed) {
            saver(id, addr);
        }
        true
    }

    /// Node `id` says over the network that it listens on `addr`.
    fn said(&self, id: NodeId, mut addr: SocketAddr) -> bool {
        if addr.ip().is_loopback() {
            addr.set_ip(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        }
        self.moved(id, addr)
    }

    /// The nodes that are there now and their addresses, as registered.
    ///
    /// Ensures: of the nodes known from the start all are named, and of the
    /// others one at each address, by its latest id: it may be there under an
    /// earlier one, too, until that is missed.
    fn everyone(&self) -> Vec<(NodeId, SocketAddr)> {
        let present = self.present.as_ref().map(|present| present());
        let table = self.table.lock().unwrap();
        let there = present.unwrap_or_else(|| table.addrs.keys().copied().collect());
        let named: BTreeSet<NodeId> = there
            .iter()
            .filter(|id| **id >= self.first_free)
            .filter_map(|id| table.latest.get(table.addrs.get(id)?).copied())
            .filter(|id| *id >= self.first_free)
            .collect();
        let fixed = table.addrs.range(..self.first_free).map(|(id, _)| *id);
        fixed.chain(named).take(MAX_EVERYONE).map(|id| (id, table.addrs[&id])).collect()
    }

    /// The address kept for `id`, exactly as it was registered.
    pub fn resolve(&self, id: NodeId) -> Option<SocketAddr> {
        self.table.lock().unwrap().addrs.get(&id).copied()
    }

    /// How many addresses are kept.
    pub fn len(&self) -> usize {
        self.table.lock().unwrap().addrs.len()
    }

    /// True if no address is kept.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Answer the one request on `stream`, whose opening
    /// [`REGISTRY_MAGIC`] has been read already.
    pub(crate) fn answer(&self, mut stream: &TcpStream) -> io::Result<()> {
        stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
        stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
        let mut op = [0u8; 1];
        stream.read_exact(&mut op)?;
        match op[0] {
            OP_REGISTER => {
                let mut port = [0u8; 2];
                stream.read_exact(&mut port)?;
                let mut ip = stream.peer_addr()?.ip().to_canonical();
                if ip.is_loopback() {
                    ip = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
                }
                let reply = match self.register(SocketAddr::new(ip, u16::from_le_bytes(port))) {
                    Some(id) => {
                        let mut reply = vec![1u8];
                        reply.extend_from_slice(&id.to_le_bytes());
                        reply
                    }
                    None => vec![0u8],
                };
                stream.write_all(&reply)
            }
            OP_RESOLVE => {
                let mut id = [0u8; 4];
                stream.read_exact(&mut id)?;
                let mut reply = Vec::with_capacity(19);
                match self.resolve(NodeId::from_le_bytes(id)) {
                    None => reply.push(0),
                    Some(addr) => put_addr(&mut reply, addr),
                }
                stream.write_all(&reply)
            }
            OP_EVERYONE => {
                let all = self.everyone();
                let mut reply = (all.len() as u32).to_le_bytes().to_vec();
                for (id, addr) in all {
                    reply.extend_from_slice(&id.to_le_bytes());
                    put_addr(&mut reply, addr);
                }
                stream.write_all(&reply)
            }
            OP_HERE => answer_here(stream, |id, addr| self.said(id, addr)),
            OP_NOTE => {
                let mut reply = (self.note.len() as u16).to_le_bytes().to_vec();
                reply.extend_from_slice(self.note.as_bytes());
                stream.write_all(&reply)
            }
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "unknown registry request")),
        }
    }
}

/// An address on the wire.
fn put_addr(out: &mut Vec<u8>, addr: SocketAddr) {
    match addr {
        SocketAddr::V4(a) => {
            out.push(4);
            out.extend_from_slice(&a.ip().octets());
        }
        SocketAddr::V6(a) => {
            out.push(6);
            out.extend_from_slice(&a.ip().octets());
        }
    }
    out.extend_from_slice(&addr.port().to_le_bytes());
}

fn read_addr(stream: &mut impl Read) -> io::Result<Option<SocketAddr>> {
    let mut kind = [0u8; 1];
    stream.read_exact(&mut kind)?;
    let ip = match kind[0] {
        0 => return Ok(None),
        4 => {
            let mut ip = [0u8; 4];
            stream.read_exact(&mut ip)?;
            IpAddr::V4(Ipv4Addr::from(ip))
        }
        6 => {
            let mut ip = [0u8; 16];
            stream.read_exact(&mut ip)?;
            IpAddr::V6(Ipv6Addr::from(ip))
        }
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "bad registry answer")),
    };
    let mut port = [0u8; 2];
    stream.read_exact(&mut port)?;
    Ok(Some(SocketAddr::new(ip, u16::from_le_bytes(port))))
}

/// Read the rest of a "here" request from `stream` and answer whether
/// `take` believes it. The address is the one the request came from: a node
/// can say which port it listens on, not which machine it is.
fn answer_here(mut stream: &TcpStream, take: impl FnOnce(NodeId, SocketAddr) -> bool) -> io::Result<()> {
    let mut said = [0u8; 6];
    stream.read_exact(&mut said)?;
    let id = NodeId::from_le_bytes(said[..4].try_into().expect("four bytes"));
    let port = u16::from_le_bytes(said[4..].try_into().expect("two bytes"));
    let ip = stream.peer_addr()?.ip().to_canonical();
    stream.write_all(&[u8::from(take(id, SocketAddr::new(ip, port)))])
}

/// Answer the one registry request a node that hosts no registry takes:
/// "here", from a node that says where it listens. The opening
/// [`REGISTRY_MAGIC`] has been read already.
pub(crate) fn hear(mut stream: &TcpStream, book: &dyn Book) -> io::Result<()> {
    stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
    stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
    let mut op = [0u8; 1];
    stream.read_exact(&mut op)?;
    match op[0] {
        OP_HERE => answer_here(stream, |id, addr| book.told(id, addr)),
        _ => Err(io::Error::new(io::ErrorKind::InvalidData, "no registry here")),
    }
}

/// The note of the registry at `registry` ([`Registry::noting`]).
///
/// Ensures: `Ok(None)` if it has none, or is a registry that does not know
/// this request (it closes the connection without an answer). `Err` if it
/// cannot be reached or its answer cannot be read.
pub fn note(registry: SocketAddr) -> io::Result<Option<String>> {
    let mut stream = request(registry, &[OP_NOTE])?;
    let mut len = [0u8; 2];
    match stream.read_exact(&mut len) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u16::from_le_bytes(len) as usize;
    if len == 0 {
        return Ok(None);
    }
    if len > MAX_NOTE_LEN {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad registry answer"));
    }
    let mut text = vec![0u8; len];
    stream.read_exact(&mut text)?;
    String::from_utf8(text).map(Some).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad registry answer"))
}

/// `addr`, with "this host" replaced by `host`.
fn placed(addr: SocketAddr, host: IpAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        SocketAddr::new(host, addr.port())
    } else {
        addr
    }
}

/// The book of the program that hosts the registry.
pub struct Local {
    registry: Arc<Registry>,
    host: IpAddr,
}

impl Local {
    /// Look nodes up in `registry` directly. `host` is the address by
    /// which this program reaches nodes on its own machine.
    pub fn new(registry: Arc<Registry>, host: IpAddr) -> Local {
        Local { registry, host }
    }
}

impl Book for Local {
    fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
        self.registry.resolve(id).map(|addr| placed(addr, self.host))
    }

    /// Another door of the program that hosts the registry: what is said at
    /// this one counts as said to the registry. A node that comes back may
    /// knock here first, and could not be answered otherwise.
    fn told(&self, id: NodeId, addr: SocketAddr) -> bool {
        self.registry.said(id, addr)
    }
}

/// What a [`Remote`] remembers of one node.
#[derive(Clone, Copy, Debug)]
struct Known {
    addr: SocketAddr,
    /// No connection to it has failed since it was heard of.
    sure: bool,
    /// The registry counts it among the nodes that are there.
    named: bool,
    /// When it was last heard of, in seconds since 1970.
    heard: u64,
}

/// A node a [`Remote`] remembers: its id, where it listens, and when that
/// was last heard, in seconds since 1970.
pub type Remembered = (NodeId, SocketAddr, u64);

/// The book of a node that found the registry over the network.
pub struct Remote {
    registry: SocketAddr,
    /// This node's own id and the port it listens on.
    me: (NodeId, u16),
    /// Nodes only the registry can say the address of.
    fixed: BTreeSet<NodeId>,
    known: Mutex<HashMap<NodeId, Known>>,
    out: Box<dyn Fn() -> bool + Send + Sync>,
}

fn request(registry: SocketAddr, bytes: &[u8]) -> io::Result<TcpStream> {
    request_within(REQUEST_TIMEOUT, registry, bytes)
}

fn request_within(timeout: Duration, registry: SocketAddr, bytes: &[u8]) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect_timeout(&registry, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let mut out = REGISTRY_MAGIC.to_vec();
    out.extend_from_slice(bytes);
    stream.write_all(&out)?;
    Ok(stream)
}

fn seconds_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs())
}

impl Remote {
    fn new(registry: SocketAddr, me: (NodeId, u16)) -> Remote {
        Remote { registry, me, fixed: BTreeSet::new(), known: Mutex::new(HashMap::new()), out: Box::new(|| false) }
    }

    /// Tell the registry at `registry` that this program listens on
    /// `port`, and learn the id it is known by from now on.
    pub fn join(registry: SocketAddr, port: u16) -> io::Result<(NodeId, Remote)> {
        let mut bytes = vec![OP_REGISTER];
        bytes.extend_from_slice(&port.to_le_bytes());
        let mut stream = request(registry, &bytes)?;
        let mut answer = [0u8; 1];
        stream.read_exact(&mut answer)?;
        if answer[0] != 1 {
            return Err(io::Error::other("the registry has no id left"));
        }
        let mut id = [0u8; 4];
        stream.read_exact(&mut id)?;
        let id = NodeId::from_le_bytes(id);
        Ok((id, Remote::new(registry, (id, port))))
    }

    /// A node that starts while no registry answers at `registry`. It takes
    /// its id from `chosen`, a random number, and tells the registry about
    /// it once that is back.
    ///
    /// Ensures: the id is at least [`SELF_GIVEN`].
    pub fn on_its_own(registry: SocketAddr, port: u16, chosen: u32) -> (NodeId, Remote) {
        let id = chosen | SELF_GIVEN;
        (id, Remote::new(registry, (id, port)))
    }

    /// While `out` says so, the registry cannot be reached: do not wait for
    /// it, and tell each node this one connects to where it listens.
    pub fn unless(mut self, out: impl Fn() -> bool + Send + Sync + 'static) -> Remote {
        self.out = Box::new(out);
        self
    }

    /// Believe nobody but the registry about where `ids` are.
    pub fn asking_only_the_registry_for(mut self, ids: impl IntoIterator<Item = NodeId>) -> Remote {
        self.fixed.extend(ids);
        self
    }

    /// Start with what an earlier run remembered. An address is checked
    /// with the registry before its first use, if that can be reached.
    pub fn remembering(self, nodes: impl IntoIterator<Item = Remembered>) -> Remote {
        {
            let mut known = self.known.lock().unwrap();
            for (id, addr, heard) in nodes {
                if id != self.me.0 {
                    known.insert(id, Known { addr, sure: false, named: false, heard });
                }
            }
        }
        self
    }

    /// Every node this one remembers, the last heard of first.
    pub fn remembered(&self) -> Vec<Remembered> {
        let known = self.known.lock().unwrap();
        let mut all: Vec<Remembered> = known.iter().map(|(id, k)| (*id, k.addr, k.heard)).collect();
        all.sort_unstable_by_key(|(id, _, heard)| (!self.fixed.contains(id), std::cmp::Reverse(*heard), *id));
        all
    }

    /// Ask the registry for every node that is there now, and remember
    /// them. Returns how many it named, or `None` if it is a registry from
    /// before this request existed.
    ///
    /// A node it no longer names is remembered for a day.
    pub fn everyone(&self) -> io::Result<Option<usize>> {
        let mut stream = io::BufReader::new(request(self.registry, &[OP_EVERYONE])?);
        let mut count = [0u8; 4];
        match stream.read_exact(&mut count) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        let count = u32::from_le_bytes(count) as usize;
        if count > MAX_EVERYONE {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad registry answer"));
        }
        let mut all = Vec::with_capacity(count);
        for _ in 0..count {
            let mut id = [0u8; 4];
            stream.read_exact(&mut id)?;
            if let Some(addr) = read_addr(&mut stream)? {
                all.push((NodeId::from_le_bytes(id), placed(addr, self.registry.ip())));
            }
        }
        self.known.lock().unwrap().values_mut().for_each(|k| k.named = false);
        for (id, addr) in &all {
            self.learn(*id, *addr, true);
        }
        let now = seconds_now();
        let mut known = self.known.lock().unwrap();
        known.retain(|_, k| k.heard + REMEMBERED_FOR >= now);
        Ok(Some(all.len()))
    }

    /// Node `id` was just said to listen on `addr`, by the registry or
    /// (not `named`) by itself.
    fn learn(&self, id: NodeId, addr: SocketAddr, named: bool) {
        let mut known = self.known.lock().unwrap();
        // Another node at that very address is an earlier run of this one.
        known.retain(|other, k| *other == id || k.addr != addr || self.fixed.contains(other));
        if id == self.me.0 {
            return;
        }
        known.insert(id, Known { addr, sure: true, named, heard: seconds_now() });
        if known.len() > MAX_EVERYONE {
            let oldest = known.iter().filter(|(id, _)| !self.fixed.contains(id)).min_by_key(|(_, k)| k.heard);
            if let Some(oldest) = oldest.map(|(id, _)| *id) {
                known.remove(&oldest);
            }
        }
    }

    fn ask(&self, id: NodeId, timeout: Duration) -> io::Result<Option<SocketAddr>> {
        let mut bytes = vec![OP_RESOLVE];
        bytes.extend_from_slice(&id.to_le_bytes());
        let addr = read_addr(&mut request_within(timeout, self.registry, &bytes)?)?;
        Ok(addr.map(|addr| placed(addr, self.registry.ip())))
    }
}

impl Book for Remote {
    /// The address is remembered, but checked with the registry before it is
    /// used again.
    fn forget(&self, id: NodeId) {
        if let Some(known) = self.known.lock().unwrap().get_mut(&id) {
            known.sure = false;
        }
    }

    /// Asks the registry the first time, and again after a connection to
    /// the address has failed. If the registry does not answer or does not
    /// know, what is remembered has to do.
    fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
        let known = self.known.lock().unwrap().get(&id).copied();
        if known.is_some_and(|k| k.sure) || (self.out)() {
            return known.map(|k| k.addr);
        }
        let timeout = if known.is_some() { CHECK_TIMEOUT } else { REQUEST_TIMEOUT };
        match self.ask(id, timeout) {
            Ok(Some(addr)) => {
                self.learn(id, addr, true);
                Some(addr)
            }
            _ => known.map(|k| k.addr),
        }
    }

    fn meet(&self, id: NodeId) {
        let known = self.known.lock().unwrap().contains_key(&id);
        if known || id == self.me.0 || (self.out)() {
            return;
        }
        if let Ok(Some(addr)) = self.ask(id, CHECK_TIMEOUT) {
            self.learn(id, addr, true);
        }
    }

    /// Only when the node there could not ask the registry: while that is
    /// out, if that did not name the node there when last asked who is there
    /// (it may be cut off from it), and if it `closed` the connection.
    fn introduce(&self, there: SocketAddr, closed: bool) {
        let unnamed = |known: &HashMap<NodeId, Known>| known.values().any(|k| k.addr == there && !k.named);
        if !closed && !(self.out)() && !unnamed(&self.known.lock().unwrap()) {
            return;
        }
        let mut bytes = vec![OP_HERE];
        bytes.extend_from_slice(&self.me.0.to_le_bytes());
        bytes.extend_from_slice(&self.me.1.to_le_bytes());
        // Waiting for the answer makes sure that the node there knows before
        // it is asked anything.
        if let Ok(mut stream) = request_within(HERE_TIMEOUT, there, &bytes) {
            let _ = stream.read_exact(&mut [0u8; 1]);
        }
    }

    /// While the registry can be reached, its word goes first.
    fn told(&self, id: NodeId, addr: SocketAddr) -> bool {
        if id == self.me.0 || self.fixed.contains(&id) {
            return false;
        }
        let registered = if (self.out)() { None } else { self.ask(id, CHECK_TIMEOUT).ok().flatten() };
        self.learn(id, registered.unwrap_or(addr), registered.is_some());
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ip: [u8; 4], port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip)), port)
    }

    #[test]
    fn ids_are_handed_out_once_and_never_below_the_first_free() {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let log = saved.clone();
        let r = Registry::new([(0, at([0, 0, 0, 0], 7401)), (1, at([0, 0, 0, 0], 7400))], 2)
            .saving(move |id, addr| log.lock().unwrap().push((id, addr)));
        assert_eq!(r.register(at([10, 0, 0, 5], 9000)), Some(2));
        assert_eq!(r.register(at([10, 0, 0, 6], 9000)), Some(3));
        assert_eq!(r.resolve(3), Some(at([10, 0, 0, 6], 9000)));
        assert_eq!(r.resolve(4), None);
        assert_eq!(r.len(), 4);
        assert_eq!(*saved.lock().unwrap(), vec![(2, at([10, 0, 0, 5], 9000)), (3, at([10, 0, 0, 6], 9000))]);

        // Restored from what was saved: ids continue after the last known.
        let again = Registry::new(saved.lock().unwrap().clone(), 2);
        assert_eq!(again.register(at([10, 0, 0, 7], 9000)), Some(4));
        // Nothing known: the first id is the first free one.
        assert_eq!(Registry::new([], 2).register(at([10, 0, 0, 7], 1)), Some(2));
        // No id left.
        let full = Registry::new([(SELF_GIVEN - 2, at([10, 0, 0, 7], 1))], 2);
        assert_eq!(full.register(at([10, 0, 0, 8], 1)), Some(SELF_GIVEN - 1));
        assert_eq!(full.register(at([10, 0, 0, 8], 1)), None);
        assert!(!full.is_empty());
        // An id some node gave itself does not use the others up.
        let mixed = Registry::new([(2, at([10, 0, 0, 7], 1)), (SELF_GIVEN + 9, at([10, 0, 0, 8], 1))], 2);
        assert_eq!(mixed.register(at([10, 0, 0, 9], 1)), Some(3));
    }

    #[test]
    fn a_node_can_move_but_not_take_the_place_of_one_known_from_the_start() {
        let saved = Arc::new(Mutex::new(Vec::new()));
        let log = saved.clone();
        let r = Registry::new([(0, at([0, 0, 0, 0], 7401)), (1, at([0, 0, 0, 0], 7400))], 2)
            .saving(move |id, addr| log.lock().unwrap().push((id, addr)));
        assert_eq!(r.register(at([10, 0, 0, 5], 9000)), Some(2));
        assert!(r.moved(2, at([10, 0, 0, 5], 9001)) && r.moved(2, at([10, 0, 0, 5], 9001)));
        assert!(r.moved(SELF_GIVEN + 7, at([10, 0, 0, 9], 9000)));
        assert!(!r.moved(1, at([10, 0, 0, 66], 1)), "the coordinator stays where it is");
        assert_eq!(r.resolve(1), Some(at([0, 0, 0, 0], 7400)));
        assert_eq!(r.resolve(2), Some(at([10, 0, 0, 5], 9001)));
        // Written down when it is news, once.
        assert_eq!(
            *saved.lock().unwrap(),
            [(2, at([10, 0, 0, 5], 9000)), (2, at([10, 0, 0, 5], 9001)), (SELF_GIVEN + 7, at([10, 0, 0, 9], 9000))]
        );
        // One whose line in the list was lost comes back, and keeps its id.
        assert!(r.moved(4, at([10, 0, 0, 6], 9000)));
        assert_eq!(r.resolve(4), Some(at([10, 0, 0, 6], 9000)));
        assert_eq!(r.register(at([10, 0, 0, 7], 9000)), Some(3));
        assert_eq!(r.register(at([10, 0, 0, 8], 9000)), Some(5));
        assert!(r.moved(SELF_GIVEN - 1, at([10, 0, 0, 6], 9001)) && r.moved(SELF_GIVEN - 2, at([10, 0, 0, 6], 9002)));
        let full = Registry::new([(SELF_GIVEN - 4, at([10, 0, 0, 7], 1))], 2);
        assert!(full.moved(SELF_GIVEN - 2, at([10, 0, 0, 6], 1)) && full.moved(SELF_GIVEN - 1, at([10, 0, 0, 6], 2)));
        assert_eq!(full.register(at([10, 0, 0, 8], 1)), Some(SELF_GIVEN - 3));
        assert_eq!(full.register(at([10, 0, 0, 8], 2)), None);
    }

    #[test]
    fn everyone_who_is_there_is_named_and_remembered_when_the_registry_is_gone() {
        let there = Arc::new(Mutex::new(vec![2, 4]));
        let now = there.clone();
        let registry = Registry::new([(0, at([0, 0, 0, 0], 7401)), (1, at([0, 0, 0, 0], 7400))], 2)
            .naming(move || now.lock().unwrap().clone());
        for port in 9002..9005 {
            registry.register(at([10, 0, 0, 5], port)).unwrap(); // 2, 3, 4
        }
        let (addr, thread) = answering(Arc::new(registry), 3);
        let out = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = out.clone();
        let (id, book) = Remote::join(addr, 9009).unwrap();
        let book = book
            .asking_only_the_registry_for([0, 1])
            .unless(move || flag.load(std::sync::atomic::Ordering::Relaxed))
            .remembering([(3, at([10, 0, 0, 5], 9003), 77)]);
        assert_eq!((id, book.everyone().unwrap()), (5, Some(4)));
        // The two that serve, "on this host", and the two that are there. The
        // third has not been heard of for a day (since 1970) and is dropped.
        let ids: Vec<NodeId> = book.remembered().iter().map(|(id, _, _)| *id).collect();
        assert_eq!(ids, [0, 1, 2, 4]);
        assert_eq!(book.lookup(0), Some(at([127, 0, 0, 1], 7401)));
        out.store(true, std::sync::atomic::Ordering::Relaxed);
        // A connection failed, and the registry is out: what is remembered
        // has to do. Nothing is asked (the third answer is still waiting).
        book.forget(4);
        assert_eq!(book.lookup(4), Some(at([10, 0, 0, 5], 9004)));
        assert_eq!(book.lookup(99), None);
        // It is back: the address is checked before it is used again.
        out.store(false, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(book.lookup(4), Some(at([10, 0, 0, 5], 9004)));
        thread.join().unwrap();
        // Gone for good, and not noticed yet: the same address still does.
        book.forget(4);
        assert_eq!(book.lookup(4), Some(at([10, 0, 0, 5], 9004)));
    }

    #[test]
    fn of_several_ids_at_one_address_the_last_to_register_is_named() {
        let addr = |port: u16| at([10, 0, 0, 5], port);
        // The coordinator has not missed the earlier runs yet. The order is
        // that of registering, not that of the ids.
        let (early, late) = (SELF_GIVEN + 9, SELF_GIVEN + 4);
        let known = [(early, addr(40)), (2, addr(50)), (0, addr(10)), (1, addr(11))];
        let registry = Registry::new(known, 2).naming(move || vec![2, 3, early]);
        assert_eq!(registry.everyone(), [(0, addr(10)), (1, addr(11)), (2, addr(50)), (early, addr(40))]);
        assert!(registry.moved(late, addr(40)));
        assert_eq!(registry.register(addr(50)), Some(3));
        assert_eq!(registry.everyone(), [(0, addr(10)), (1, addr(11)), (3, addr(50)), (late, addr(40))]);
        // One that is not where it was does not count there.
        assert!(registry.moved(3, addr(60)));
        assert_eq!(registry.everyone()[2..], [(3, addr(60)), (late, addr(40))]);
    }

    #[test]
    fn a_node_is_believed_about_itself_but_not_about_who_serves() {
        let (_, book) = Remote::on_its_own(at([127, 0, 0, 1], 1), 9009, 5);
        let book = book.asking_only_the_registry_for([0, 1]).remembering([(1, at([10, 0, 0, 1], 7400), 1)]);
        assert!(!book.told(1, at([10, 0, 0, 66], 7400)) && !book.told(SELF_GIVEN | 5, at([10, 0, 0, 66], 1)));
        assert!(book.told(7, at([10, 0, 0, 7], 9000)));
        assert_eq!(book.lookup(7), Some(at([10, 0, 0, 7], 9000)));
        // It started again and gave itself another id: one node, not two.
        assert!(book.told(SELF_GIVEN | 8, at([10, 0, 0, 7], 9000)));
        let ids: Vec<NodeId> = book.remembered().iter().map(|(id, _, _)| *id).collect();
        assert_eq!(ids, [1, SELF_GIVEN | 8]);
    }

    #[test]
    fn a_node_introduces_itself_only_where_it_may_not_be_known() {
        let door = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let there = door.local_addr().unwrap();
        let knocked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = knocked.clone();
        std::thread::spawn(move || {
            for _knock in door.incoming() {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst); // and hang up
            }
        });
        let registry = Registry::new([(0, at([0, 0, 0, 0], 7401)), (1, at([0, 0, 0, 0], 7400))], 2);
        registry.register(at([0, 0, 0, 0], there.port())).unwrap();
        let (addr, thread) = answering(Arc::new(registry), 2);
        let (_, book) = Remote::join(addr, 9009).unwrap();
        let knocks = |book: &Remote, closed: bool| {
            knocked.store(0, std::sync::atomic::Ordering::SeqCst);
            book.introduce(there, closed);
            knocked.load(std::sync::atomic::Ordering::SeqCst)
        };
        let book = book.remembering([(2, there, 77)]);
        assert_eq!(knocks(&book, false), 1, "the registry has not named that node");
        assert_eq!(book.everyone().unwrap(), Some(4));
        thread.join().unwrap();
        assert_eq!(knocks(&book, false), 0, "it has, and named this one there too");
        assert_eq!(knocks(&book, true), 1, "that node hung up");
        assert_eq!(knocks(&book.unless(|| true), false), 1, "the registry is out");
    }

    #[test]
    fn what_is_said_at_another_door_of_the_main_system_counts_too() {
        let registry = Arc::new(Registry::new([(0, at([0, 0, 0, 0], 7401)), (1, at([0, 0, 0, 0], 7400))], 2));
        let origin = Local::new(registry.clone(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        let node = SELF_GIVEN | 7;
        assert_eq!(origin.lookup(node), None);
        assert!(origin.told(node, at([127, 0, 0, 1], 9009)) && !origin.told(1, at([10, 0, 0, 66], 1)));
        assert_eq!(origin.lookup(node), Some(at([127, 0, 0, 1], 9009)));
        // For whoever asks from elsewhere it is "on this host".
        assert_eq!(registry.resolve(node), Some(at([0, 0, 0, 0], 9009)));
        assert!(origin.told(node, at([10, 0, 0, 7], 9009)));
        assert_eq!(registry.resolve(node), Some(at([10, 0, 0, 7], 9009)));
    }

    /// Answer `requests` registry requests on a port of this machine, as
    /// the transport does: read the opening bytes, then hand over.
    fn answering(registry: Arc<Registry>, requests: usize) -> (SocketAddr, std::thread::JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            for _ in 0..requests {
                let (mut stream, _) = listener.accept().unwrap();
                let mut magic = [0u8; 4];
                stream.read_exact(&mut magic).unwrap();
                assert_eq!(&magic, REGISTRY_MAGIC);
                let _ = registry.answer(&stream);
            }
        });
        (addr, thread)
    }

    #[test]
    fn a_note_reaches_whoever_asks_and_none_is_none() {
        let with = Arc::new(Registry::new([], 2).noting("http://files.example/data/"));
        let (addr, thread) = answering(with, 2);
        assert_eq!(note(addr).unwrap().as_deref(), Some("http://files.example/data/"));
        // The other requests still work beside it.
        let (id, _) = Remote::join(addr, 9000).unwrap();
        assert_eq!(id, 2);
        thread.join().unwrap();

        let without = Arc::new(Registry::new([], 2).noting(&"x".repeat(MAX_NOTE_LEN + 1)));
        let (addr, thread) = answering(without, 1);
        assert_eq!(note(addr).unwrap(), None, "a note that is too long is not kept");
        thread.join().unwrap();
    }

    #[test]
    fn a_registry_that_does_not_know_the_request_counts_as_no_note() {
        // An older registry: it reads the request and closes.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 5];
            stream.read_exact(&mut request).unwrap();
        });
        assert_eq!(note(addr).unwrap(), None);
        thread.join().unwrap();
        // Nobody there at all is an error, not "none".
        assert!(note(addr).is_err());
    }

    #[test]
    fn this_host_is_filled_in_by_whoever_looks() {
        let r = Arc::new(Registry::new([(1, at([0, 0, 0, 0], 7400)), (2, at([10, 0, 0, 9], 8000))], 3));
        let local = Local::new(r, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(local.lookup(1), Some(at([127, 0, 0, 1], 7400)));
        assert_eq!(local.lookup(2), Some(at([10, 0, 0, 9], 8000)));
        assert_eq!(local.lookup(3), None);
        assert_eq!(Fixed(vec![at([127, 0, 0, 1], 1)]).lookup(0), Some(at([127, 0, 0, 1], 1)));
        assert_eq!(Fixed(vec![]).lookup(0), None);
    }
}
