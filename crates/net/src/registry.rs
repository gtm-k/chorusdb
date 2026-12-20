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
//! ## What it does not do
//!
//! Anyone who can reach the port can register, and an id is never checked
//! again. Nodes behind address translation cannot be reached. An id is
//! never given out twice, and an address is never forgotten.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::NodeId;

/// Opens a registry request.
pub const REGISTRY_MAGIC: &[u8; 4] = b"SWR1";

/// How long a registry request may take, each way.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

const OP_REGISTER: u8 = 1;
const OP_RESOLVE: u8 = 2;
const OP_NOTE: u8 = 3;

/// Most bytes of a registry's note.
pub const MAX_NOTE_LEN: usize = 4096;

/// Where nodes listen.
pub trait Book: Send + Sync {
    /// The address node `id` listens on, if that can be found out now.
    fn lookup(&self, id: NodeId) -> Option<SocketAddr>;
    /// A connection to the address given for `id` failed. A book that
    /// remembers answers asks again next time.
    fn forget(&self, _id: NodeId) {}
}

/// Addresses known up front: node `i` listens on the `i`-th.
pub struct Fixed(pub Vec<SocketAddr>);

impl Book for Fixed {
    fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
        self.0.get(id as usize).copied()
    }
}

type Saver = Box<dyn Fn(NodeId, SocketAddr) + Send + Sync>;

struct Table {
    next: Option<NodeId>,
    addrs: BTreeMap<NodeId, SocketAddr>,
}

/// The list of who listens where, kept by one node for all.
pub struct Registry {
    table: Mutex<Table>,
    saver: Option<Saver>,
    /// A short text for every node that asks. Empty: none.
    note: String,
}

impl Registry {
    /// A registry that already knows `known` and hands out ids from
    /// `first_free` upwards.
    ///
    /// Ensures: no id in `known` and no id below `first_free` is ever
    /// handed out by [`Registry::register`].
    pub fn new(known: impl IntoIterator<Item = (NodeId, SocketAddr)>, first_free: NodeId) -> Registry {
        let addrs: BTreeMap<NodeId, SocketAddr> = known.into_iter().collect();
        let next = match addrs.keys().next_back() {
            Some(&last) => last.checked_add(1).map(|n| n.max(first_free)),
            None => Some(first_free),
        };
        Registry { table: Mutex::new(Table { next, addrs }), saver: None, note: String::new() }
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

    /// Call `saver` for every node registered from now on (to keep the
    /// list across a restart: hand what was saved to [`Registry::new`]).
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
            let id = table.next?;
            table.next = id.checked_add(1);
            table.addrs.insert(id, addr);
            id
        };
        if let Some(saver) = &self.saver {
            saver(id, addr);
        }
        Some(id)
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
                    Some(SocketAddr::V4(a)) => {
                        reply.push(4);
                        reply.extend_from_slice(&a.ip().octets());
                        reply.extend_from_slice(&a.port().to_le_bytes());
                    }
                    Some(SocketAddr::V6(a)) => {
                        reply.push(6);
                        reply.extend_from_slice(&a.ip().octets());
                        reply.extend_from_slice(&a.port().to_le_bytes());
                    }
                }
                stream.write_all(&reply)
            }
            OP_NOTE => {
                let mut reply = (self.note.len() as u16).to_le_bytes().to_vec();
                reply.extend_from_slice(self.note.as_bytes());
                stream.write_all(&reply)
            }
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "unknown registry request")),
        }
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
}

/// The book of a node that found the registry over the network.
pub struct Remote {
    registry: SocketAddr,
    known: Mutex<HashMap<NodeId, SocketAddr>>,
}

fn request(registry: SocketAddr, bytes: &[u8]) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect_timeout(&registry, REQUEST_TIMEOUT)?;
    stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
    stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
    let mut out = REGISTRY_MAGIC.to_vec();
    out.extend_from_slice(bytes);
    stream.write_all(&out)?;
    Ok(stream)
}

impl Remote {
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
        Ok((NodeId::from_le_bytes(id), Remote { registry, known: Mutex::new(HashMap::new()) }))
    }

    fn ask(&self, id: NodeId) -> io::Result<Option<SocketAddr>> {
        let mut bytes = vec![OP_RESOLVE];
        bytes.extend_from_slice(&id.to_le_bytes());
        let mut stream = request(self.registry, &bytes)?;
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
        Ok(Some(placed(SocketAddr::new(ip, u16::from_le_bytes(port)), self.registry.ip())))
    }
}

impl Book for Remote {
    fn forget(&self, id: NodeId) {
        self.known.lock().unwrap().remove(&id);
    }

    /// Asks the registry the first time and keeps the answer until a
    /// connection to it fails.
    fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
        if let Some(addr) = self.known.lock().unwrap().get(&id) {
            return Some(*addr);
        }
        let addr = self.ask(id).ok().flatten()?;
        self.known.lock().unwrap().insert(id, addr);
        Some(addr)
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
        let full = Registry::new([(u32::MAX, at([10, 0, 0, 7], 1))], 2);
        assert_eq!(full.register(at([10, 0, 0, 8], 1)), None);
        assert!(!full.is_empty());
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
