//! Real TCP: the same nodes, real sockets, real time.
//!
//! Built from the standard library only: per node one listening socket and
//! one event-loop thread, one reader thread per incoming connection and
//! one writer thread per active destination. A writer whose destination
//! has gone away is retired even if there is nothing more to send.
//!
//! A node runs behind an [`Endpoint`]. Several endpoints in one program
//! with addresses known up front make a [`TcpCluster`] (tests, and a whole
//! swarm on one machine). An endpoint on its own, with a [`Book`] that
//! asks a [`Registry`], is one node of a swarm of separate programs.
//!
//! ## On the wire
//!
//! A connection carries traffic in one direction. It opens with a hello,
//! `"SWT1" | sender id: u32`, followed by frames of `length: u32 | message`,
//! where `message` is [`Message::encode`]. All integers are little-endian.
//! (A connection that opens with `"SWR1"` is a request to the registry, if
//! the endpoint hosts one: see [`crate::registry`].)
//!
//! ## When a connection breaks
//!
//! A message that could not be written is tried once more on a new
//! connection. Whenever a connection to a node breaks, a node cannot be
//! reached, or the connection a node opened to this one closes, the node
//! here is told with [`Node::on_unreachable`]: messages on their way then
//! may be lost, and it is for the node to ask again.
//!
//! A link that goes dead without a word (a robot drives out of range, a
//! cable is pulled) breaks no connection. The node notices that nothing is
//! answered and says so ([`Net::reset`]): the next message goes out on a new
//! connection. The node at the other end sees a second connection from the
//! same node while the first is still open, takes the first for dead, and
//! with it the one it has been answering on.
//!
//! Before a node that cannot reach the registry sends its first message on
//! a connection, it says where it listens itself ([`Book::introduce`]), or
//! the other could not answer.
//!
//! ## What it does not do
//!
//! The sender id in the hello is taken on trust (every node is cooperative
//! in this prototype) and nothing is encrypted. Chunk bytes are still
//! verified against their names by the receiving node, exactly as on the
//! simulator.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::protocol::MAX_BLOB;
use crate::registry::{self, Book, Fixed, Registry, REGISTRY_MAGIC};
use crate::{LocalRequest, Message, Micros, Net, Node, NodeId, Work};

const HELLO_MAGIC: &[u8; 4] = b"SWT1";
/// Largest frame accepted: the largest blob plus room for the other fields.
const MAX_FRAME: usize = MAX_BLOB + 1024;
/// How long to wait for a connection to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// A write that makes no progress for this long has failed.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// After a failed connection, how long before the next attempt. Messages
/// for that node in between are dropped.
const RECONNECT_AFTER: Duration = Duration::from_millis(500);
/// The node is told at most this often that one peer cannot be reached. (And
/// it is told so late at most that a message to that peer was lost.)
const TELL_EVERY: Duration = Duration::from_secs(1);
/// Check for a departed peer when no more frames arrive for its writer.
const CHECK_IDLE_AFTER: Duration = Duration::from_secs(1);
/// How often a reader that hears nothing looks whether its connection has
/// been replaced by a newer one.
const CHECK_REPLACED_AFTER: Duration = Duration::from_secs(10);
/// A node that closed one connection and opened another may be seen to do
/// it in the other order. This much later both have been seen.
const CLOSING: Duration = Duration::from_millis(200);
/// How often at most a node whose address is not known is made to say it.
const ASK_WHERE_EVERY: Duration = Duration::from_secs(2);
/// An outgoing connection older than this is taken for dead with the
/// incoming one that was replaced. A newer one was opened since.
const FRESH: Duration = Duration::from_secs(2);
/// A connection that opened this recently is not given up because nothing
/// has been heard from the peer yet. Over a slow link it takes about six
/// round trips until an answer is there: this node says where it listens,
/// sends its message, and the peer does the same the other way.
const YOUNG: Duration = Duration::from_secs(15);
/// While a long message is coming in, the node is told this often.
const PROGRESS_EVERY: Duration = Duration::from_millis(500);

/// Message and byte counts of one node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TcpTraffic {
    /// Messages handed to the transport.
    pub sent_msgs: u64,
    /// Bytes written to sockets (frames, without the hello).
    pub sent_bytes: u64,
    /// Messages delivered to the node.
    pub recv_msgs: u64,
    /// Bytes read from sockets (frames, without the hello).
    pub recv_bytes: u64,
    /// Connections dropped because of a bad hello, an oversized frame or a
    /// message that did not decode, or that broke in the middle of a frame.
    pub bad_connections: u64,
    /// Messages that could not be sent (no connection could be made).
    pub send_failures: u64,
}

#[derive(Default)]
struct Counters {
    sent_msgs: AtomicU64,
    sent_bytes: AtomicU64,
    recv_msgs: AtomicU64,
    recv_bytes: AtomicU64,
    bad_connections: AtomicU64,
    send_failures: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> TcpTraffic {
        TcpTraffic {
            sent_msgs: self.sent_msgs.load(Ordering::Relaxed),
            sent_bytes: self.sent_bytes.load(Ordering::Relaxed),
            recv_msgs: self.recv_msgs.load(Ordering::Relaxed),
            recv_bytes: self.recv_bytes.load(Ordering::Relaxed),
            bad_connections: self.bad_connections.load(Ordering::Relaxed),
            send_failures: self.send_failures.load(Ordering::Relaxed),
        }
    }
}

/// A slow, distant link, for trying things out on one machine: everything
/// a node sends leaves `delay` late and at no more than `rate` bytes a
/// second in total, whoever it is for.
///
/// This is a stand-in, not a model of a real network: the delay is applied
/// on the sending side only (give a node twice the one-way time to make a
/// round trip to it cost what it should), and a frame is held back until
/// its last byte would have arrived and then written at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
    /// How long every frame is held before it is sent.
    pub delay: Duration,
    /// Most bytes sent per second, over all destinations. 0: no limit.
    pub rate: u64,
}

/// One node's [`Link`], shared by its writer threads.
struct Shaper {
    link: Link,
    /// When the link is next free.
    free_at: Mutex<Instant>,
}

impl Shaper {
    /// Wait until a frame of `len` bytes queued at `queued` would have
    /// arrived: it starts once the link is free, takes `len / rate` to pass,
    /// and lands `delay` after that.
    fn wait(&self, queued: Instant, len: usize) {
        let mut ready = queued;
        if self.link.rate > 0 {
            let mut free_at = self.free_at.lock().unwrap();
            let start = (*free_at).max(queued);
            *free_at = start + Duration::from_secs_f64(len as f64 / self.link.rate as f64);
            ready = *free_at;
        }
        ready += self.link.delay;
        let now = Instant::now();
        if ready > now {
            thread::sleep(ready - now);
        }
    }
}

enum Event {
    Message(NodeId, Message),
    Local(LocalRequest),
    Unreachable(NodeId),
    /// The peer has opened a new connection while the last one still seemed
    /// to be open: whatever was on its way on that one is lost.
    Replaced(NodeId),
    /// Part of a long message from this peer has arrived.
    Progress(NodeId),
    /// A disconnected writer (its peer, its serial number) has processed this
    /// many frames and is idle.
    Retire(NodeId, u64, u64),
    Stop,
}

/// A way to hand local requests to one running node (see
/// [`Node::on_local`]). Cheap to clone; usable from any thread.
#[derive(Clone)]
pub struct Door {
    queue: Sender<Event>,
}

impl Door {
    /// Queue `request` for the node. Returns false if the node has stopped.
    pub fn send(&self, request: LocalRequest) -> bool {
        self.queue.send(Event::Local(request)).is_ok()
    }
}

/// How one node is put on the network.
pub struct Setup {
    /// The node's id. Other nodes must find `listener`'s address under it.
    pub id: NodeId,
    /// Where the node listens. Already bound.
    pub listener: TcpListener,
    /// Where the other nodes are.
    pub book: Arc<dyn Book>,
    /// Slow down everything the node sends. `None`: as fast as it goes.
    pub link: Option<Link>,
    /// Answer registry requests on `listener` too.
    pub registry: Option<Arc<Registry>>,
}

/// One node, running on real sockets.
pub struct Endpoint {
    addr: SocketAddr,
    queue: Sender<Event>,
    node_thread: Option<JoinHandle<()>>,
    acceptor: Option<JoinHandle<()>>,
    counters: Arc<Counters>,
    stop: Arc<AtomicBool>,
}

/// Start `node` as set up.
///
/// Ensures: on success the node's `on_start` is called exactly once, on a
/// thread of its own, and connections to its listener are being accepted.
pub fn start(node: Box<dyn Node>, setup: Setup) -> io::Result<Endpoint> {
    start_at(node, setup, Instant::now())
}

fn start_at(node: Box<dyn Node>, setup: Setup, started: Instant) -> io::Result<Endpoint> {
    let addr = setup.listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let counters = Arc::new(Counters::default());
    let (queue, events) = mpsc::channel();

    let (listener, registry) = (setup.listener, setup.registry);
    let common = Arc::new(Common {
        queue: queue.clone(),
        counters: counters.clone(),
        registry,
        book: setup.book,
        latest: Mutex::default(),
        serial: AtomicU64::new(0),
        lines: Mutex::default(),
    });
    let (flag, shared) = (stop.clone(), common.clone());
    let acceptor = thread::spawn(move || accept_loop(listener, shared, flag));

    let net = TcpNet {
        shaper: setup.link.map(|link| Arc::new(Shaper { link, free_at: Mutex::new(Instant::now()) })),
        me: setup.id,
        started,
        common,
        outgoing: HashMap::new(),
        writers: 0,
        ending: Vec::new(),
        timers: BinaryHeap::new(),
        timer_seq: 0,
    };
    let node_thread = thread::spawn(move || node_loop(node, net, events));
    Ok(Endpoint { addr, queue, node_thread: Some(node_thread), acceptor: Some(acceptor), counters, stop })
}

impl Endpoint {
    /// The address the node listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// A door to the node.
    pub fn door(&self) -> Door {
        Door { queue: self.queue.clone() }
    }

    /// Traffic counters so far.
    pub fn traffic(&self) -> TcpTraffic {
        self.counters.snapshot()
    }

    /// Tell the node to stop. Does not wait.
    fn stop_node(&self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = self.queue.send(Event::Stop);
    }

    /// Wait for the node's thread. Its outgoing connections close.
    fn join_node(&mut self) {
        if let Some(t) = self.node_thread.take() {
            let _ = t.join();
        }
    }

    /// Stop accepting, close every incoming connection, wait for the
    /// threads that read them.
    fn close(&mut self) {
        // Wake the acceptor so that it sees the stop flag.
        let mut wake = self.addr;
        if wake.ip().is_unspecified() {
            wake.set_ip(match wake.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V6(_) => IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
            });
        }
        let _ = TcpStream::connect_timeout(&wake, CONNECT_TIMEOUT);
        if let Some(t) = self.acceptor.take() {
            let _ = t.join();
        }
    }

    /// Stop the node, close its connections and wait for its threads.
    /// Returns the final traffic counters.
    ///
    /// Ensures: no thread started for this endpoint is running on return.
    pub fn shutdown(mut self) -> TcpTraffic {
        self.stop_node();
        self.join_node();
        self.close();
        self.counters.snapshot()
    }
}

/// A set of nodes running in this program, on localhost TCP.
pub struct TcpCluster {
    addrs: Vec<SocketAddr>,
    endpoints: Vec<Endpoint>,
}

/// Start `nodes` on localhost. Node `i` gets id `i` and its own listening
/// port, chosen by the operating system.
///
/// Requires: nothing.
/// Ensures: on success every node's `on_start` is called exactly once, on its
/// own thread, after every listener is accepting connections.
pub fn spawn(nodes: Vec<Box<dyn Node>>) -> io::Result<TcpCluster> {
    let links = vec![None; nodes.len()];
    spawn_with_links(nodes, links)
}

/// As [`spawn`], with node `i` sending over `links[i]` (`None`: as fast as
/// the machine allows).
///
/// Requires: `links.len() == nodes.len()`.
pub fn spawn_with_links(nodes: Vec<Box<dyn Node>>, links: Vec<Option<Link>>) -> io::Result<TcpCluster> {
    if links.len() != nodes.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "one link per node"));
    }
    let mut listeners = Vec::with_capacity(nodes.len());
    let mut addrs = Vec::with_capacity(nodes.len());
    for _ in 0..nodes.len() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        addrs.push(listener.local_addr()?);
        listeners.push(listener);
    }
    let book: Arc<dyn Book> = Arc::new(Fixed(addrs.clone()));
    let started = Instant::now();
    let mut endpoints = Vec::with_capacity(nodes.len());
    for (id, ((node, listener), link)) in nodes.into_iter().zip(listeners).zip(links).enumerate() {
        let setup = Setup { id: id as NodeId, listener, book: book.clone(), link, registry: None };
        endpoints.push(start_at(node, setup, started)?);
    }
    Ok(TcpCluster { addrs, endpoints })
}

impl TcpCluster {
    /// The address each node listens on, by node id.
    pub fn addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }

    /// A door to node `id`, or `None` if there is no such node.
    pub fn door(&self, id: NodeId) -> Option<Door> {
        self.endpoints.get(id as usize).map(Endpoint::door)
    }

    /// Traffic counters so far, by node id.
    pub fn traffic(&self) -> Vec<TcpTraffic> {
        self.endpoints.iter().map(Endpoint::traffic).collect()
    }

    /// Stop every node, close every connection and wait for all threads.
    /// Returns the final traffic counters, by node id.
    ///
    /// Ensures: no thread started by [`spawn`] is running on return.
    pub fn shutdown(mut self) -> Vec<TcpTraffic> {
        // Every node is told to stop before any connection closes, so that
        // none of them acts on its neighbours going away.
        for e in &self.endpoints {
            e.stop_node();
        }
        for e in &mut self.endpoints {
            e.join_node();
        }
        for e in &mut self.endpoints {
            e.close();
        }
        self.endpoints.iter().map(Endpoint::traffic).collect()
    }
}

/// What the threads that read and write a node's connections share.
struct Common {
    /// The node's own queue.
    queue: Sender<Event>,
    counters: Arc<Counters>,
    registry: Option<Arc<Registry>>,
    book: Arc<dyn Book>,
    /// The connection each node opened last to this one, while it is open,
    /// and its serial number.
    latest: Mutex<HashMap<NodeId, (u64, Weak<TcpStream>)>>,
    serial: AtomicU64,
    /// Which writer has the connection to an address. A node that was started
    /// again is known under two ids for a moment. It must not get two
    /// connections: it would take the second to mean that the first is dead.
    lines: Mutex<HashMap<SocketAddr, (NodeId, Weak<Cut>)>>,
}

impl Common {
    /// A connection from `from` has opened. Returns its serial number.
    ///
    /// Ensures: if the last connection from `from` stays open beside it, the
    /// node has been told that it was replaced, before anything that comes
    /// in on the new one.
    fn opened(&self, from: NodeId, stream: &Arc<TcpStream>) -> u64 {
        let mine = self.serial.fetch_add(1, Ordering::Relaxed);
        let since = Instant::now();
        loop {
            let mut latest = self.latest.lock().unwrap();
            if !latest.contains_key(&from) || since.elapsed() >= CLOSING {
                if latest.insert(from, (mine, Arc::downgrade(stream))).is_some() {
                    let _ = self.queue.send(Event::Replaced(from));
                }
                return mine;
            }
            drop(latest);
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn replaced(&self, from: NodeId, mine: u64) -> bool {
        self.latest.lock().unwrap().get(&from).is_some_and(|(latest, _)| *latest != mine)
    }

    /// The connection `mine` from `from` has ended. The node is told, unless
    /// there is a newer one.
    fn ended(&self, from: NodeId, mine: u64) {
        let mut latest = self.latest.lock().unwrap();
        if latest.get(&from).is_none_or(|(latest, _)| *latest == mine) {
            latest.remove(&from);
            let _ = self.queue.send(Event::Unreachable(from));
        }
    }

    /// There is no address for `node`. If it has a connection to this one,
    /// close that: it will open another, and say where it listens
    /// ([`Book::introduce`]). Returns whether there was one.
    fn ask_where(&self, node: NodeId) -> bool {
        let stream = self.latest.lock().unwrap().get(&node).and_then(|(_, stream)| stream.upgrade());
        stream.is_some_and(|stream| stream.shutdown(Shutdown::Both).is_ok())
    }

    /// The writer that ends with `cut` has a connection to `addr`, where `to`
    /// is said to listen. If one for another id had one, that is closed.
    fn connected(&self, addr: SocketAddr, to: NodeId, cut: &Arc<Cut>) {
        let before = {
            let mut lines = self.lines.lock().unwrap();
            lines.retain(|_, (_, cut)| cut.strong_count() > 0);
            lines.insert(addr, (to, Arc::downgrade(cut)))
        };
        if let Some(other) = before.filter(|(id, _)| *id != to).and_then(|(_, cut)| cut.upgrade()) {
            other.hang_up();
        }
    }
}

fn accept_loop(listener: TcpListener, common: Arc<Common>, stop: Arc<AtomicBool>) {
    // Keep a way to wake blocked readers at shutdown without holding any
    // sockets open when the last batch of readers has finished.
    let mut readers: Vec<(JoinHandle<()>, Weak<TcpStream>)> = Vec::new();
    for stream in listener.incoming() {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let Ok(stream) = stream else {
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        readers.retain(|(thread, _)| !thread.is_finished());
        let stream = Arc::new(stream);
        let handle = Arc::downgrade(&stream);
        let common = common.clone();
        let thread = thread::spawn(move || {
            if read_loop(&stream, &common).is_err() {
                common.counters.bad_connections.fetch_add(1, Ordering::Relaxed);
            }
        });
        readers.push((thread, handle));
    }
    // A connection from a program that is still running would keep its
    // reader waiting for ever.
    for (thread, handle) in readers {
        if let Some(stream) = handle.upgrade() {
            let _ = stream.shutdown(Shutdown::Both);
        }
        let _ = thread.join();
    }
}

/// Serve one incoming connection until the peer closes it.
/// Returns an error for anything other than a clean close between frames.
fn read_loop(shared: &Arc<TcpStream>, common: &Common) -> io::Result<()> {
    let mut stream: &TcpStream = shared;
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
    let mut magic = [0u8; 4];
    match stream.read(&mut magic[..1])? {
        0 => return Ok(()), // connected and closed without a word (shutdown wake-up)
        _ => stream.read_exact(&mut magic[1..])?,
    }
    if &magic == REGISTRY_MAGIC {
        return match &common.registry {
            Some(registry) => registry.answer(stream),
            None => registry::hear(stream, common.book.as_ref()),
        };
    }
    if &magic != HELLO_MAGIC {
        return Err(bad("bad hello"));
    }
    let mut from = [0u8; 4];
    stream.read_exact(&mut from)?;
    let from = NodeId::from_le_bytes(from);
    let serial = common.opened(from, shared);
    common.book.meet(from);
    let result = Frames { stream, from, serial, common, told: Instant::now() }.read_all();
    // However it ended, that connection is gone.
    common.ended(from, serial);
    result
}

/// The frames of one incoming connection.
struct Frames<'a> {
    stream: &'a TcpStream,
    from: NodeId,
    serial: u64,
    common: &'a Common,
    /// When the node was last told that a long message is coming in.
    told: Instant,
}

impl Frames<'_> {
    /// Fill `buf`. Returns false if the connection ended before its first
    /// byte, or was replaced by a newer one.
    fn fill(&mut self, buf: &mut [u8]) -> io::Result<bool> {
        let mut have = 0;
        while have < buf.len() {
            let upto = buf.len().min(have + (64 << 10));
            match self.stream.read(&mut buf[have..upto]) {
                Ok(0) if have == 0 => return Ok(false),
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => have += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                // Nothing for a while. That is no fault, unless the peer has
                // long moved on to another connection.
                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
                    if self.common.replaced(self.from, self.serial) {
                        return Ok(false);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
            if have < buf.len() && self.told.elapsed() >= PROGRESS_EVERY {
                self.told = Instant::now();
                let _ = self.common.queue.send(Event::Progress(self.from));
            }
        }
        Ok(true)
    }

    fn read_all(mut self) -> io::Result<()> {
        let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        self.stream.set_read_timeout(Some(CHECK_REPLACED_AFTER))?;
        loop {
            let mut len = [0u8; 4];
            if !self.fill(&mut len)? {
                return Ok(());
            }
            let len = u32::from_le_bytes(len) as usize;
            if len > MAX_FRAME {
                return Err(bad("frame too large"));
            }
            let mut payload = vec![0u8; len];
            if !self.fill(&mut payload)? {
                let replaced = self.common.replaced(self.from, self.serial);
                return if replaced { Ok(()) } else { Err(io::ErrorKind::UnexpectedEof.into()) };
            }
            let msg = Message::decode(&payload).map_err(|_| bad("message does not decode"))?;
            let counters = &self.common.counters;
            counters.recv_msgs.fetch_add(1, Ordering::Relaxed);
            counters.recv_bytes.fetch_add(4 + len as u64, Ordering::Relaxed);
            if self.common.queue.send(Event::Message(self.from, msg)).is_err() {
                return Ok(()); // the node has stopped
            }
        }
    }
}

/// Whether the other end of an outgoing connection is still there.
///
/// Nothing is ever sent back on such a connection, so anything to read on
/// it is the news that it closed. Without this check the first message
/// written after the other program stopped would seem to have been sent.
fn still_open(stream: &mut TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return false;
    }
    let quiet = matches!(stream.read(&mut [0u8; 1]), Err(e) if e.kind() == io::ErrorKind::WouldBlock);
    quiet && stream.set_nonblocking(false).is_ok()
}

/// Everything a writer thread needs.
struct Writer {
    me: NodeId,
    to: NodeId,
    /// Tells this writer from earlier ones to the same node.
    serial: u64,
    common: Arc<Common>,
    shaper: Option<Arc<Shaper>>,
    cut: Arc<Cut>,
}

/// A way to end a writer at once, whatever it is waiting for.
#[derive(Default)]
struct Cut {
    done: AtomicBool,
    /// The connection that is open, and since when.
    stream: Mutex<Option<(TcpStream, Instant)>>,
}

impl Cut {
    /// Ensures: the writer sends no frame it has not begun to send, and
    /// ends as soon as a connection it is just opening has opened or failed.
    fn now(&self) {
        let stream = self.stream.lock().unwrap();
        self.done.store(true, Ordering::SeqCst);
        if let Some((stream, _)) = stream.as_ref() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn is_done(&self) -> bool {
        self.done.load(Ordering::SeqCst)
    }

    /// Close the connection. The writer finds out, and tells the node.
    fn hang_up(&self) {
        if let Some((stream, _)) = self.stream.lock().unwrap().as_ref() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Has a connection been open for so long that an answer would have
    /// come by now? (One that is only being opened fails by itself.)
    fn had_time(&self) -> bool {
        self.stream.lock().unwrap().as_ref().is_some_and(|(_, since)| since.elapsed() >= YOUNG)
    }
}

impl Writer {
    /// `closed`: the node there closed the last connection, perhaps because
    /// it does not know where this one listens.
    fn connect(&self, closed: bool, asked: &mut Option<Instant>) -> Option<TcpStream> {
        let book = &self.common.book;
        let Some(addr) = book.lookup(self.to) else {
            if asked.is_none_or(|at| at.elapsed() >= ASK_WHERE_EVERY) && self.common.ask_where(self.to) {
                *asked = Some(Instant::now());
            }
            return None;
        };
        let Ok(mut stream) = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) else {
            // Perhaps it listens somewhere else now.
            book.forget(self.to);
            return None;
        };
        stream.set_nodelay(true).ok()?;
        stream.set_write_timeout(Some(WRITE_TIMEOUT)).ok()?;
        self.common.connected(addr, self.to, &self.cut);
        book.introduce(addr, closed);
        {
            let mut held = self.cut.stream.lock().unwrap();
            if self.cut.is_done() {
                return None;
            }
            *held = Some((stream.try_clone().ok()?, Instant::now()));
        }
        let mut hello = HELLO_MAGIC.to_vec();
        hello.extend_from_slice(&self.me.to_le_bytes());
        stream.write_all(&hello).ok()?;
        Some(stream)
    }

    /// Send queued frames to one destination, in order.
    fn run(self, frames: Receiver<(Instant, Vec<u8>)>) {
        let mut stream: Option<TcpStream> = None;
        let mut no_connect_before: Option<Instant> = None;
        let mut told: Option<Instant> = None;
        // Frames have been lost that the node has not been told of yet.
        let mut lost = false;
        // The last connection was closed at the other end.
        let mut closed = false;
        let mut asked_where: Option<Instant> = None;
        let mut received = 0;
        loop {
            let tell_in = told.map_or(Duration::ZERO, |at| TELL_EVERY.saturating_sub(at.elapsed()));
            if lost && tell_in.is_zero() && !self.cut.is_done() {
                (told, lost) = (Some(Instant::now()), false);
                let _ = self.common.queue.send(Event::Unreachable(self.to));
            }
            let (queued, frame) = match frames.recv_timeout(if lost { tell_in } else { CHECK_IDLE_AFTER }) {
                Ok(frame) => frame,
                Err(RecvTimeoutError::Disconnected) => break,
                Err(RecvTimeoutError::Timeout) if lost => continue,
                Err(RecvTimeoutError::Timeout) => {
                    if stream.as_mut().is_some_and(still_open) {
                        continue;
                    }
                    if stream.take().is_some() {
                        self.cut.stream.lock().unwrap().take();
                        (lost, closed) = (true, true);
                        continue;
                    }
                    // Only the node may close this queue. A new frame could
                    // arrive between the timeout and the retirement request.
                    let _ = self.common.queue.send(Event::Retire(self.to, self.serial, received));
                    let Ok(frame) = frames.recv() else { break };
                    frame
                }
            };
            if self.cut.is_done() {
                break;
            }
            received += 1;
            if let Some(shaper) = &self.shaper {
                shaper.wait(queued, frame.len());
            }
            let mut sent = false;
            if let Some(s) = stream.as_mut() {
                if still_open(s) && s.write_all(&frame).is_ok() {
                    sent = true;
                } else {
                    // Earlier frames may not have arrived either.
                    stream = None;
                    self.cut.stream.lock().unwrap().take();
                    (lost, closed) = (true, true);
                }
            }
            if !sent && no_connect_before.is_none_or(|at| Instant::now() >= at) {
                stream = self.connect(closed, &mut asked_where).filter(|mut s| s.write_all(&frame).is_ok());
                sent = stream.is_some();
                closed &= !sent;
                no_connect_before = (!sent).then(|| Instant::now() + RECONNECT_AFTER);
            }
            if sent {
                self.common.counters.sent_bytes.fetch_add(frame.len() as u64, Ordering::Relaxed);
            } else {
                self.common.counters.send_failures.fetch_add(1, Ordering::Relaxed);
                lost = true;
            }
        }
    }
}

struct Outgoing {
    queue: Sender<(Instant, Vec<u8>)>,
    thread: JoinHandle<()>,
    serial: u64,
    queued: u64,
    since: Instant,
    cut: Arc<Cut>,
}

impl Outgoing {
    fn close(self) {
        drop(self.queue);
        let _ = self.thread.join();
    }
}

struct TcpNet {
    me: NodeId,
    started: Instant,
    common: Arc<Common>,
    outgoing: HashMap<NodeId, Outgoing>,
    /// Writers started so far.
    writers: u64,
    /// Writers told to end that may not have ended yet.
    ending: Vec<JoinHandle<()>>,
    shaper: Option<Arc<Shaper>>,
    /// (when, order set, token), earliest first.
    timers: BinaryHeap<Reverse<(Instant, u64, u64)>>,
    timer_seq: u64,
}

impl Net for TcpNet {
    fn me(&self) -> NodeId {
        self.me
    }

    fn now(&self) -> Micros {
        self.started.elapsed().as_micros() as Micros
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.common.counters.sent_msgs.fetch_add(1, Ordering::Relaxed);
        if to == self.me {
            let _ = self.common.queue.send(Event::Message(self.me, msg));
            return;
        }
        let payload = msg.encode();
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        let outgoing = self.outgoing.entry(to).or_insert_with(|| {
            let (tx, rx) = mpsc::channel();
            let cut = Arc::new(Cut::default());
            self.writers += 1;
            let serial = self.writers;
            let (common, shaper) = (self.common.clone(), self.shaper.clone());
            let writer = Writer { me: self.me, to, serial, common, shaper, cut: cut.clone() };
            let thread = thread::spawn(move || writer.run(rx));
            Outgoing { queue: tx, thread, serial, queued: 0, since: Instant::now(), cut }
        });
        if outgoing.queue.send((Instant::now(), frame)).is_ok() {
            outgoing.queued += 1;
        } else {
            self.common.counters.send_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn set_timer(&mut self, after: Micros, token: u64) {
        self.timer_seq += 1;
        self.timers.push(Reverse((Instant::now() + Duration::from_micros(after), self.timer_seq, token)));
    }

    fn cpu_time(&self, _work: Work) -> Micros {
        0 // the work already took real time
    }

    fn reset(&mut self, peer: NodeId) {
        if self.outgoing.get(&peer).is_some_and(|writer| writer.cut.had_time()) {
            self.hang_up(peer);
        }
    }
}

impl TcpNet {
    /// Give up the connection to `peer`, with all that waits to be sent.
    fn hang_up(&mut self, peer: NodeId) {
        self.ending.retain(|thread| !thread.is_finished());
        if let Some(writer) = self.outgoing.remove(&peer) {
            writer.cut.now();
            drop(writer.queue);
            self.ending.push(writer.thread);
            self.common.book.forget(peer);
        }
    }
}

fn node_loop(mut node: Box<dyn Node>, mut net: TcpNet, events: Receiver<Event>) {
    node.on_start(&mut net);
    loop {
        // Fire the timers that are due now (not ones they set in turn, so a
        // node that keeps re-arming a zero timer cannot starve its inbox).
        let now = Instant::now();
        let mut due = Vec::new();
        while let Some(&Reverse((at, _, token))) = net.timers.peek() {
            if at > now {
                break;
            }
            net.timers.pop();
            due.push(token);
        }
        for token in due {
            node.on_timer(token, &mut net);
        }

        let event = match net.timers.peek() {
            Some(&Reverse((at, _, _))) => match events.recv_timeout(at.saturating_duration_since(Instant::now())) {
                Ok(event) => Some(event),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => break,
            },
            None => match events.recv() {
                Ok(event) => Some(event),
                Err(_) => break,
            },
        };
        match event {
            Some(Event::Message(from, msg)) => node.on_message(from, msg, &mut net),
            Some(Event::Local(request)) => node.on_local(request, &mut net),
            Some(Event::Unreachable(peer)) => node.on_unreachable(peer, &mut net),
            Some(Event::Replaced(peer)) => {
                // Answers would go into the same dead link.
                if net.outgoing.get(&peer).is_some_and(|w| w.since.elapsed() >= FRESH) {
                    net.hang_up(peer);
                }
                node.on_unreachable(peer, &mut net);
            }
            Some(Event::Progress(peer)) => node.on_progress(peer, &mut net),
            Some(Event::Retire(peer, serial, received)) => {
                // If another frame was queued, the same writer must handle
                // it and any following frames in order. Otherwise the
                // writer is waiting on an empty queue and can exit now.
                if net.outgoing.get(&peer).is_some_and(|w| w.serial == serial && w.queued == received) {
                    net.outgoing.remove(&peer).unwrap().close();
                    net.common.book.forget(peer);
                }
            }
            Some(Event::Stop) => break,
            None => {}
        }
    }
    // Closing the queues ends the writer threads, which closes the sockets.
    for writer in net.outgoing.into_values() {
        writer.close();
    }
    for thread in net.ending {
        let _ = thread.join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_core::Hash;

    type Log = Arc<Mutex<Vec<String>>>;

    /// Node 0 asks node 1 for three blobs, one after another, then sets a
    /// timer and records that it fired.
    struct Asker {
        log: Log,
        left: u32,
    }
    struct Server;

    fn name(i: u32) -> Hash {
        Hash::of(&i.to_le_bytes())
    }

    impl Node for Asker {
        fn on_start(&mut self, net: &mut dyn Net) {
            net.send(1, Message::Get { name: name(self.left) });
        }
        fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
            if let Message::Blob { name: n, bytes } = msg {
                self.log.lock().unwrap().push(format!("blob {} from {from}: {} bytes", self.left, bytes.len()));
                assert_eq!(n, name(self.left));
                assert!(bytes.iter().all(|&b| b == self.left as u8));
                self.left -= 1;
                if self.left > 0 {
                    net.send(1, Message::Get { name: name(self.left) });
                } else {
                    net.set_timer(2_000, 77);
                }
            }
        }
        fn on_timer(&mut self, token: u64, net: &mut dyn Net) {
            self.log.lock().unwrap().push(format!("timer {token} at node {}", net.me()));
        }
    }

    impl Node for Server {
        fn on_start(&mut self, _net: &mut dyn Net) {}
        fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
            if let Message::Get { name: n } = msg {
                let i = (1..=3).find(|&i| name(i) == n).expect("known name");
                // 300 KB, 600 KB, 900 KB: larger than any socket buffer.
                let bytes: Arc<[u8]> = vec![i as u8; i as usize * 300_000].into();
                net.send(from, Message::Blob { name: n, bytes });
            }
        }
        fn on_timer(&mut self, _token: u64, _net: &mut dyn Net) {}
    }

    fn wait_for(log: &Log, lines: usize) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while log.lock().unwrap().len() < lines {
            assert!(Instant::now() < deadline, "timed out; log so far: {:?}", log.lock().unwrap());
            thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn a_slow_link_delays_and_paces_what_a_node_sends() {
        // The server's 1.8 MB of answers leave 50 ms late each and at
        // 3 MB a second: at least 3 * 50 ms + 1.8 / 3 s = 0.75 s in all.
        let log: Log = Arc::new(Mutex::new(Vec::new()));
        let link = Link { delay: Duration::from_millis(50), rate: 3_000_000 };
        let started = Instant::now();
        let cluster = spawn_with_links(
            vec![Box::new(Asker { log: log.clone(), left: 3 }), Box::new(Server)],
            vec![None, Some(link)],
        )
        .unwrap();
        wait_for(&log, 4);
        let took = started.elapsed();
        cluster.shutdown();
        assert!(took >= Duration::from_millis(750), "too fast for the link: {took:?}");
        assert!(took < Duration::from_secs(5), "far too slow: {took:?}");
        assert!(spawn_with_links(vec![Box::new(Server)], vec![]).is_err());
    }

    #[test]
    fn messages_timers_and_shutdown_work_over_real_sockets() {
        let log: Log = Arc::new(Mutex::new(Vec::new()));
        let cluster = spawn(vec![Box::new(Asker { log: log.clone(), left: 3 }), Box::new(Server)]).unwrap();
        assert_eq!(cluster.addrs().len(), 2);
        wait_for(&log, 4);
        let traffic = cluster.shutdown();
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "blob 3 from 1: 900000 bytes",
                "blob 2 from 1: 600000 bytes",
                "blob 1 from 1: 300000 bytes",
                "timer 77 at node 0",
            ]
        );
        assert_eq!(traffic[0].sent_msgs, 3);
        assert_eq!(traffic[0].recv_msgs, 3);
        assert_eq!(traffic[1].sent_msgs, 3);
        assert_eq!(traffic[1].recv_msgs, 3);
        assert_eq!(traffic[0].sent_bytes, traffic[1].recv_bytes);
        assert_eq!(traffic[1].sent_bytes, traffic[0].recv_bytes);
        assert!(traffic[1].sent_bytes > 1_800_000);
        assert_eq!(traffic.iter().map(|t| t.bad_connections + t.send_failures).sum::<u64>(), 0);
    }

    #[test]
    fn a_connection_that_sends_garbage_is_dropped_and_counted() {
        let log: Log = Arc::new(Mutex::new(Vec::new()));
        let cluster = spawn(vec![Box::new(Asker { log: log.clone(), left: 1 }), Box::new(Server)]).unwrap();
        wait_for(&log, 2);
        // A stranger connects to node 1: a valid hello, then a frame that is
        // not a message.
        let mut stranger = TcpStream::connect(cluster.addrs()[1]).unwrap();
        let mut bytes = HELLO_MAGIC.to_vec();
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&[0xFF, 0xFF, 0xFF]);
        stranger.write_all(&bytes).unwrap();
        // The node closes the connection: reading returns end-of-stream.
        let mut rest = Vec::new();
        stranger.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        assert_eq!(stranger.read_to_end(&mut rest).unwrap(), 0);
        let traffic = cluster.shutdown();
        assert_eq!(traffic[1].bad_connections, 1);
        assert_eq!(traffic[1].recv_msgs, 1, "the garbage frame was not delivered");
    }

    #[test]
    fn time_is_real_and_cpu_time_is_zero() {
        struct Probe(Log);
        impl Node for Probe {
            fn on_start(&mut self, net: &mut dyn Net) {
                assert_eq!(net.cpu_time(Work { hash_bytes: 1 << 30, decode_bytes: 1 << 30, scan_values: 1 << 30 }), 0);
                net.set_timer(30_000, 2);
                net.set_timer(10_000, 1);
                net.send(net.me(), Message::GetHead);
            }
            fn on_message(&mut self, from: NodeId, msg: Message, _net: &mut dyn Net) {
                self.0.lock().unwrap().push(format!("{} from {from}", msg.kind()));
            }
            fn on_timer(&mut self, token: u64, net: &mut dyn Net) {
                self.0.lock().unwrap().push(format!("timer {token} after at least {} ms", net.now() / 10_000 * 10));
            }
        }
        let log: Log = Arc::new(Mutex::new(Vec::new()));
        let cluster = spawn(vec![Box::new(Probe(log.clone()))]).unwrap();
        wait_for(&log, 3);
        cluster.shutdown();
        let log = log.lock().unwrap();
        assert!(log[0].ends_with("from 0"), "{log:?}");
        assert!(log[1].starts_with("timer 1 after at least"), "{log:?}");
        assert!(log[2].starts_with("timer 2 after at least"), "{log:?}");
    }
    /// Answers `Get` with `Missing`, and logs what it is told.
    struct Echo(Log);

    impl Node for Echo {
        fn on_start(&mut self, _net: &mut dyn Net) {}
        fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
            self.0.lock().unwrap().push(format!("{} from {from}", msg.kind()));
            if let Message::Get { name } = msg {
                net.send(from, Message::Missing { name });
            }
        }
        fn on_timer(&mut self, _token: u64, _net: &mut dyn Net) {}
        fn on_local(&mut self, request: LocalRequest, net: &mut dyn Net) {
            // "Send a Get to this node."
            if let Ok(to) = request.downcast::<NodeId>() {
                net.send(*to, Message::Get { name: name(1) });
            }
        }
        fn on_unreachable(&mut self, peer: NodeId, _net: &mut dyn Net) {
            self.0.lock().unwrap().push(format!("{peer} is gone"));
        }
    }

    fn local_listener() -> TcpListener {
        TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap()
    }

    fn wait_until(log: &Log, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !log.lock().unwrap().iter().any(|line| line == what) {
            assert!(Instant::now() < deadline, "never saw {what:?}; log: {:?}", log.lock().unwrap());
            thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn an_idle_writer_stays_for_a_live_peer_and_exits_when_it_leaves() {
        // Watch the host forget an address after joining its writer thread.
        struct Watched(Fixed, Sender<NodeId>);
        impl Book for Watched {
            fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
                self.0.lookup(id)
            }
            fn forget(&self, id: NodeId) {
                self.1.send(id).unwrap();
            }
        }
        let (a, b) = (local_listener(), local_listener());
        let addresses = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
        let (tx, retired) = mpsc::channel();
        let host = Setup {
            id: 0,
            listener: a,
            book: Arc::new(Watched(Fixed(addresses.clone()), tx)),
            link: None,
            registry: None,
        };
        let peer = Setup { id: 1, listener: b, book: Arc::new(Fixed(addresses)), link: None, registry: None };
        let host_log: Log = Arc::default();
        let host = start(Box::new(Echo(host_log.clone())), host).unwrap();
        let peer = start(Box::new(Echo(Arc::default())), peer).unwrap();
        assert!(peer.door().send(Box::new(0 as NodeId)));
        wait_until(&host_log, "Get from 1");
        // A retirement request that raced with another send must be ignored,
        // and so must one of an earlier writer.
        host.queue.send(Event::Retire(1, 1, 0)).unwrap();
        host.queue.send(Event::Retire(1, 0, 1)).unwrap();
        assert_eq!(retired.recv_timeout(CHECK_IDLE_AFTER * 2), Err(RecvTimeoutError::Timeout));
        assert_eq!(peer.shutdown().recv_msgs, 1);
        // No more messages will be sent to this temporary peer.
        assert_eq!(retired.recv_timeout(Duration::from_secs(10)), Ok(1));
        assert_eq!(host.shutdown().send_failures, 0);
    }

    #[test]
    fn separate_endpoints_find_each_other_through_a_registry() {
        use crate::registry::{Local, Remote};
        // Node 1 hosts the registry, as the coordinator does.
        let host = local_listener();
        let host_addr = host.local_addr().unwrap();
        let registry =
            Arc::new(Registry::new([(1, SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), host_addr.port()))], 2));
        let host_log: Log = Arc::default();
        let hosting = start(
            Box::new(Echo(host_log.clone())),
            Setup {
                id: 1,
                listener: host,
                book: Arc::new(Local::new(registry.clone(), Ipv4Addr::LOCALHOST.into())),
                link: None,
                registry: Some(registry.clone()),
            },
        )
        .unwrap();

        // Two more start knowing only the registry's address.
        let mut others = Vec::new();
        for _ in 0..2 {
            let listener = local_listener();
            let (id, book) = Remote::join(host_addr, listener.local_addr().unwrap().port()).unwrap();
            let log: Log = Arc::default();
            let setup = Setup { id, listener, book: Arc::new(book), link: None, registry: None };
            others.push((id, log.clone(), start(Box::new(Echo(log)), setup).unwrap()));
        }
        assert_eq!((others[0].0, others[1].0), (2, 3));
        assert_eq!(registry.len(), 3);

        // 2 asks 3, which it has never heard of; 3 asks the host.
        assert!(others[0].2.door().send(Box::new(3 as NodeId)));
        assert!(others[1].2.door().send(Box::new(1 as NodeId)));
        wait_until(&others[1].1, "Get from 2");
        wait_until(&others[0].1, "Missing from 3");
        wait_until(&host_log, "Get from 3");
        wait_until(&others[1].1, "Missing from 1");

        // A node nobody registered cannot be reached, and the sender is told.
        assert!(others[0].2.door().send(Box::new(99 as NodeId)));
        wait_until(&others[0].1, "99 is gone");

        // Node 3 stops. Both nodes it had connections to are told.
        let (_, _, three) = others.pop().unwrap();
        let traffic = three.shutdown();
        assert_eq!((traffic.sent_msgs, traffic.recv_msgs), (2, 2));
        wait_until(&others[0].1, "3 is gone");
        wait_until(&host_log, "3 is gone");

        let (_, _, two) = others.pop().unwrap();
        assert_eq!(two.shutdown().send_failures, 1);
        hosting.shutdown();
    }

    #[test]
    fn a_node_that_comes_back_at_the_same_address_is_reached_again() {
        // Node 0 keeps running; node 1 stops and a new node 1 starts on the
        // same port, as a restarted program does.
        let (a, b) = (local_listener(), local_listener());
        let book: Arc<dyn Book> = Arc::new(Fixed(vec![a.local_addr().unwrap(), b.local_addr().unwrap()]));
        let b_addr = b.local_addr().unwrap();
        let setup = |id, listener| Setup { id, listener, book: book.clone(), link: None, registry: None };
        let a_log: Log = Arc::default();
        let a = start(Box::new(Echo(a_log.clone())), setup(0, a)).unwrap();
        let first = start(Box::new(Echo(Arc::default())), setup(1, b)).unwrap();

        assert!(a.door().send(Box::new(1 as NodeId)));
        wait_until(&a_log, "Missing from 1");
        first.shutdown();
        wait_until(&a_log, "1 is gone");

        // While it is away, a message to it is lost and counted.
        assert!(a.door().send(Box::new(1 as NodeId)));
        let deadline = Instant::now() + Duration::from_secs(20);
        while a.traffic().send_failures == 0 {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(2));
        }

        let again_log: Log = Arc::default();
        let again = start(Box::new(Echo(again_log.clone())), setup(1, TcpListener::bind(b_addr).unwrap())).unwrap();
        // Not at once: a failed connection is not retried for half a second.
        let deadline = Instant::now() + Duration::from_secs(20);
        while !again_log.lock().unwrap().iter().any(|line| line == "Get from 0") {
            assert!(Instant::now() < deadline, "the restarted node was never reached");
            assert!(a.door().send(Box::new(1 as NodeId)));
            thread::sleep(Duration::from_millis(100));
        }
        let answers = |log: &Log| log.lock().unwrap().iter().filter(|l| *l == "Missing from 1").count();
        let deadline = Instant::now() + Duration::from_secs(20);
        while answers(&a_log) < 2 {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(2));
        }
        a.shutdown();
        again.shutdown();
    }

    #[test]
    fn a_node_whose_address_is_not_known_is_made_to_say_it_again() {
        /// Forgets the first thing it is told. (In a swarm, an outdated
        /// list of the main system's puts an earlier id in its place.)
        #[derive(Default)]
        struct Forgetful(Mutex<Vec<(NodeId, SocketAddr)>>);
        impl Book for Forgetful {
            fn lookup(&self, id: NodeId) -> Option<SocketAddr> {
                self.0.lock().unwrap().iter().skip(1).find(|(known, _)| *known == id).map(|(_, addr)| *addr)
            }
            fn told(&self, id: NodeId, addr: SocketAddr) -> bool {
                self.0.lock().unwrap().push((id, addr));
                true
            }
        }
        let listener = local_listener();
        let here = listener.local_addr().unwrap();
        let setup = Setup { id: 1, listener, book: Arc::new(Forgetful::default()), link: None, registry: None };
        let first = start(Box::new(Echo(Log::default())), setup).unwrap();
        let (_, _, log, second) = alone(2, &[(1, here)]);
        assert!(second.door().send(Box::new(1 as NodeId)));
        // The answer has nowhere to go. The second hears that something was
        // lost, asks again, and is answered.
        wait_until(&log, "1 is gone");
        assert!(second.door().send(Box::new(1 as NodeId)));
        wait_until(&log, "Missing from 1");
        first.shutdown();
        second.shutdown();
    }

    #[test]
    fn every_lost_message_is_reported_even_right_after_another() {
        let gone = local_listener().local_addr().unwrap();
        let a = local_listener();
        let book: Arc<dyn Book> = Arc::new(Fixed(vec![a.local_addr().unwrap(), gone]));
        let log = Log::default();
        let setup = Setup { id: 0, listener: a, book, link: None, registry: None };
        let node = start(Box::new(Echo(log.clone())), setup).unwrap();
        let reports = || log.lock().unwrap().iter().filter(|line| *line == "1 is gone").count();
        assert!(node.door().send(Box::new(1 as NodeId)));
        wait_until(&log, "1 is gone");
        // Lost as well, within the second in which it is not reported again.
        assert!(node.door().send(Box::new(1 as NodeId)));
        let began = Instant::now();
        while reports() < 2 {
            assert!(began.elapsed() < Duration::from_secs(10), "the second loss was never reported");
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(TELL_EVERY + Duration::from_millis(200));
        assert_eq!(reports(), 2, "nothing was lost since");
        node.shutdown();
    }

    #[test]
    fn a_node_known_by_two_ids_gets_one_connection_and_no_answer_is_late() {
        // Node 1 was started again as node 2, at the same address.
        let (a, b) = (local_listener(), local_listener());
        let there = b.local_addr().unwrap();
        let book: Arc<dyn Book> = Arc::new(Fixed(vec![a.local_addr().unwrap(), there, there]));
        let setup = |id, listener| Setup { id, listener, book: book.clone(), link: None, registry: None };
        let (a_log, b_log): (Log, Log) = Default::default();
        let a = start(Box::new(Echo(a_log.clone())), setup(0, a)).unwrap();
        let b = start(Box::new(Echo(b_log.clone())), setup(2, b)).unwrap();
        let gets = || b_log.lock().unwrap().iter().filter(|line| *line == "Get from 0").count();
        assert!(a.door().send(Box::new(1 as NodeId)));
        wait_until(&b_log, "Get from 0");
        wait_until(&a_log, "Missing from 2");
        let began = Instant::now();
        assert!(a.door().send(Box::new(2 as NodeId)));
        while gets() < 2 {
            assert!(began.elapsed() < Duration::from_secs(20));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(began.elapsed() < CLOSING, "it waited for the first connection to close: {:?}", began.elapsed());
        // The first one is closed, which node 0 hears about too.
        wait_until(&a_log, "1 is gone");
        let traffic = [a.shutdown(), b.shutdown()];
        assert_eq!(traffic.iter().map(|t| t.bad_connections + t.send_failures).sum::<u64>(), 0);
    }

    #[test]
    fn a_connection_that_has_only_just_opened_is_not_given_up() {
        /// Sends five requests, and does not rely on the connection to have
        /// survived in between.
        struct Doubtful(Log);
        impl Node for Doubtful {
            fn on_start(&mut self, net: &mut dyn Net) {
                net.send(1, Message::GetHead);
                net.set_timer(100_000, 0);
            }
            fn on_message(&mut self, _: NodeId, _: Message, _: &mut dyn Net) {}
            fn on_timer(&mut self, token: u64, net: &mut dyn Net) {
                net.reset(1);
                net.send(1, Message::GetHead);
                if token < 3 {
                    net.set_timer(100_000, token + 1);
                }
            }
            fn on_unreachable(&mut self, peer: NodeId, _: &mut dyn Net) {
                self.0.lock().unwrap().push(format!("{peer} is gone"));
            }
        }
        let (a, b) = (local_listener(), local_listener());
        let book: Arc<dyn Book> = Arc::new(Fixed(vec![a.local_addr().unwrap(), b.local_addr().unwrap()]));
        let log = Log::default();
        let setup = Setup { id: 0, listener: a, book, link: None, registry: None };
        let node = start(Box::new(Doubtful(log.clone())), setup).unwrap();
        let mut stream = b.accept().unwrap().0;
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut hello = [0u8; 8];
        stream.read_exact(&mut hello).unwrap();
        for _ in 0..5 {
            let mut len = [0u8; 4];
            stream.read_exact(&mut len).expect("all of it comes over the first connection");
            let mut payload = vec![0u8; u32::from_le_bytes(len) as usize];
            stream.read_exact(&mut payload).unwrap();
        }
        node.shutdown();
        assert!(log.lock().unwrap().is_empty());
    }

    /// A node that has to do without the registry, on a port of its own.
    fn alone(chosen: u32, known: &[(NodeId, SocketAddr)]) -> (NodeId, SocketAddr, Log, Endpoint) {
        let listener = local_listener();
        let addr = listener.local_addr().unwrap();
        let nobody = SocketAddr::from((Ipv4Addr::LOCALHOST, 1));
        let (id, book) = crate::registry::Remote::on_its_own(nobody, addr.port(), chosen);
        let book = book.unless(|| true).remembering(known.iter().map(|(id, addr)| (*id, *addr, 1)));
        let log: Log = Arc::default();
        let setup = Setup { id, listener, book: Arc::new(book), link: None, registry: None };
        (id, addr, log.clone(), start(Box::new(Echo(log)), setup).unwrap())
    }

    #[test]
    fn without_a_registry_a_node_says_where_it_is_before_it_asks() {
        let (a, a_addr, a_log, a_node) = alone(1, &[]);
        let (b, _, b_log, b_node) = alone(2, &[(a, a_addr)]);
        let began = Instant::now();
        assert!(b_node.door().send(Box::new(a)));
        // The first node had never heard of the second, and answers it.
        wait_until(&a_log, &format!("Get from {b}"));
        wait_until(&b_log, &format!("Missing from {a}"));
        assert!(began.elapsed() < Duration::from_secs(1), "{:?}", began.elapsed());
        let traffic = [a_node.shutdown(), b_node.shutdown()];
        assert_eq!(traffic.iter().map(|t| t.bad_connections + t.send_failures).sum::<u64>(), 0);
    }
}
