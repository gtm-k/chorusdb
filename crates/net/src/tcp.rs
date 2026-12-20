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
use crate::registry::{Book, Fixed, Registry, REGISTRY_MAGIC};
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
/// The node is told at most this often that one peer cannot be reached.
const TELL_EVERY: Duration = Duration::from_secs(1);
/// Check for a departed peer when no more frames arrive for its writer.
const CHECK_IDLE_AFTER: Duration = Duration::from_secs(1);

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
    /// A disconnected writer has processed this many frames and is idle.
    Retire(NodeId, u64),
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
    let (q, flag, count) = (queue.clone(), stop.clone(), counters.clone());
    let acceptor = thread::spawn(move || accept_loop(listener, q, flag, count, registry));

    let net = TcpNet {
        shaper: setup.link.map(|link| Arc::new(Shaper { link, free_at: Mutex::new(Instant::now()) })),
        me: setup.id,
        started,
        book: setup.book,
        own_queue: queue.clone(),
        outgoing: HashMap::new(),
        timers: BinaryHeap::new(),
        timer_seq: 0,
        counters: counters.clone(),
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

fn accept_loop(
    listener: TcpListener,
    queue: Sender<Event>,
    stop: Arc<AtomicBool>,
    counters: Arc<Counters>,
    registry: Option<Arc<Registry>>,
) {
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
        let (queue, counters, registry) = (queue.clone(), counters.clone(), registry.clone());
        let thread = thread::spawn(move || {
            if read_loop(&stream, &queue, &counters, registry.as_deref()).is_err() {
                counters.bad_connections.fetch_add(1, Ordering::Relaxed);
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
fn read_loop(
    mut stream: &TcpStream,
    queue: &Sender<Event>,
    counters: &Counters,
    registry: Option<&Registry>,
) -> io::Result<()> {
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
    let mut magic = [0u8; 4];
    match stream.read(&mut magic[..1])? {
        0 => return Ok(()), // connected and closed without a word (shutdown wake-up)
        _ => stream.read_exact(&mut magic[1..])?,
    }
    if &magic == REGISTRY_MAGIC {
        return match registry {
            Some(registry) => registry.answer(stream),
            None => Err(bad("no registry here")),
        };
    }
    if &magic != HELLO_MAGIC {
        return Err(bad("bad hello"));
    }
    let mut from = [0u8; 4];
    stream.read_exact(&mut from)?;
    let from = NodeId::from_le_bytes(from);
    let result = read_frames(stream, from, queue, counters);
    // However it ended, that node's connection to this one is gone.
    let _ = queue.send(Event::Unreachable(from));
    result
}

fn read_frames(mut stream: &TcpStream, from: NodeId, queue: &Sender<Event>, counters: &Counters) -> io::Result<()> {
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
    loop {
        let mut len = [0u8; 4];
        match stream.read(&mut len[..1])? {
            0 => return Ok(()),
            _ => stream.read_exact(&mut len[1..])?,
        }
        let len = u32::from_le_bytes(len) as usize;
        if len > MAX_FRAME {
            return Err(bad("frame too large"));
        }
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload)?;
        let msg = Message::decode(&payload).map_err(|_| bad("message does not decode"))?;
        counters.recv_msgs.fetch_add(1, Ordering::Relaxed);
        counters.recv_bytes.fetch_add(4 + len as u64, Ordering::Relaxed);
        if queue.send(Event::Message(from, msg)).is_err() {
            return Ok(()); // the node has stopped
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
    book: Arc<dyn Book>,
    counters: Arc<Counters>,
    shaper: Option<Arc<Shaper>>,
    /// The node's own queue, to tell it when `to` cannot be reached.
    own_queue: Sender<Event>,
}

impl Writer {
    fn connect(&self) -> Option<TcpStream> {
        let addr = self.book.lookup(self.to)?;
        let Ok(mut stream) = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) else {
            // Perhaps it listens somewhere else now.
            self.book.forget(self.to);
            return None;
        };
        stream.set_nodelay(true).ok()?;
        stream.set_write_timeout(Some(WRITE_TIMEOUT)).ok()?;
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
        let mut tell = |queue: &Sender<Event>| {
            if told.is_none_or(|at| at.elapsed() >= TELL_EVERY) {
                told = Some(Instant::now());
                let _ = queue.send(Event::Unreachable(self.to));
            }
        };
        let mut received = 0;
        loop {
            let (queued, frame) = match frames.recv_timeout(CHECK_IDLE_AFTER) {
                Ok(frame) => frame,
                Err(RecvTimeoutError::Disconnected) => break,
                Err(RecvTimeoutError::Timeout) => {
                    if stream.as_mut().is_some_and(still_open) {
                        continue;
                    }
                    if stream.take().is_some() {
                        tell(&self.own_queue);
                    }
                    // Only the node may close this queue. A new frame could
                    // arrive between the timeout and the retirement request.
                    let _ = self.own_queue.send(Event::Retire(self.to, received));
                    let Ok(frame) = frames.recv() else { break };
                    frame
                }
            };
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
                    tell(&self.own_queue);
                }
            }
            if !sent && no_connect_before.is_none_or(|at| Instant::now() >= at) {
                stream = self.connect().filter(|mut s| s.write_all(&frame).is_ok());
                sent = stream.is_some();
                no_connect_before = (!sent).then(|| Instant::now() + RECONNECT_AFTER);
            }
            if sent {
                self.counters.sent_bytes.fetch_add(frame.len() as u64, Ordering::Relaxed);
            } else {
                self.counters.send_failures.fetch_add(1, Ordering::Relaxed);
                tell(&self.own_queue);
            }
        }
    }
}

struct Outgoing {
    queue: Sender<(Instant, Vec<u8>)>,
    thread: JoinHandle<()>,
    queued: u64,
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
    book: Arc<dyn Book>,
    own_queue: Sender<Event>,
    outgoing: HashMap<NodeId, Outgoing>,
    shaper: Option<Arc<Shaper>>,
    /// (when, order set, token), earliest first.
    timers: BinaryHeap<Reverse<(Instant, u64, u64)>>,
    timer_seq: u64,
    counters: Arc<Counters>,
}

impl Net for TcpNet {
    fn me(&self) -> NodeId {
        self.me
    }

    fn now(&self) -> Micros {
        self.started.elapsed().as_micros() as Micros
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.counters.sent_msgs.fetch_add(1, Ordering::Relaxed);
        if to == self.me {
            let _ = self.own_queue.send(Event::Message(self.me, msg));
            return;
        }
        let payload = msg.encode();
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        let outgoing = self.outgoing.entry(to).or_insert_with(|| {
            let (tx, rx) = mpsc::channel();
            let writer = Writer {
                me: self.me,
                to,
                book: self.book.clone(),
                counters: self.counters.clone(),
                shaper: self.shaper.clone(),
                own_queue: self.own_queue.clone(),
            };
            Outgoing { queue: tx, thread: thread::spawn(move || writer.run(rx)), queued: 0 }
        });
        if outgoing.queue.send((Instant::now(), frame)).is_ok() {
            outgoing.queued += 1;
        } else {
            self.counters.send_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn set_timer(&mut self, after: Micros, token: u64) {
        self.timer_seq += 1;
        self.timers.push(Reverse((Instant::now() + Duration::from_micros(after), self.timer_seq, token)));
    }

    fn cpu_time(&self, _work: Work) -> Micros {
        0 // the work already took real time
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
            Some(Event::Retire(peer, received)) => {
                // If another frame was queued, the same writer must handle
                // it and any following frames in order. Otherwise the
                // writer is waiting on an empty queue and can exit now.
                if net.outgoing.get(&peer).is_some_and(|w| w.queued == received) {
                    net.outgoing.remove(&peer).unwrap().close();
                    net.book.forget(peer);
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
        // A retirement request that raced with another send must be ignored.
        host.queue.send(Event::Retire(1, 0)).unwrap();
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
}
