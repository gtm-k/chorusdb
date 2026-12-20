//! A deterministic simulated network.
//!
//! One thread, one event queue ordered by (virtual time, sequence number),
//! integer arithmetic throughout. Running the same nodes with the same seeds
//! gives the same result on any machine, and fifty simulated clients do not
//! compete for this machine's CPUs.
//!
//! ## Model
//!
//! * **Latency.** Each node has a one-way access latency; the delay from A to
//!   B is `latency(A) + latency(B)`.
//! * **Bandwidth.** Each node has an upload rate and a download rate. A
//!   message larger than [`SMALL_MESSAGE`] is a *bulk transfer*. All bulk
//!   transfers in progress share links max-min fairly: every link's capacity
//!   is split equally among the transfers crossing it, and capacity a transfer
//!   cannot use (because its other end is slower) is handed to the others.
//!   Rates are recomputed whenever a transfer starts or finishes. This is the
//!   usual fluid approximation of many TCP connections sharing links.
//! * **Small messages** (requests, directory answers, heads) do not compete
//!   for bandwidth: they take the latency plus their own transmission time at
//!   the slower of the two links, and keep their order between a pair of nodes.
//! * **CPU.** Nodes really do their work (hashing, decoding, scanning) but it
//!   takes no virtual time. Instead a node asks [`Net::cpu_time`] how long the
//!   work would take on its simulated CPU and waits that long.
//!
//! Not modelled: loss, congestion-control ramp-up, connection limits.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use crate::{Message, Micros, Net, Node, NodeId, Work};

/// Bytes added to every message for framing (length and sender).
pub const FRAME_OVERHEAD: usize = 8;

/// Messages up to this size do not compete for bandwidth.
pub const SMALL_MESSAGE: usize = 16 * 1024;

/// Reference CPU: bytes hashed per second (BLAKE3, one core).
pub const HASH_BYTES_PER_SEC: u64 = 1_500_000_000;
/// Reference CPU: chunk bytes decoded per second.
pub const DECODE_BYTES_PER_SEC: u64 = 1_000_000_000;
/// Reference CPU: values filtered and aggregated per second.
pub const SCAN_VALUES_PER_SEC: u64 = 100_000_000;

/// A node's link and CPU.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeSpec {
    /// Upload rate in bytes per second.
    pub up: u64,
    /// Download rate in bytes per second.
    pub down: u64,
    /// One-way access latency.
    pub latency: Micros,
    /// CPU speed in thousandths of the reference CPU (1000 = 1.0x).
    pub cpu_milli: u32,
}

impl NodeSpec {
    /// Build from megabits per second and milliseconds.
    pub fn mbit(up_mbit: u64, down_mbit: u64, latency_ms: u64, cpu_milli: u32) -> NodeSpec {
        NodeSpec { up: up_mbit * 125_000, down: down_mbit * 125_000, latency: latency_ms * 1_000, cpu_milli }
    }
}

/// Traffic counters for one node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    /// Messages sent.
    pub sent_msgs: u64,
    /// Bytes sent, including framing.
    pub sent_bytes: u64,
    /// Messages received.
    pub recv_msgs: u64,
    /// Bytes received, including framing.
    pub recv_bytes: u64,
}

/// Counters for a whole run.
#[derive(Clone, Debug, Default)]
pub struct SimStats {
    /// Events processed.
    pub events: u64,
    /// Bulk transfers completed.
    pub transfers: u64,
    /// Largest number of bulk transfers in progress at once.
    pub peak_transfers: usize,
    /// Per-node traffic, indexed by node id.
    pub traffic: Vec<Traffic>,
}

enum Ev {
    Start(NodeId),
    Deliver { from: NodeId, to: NodeId, msg: Message, size: u64 },
    Timer { node: NodeId, token: u64 },
    FlowTick { generation: u64 },
}

struct Entry {
    time: Micros,
    seq: u64,
    ev: Ev,
}

impl PartialEq for Entry {
    fn eq(&self, other: &Entry) -> bool {
        self.time == other.time && self.seq == other.seq
    }
}
impl Eq for Entry {}
impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Entry) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Entry {
    // BinaryHeap is a max-heap; reverse so the earliest (time, seq) pops first.
    fn cmp(&self, other: &Entry) -> Ordering {
        (other.time, other.seq).cmp(&(self.time, self.seq))
    }
}

/// A bulk transfer in progress.
struct Flow {
    from: NodeId,
    to: NodeId,
    msg: Message,
    size: u64,
    /// Bytes left, times one million (so that `remaining / rate` is microseconds).
    remaining: u128,
    /// Current rate in bytes per second.
    rate: u64,
    /// When `remaining` was last brought up to date.
    last: Micros,
    /// When the transfer will finish at the current rate.
    eta: Micros,
    // scratch for rebalance()
    new_rate: u64,
    frozen: bool,
}

enum Action {
    Send { to: NodeId, msg: Message },
    Timer { after: Micros, token: u64 },
}

struct SimCtx {
    me: NodeId,
    now: Micros,
    cpu_milli: u32,
    out: Vec<Action>,
}

impl Net for SimCtx {
    fn me(&self) -> NodeId {
        self.me
    }
    fn now(&self) -> Micros {
        self.now
    }
    fn send(&mut self, to: NodeId, msg: Message) {
        self.out.push(Action::Send { to, msg });
    }
    fn set_timer(&mut self, after: Micros, token: u64) {
        self.out.push(Action::Timer { after, token });
    }
    fn cpu_time(&self, work: Work) -> Micros {
        let us = work.hash_bytes as u128 * 1_000_000 / HASH_BYTES_PER_SEC as u128
            + work.decode_bytes as u128 * 1_000_000 / DECODE_BYTES_PER_SEC as u128
            + work.scan_values as u128 * 1_000_000 / SCAN_VALUES_PER_SEC as u128;
        (us * 1000 / self.cpu_milli.max(1) as u128) as Micros
    }
}

/// The simulator.
pub struct Sim {
    now: Micros,
    seq: u64,
    queue: BinaryHeap<Entry>,
    nodes: Vec<Option<Box<dyn Node>>>,
    specs: Vec<NodeSpec>,
    flows: BTreeMap<u64, Flow>,
    up: Vec<Vec<u64>>,
    down: Vec<Vec<u64>>,
    next_flow: u64,
    flow_generation: u64,
    last_small: BTreeMap<(NodeId, NodeId), Micros>,
    stats: SimStats,
}

impl Default for Sim {
    fn default() -> Sim {
        Sim::new()
    }
}

impl Sim {
    /// An empty network at time zero.
    pub fn new() -> Sim {
        Sim {
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            nodes: Vec::new(),
            specs: Vec::new(),
            flows: BTreeMap::new(),
            up: Vec::new(),
            down: Vec::new(),
            next_flow: 0,
            flow_generation: 0,
            last_small: BTreeMap::new(),
            stats: SimStats::default(),
        }
    }

    /// Add a node. Ids are handed out in order starting from 0. The node's
    /// `on_start` runs at the current time, after nodes added before it.
    pub fn add_node(&mut self, spec: NodeSpec, node: Box<dyn Node>) -> NodeId {
        let id = self.nodes.len() as NodeId;
        self.nodes.push(Some(node));
        self.specs.push(spec);
        self.up.push(Vec::new());
        self.down.push(Vec::new());
        self.stats.traffic.push(Traffic::default());
        let now = self.now;
        self.push(now, Ev::Start(id));
        id
    }

    /// Current virtual time.
    pub fn now(&self) -> Micros {
        self.now
    }

    /// Counters so far.
    pub fn stats(&self) -> &SimStats {
        &self.stats
    }

    /// Run until nothing is left to happen. Returns the final time.
    pub fn run(&mut self) -> Micros {
        while self.step(Micros::MAX) {}
        self.now
    }

    /// Process every event up to and including time `deadline`.
    pub fn run_until(&mut self, deadline: Micros) {
        while self.step(deadline) {}
        if self.now < deadline {
            self.now = deadline;
        }
    }

    fn push(&mut self, time: Micros, ev: Ev) {
        self.seq += 1;
        self.queue.push(Entry { time, seq: self.seq, ev });
    }

    fn step(&mut self, deadline: Micros) -> bool {
        match self.queue.peek() {
            Some(e) if e.time <= deadline => {}
            _ => return false,
        }
        let Entry { time, ev, .. } = self.queue.pop().expect("peeked");
        debug_assert!(time >= self.now);
        self.now = time;
        self.stats.events += 1;
        match ev {
            Ev::Start(node) => self.dispatch(node, |n, net| n.on_start(net)),
            Ev::Deliver { from, to, msg, size } => {
                let t = &mut self.stats.traffic[to as usize];
                t.recv_msgs += 1;
                t.recv_bytes += size;
                self.dispatch(to, |n, net| n.on_message(from, msg, net));
            }
            Ev::Timer { node, token } => self.dispatch(node, |n, net| n.on_timer(token, net)),
            Ev::FlowTick { generation } => {
                if generation == self.flow_generation {
                    self.finish_due_flows();
                }
            }
        }
        true
    }

    fn dispatch(&mut self, id: NodeId, f: impl FnOnce(&mut dyn Node, &mut dyn Net)) {
        let mut node = match self.nodes.get_mut(id as usize).and_then(|n| n.take()) {
            Some(n) => n,
            None => return, // unknown address: the message is dropped
        };
        let mut ctx = SimCtx { me: id, now: self.now, cpu_milli: self.specs[id as usize].cpu_milli, out: Vec::new() };
        f(node.as_mut(), &mut ctx);
        self.nodes[id as usize] = Some(node);

        let mut flows_changed = false;
        for action in ctx.out {
            match action {
                Action::Timer { after, token } => {
                    let at = self.now.saturating_add(after);
                    self.push(at, Ev::Timer { node: id, token });
                }
                Action::Send { to, msg } => flows_changed |= self.transmit(id, to, msg),
            }
        }
        if flows_changed {
            self.rebalance();
            self.schedule_tick();
        }
    }

    /// Put a message on the network. Returns true if it started a bulk transfer.
    fn transmit(&mut self, from: NodeId, to: NodeId, msg: Message) -> bool {
        let size = (msg.wire_len() + FRAME_OVERHEAD) as u64;
        let t = &mut self.stats.traffic[from as usize];
        t.sent_msgs += 1;
        t.sent_bytes += size;
        if to as usize >= self.nodes.len() {
            return false; // unknown address
        }
        if from == to {
            let now = self.now;
            self.push(now, Ev::Deliver { from, to, msg, size });
            return false;
        }
        let (a, b) = (self.specs[from as usize], self.specs[to as usize]);
        if size as usize <= SMALL_MESSAGE {
            let rate = a.up.min(b.down).max(1);
            let mut at = self.now + a.latency + b.latency + size * 1_000_000 / rate;
            // keep small messages between a pair of nodes in order
            let last = self.last_small.entry((from, to)).or_insert(0);
            if at < *last {
                at = *last;
            }
            *last = at;
            self.push(at, Ev::Deliver { from, to, msg, size });
            return false;
        }
        let id = self.next_flow;
        self.next_flow += 1;
        self.flows.insert(
            id,
            Flow {
                from,
                to,
                msg,
                size,
                remaining: size as u128 * 1_000_000,
                rate: 0,
                last: self.now,
                eta: Micros::MAX,
                new_rate: 0,
                frozen: false,
            },
        );
        self.up[from as usize].push(id);
        self.down[to as usize].push(id);
        if self.flows.len() > self.stats.peak_transfers {
            self.stats.peak_transfers = self.flows.len();
        }
        true
    }

    /// Recompute every bulk transfer's rate by progressive filling (max-min
    /// fairness): repeatedly take the link whose equal share is smallest, fix
    /// its transfers at that share, and return what they do not use on their
    /// other link to the transfers still unfixed there.
    fn rebalance(&mut self) {
        if self.flows.is_empty() {
            return;
        }
        let n = self.specs.len();
        for f in self.flows.values_mut() {
            f.frozen = false;
            f.new_rate = 0;
        }
        let mut cap_up: Vec<u64> = self.specs.iter().map(|s| s.up).collect();
        let mut cap_down: Vec<u64> = self.specs.iter().map(|s| s.down).collect();
        let mut cnt_up: Vec<u64> = self.up.iter().map(|v| v.len() as u64).collect();
        let mut cnt_down: Vec<u64> = self.down.iter().map(|v| v.len() as u64).collect();
        loop {
            // (share, is_upload_link, node); first strictly smallest wins, so
            // ties resolve the same way every run.
            let mut best: Option<(u64, bool, usize)> = None;
            for i in 0..n {
                // `checked_div` is `None` for a link with no transfers on it.
                if let Some(share) = cap_up[i].checked_div(cnt_up[i]) {
                    if best.is_none_or(|b| share < b.0) {
                        best = Some((share, true, i));
                    }
                }
                if let Some(share) = cap_down[i].checked_div(cnt_down[i]) {
                    if best.is_none_or(|b| share < b.0) {
                        best = Some((share, false, i));
                    }
                }
            }
            let Some((share, is_up, node)) = best else { break };
            let ids = if is_up { &self.up[node] } else { &self.down[node] };
            for id in ids {
                let f = self.flows.get_mut(id).expect("listed flow exists");
                if f.frozen {
                    continue;
                }
                f.frozen = true;
                f.new_rate = share.max(1);
                if is_up {
                    let other = f.to as usize;
                    cap_down[other] = cap_down[other].saturating_sub(share);
                    cnt_down[other] -= 1;
                } else {
                    let other = f.from as usize;
                    cap_up[other] = cap_up[other].saturating_sub(share);
                    cnt_up[other] -= 1;
                }
            }
            if is_up {
                cnt_up[node] = 0;
            } else {
                cnt_down[node] = 0;
            }
        }
        let now = self.now;
        for f in self.flows.values_mut() {
            if f.new_rate != f.rate {
                let done = f.rate as u128 * (now - f.last) as u128;
                f.remaining = f.remaining.saturating_sub(done);
                f.last = now;
                f.rate = f.new_rate;
                let left = f.remaining.div_ceil(f.rate as u128);
                f.eta = now.saturating_add(left.min(Micros::MAX as u128) as Micros);
            }
        }
    }

    fn schedule_tick(&mut self) {
        self.flow_generation += 1;
        if let Some(eta) = self.flows.values().map(|f| f.eta).min() {
            let at = eta.max(self.now);
            let generation = self.flow_generation;
            self.push(at, Ev::FlowTick { generation });
        }
    }

    fn finish_due_flows(&mut self) {
        let now = self.now;
        let due: Vec<u64> = self.flows.iter().filter(|(_, f)| f.eta <= now).map(|(id, _)| *id).collect();
        for id in due {
            let f = self.flows.remove(&id).expect("due flow exists");
            self.up[f.from as usize].retain(|x| *x != id);
            self.down[f.to as usize].retain(|x| *x != id);
            self.stats.transfers += 1;
            let at = now + self.specs[f.from as usize].latency + self.specs[f.to as usize].latency;
            self.push(at, Ev::Deliver { from: f.from, to: f.to, msg: f.msg, size: f.size });
        }
        self.rebalance();
        self.schedule_tick();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_core::Hash;
    use std::sync::{Arc, Mutex};

    type Log = Arc<Mutex<Vec<(Micros, NodeId, NodeId, usize)>>>;

    /// Sends a scripted list of messages at start; records what it receives.
    struct Probe {
        script: Vec<(Micros, NodeId, Message)>,
        log: Log,
    }

    impl Node for Probe {
        fn on_start(&mut self, net: &mut dyn Net) {
            for (i, (delay, _, _)) in self.script.iter().enumerate() {
                net.set_timer(*delay, i as u64);
            }
        }
        fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
            self.log.lock().unwrap().push((net.now(), from, net.me(), msg.wire_len()));
        }
        fn on_timer(&mut self, token: u64, net: &mut dyn Net) {
            let (_, to, msg) = self.script[token as usize].clone();
            net.send(to, msg);
        }
    }

    fn blob(len: usize) -> Message {
        Message::Blob { name: Hash::of(b"x"), bytes: Arc::from(vec![0u8; len]) }
    }

    /// Payload length that makes the whole framed message exactly `total` bytes.
    fn blob_of_total(total: usize) -> Message {
        blob(total - FRAME_OVERHEAD - 1 - 32 - 4)
    }

    fn build(specs: &[NodeSpec], scripts: Vec<Vec<(Micros, NodeId, Message)>>) -> (Sim, Log) {
        let log: Log = Arc::new(Mutex::new(Vec::new()));
        let mut sim = Sim::new();
        for (spec, script) in specs.iter().zip(scripts) {
            sim.add_node(*spec, Box::new(Probe { script, log: log.clone() }));
        }
        (sim, log)
    }

    const MB: u64 = 1_000_000;

    fn spec(up: u64, down: u64, latency_ms: u64) -> NodeSpec {
        NodeSpec { up, down, latency: latency_ms * 1000, cpu_milli: 1000 }
    }

    #[test]
    fn small_message_takes_latency_plus_transmission() {
        let specs = [spec(MB, MB, 10), spec(MB, MB, 5)];
        let (mut sim, log) = build(&specs, vec![vec![(0, 1, Message::GetHead)], vec![]]);
        sim.run();
        // 9 bytes at 1 MB/s = 9 us, plus 15 ms
        assert_eq!(*log.lock().unwrap(), vec![(15_009, 0, 1, 1)]);
    }

    #[test]
    fn one_bulk_transfer_runs_at_the_slower_link() {
        // sender uploads at 1 MB/s, receiver downloads at 10 MB/s
        let specs = [spec(MB, 10 * MB, 10), spec(MB, 10 * MB, 5)];
        let (mut sim, log) = build(&specs, vec![vec![(0, 1, blob_of_total(2_000_000))], vec![]]);
        sim.run();
        let got = log.lock().unwrap()[0];
        assert_eq!(got.0, 2_000_000 + 15_000);
    }

    #[test]
    fn two_transfers_share_an_uplink_equally() {
        let specs = [spec(MB, 10 * MB, 0), spec(MB, 10 * MB, 0), spec(MB, 10 * MB, 0)];
        let script = vec![(0, 1, blob_of_total(1_000_000)), (0, 2, blob_of_total(1_000_000))];
        let (mut sim, log) = build(&specs, vec![script, vec![], vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        // each gets 0.5 MB/s, so both take 2 s
        assert_eq!(log.len(), 2);
        assert_eq!(log[0].0, 2_000_000);
        assert_eq!(log[1].0, 2_000_000);
    }

    #[test]
    fn a_finishing_transfer_frees_bandwidth_for_the_other() {
        let specs = [spec(MB, 10 * MB, 0), spec(MB, 10 * MB, 0), spec(MB, 10 * MB, 0)];
        let script = vec![(0, 1, blob_of_total(500_000)), (0, 2, blob_of_total(1_500_000))];
        let (mut sim, log) = build(&specs, vec![script, vec![], vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        // Both at 0.5 MB/s until the short one ends at t=1 s having moved 0.5 MB;
        // the long one then has 1.0 MB left at the full 1 MB/s: ends at t=2 s.
        assert_eq!((log[0].0, log[0].2), (1_000_000, 1));
        assert_eq!((log[1].0, log[1].2), (2_000_000, 2));
    }

    #[test]
    fn a_late_transfer_slows_an_early_one() {
        let specs = [spec(MB, 10 * MB, 0), spec(MB, 10 * MB, 0), spec(MB, 10 * MB, 0)];
        let script = vec![(0, 1, blob_of_total(1_000_000)), (500_000, 2, blob_of_total(1_000_000))];
        let (mut sim, log) = build(&specs, vec![script, vec![], vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        // First: 0.5 MB alone in 0.5 s, then 0.5 MB at half rate in 1 s -> t=1.5 s.
        // Second: 0.5 MB at half rate by t=1.5 s, then 0.5 MB at full rate -> t=2.0 s.
        assert_eq!((log[0].0, log[0].2), (1_500_000, 1));
        assert_eq!((log[1].0, log[1].2), (2_000_000, 2));
    }

    #[test]
    fn unused_share_goes_to_the_other_transfer() {
        // Sender has 10 MB/s up. Receiver 1 can only take 1 MB/s; receiver 2
        // can take 100 MB/s. Max-min: 1 MB/s and 9 MB/s (not 5 and 5).
        let specs = [spec(10 * MB, MB, 0), spec(MB, MB, 0), spec(MB, 100 * MB, 0)];
        let script = vec![(0, 1, blob_of_total(1_000_000)), (0, 2, blob_of_total(9_000_000))];
        let (mut sim, log) = build(&specs, vec![script, vec![], vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        assert_eq!(log.len(), 2);
        assert_eq!(log[0].0, 1_000_000);
        assert_eq!(log[1].0, 1_000_000);
    }

    #[test]
    fn downloads_share_a_downlink() {
        // Two fast senders, one receiver limited to 1 MB/s down.
        let specs = [spec(10 * MB, MB, 0), spec(10 * MB, MB, 0), spec(MB, MB, 0)];
        let (mut sim, log) =
            build(&specs, vec![vec![(0, 2, blob_of_total(1_000_000))], vec![(0, 2, blob_of_total(1_000_000))], vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        assert_eq!(log[0].0, 2_000_000);
        assert_eq!(log[1].0, 2_000_000);
    }

    #[test]
    fn small_messages_do_not_wait_behind_bulk() {
        let specs = [spec(MB, MB, 1), spec(MB, MB, 1)];
        let script = vec![(0, 1, blob_of_total(5_000_000)), (1_000, 1, Message::GetHead)];
        let (mut sim, log) = build(&specs, vec![script, vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        assert_eq!(log[0].3, 1); // the GetHead arrives first
        assert!(log[0].0 < 10_000);
        assert_eq!(log[1].0, 5_000_000 + 2_000);
    }

    #[test]
    fn small_messages_between_a_pair_keep_their_order() {
        // A big-ish small message followed immediately by a tiny one.
        let specs = [spec(100_000, 100_000, 1), spec(100_000, 100_000, 1)];
        let big = Message::WhoHas { names: vec![Hash::of(b"n"); 300] }; // ~9.6 KB, 96 ms
        let script = vec![(0, 1, big), (10, 1, Message::GetHead)];
        let (mut sim, log) = build(&specs, vec![script, vec![]]);
        sim.run();
        let log = log.lock().unwrap();
        assert!(log[0].3 > 1000, "the large request must arrive first");
        assert_eq!(log[1].3, 1);
        assert!(log[1].0 >= log[0].0);
    }

    #[test]
    fn cpu_time_scales_with_speed() {
        let work = Work { hash_bytes: 1_500_000, decode_bytes: 1_000_000, scan_values: 100_000 };
        let at = |cpu_milli| SimCtx { me: 0, now: 0, cpu_milli, out: Vec::new() }.cpu_time(work);
        assert_eq!(at(1000), 3_000); // 1 ms each
        assert_eq!(at(2000), 1_500);
        assert_eq!(at(500), 6_000);
    }

    #[test]
    fn runs_are_reproducible() {
        let run = || {
            let specs = [spec(3 * MB, 7 * MB, 3), spec(2 * MB, 5 * MB, 11), spec(MB, 9 * MB, 6)];
            let scripts = vec![
                vec![(0, 1, blob(700_000)), (5, 2, blob(300_000)), (900, 1, Message::GetHead)],
                vec![(100, 2, blob(1_200_000)), (200, 0, blob(50_000))],
                vec![(50, 0, blob(400_000)), (60, 1, blob(450_000))],
            ];
            let (mut sim, log) = build(&specs, scripts);
            let end = sim.run();
            let log = log.lock().unwrap().clone();
            (end, log, sim.stats().events, sim.stats().transfers)
        };
        let a = run();
        let b = run();
        assert_eq!(a, b);
        assert_eq!(a.1.len(), 7); // seven messages sent in total
        assert_eq!(a.3, 6); // six of them bulk
    }

    #[test]
    fn traffic_is_counted() {
        let specs = [spec(MB, MB, 0), spec(MB, MB, 0)];
        let (mut sim, _) = build(&specs, vec![vec![(0, 1, blob_of_total(100_000))], vec![]]);
        sim.run();
        let t = &sim.stats().traffic;
        assert_eq!((t[0].sent_msgs, t[0].sent_bytes), (1, 100_000));
        assert_eq!((t[1].recv_msgs, t[1].recv_bytes), (1, 100_000));
        assert_eq!(sim.stats().peak_transfers, 1);
    }

    #[test]
    fn run_until_stops_at_the_deadline() {
        let specs = [spec(MB, MB, 0), spec(MB, MB, 0)];
        let (mut sim, log) = build(&specs, vec![vec![(0, 1, blob_of_total(1_000_000))], vec![]]);
        sim.run_until(500_000);
        assert_eq!(sim.now(), 500_000);
        assert!(log.lock().unwrap().is_empty());
        sim.run();
        assert_eq!(log.lock().unwrap().len(), 1);
    }
}
