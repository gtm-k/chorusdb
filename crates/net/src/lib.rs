//! # chorusdb-net
//!
//! The network as nodes see it, and two implementations of it.
//!
//! A node is a state machine ([`Node`]). It is handed a [`Net`] whenever
//! something happens (it starts, a message arrives, a timer fires) and reacts
//! by sending messages and setting timers. It never touches a socket or a
//! clock itself, so the same node code runs on:
//!
//! * [`sim`] — a deterministic simulated network with a virtual clock and
//!   per-node bandwidth, latency and CPU speed (experiments run here);
//! * [`tcp`] — real TCP on localhost (end-to-end check).
#![forbid(unsafe_code)]

pub mod protocol;
pub mod registry;
pub mod sim;
pub mod tcp;

pub use protocol::{HolderEntry, Message, SourceEntry};

/// A node's address.
pub type NodeId = u32;

/// Time or duration in microseconds. On the simulator this is virtual time
/// since the start of the run; on TCP it is wall-clock time since start.
pub type Micros = u64;

/// One second in [`Micros`].
pub const SECOND: Micros = 1_000_000;
/// One millisecond in [`Micros`].
pub const MILLI: Micros = 1_000;

/// An amount of local computation, in units the simulator can price.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Work {
    /// Bytes hashed (chunk verification).
    pub hash_bytes: u64,
    /// Bytes decoded from chunk form.
    pub decode_bytes: u64,
    /// Values scanned by a query.
    pub scan_values: u64,
}

/// What a node can do to the outside world.
pub trait Net {
    /// This node's address.
    fn me(&self) -> NodeId;
    /// The current time.
    fn now(&self) -> Micros;
    /// Send a message. Delivery is reliable; ordering between two nodes is
    /// preserved for small messages but bulk transfers may overtake each
    /// other.
    fn send(&mut self, to: NodeId, msg: Message);
    /// Ask for [`Node::on_timer`] to be called with `token` after `after`.
    fn set_timer(&mut self, after: Micros, token: u64);
    /// How long this node should wait to account for `work` it has just
    /// done. The simulator returns the modelled duration for this node's CPU
    /// speed; a real transport returns 0 because the work took real time.
    fn cpu_time(&self, work: Work) -> Micros;
    /// `peer` has not answered for so long that the connection to it is not
    /// to be relied on: drop it, with whatever is still on its way, and open
    /// a new one for the next message. (After a link has been dead for a
    /// while, an old connection takes about as long again to notice that it
    /// is back.) One that has only just been opened is kept: over a slow
    /// link the answer may still be on its way. Nothing to do for a
    /// transport without connections.
    fn reset(&mut self, _peer: NodeId) {}
    /// Whether a request for the blob `name` that is sent to `peer` is
    /// answered from somewhere else (a web address, say). Its answer then
    /// comes, and says that it is from `peer`, even if `peer` itself cannot
    /// be reached.
    fn elsewhere(&self, _peer: NodeId, _name: &chorusdb_core::Hash) -> bool {
        false
    }
}

/// A request handed to a node by the program it runs in, not by the
/// network: for example "the reader on this machine needs these blocks".
/// Each kind of node says which types it understands.
pub type LocalRequest = Box<dyn core::any::Any + Send>;

/// A node: origin, coordinator or client.
pub trait Node: Send {
    /// Called once when the network starts.
    fn on_start(&mut self, net: &mut dyn Net);
    /// Called for each message delivered to this node.
    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net);
    /// Called when a timer set with [`Net::set_timer`] fires.
    fn on_timer(&mut self, token: u64, net: &mut dyn Net);
    /// Called for each request from the program this node runs in. A node
    /// that takes none ignores them.
    fn on_local(&mut self, _request: LocalRequest, _net: &mut dyn Net) {}
    /// Called by a transport that can tell when `peer` has gone away: its
    /// connection closed, or it could not be reached. Messages sent to it
    /// since may be lost. The simulator never calls this.
    fn on_unreachable(&mut self, _peer: NodeId, _net: &mut dyn Net) {}
    /// Called by a transport while a long message from `peer` is still
    /// coming in: `peer` is slow, not gone.
    fn on_progress(&mut self, _peer: NodeId, _net: &mut dyn Net) {}
}
