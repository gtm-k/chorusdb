//! File reads with message delivery under the test's control.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};

use chorusdb_core::{Hash, Head, Signer, VerifiedBlob};
use chorusdb_net::{Message, Micros, Net, Node, NodeId, SourceEntry, Work};
use chorusdb_node::cache::EvictionPolicy;
use chorusdb_node::client::{Announce, Client, ClientConfig, Local, SourcePolicy, Workload};
use chorusdb_node::cluster::{COORDINATOR, ORIGIN};
use chorusdb_node::shared;
use chorusdb_node::store::{Memory, Store};

#[derive(Default)]
struct Link {
    sent: Vec<Message>,
    now: Micros,
    timers: BinaryHeap<Reverse<(Micros, u64)>>,
}

impl Net for Link {
    fn me(&self) -> NodeId {
        2
    }
    fn now(&self) -> Micros {
        self.now
    }
    fn send(&mut self, _to: NodeId, msg: Message) {
        self.sent.push(msg);
    }
    fn set_timer(&mut self, after: Micros, token: u64) {
        self.timers.push(Reverse((self.now + after, token)));
    }
    fn cpu_time(&self, _work: Work) -> Micros {
        0
    }
}

impl Link {
    fn fire(&mut self, client: &mut Client) {
        let Reverse((at, token)) = self.timers.pop().unwrap();
        self.now = at;
        client.on_timer(token, self);
    }

    fn fresh(&mut self, client: &mut Client) -> Receiver<Option<Head>> {
        let (tx, rx) = mpsc::channel();
        let request = Local::Head { fresh: true, reply: Box::new(move |h| tx.send(h).unwrap()) };
        client.on_local(Box::new(request), self);
        rx
    }

    fn read(&mut self, client: &mut Client, names: &[Hash]) -> Receiver<Result<Vec<VerifiedBlob>, String>> {
        let (tx, rx) = mpsc::channel();
        let blobs = names.iter().map(|n| (*n, None)).collect();
        let request = Local::Need { blobs, reply: Box::new(move |b| tx.send(b).unwrap()) };
        client.on_local(Box::new(request), self);
        rx
    }
}

fn start(store: impl Store + 'static, budget_bytes: u64) -> (Client, Link) {
    let cfg = ClientConfig {
        origin: ORIGIN,
        coordinator: COORDINATOR,
        coordinator_key: Signer::from_seed([1; 32]).public_key(),
        peer_sharing: true,
        source: SourcePolicy::Soonest,
        budget_bytes,
        eviction: EvictionPolicy::Lru,
        well_replicated: 3,
        max_parallel: 6,
        max_per_peer: 2,
        gossip_fanout: 3,
        announce: Announce::EachChunk,
        seed: 0,
        tables: false,
        share_fetches: true,
        deadlines: true,
    };
    let mut client = Client::with_store(cfg, Workload::default(), shared(Default::default()), Box::new(store));
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    (client, net)
}

fn head(version: u64) -> Message {
    let signed = Signer::from_seed([1; 32]).sign(Head { version, manifest: Hash::of(&version.to_le_bytes()) });
    Message::HeadIs { head: signed }
}

#[test]
fn readers_arriving_after_a_pull_share_the_next_one() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let first = net.fresh(&mut client);
    // The answer was sent at version 1. Version 2 is committed before
    // two more readers start, while the first answer is in transit.
    let second = net.fresh(&mut client);
    let third = net.fresh(&mut client);
    assert_eq!(net.sent, [Message::Join, Message::GetHead]);
    net.sent.clear();
    client.on_message(COORDINATOR, head(1), &mut net);
    assert_eq!(first.try_recv().unwrap().unwrap().version, 1);
    assert!(second.try_recv().is_err() && third.try_recv().is_err());
    assert_eq!(net.sent, [Message::GetHead]);
    client.on_message(COORDINATOR, head(2), &mut net);
    assert_eq!(second.try_recv().unwrap().unwrap().version, 2);
    assert_eq!(third.try_recv().unwrap().unwrap().version, 2);
}

#[test]
fn a_disconnect_retries_all_waiting_readers_with_one_pull() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let first = net.fresh(&mut client);
    client.on_unreachable(COORDINATOR, &mut net);
    net.sent.clear();
    let second = net.fresh(&mut client);
    net.fire(&mut client);
    assert_eq!(net.sent, [Message::Join, Message::GetHeadFor { epoch: 1 }]);
    // A delayed reply from the first connection must not satisfy the retry.
    client.on_message(COORDINATOR, head(1), &mut net);
    assert!(first.try_recv().is_err() && second.try_recv().is_err());
    let Message::HeadIs { head } = head(2) else { unreachable!() };
    client.on_message(COORDINATOR, Message::HeadFor { epoch: 1, head }, &mut net);
    assert_eq!(first.try_recv().unwrap().unwrap().version, 2);
    assert_eq!(second.try_recv().unwrap().unwrap().version, 2);
}

fn no_holders(name: Hash) -> Message {
    Message::Sources { entries: vec![SourceEntry { name, replicas: 0, holders: vec![], fetching: vec![] }] }
}

#[test]
fn a_lost_head_reply_cannot_block_later_readers() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let first = net.fresh(&mut client);
    let second = net.fresh(&mut client);
    net.sent.clear();
    net.fire(&mut client);
    assert!(first.try_recv().unwrap().is_none());
    assert_eq!(net.sent, [Message::GetHeadFor { epoch: 1 }]);
    client.on_message(COORDINATOR, head(1), &mut net);
    assert!(second.try_recv().is_err());
    let Message::HeadIs { head } = head(2) else { unreachable!() };
    client.on_message(COORDINATOR, Message::HeadFor { epoch: 1, head }, &mut net);
    assert_eq!(second.try_recv().unwrap().unwrap().version, 2);
    net.fire(&mut client);
    assert!(net.timers.is_empty());
}

#[test]
fn rejoin_repeats_only_unanswered_lookups_even_when_the_origin_is_still_fetching() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let read = net.read(&mut client, &[a, b]);
    assert!(net.sent.contains(&Message::GetIfIdle { name: a }));
    client.on_message(COORDINATOR, no_holders(b), &mut net);
    net.sent.clear();
    client.on_unreachable(COORDINATOR, &mut net);
    net.fire(&mut client);
    assert_eq!(net.sent, [Message::Join, Message::WhoHas { names: vec![a] }]);
    client.on_message(ORIGIN, Message::Missing { name: a }, &mut net);
    client.on_message(COORDINATOR, no_holders(a), &mut net);
    assert!(read.try_recv().unwrap().is_err());
}

#[test]
fn losing_the_repeated_lookup_cannot_strand_a_read_after_the_origin_failed() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let name = Hash::of(b"a");
    let read = net.read(&mut client, &[name]);
    client.on_unreachable(COORDINATOR, &mut net);
    net.fire(&mut client);
    assert_eq!(net.sent.iter().filter(|m| matches!(m, Message::WhoHas { .. })).count(), 2);
    client.on_message(ORIGIN, Message::Missing { name }, &mut net);
    assert!(read.try_recv().is_err());
    net.sent.clear();
    net.fire(&mut client);
    assert!(read.try_recv().unwrap().is_err());
    assert!(net.sent.is_empty() && net.timers.is_empty());
}

#[test]
fn one_timer_expires_lookups_in_order_without_restarting_a_healthy_transfer() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let first = net.read(&mut client, &[a]);
    net.now += 1;
    let second = net.read(&mut client, &[b]);
    assert_eq!(net.timers.len(), 1);
    assert!(net.sent.contains(&Message::GetIfIdle { name: b }));
    client.on_message(ORIGIN, Message::Busy { name: a, retry_after_ms: 10 }, &mut net);
    net.sent.clear();
    // No directory reply or disconnect for either lookup.
    net.fire(&mut client);
    assert_eq!(net.sent, [Message::Get { name: a }]);
    net.fire(&mut client);
    assert_eq!(net.sent, [Message::Get { name: a }]);
    assert!(net.timers.is_empty());
    client.on_message(ORIGIN, Message::Blob { name: a, bytes: Arc::from(*b"a") }, &mut net);
    client.on_message(ORIGIN, Message::Blob { name: b, bytes: Arc::from(*b"b") }, &mut net);
    assert!(first.try_recv().unwrap().is_ok() && second.try_recv().unwrap().is_ok());
}

#[test]
fn the_last_pin_releases_excess_bytes_on_success_or_failure() {
    for fail in [false, true] {
        let (mut client, mut net) = start(Memory::new(), 1);
        let (a, b) = (Hash::of(b"aa"), Hash::of(b"bb"));
        let read = net.read(&mut client, &[a, b]);
        client.on_message(ORIGIN, Message::Blob { name: a, bytes: Arc::from(*b"aa") }, &mut net);
        client.on_message(3, Message::Get { name: a }, &mut net);
        assert!(matches!(net.sent.last(), Some(Message::Blob { .. })));
        if fail {
            client.on_message(COORDINATOR, no_holders(b), &mut net);
            client.on_message(ORIGIN, Message::Missing { name: b }, &mut net);
            assert!(read.try_recv().unwrap().is_err());
        } else {
            client.on_message(ORIGIN, Message::Blob { name: b, bytes: Arc::from(*b"bb") }, &mut net);
            let blocks = read.try_recv().unwrap().unwrap();
            assert_eq!((blocks[0].bytes(), blocks[1].bytes()), (&b"aa"[..], &b"bb"[..]));
        }
        client.on_message(3, Message::Get { name: a }, &mut net);
        assert_eq!(net.sent.last(), Some(&Message::Missing { name: a }));
    }
}

#[test]
fn a_restarted_node_trims_its_store_before_advertising_it() {
    let mut store = Memory::new();
    let blob = VerifiedBlob::seal(Arc::from(*b"aa"));
    store.put(&blob);
    let (mut client, mut net) = start(store, 1);
    assert_eq!(net.sent, [Message::Join]);
    client.on_message(3, Message::Get { name: blob.name() }, &mut net);
    assert_eq!(net.sent.last(), Some(&Message::Missing { name: blob.name() }));
}

fn blob(fill: u8, len: usize) -> VerifiedBlob {
    VerifiedBlob::seal(Arc::from(vec![fill; len]))
}

fn keep(client: &mut Client, net: &mut Link, blob: &VerifiedBlob) {
    let (tx, rx) = mpsc::channel();
    let request = Local::Keep { blob: blob.clone(), reply: Box::new(move |()| tx.send(()).unwrap()) };
    client.on_local(Box::new(request), net);
    rx.try_recv().expect("kept at once");
}

#[test]
fn a_blob_made_on_this_machine_is_announced_and_served() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let made = blob(1, 40);
    net.sent.clear();
    keep(&mut client, &mut net, &made);
    assert_eq!(net.sent, [Message::Have { names: vec![made.name()] }]);
    net.sent.clear();
    client.on_message(7, Message::Get { name: made.name() }, &mut net);
    assert_eq!(net.sent, [Message::Blob { name: made.name(), bytes: made.share() }]);
    let read = net.read(&mut client, &[made.name()]);
    assert_eq!(read.try_recv().unwrap().unwrap()[0].bytes(), made.bytes());
}

#[test]
fn a_blob_made_here_while_it_is_being_fetched_ends_every_wait_for_it() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let made = blob(1, 40);
    let name = made.name();
    let read = net.read(&mut client, &[name]);
    assert!(net.sent.contains(&Message::GetIfIdle { name }));
    client.on_message(7, Message::Get { name }, &mut net); // held until the blob is here
    net.sent.clear();
    keep(&mut client, &mut net, &made);
    assert_eq!(read.try_recv().unwrap().unwrap()[0].bytes(), made.bytes());
    assert!(net.sent.contains(&Message::Blob { name, bytes: made.share() }));
    // The origin's answer comes after all. It does not have the blob, and
    // that takes nothing away.
    client.on_message(ORIGIN, Message::Missing { name }, &mut net);
    client.on_message(COORDINATOR, no_holders(name), &mut net);
    let again = net.read(&mut client, &[name]);
    assert_eq!(again.try_recv().unwrap().unwrap()[0].bytes(), made.bytes());
}

/// A cache folder whose files can be deleted from outside.
#[derive(Clone, Default)]
struct Folder(Arc<Mutex<Memory>>);

impl Store for Folder {
    fn size(&self, name: &Hash) -> Option<u64> {
        self.0.lock().unwrap().size(name)
    }
    fn list(&self) -> Vec<(Hash, u64)> {
        self.0.lock().unwrap().list()
    }
    fn put(&mut self, blob: &VerifiedBlob) -> bool {
        self.0.lock().unwrap().put(blob)
    }
    fn get(&mut self, name: &Hash) -> Option<VerifiedBlob> {
        self.0.lock().unwrap().get(name)
    }
    fn remove(&mut self, name: &Hash) {
        self.0.lock().unwrap().remove(name)
    }
}

#[test]
fn a_blob_handed_over_again_replaces_one_that_was_lost_from_the_folder() {
    let folder = Folder::default();
    let (mut client, mut net) = start(folder.clone(), 100);
    let made = blob(1, 40);
    keep(&mut client, &mut net, &made);
    *folder.0.lock().unwrap() = Memory::new(); // somebody empties the folder
    keep(&mut client, &mut net, &made);
    net.sent.clear();
    client.on_message(7, Message::Get { name: made.name() }, &mut net);
    assert_eq!(net.sent, [Message::Blob { name: made.name(), bytes: made.share() }]);
}

#[test]
fn blobs_made_here_go_like_any_other_when_the_room_is_needed() {
    let (mut client, mut net) = start(Memory::new(), 100);
    let (a, b, c) = (blob(1, 40), blob(2, 40), blob(3, 40));
    keep(&mut client, &mut net, &a);
    keep(&mut client, &mut net, &b);
    keep(&mut client, &mut net, &a); // handed over once more: used just now
    net.sent.clear();
    keep(&mut client, &mut net, &c);
    assert!(net.sent.contains(&Message::Dropped { names: vec![b.name()] }), "{:?}", net.sent);
    for (blob, held) in [(&a, true), (&b, false), (&c, true)] {
        net.sent.clear();
        client.on_message(7, Message::Get { name: blob.name() }, &mut net);
        assert_eq!(matches!(net.sent[..], [Message::Blob { .. }]), held);
    }
}
