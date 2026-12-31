//! File reads with message delivery under the test's control.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};

use chorusdb_core::{Hash, Head, SignedHead, Signer, VerifiedBlob};
use chorusdb_net::{HolderEntry, Message, Micros, Net, Node, NodeId, SourceEntry, Work};
use chorusdb_node::cache::EvictionPolicy;
use chorusdb_node::client::{Announce, Client, ClientConfig, Local, Lost, Newest, SourcePolicy, Workload, SILENCE};
use chorusdb_node::cluster::{COORDINATOR, ORIGIN};
use chorusdb_node::shared;
use chorusdb_node::store::{Memory, Store};

#[derive(Default)]
struct Link {
    sent: Vec<Message>,
    /// Everything ever sent: when, to whom and what.
    log: Vec<(Micros, NodeId, Message)>,
    /// The connections dropped.
    reset: Vec<NodeId>,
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
    fn send(&mut self, to: NodeId, msg: Message) {
        self.log.push((self.now, to, msg.clone()));
        self.sent.push(msg);
    }
    fn set_timer(&mut self, after: Micros, token: u64) {
        self.timers.push(Reverse((self.now + after, token)));
    }
    fn cpu_time(&self, _work: Work) -> Micros {
        0
    }
    fn reset(&mut self, peer: NodeId) {
        self.reset.push(peer);
    }
}

impl Link {
    fn fire(&mut self, client: &mut Client) {
        let Reverse((at, token)) = self.timers.pop().unwrap();
        self.now = at;
        client.on_timer(token, self);
    }

    /// Let the time pass until `at`.
    fn until(&mut self, at: Micros, client: &mut Client) {
        while self.timers.peek().is_some_and(|Reverse((due, _))| *due <= at) {
            self.fire(client);
        }
        self.now = at;
    }

    /// When `msg` was sent to `to`.
    fn times(&self, to: NodeId, msg: &Message) -> Vec<Micros> {
        self.log.iter().filter(|(_, t, m)| *t == to && m == msg).map(|(at, _, _)| *at).collect()
    }

    /// The token of a timer that is due at `at`.
    fn token_at(&self, at: Micros) -> u64 {
        self.timers.iter().find(|Reverse((due, _))| *due == at).expect("a timer").0 .1
    }

    fn fresh(&mut self, client: &mut Client) -> Receiver<Newest> {
        let (tx, rx) = mpsc::channel();
        let request = Local::Head { fresh: true, reply: Box::new(move |h| tx.send(h).unwrap()) };
        client.on_local(Box::new(request), self);
        rx
    }

    fn read(&mut self, client: &mut Client, names: &[Hash]) -> Receiver<Result<Vec<VerifiedBlob>, Lost>> {
        let (tx, rx) = mpsc::channel();
        let blobs = names.iter().map(|n| (*n, None)).collect();
        let request = Local::Need { blobs, reply: Box::new(move |b| tx.send(b).unwrap()) };
        client.on_local(Box::new(request), self);
        rx
    }
}

fn config(budget_bytes: u64) -> ClientConfig {
    ClientConfig {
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
        check_every: 0,
    }
}

/// A client that has just asked to join.
fn start(store: impl Store + 'static, budget_bytes: u64) -> (Client, Link) {
    let report = shared(Default::default());
    let mut client = Client::with_store(config(budget_bytes), Workload::default(), report, Box::new(store));
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    (client, net)
}

fn signed(version: u64) -> SignedHead {
    Signer::from_seed([1; 32]).sign(Head { version, manifest: Hash::of(&version.to_le_bytes()) })
}

fn head(version: u64) -> Message {
    Message::HeadIs { head: signed(version) }
}

/// The version in an answer that says that the coordinator confirmed it.
fn version(answer: &Receiver<Newest>) -> Option<u64> {
    let newest = answer.try_recv().expect("an answer");
    assert_eq!((newest.out, newest.other), (None, None));
    newest.head.map(|head| head.version)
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
    assert_eq!(version(&first), Some(1));
    assert!(second.try_recv().is_err() && third.try_recv().is_err());
    assert_eq!(net.sent, [Message::GetHead]);
    client.on_message(COORDINATOR, head(2), &mut net);
    assert_eq!((version(&second), version(&third)), (Some(2), Some(2)));
}

#[test]
fn a_disconnect_answers_waiting_readers_and_only_a_later_reply_ends_it() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let first = net.fresh(&mut client);
    net.sent.clear();
    client.on_unreachable(COORDINATOR, &mut net);
    // It is looked for at once, and whoever waits is told what is known.
    assert!(net.sent.contains(&Message::Join));
    let told = first.try_recv().unwrap();
    assert_eq!(told.head.unwrap().version, 1);
    assert!(!told.out.unwrap().settled, "it may only be starting again");
    assert!(net.fresh(&mut client).try_recv().unwrap().out.is_some());

    net.now += SILENCE;
    assert!(net.fresh(&mut client).try_recv().unwrap().out.unwrap().settled);

    // It is back. From here on the question carries a number, so that the
    // answer to the first one, still on its way, cannot be taken for it.
    client.on_message(COORDINATOR, Message::Welcome { head: signed(2), peers: vec![] }, &mut net);
    net.sent.clear();
    let second = net.fresh(&mut client);
    assert_eq!(net.sent, [Message::GetHeadFor { epoch: 1 }]);
    client.on_message(COORDINATOR, head(1), &mut net);
    assert!(second.try_recv().is_err());
    client.on_message(COORDINATOR, Message::HeadFor { epoch: 1, head: signed(3) }, &mut net);
    assert_eq!(version(&second), Some(3));
}

#[test]
fn a_client_that_was_counted_as_gone_says_again_what_it_holds() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let held = blob(7, 10);
    keep(&mut client, &mut net, &held);
    net.sent.clear();
    // Named beside others it is only told who they are, as in any welcome.
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![3, 4] }, &mut net);
    assert_eq!(net.sent, []);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![2] }, &mut net);
    assert_eq!(net.sent, [Message::Have { names: vec![held.name()] }]);
}

/// A client that was in touch with `neighbours` when the coordinator went
/// out, a moment ago.
fn cut_off(neighbours: &[NodeId]) -> (Client, Link) {
    let (mut client, mut net) = start(Memory::new(), 1000);
    keep(&mut client, &mut net, &catalog(1));
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    client.on_unreachable(COORDINATOR, &mut net);
    for n in neighbours {
        client.on_message(*n, head(1), &mut net);
    }
    client.on_unreachable(ORIGIN, &mut net);
    (client, net)
}

/// The catalog that the head `signed(version)` names.
fn catalog(version: u64) -> VerifiedBlob {
    VerifiedBlob::seal(Arc::from(version.to_le_bytes()))
}

/// A client that starts again from its folder, where it holds the catalogs
/// of the versions `held` and has noted the head of version `noted`.
fn again(noted: u64, held: &[u64]) -> Client {
    let mut store = Memory::new();
    for version in held {
        store.put(&catalog(*version));
    }
    let report = shared(Default::default());
    Client::with_store(config(1000), Workload::default(), report, Box::new(store)).knowing(&[signed(noted)])
}

#[test]
fn without_the_coordinator_a_restarted_client_does_not_go_back() {
    let mut client = again(5, &[3]).carrying_on(vec![7]);
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    // A neighbour is behind, and this client even has all that belongs to
    // that older version.
    client.on_message(7, head(3), &mut net);
    let told = net.fresh(&mut client).try_recv().unwrap();
    assert_eq!((told.head.unwrap().version, told.out.unwrap().settled), (5, true));
    // The neighbour is shown the newer one in return.
    assert_eq!(net.times(7, &Message::HeadAnnounce { head: signed(5) }).len(), 2, "in greeting, and now");
}

#[test]
fn the_coordinator_has_the_last_word_on_the_version() {
    // Its folder was put back to an older state while this client was away.
    let mut client = again(5, &[3, 5]);
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(3), peers: vec![] }, &mut net);
    net.until(2_000_000, &mut client);
    client.on_unreachable(COORDINATOR, &mut net);
    let told = net.fresh(&mut client).try_recv().unwrap();
    assert_eq!(told.head.unwrap().version, 3, "as it answered while the coordinator was there");
}

#[test]
fn a_client_that_runs_does_not_go_back_with_the_coordinator() {
    let mut client = again(5, &[3, 5]);
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(5), peers: vec![] }, &mut net);
    // The coordinator is started again from an older copy of its folder.
    let answer = net.fresh(&mut client);
    client.on_message(COORDINATOR, head(3), &mut net);
    // It has not said that 5 is the newest, so nobody is told that it has.
    let told = answer.try_recv().unwrap();
    assert_eq!((told.head, told.held, told.out, told.other), (Some(signed(5).claimed()), true, None, Some(3)));
    assert_eq!(told.to_name(false), None);
    assert_eq!(told.to_name(true), Some((signed(5).claimed(), false)));
    client.on_unreachable(COORDINATOR, &mut net);
    client.on_message(7, head(3), &mut net);
    assert_eq!(net.fresh(&mut client).try_recv().unwrap().head.unwrap().version, 5);
}

#[test]
fn another_version_with_the_same_number_does_not_confirm_the_one_held() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(5), peers: vec![] }, &mut net);
    // Put back to version 4, it has made a version 5 of its own.
    let answer = net.fresh(&mut client);
    let another = Signer::from_seed([1; 32]).sign(Head { version: 5, manifest: Hash::of(b"another") });
    client.on_message(COORDINATOR, Message::HeadIs { head: another }, &mut net);
    let told = answer.try_recv().unwrap();
    assert_eq!((told.head, told.other), (Some(signed(5).claimed()), Some(5)));
    assert_eq!(told.to_name(false), None);
    // It goes on from there, and this client goes along.
    let answer = net.fresh(&mut client);
    client.on_message(COORDINATOR, head(6), &mut net);
    assert_eq!(version(&answer), Some(6));
}

#[test]
fn a_client_does_not_go_back_even_if_it_has_to_let_go_of_what_it_held() {
    let (mut client, mut net) = start(Memory::new(), 1000);
    for version in [1, 2, 3] {
        keep(&mut client, &mut net, &catalog(version));
    }
    client.on_message(COORDINATOR, Message::Welcome { head: signed(2), peers: vec![] }, &mut net);
    let answer = net.fresh(&mut client);
    client.on_message(COORDINATOR, head(2), &mut net);
    assert_eq!(version(&answer), Some(2));
    // A version 3 that only a neighbour speaks of. The coordinator was put
    // back, and has made another one with that number.
    client.on_message(7, Message::HeadAnnounce { head: signed(3) }, &mut net);
    let answer = net.fresh(&mut client);
    let another = Signer::from_seed([1; 32]).sign(Head { version: 3, manifest: Hash::of(b"another") });
    client.on_message(COORDINATOR, Message::HeadIs { head: another }, &mut net);
    assert_eq!(answer.try_recv().unwrap().to_name(false), Some((another.claimed(), true)));
    // It goes out before its catalog has come, and a neighbour is behind.
    client.on_unreachable(COORDINATOR, &mut net);
    client.on_message(7, head(1), &mut net);
    client.on_message(7, Message::HeadAnnounce { head: signed(3) }, &mut net);
    assert_eq!(net.fresh(&mut client).try_recv().unwrap().to_name(true), None);
}

#[test]
fn a_catalog_on_disk_is_not_the_newest_if_the_coordinator_has_another_one_with_that_number() {
    // The coordinator is slow to answer a client that has just been started.
    let mut client = again(5, &[5]);
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    net.until(SILENCE + 1, &mut client);
    let another = Signer::from_seed([1; 32]).sign(Head { version: 5, manifest: Hash::of(b"another") });
    client.on_message(COORDINATOR, Message::Welcome { head: another, peers: vec![] }, &mut net);
    // Whoever is told of a version from here on, it is not the one on disk.
    client.on_unreachable(COORDINATOR, &mut net);
    let told = net.fresh(&mut client).try_recv().unwrap();
    assert_eq!((told.head, told.held), (Some(another.claimed()), false));
}

#[test]
fn what_neighbours_say_of_a_newer_version_counts_less_than_the_coordinator() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    // A neighbour still speaks of a version the coordinator has forgotten.
    client.on_message(7, Message::HeadAnnounce { head: signed(5) }, &mut net);
    for _ in 0..2 {
        let answer = net.fresh(&mut client);
        client.on_message(COORDINATOR, head(1), &mut net);
        assert_eq!(version(&answer), Some(1));
        client.on_message(7, Message::HeadAnnounce { head: signed(5) }, &mut net);
    }
}

#[test]
fn a_version_is_not_named_before_its_catalog_is_held() {
    let (mut client, mut net) = start(Memory::new(), 1000);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(5), peers: vec![] }, &mut net);
    // The coordinator goes out before the catalog of version 5 has come.
    client.on_unreachable(COORDINATOR, &mut net);
    client.on_unreachable(ORIGIN, &mut net);
    let told = net.fresh(&mut client).try_recv().unwrap();
    assert_eq!((told.held, told.to_name(true)), (false, None));
    // A neighbour has version 4, and that is the first one to be named.
    client.on_message(7, head(4), &mut net);
    assert_eq!(net.fresh(&mut client).try_recv().unwrap().to_name(true), None);
    client.on_message(7, has(catalog(4).name(), &[7]), &mut net);
    client.on_message(7, Message::Blob { name: catalog(4).name(), bytes: catalog(4).share() }, &mut net);
    let told = net.fresh(&mut client).try_recv().unwrap();
    assert_eq!(told.to_name(true), Some((signed(4).claimed(), false)));
    assert_eq!(told.to_name(false), None);
}

#[test]
fn it_is_said_whether_the_catalog_of_the_newest_head_is_held() {
    let mut client = again(5, &[5]);
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    let told = |client: &mut Client, net: &mut Link| {
        client.on_unreachable(COORDINATOR, net);
        let newest = net.fresh(client).try_recv().unwrap();
        (newest.head.unwrap().version, newest.held)
    };
    assert_eq!(told(&mut client, &mut net), (5, true));
    // One that has only just joined for the first time has not got it yet.
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    assert_eq!(told(&mut client, &mut net), (1, false));
}

#[test]
fn a_client_that_does_not_share_asks_no_neighbour_even_while_cut_off() {
    let cfg = ClientConfig { peer_sharing: false, ..config(1000) };
    let mut client = Client::new(cfg, Workload::default(), shared(Default::default()));
    let mut net = Link::default();
    client.on_start(&mut net);
    net.fire(&mut client);
    client.on_message(COORDINATOR, head(1), &mut net);
    client.on_local(Box::new(Local::Neighbours(vec![3, 4])), &mut net);
    let (a, b) = (blob(1, 10), blob(2, 10));
    let first = net.read(&mut client, &[a.name()]);
    client.on_unreachable(COORDINATOR, &mut net);
    // The origin still answers.
    client.on_message(ORIGIN, Message::Blob { name: a.name(), bytes: a.share() }, &mut net);
    assert!(first.try_recv().unwrap().is_ok());
    let second = net.read(&mut client, &[b.name()]);
    client.on_unreachable(ORIGIN, &mut net);
    net.until(2 * SILENCE, &mut client);
    assert_eq!(second.try_recv().unwrap(), Err(Lost::CutOff { name: b.name(), asked: 0 }));
    let to_others: Vec<_> = net.log.iter().filter(|(_, to, _)| ![ORIGIN, COORDINATOR].contains(to)).collect();
    assert!(to_others.is_empty(), "{to_others:?}");
}

#[test]
fn a_head_somebody_made_up_is_not_looked_at_twice() {
    let (mut client, mut net) = cut_off(&[3]);
    net.sent.clear();
    let forged = Signer::from_seed([9; 32]).sign(Head { version: 8, manifest: Hash::of(b"forged") });
    client.on_message(3, Message::HeadAnnounce { head: forged }, &mut net);
    client.on_message(3, Message::HeadIs { head: forged }, &mut net);
    assert_eq!(net.sent, [], "nobody is asked for its catalog, and nobody is told of it");
    assert_eq!(net.fresh(&mut client).try_recv().unwrap().head.unwrap().version, 1);
    // So is one from a folder that somebody wrote to.
    let mut client = again(1, &[]).knowing(&[forged]).carrying_on(vec![3]);
    let mut net = Link::default();
    client.on_start(&mut net);
    net.until(SILENCE, &mut client);
    client.on_message(3, head(1), &mut net);
    net.until(2 * SILENCE, &mut client);
    assert_eq!(net.times(3, &Message::WhoHas { names: vec![forged.claimed().manifest] }), []);
    assert!(!net.times(3, &Message::WhoHas { names: vec![catalog(1).name()] }).is_empty());
}

#[test]
fn while_cut_off_the_first_neighbour_to_say_yes_is_enough() {
    let (mut client, mut net) = cut_off(&[3, 4, 5]);
    let wanted = blob(1, 10);
    let name = wanted.name();
    let read = net.read(&mut client, &[name]);
    for n in [3, 4, 5] {
        assert_eq!(net.times(n, &Message::WhoHas { names: vec![name] }), [0], "all are asked at once");
    }
    client.on_message(3, has(name, &[]), &mut net);
    // (What it says of others does not count. They were asked themselves.)
    client.on_message(3, has(name, &[9]), &mut net);
    assert!(!net.log.iter().any(|(_, _, msg)| matches!(msg, Message::Get { .. })));
    client.on_message(4, has(name, &[4, 9]), &mut net);
    assert_eq!(net.times(4, &Message::Get { name }), [0], "5 is not waited for");
    assert_eq!(net.times(9, &Message::Get { name }), []);
    client.on_message(4, Message::Blob { name, bytes: wanted.share() }, &mut net);
    assert!(read.try_recv().unwrap().is_ok());
    // When the coordinator is back it hears of what was fetched meanwhile.
    net.sent.clear();
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    assert!(net.sent.iter().any(|msg| matches!(msg, Message::Have { names } if names.contains(&name))));
}

#[test]
fn a_neighbour_that_does_not_answer_is_waited_for_once() {
    let (mut client, mut net) = cut_off(&[3, 4]);
    net.until(SILENCE, &mut client); // it is not just being started again
    client.on_message(4, head(1), &mut net);
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let read = net.read(&mut client, &[a]);
    client.on_message(3, has(a, &[]), &mut net);
    net.until(2 * SILENCE - 1, &mut client);
    assert!(read.try_recv().is_err());
    net.until(2 * SILENCE, &mut client);
    client.on_message(3, has(a, &[]), &mut net); // its answers were old: asked once more
    assert_eq!(read.try_recv().unwrap(), Err(Lost::CutOff { name: a, asked: 1 }));
    let read = net.read(&mut client, &[b]);
    client.on_message(3, has(b, &[]), &mut net);
    assert_eq!(read.try_recv().unwrap(), Err(Lost::CutOff { name: b, asked: 1 }), "at once");
}

#[test]
fn a_question_that_is_lost_with_its_connection_is_asked_again() {
    let (mut client, mut net) = cut_off(&[3]);
    let name = Hash::of(b"a");
    let _read = net.read(&mut client, &[name]);
    client.on_unreachable(3, &mut net);
    assert_eq!(net.times(3, &Message::WhoHas { names: vec![name] }).len(), 2);
    client.on_message(3, has(name, &[3]), &mut net);
    assert_eq!(net.times(3, &Message::Get { name }).len(), 1);

    // Not for ever: with 4 there to be waited for, 3 is asked once more.
    let (mut client, mut net) = cut_off(&[3, 4]);
    let _read = net.read(&mut client, &[name]);
    for _ in 0..5 {
        client.on_unreachable(3, &mut net);
        client.on_message(3, head(1), &mut net);
    }
    assert_eq!(net.times(3, &Message::WhoHas { names: vec![name] }).len(), 2);
}

#[test]
fn before_a_blob_is_given_up_on_the_neighbours_are_asked_again() {
    let (mut client, mut net) = cut_off(&[3]);
    let name = Hash::of(b"a");
    let read = net.read(&mut client, &[name]);
    client.on_message(3, has(name, &[]), &mut net);
    // It has got it since, from somebody this client cannot reach.
    net.until(SILENCE, &mut client);
    assert!(read.try_recv().is_err());
    assert_eq!(net.times(3, &Message::WhoHas { names: vec![name] }).len(), 2);
    client.on_message(3, has(name, &[3]), &mut net);
    assert_eq!(net.times(3, &Message::Get { name }), [SILENCE]);

    // But not for ever, however slowly the answers come.
    let name = Hash::of(b"b");
    let read = net.read(&mut client, &[name]);
    for _ in 0..4 {
        assert!(read.try_recv().is_err());
        net.until(net.now + SILENCE / 2, &mut client);
        client.on_message(3, has(name, &[]), &mut net);
    }
    assert_eq!(read.try_recv().unwrap(), Err(Lost::CutOff { name, asked: 1 }));
}

#[test]
fn whoever_sent_wrong_bytes_is_not_asked_for_a_while() {
    let (mut client, mut net) = cut_off(&[3, 4]);
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let first = net.read(&mut client, &[a]);
    client.on_message(3, has(a, &[3]), &mut net);
    client.on_message(3, Message::Blob { name: a, bytes: Arc::from(*b"x") }, &mut net);
    client.on_message(3, has(a, &[3]), &mut net);
    client.on_message(4, has(a, &[4]), &mut net);
    assert_eq!((net.times(3, &Message::Get { name: a }).len(), net.times(4, &Message::Get { name: a }).len()), (1, 1));
    client.on_message(4, Message::Blob { name: a, bytes: Arc::from(*b"a") }, &mut net);
    assert_eq!(first.try_recv().unwrap().unwrap()[0].bytes(), b"a");
    let _second = net.read(&mut client, &[b]);
    client.on_message(3, has(b, &[3]), &mut net);
    assert_eq!(net.times(3, &Message::Get { name: b }), []);
}

#[test]
fn a_neighbour_that_says_yes_and_then_no_is_asked_for_a_blob_once() {
    let (mut client, mut net) = cut_off(&[3]);
    let name = Hash::of(b"a");
    let read = net.read(&mut client, &[name]);
    while read.try_recv().is_err() {
        client.on_message(3, has(name, &[3]), &mut net);
        client.on_message(3, Message::Missing { name }, &mut net);
        net.until(net.now + SILENCE / 2, &mut client);
        assert!(net.now < 10 * SILENCE);
    }
    assert_eq!(net.times(3, &Message::Get { name }), [0]);
}

#[test]
fn a_neighbour_that_says_yes_and_does_not_send_is_given_up_on() {
    const SECOND: Micros = 1_000_000;
    // How long each of them is given: one that is only talking, and one of
    // whose answer some bytes come in all the time.
    for (sending, least, most) in [(false, 5, 20), (true, 100, 121)] {
        let (mut client, mut net) = cut_off(&[3, 4]);
        // The first blob came very slowly. That is no reason to wait for
        // hours for the next one.
        let slow = Hash::of(b"slow");
        let _slow = net.read(&mut client, &[slow]);
        client.on_message(3, has(slow, &[3]), &mut net);
        net.until(4 * SECOND, &mut client);
        client.on_message(3, Message::Blob { name: slow, bytes: Arc::from(*b"slow") }, &mut net);
        let (tx, read) = mpsc::channel();
        let name = Hash::of(b"a");
        let blobs = vec![(name, Some(1 << 20))];
        client.on_local(Box::new(Local::Need { blobs, reply: Box::new(move |b| tx.send(b).unwrap()) }), &mut net);
        client.on_message(3, has(name, &[3]), &mut net);
        client.on_message(4, has(name, &[4]), &mut net);
        let asked = net.now;
        assert_eq!(net.times(3, &Message::Get { name }).len() + net.times(4, &Message::Get { name }).len(), 1);
        let (first, other) = if net.times(3, &Message::Get { name }).is_empty() { (4, 3) } else { (3, 4) };
        while net.times(other, &Message::Get { name }).is_empty() {
            assert!(net.now < asked + most * SECOND, "{sending}: still waiting");
            net.until(net.now + SECOND, &mut client);
            client.on_message(first, head(1), &mut net);
            if sending {
                client.on_progress(first, &mut net);
            }
        }
        assert!(net.now >= asked + least * SECOND, "{sending}: after {}", net.now - asked);
        assert!(read.try_recv().is_err());
        assert!(!net.reset.contains(&first), "it is there: its connection is left alone");
    }
}

#[test]
fn a_request_the_origin_never_answers_is_sent_again() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let name = Hash::of(b"a");
    let read = net.read(&mut client, &[name]);
    client.on_message(COORDINATOR, no_holders(name), &mut net);
    let asked = |net: &Link| {
        net.times(ORIGIN, &Message::GetIfIdle { name }).len() + net.times(ORIGIN, &Message::Get { name }).len()
    };
    assert_eq!(asked(&net), 1);
    // The coordinator is there all the time.
    let mut answered = 0;
    while asked(&net) == 1 {
        assert!(net.now < 40_000_000, "the request is lost for good");
        net.until(net.now + 100_000, &mut client);
        let questions = net.times(COORDINATOR, &Message::GetHead).len();
        for _ in answered..questions {
            client.on_message(COORDINATOR, head(1), &mut net);
        }
        answered = questions;
    }
    assert!(net.now >= 30_000_000, "an origin may take its time");
    assert_eq!(net.reset, [ORIGIN]);
    client.on_message(ORIGIN, Message::Blob { name, bytes: Arc::from(*b"a") }, &mut net);
    assert!(read.try_recv().unwrap().is_ok());
}

#[test]
fn the_list_of_files_to_go_on_with_is_not_evicted() {
    let (mut client, mut net) = start(Memory::new(), 100);
    keep(&mut client, &mut net, &catalog(1));
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    for fill in 0..5 {
        keep(&mut client, &mut net, &blob(fill, 90));
    }
    client.on_message(3, Message::Get { name: catalog(1).name() }, &mut net);
    assert!(matches!(net.sent.last(), Some(Message::Blob { .. })), "{:?}", net.sent.last());
}

/// The token of the timer for directory answers that do not come.
const LOOKUP: u64 = 9;

/// What a neighbour says when it is asked who has `name`.
fn has(name: Hash, holders: &[NodeId]) -> Message {
    Message::Holders { entries: vec![HolderEntry { name, replicas: holders.len() as u32, holders: holders.to_vec() }] }
}

fn no_holders(name: Hash) -> Message {
    Message::Sources { entries: vec![SourceEntry { name, replicas: 0, holders: vec![], fetching: vec![] }] }
}

#[test]
fn clients_do_not_wait_in_a_circle_for_what_nobody_has() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let name = Hash::of(b"gone");
    let read = net.read(&mut client, &[name]);
    // Asked while this client may still get it from the origin: it says
    // nothing yet.
    client.on_message(5, Message::Get { name }, &mut net);
    let fetching = vec![(3, 1000), (4, 1000)];
    let entries = vec![SourceEntry { name, replicas: 0, holders: vec![], fetching }];
    client.on_message(COORDINATOR, Message::Sources { entries }, &mut net);
    assert_eq!(net.times(5, &Message::Missing { name }), []);
    client.on_message(ORIGIN, Message::Missing { name }, &mut net);
    // From here on it can only wait for one of the others, and says so to
    // whoever waits for it.
    let first = if net.times(3, &Message::Get { name }).is_empty() { 4 } else { 3 };
    assert_eq!(net.times(first, &Message::Get { name }).len(), 1);
    assert_eq!(net.times(5, &Message::Missing { name }).len(), 1);
    client.on_message(6, Message::Get { name }, &mut net);
    assert_eq!(net.times(6, &Message::Missing { name }).len(), 1);
    for n in [first, 7 - first] {
        assert_eq!(net.times(n, &Message::Get { name }).len(), 1);
        client.on_message(n, Message::Missing { name }, &mut net);
    }
    assert!(read.try_recv().is_err(), "the neighbours are asked once whether they have it");
    for n in [3, 4, 5, 6] {
        client.on_message(n, has(name, &[]), &mut net);
    }
    assert_eq!(read.try_recv().unwrap(), Err(Lost::Nobody(name)));
    assert_eq!(net.now, 0, "all of that at once");
}

#[test]
fn a_coordinator_that_stays_silent_is_given_up_on_in_three_seconds() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    net.now += 60_000_000; // nothing is asked for a minute, and nothing is wrong
    let asked = net.now;
    let first = net.fresh(&mut client);
    let second = net.fresh(&mut client);
    while first.try_recv().is_err() {
        assert!(net.now <= asked + SILENCE);
        net.fire(&mut client);
    }
    assert_eq!(net.now, asked + SILENCE);
    let told = second.try_recv().unwrap();
    assert_eq!((told.head.unwrap().version, told.out.unwrap().settled), (1, true));
    // The connection it did not answer on is not used for the next knock.
    assert_eq!(net.reset, [COORDINATOR]);
}

#[test]
fn a_coordinator_that_is_only_slow_is_not_given_up_on() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let name = Hash::of(b"a");
    let head_wanted = net.fresh(&mut client);
    let _read = net.read(&mut client, &[name]);
    // It answers in order: the first answer shows that it is there.
    net.now += SILENCE - 1;
    client.on_message(COORDINATOR, head(1), &mut net);
    assert_eq!(version(&head_wanted), Some(1));
    net.now += SILENCE - 1;
    client.on_timer(net.token_at(SILENCE), &mut net);
    assert!(net.fresh(&mut client).try_recv().is_err(), "it is still being asked");
}

#[test]
fn coming_back_repeats_only_unanswered_lookups_even_when_the_origin_is_still_fetching() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let read = net.read(&mut client, &[a, b]);
    assert!(net.sent.contains(&Message::GetIfIdle { name: a }));
    client.on_message(COORDINATOR, no_holders(b), &mut net);
    client.on_message(7, Message::HeadAnnounce { head: signed(1) }, &mut net);
    net.sent.clear();
    client.on_unreachable(COORDINATOR, &mut net);
    // In place of the directory, the one neighbour is asked, also about the
    // blob the origin is sending: it may be gone as well.
    let mut both = vec![a, b];
    both.sort();
    assert!(net.sent.contains(&Message::WhoHas { names: both.clone() }));
    client.on_message(7, Message::HeadAnnounce { head: signed(1) }, &mut net);
    net.sent.clear();
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    // Neither question to the neighbour was answered.
    assert_eq!(net.sent, [Message::WhoHas { names: both }], "the coordinator, now that it is back");
    client.on_message(ORIGIN, Message::Missing { name: a }, &mut net);
    client.on_message(COORDINATOR, no_holders(a), &mut net);
    // Nobody is named. Before the read fails, the neighbours have a word:
    // one of them may be cut off, and then the directory knows nothing of it.
    assert!(read.try_recv().is_err());
    client.on_message(7, has(a, &[]), &mut net);
    assert_eq!(read.try_recv().unwrap(), Err(Lost::Nobody(a)));
}

#[test]
fn one_timer_expires_lookups_in_order_without_restarting_a_healthy_transfer() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let first = net.read(&mut client, &[a]);
    net.now += 1;
    let second = net.read(&mut client, &[b]);
    // The coordinator is heard from all the time; it just says nothing about
    // these two. (The timer that watches for its silence is not of interest.)
    client.on_message(COORDINATOR, Message::HeadAnnounce { head: signed(1) }, &mut net);
    net.timers.retain(|Reverse((_, token))| *token == LOOKUP);
    assert_eq!(net.timers.len(), 1);
    assert!(net.sent.contains(&Message::GetIfIdle { name: b }));
    client.on_message(ORIGIN, Message::Busy { name: a, retry_after_ms: 10 }, &mut net);
    net.sent.clear();
    // No directory reply or disconnect for either lookup.
    client.on_message(COORDINATOR, Message::HeadAnnounce { head: signed(1) }, &mut net);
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
            client.on_message(3, has(b, &[]), &mut net);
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
fn a_request_that_waits_here_outlives_the_news_of_a_lost_message() {
    let (mut client, mut net) = start(Memory::new(), 100);
    client.on_message(COORDINATOR, Message::Welcome { head: signed(1), peers: vec![] }, &mut net);
    let wanted = blob(1, 40);
    let name = wanted.name();
    let read = net.read(&mut client, &[name]);
    assert_eq!(net.times(ORIGIN, &Message::GetIfIdle { name }).len(), 1);
    // Another client asks for it too, and is given it when it is here.
    client.on_message(3, Message::Get { name }, &mut net);
    // Something sent to that one a while ago did not get there.
    client.on_unreachable(3, &mut net);
    let answer = Message::Blob { name, bytes: wanted.share() };
    client.on_message(ORIGIN, answer.clone(), &mut net);
    assert!(read.try_recv().unwrap().is_ok());
    assert_eq!(net.times(3, &answer).len(), 1);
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
