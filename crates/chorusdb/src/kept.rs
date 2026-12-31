//! What a node writes down to be able to start without the main system.
//!
//! Normally a node learns everything when it joins: its id, the current
//! version, who the others are. If the machine that runs `chorusdb serve`
//! cannot be reached when a node starts, the node goes by what it wrote
//! into its cache folder in an earlier run:
//!
//! ```text
//! <cache>/swarm    the swarm's key, where this node listened, the version
//!                  notices it knew, and every other node with its address
//! <cache>/heads    the version notices alone, written the moment they change
//! ```
//!
//! Neither file is trusted. A version notice counts only if it carries the
//! coordinator's signature, which is checked again when it is read. A wrong
//! address leads to a node that does not answer, or whose blocks do not
//! match their names.
//!
//! `swarm` is written so that it survives a power cut. `heads` is written on
//! the node's own thread before the node answers anyone with that version,
//! so it does not wait for the disk: it survives a crash of the program,
//! and after a power cut the node may start from the version before.

use std::fmt::Write as _;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chorusdb_core::{Hash, PublicKey, SignedHead};
use chorusdb_net::registry::{Remembered, Remote};
use chorusdb_net::tcp::Door;
use chorusdb_net::NodeId;
use chorusdb_node::client::{ClientReport, Local, OnKnown};
use chorusdb_node::Shared;

use crate::{hex32, parse_hex32, write_whole};

/// The first line of `swarm`.
const FORMAT: &str = "chorusdb node 1";
/// How often a node asks the main system who the other nodes are. It begins
/// with once a second ([`ask_again_after`]).
const ASK_EVERY: Duration = Duration::from_secs(30);
/// How often it looks whether there is something new to write down.
const LOOK_EVERY: Duration = Duration::from_millis(500);
/// If only the times changed at which nodes were last heard of, they are
/// written this often.
const REWRITE_EVERY: Duration = Duration::from_secs(600);

/// What a node knew when it last ran.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Kept {
    /// Where the main system was.
    pub join: Option<SocketAddr>,
    /// The port the node listened on for other nodes. If it can have that
    /// one again, the others find it without being told.
    pub port: Option<u16>,
    /// What the swarm says about where its files are (`crate::source::Note`).
    pub note: Option<String>,
    /// The version notices it knew. (Not checked yet.)
    pub heads: Vec<SignedHead>,
    /// The other nodes.
    pub nodes: Vec<Remembered>,
}

fn head_from(hex: &str) -> Option<SignedHead> {
    let digits = hex.as_bytes();
    if digits.len() != 2 * SignedHead::WIRE_LEN || !hex.is_ascii() {
        return None;
    }
    let byte = |pair: &[u8]| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok();
    let bytes: Vec<u8> = digits.chunks(2).map(byte).collect::<Option<_>>()?;
    SignedHead::decode(&bytes).ok()
}

fn head_text(head: &SignedHead) -> String {
    head.encode().iter().map(|b| format!("{b:02x}")).collect()
}

impl Kept {
    fn written(&self, key: &PublicKey, with_times: bool) -> String {
        let mut text = format!("{FORMAT}\nswarm {}\n", hex32(&key.0));
        let mut line = |what: &str, value: &dyn std::fmt::Display| {
            let _ = writeln!(text, "{what} {value}");
        };
        if let Some(join) = &self.join {
            line("join", join);
        }
        if let Some(port) = &self.port {
            line("port", port);
        }
        for said in self.note.iter().flat_map(|note| note.lines()) {
            line("note", &said);
        }
        for head in &self.heads {
            line("head", &head_text(head));
        }
        for (id, addr, heard) in &self.nodes {
            line("node", &format!("{id} {addr} {}", if with_times { *heard } else { 0 }));
        }
        text
    }

    /// Read what [`Kept::written`] wrote. `None` if it is about another swarm.
    /// A line that makes no sense is passed over.
    fn read(text: &str, key: &PublicKey) -> Option<Kept> {
        let mut lines = text.lines();
        if lines.next() != Some(FORMAT) {
            return None;
        }
        let mut kept = Kept::default();
        let mut ours = false;
        for line in lines {
            let Some((what, value)) = line.split_once(' ') else { continue };
            match what {
                "swarm" => ours = parse_hex32(value) == Some(key.0),
                "join" => kept.join = value.parse().ok(),
                "port" => kept.port = value.parse().ok(),
                "note" => {
                    let note = kept.note.get_or_insert_with(String::new);
                    if !note.is_empty() {
                        note.push('\n');
                    }
                    note.push_str(value);
                }
                "head" => kept.heads.extend(head_from(value)),
                "node" => {
                    let parts: Vec<&str> = value.split(' ').collect();
                    let [id, addr, heard] = parts[..] else { continue };
                    if let (Ok(id), Ok(addr), Ok(heard)) = (id.parse(), addr.parse(), heard.parse()) {
                        kept.nodes.push((id, addr, heard));
                    }
                }
                _ => {}
            }
        }
        ours.then_some(kept)
    }

    /// What a node of the swarm `key` kept in the cache folder `dir`. `None`
    /// if there is nothing, or nothing of that swarm.
    ///
    /// Ensures: every head in it carries the signature of `key`.
    pub fn load(dir: &Path, key: &PublicKey) -> Option<Kept> {
        let mut kept = Kept::read(&fs::read_to_string(dir.join("swarm")).ok()?, key)?;
        let heads = fs::read_to_string(dir.join("heads")).unwrap_or_default();
        kept.heads.extend(heads.lines().filter_map(head_from));
        kept.heads.retain(|head| head.verify(key).is_ok());
        kept.heads.sort_by_key(|head| head.claimed().version);
        kept.heads.dedup();
        Some(kept)
    }
}

/// Write each new version notice into the cache folder `dir`, before the
/// node answers anyone with it.
pub fn noting_heads(dir: PathBuf) -> OnKnown {
    Box::new(move |heads| {
        let text: String = heads.iter().map(|head| head_text(head) + "\n").collect();
        let tmp = dir.join("heads.tmp");
        if let Err(e) = fs::write(&tmp, text).and_then(|()| fs::rename(&tmp, dir.join("heads"))) {
            eprintln!("chorusdb: cannot write to {}: {e}", dir.display());
        }
    })
}

/// How long a node waits with the next question who is there, after it has
/// asked `asked` times in a row: nodes that join at the same moment are not in
/// the first answers, and the main system may not be there for long.
fn ask_again_after(asked: u32) -> Duration {
    Duration::from_secs(1 << asked.saturating_sub(1).min(5)).min(ASK_EVERY)
}

/// Keeps a node ready to go on alone: asks the main system from time to time
/// who the other nodes are, tells the node, and writes it down.
pub struct Keeper {
    stop: Sender<()>,
    thread: JoinHandle<()>,
}

/// What a [`Keeper`] works with.
pub struct Keeping {
    /// The node's address book.
    pub book: Arc<Remote>,
    /// The way to the node.
    pub door: Door,
    /// What the node reports.
    pub report: Shared<ClientReport>,
    /// The cache folder, if the node has one.
    pub dir: Option<PathBuf>,
    /// The swarm's key.
    pub key: PublicKey,
    /// What there is to write down that does not change.
    pub fixed: Kept,
}

impl Keeper {
    /// Start. `ready` is true if the node started from what was kept, so
    /// that this can be written down again although the main system has not
    /// been asked.
    pub fn start(keeping: Keeping, ready: bool) -> Keeper {
        let (stop, stopped) = mpsc::channel();
        let thread = thread::spawn(move || {
            let mut state = State { keeping, listed: ready, asked: None, told: None, written: None };
            loop {
                state.look();
                match stopped.recv_timeout(LOOK_EVERY) {
                    Err(RecvTimeoutError::Timeout) => {}
                    _ => return state.look(),
                }
            }
        });
        Keeper { stop, thread }
    }

    /// Write down what there is and stop.
    pub fn stop(self) {
        drop(self.stop);
        let _ = self.thread.join();
    }
}

struct State {
    keeping: Keeping,
    /// The main system has said who the others are.
    listed: bool,
    /// When it was last asked, and how many times since it was last out of
    /// reach (or since the start).
    asked: Option<(Instant, u32)>,
    /// What the node was last told.
    told: Option<Vec<NodeId>>,
    /// What was last written, but for the times, and when.
    written: Option<(Hash, Instant)>,
}

impl State {
    fn look(&mut self) {
        let Keeping { book, door, report, .. } = &self.keeping;
        let out = report.lock().unwrap().cut_off;
        let times = self.asked.map_or(0, |(_, times)| times);
        let due = self.asked.is_none_or(|(at, _)| at.elapsed() >= ask_again_after(times));
        if out {
            self.asked = None;
        } else if due {
            // An older main system does not know the question. Then this
            // node cannot go on alone, and must not think it can.
            if let Ok(answer) = book.everyone() {
                self.listed = answer.is_some();
            }
            self.asked = Some((Instant::now(), times.saturating_add(1)));
        }
        let nodes = book.remembered();
        let ids: Vec<NodeId> = nodes.iter().map(|(id, _, _)| *id).collect();
        let same = self.told.as_ref().is_some_and(|told| {
            let (mut told, mut ids) = (told.clone(), ids.clone());
            told.sort_unstable();
            ids.sort_unstable();
            told == ids
        });
        if !same {
            door.send(Box::new(Local::Neighbours(ids.clone())));
            self.told = Some(ids);
        }
        self.write(nodes);
    }

    fn write(&mut self, nodes: Vec<Remembered>) {
        let Keeping { dir, key, report, fixed, .. } = &self.keeping;
        let Some(dir) = dir.as_ref().filter(|_| self.listed) else { return };
        let heads = report.lock().unwrap().known.clone();
        let mut kept = Kept { heads, nodes, ..fixed.clone() };
        let current = kept.written(key, true);
        // The order says who was heard of last; that alone is no news.
        kept.nodes.sort_unstable_by_key(|(id, _, _)| *id);
        let essence = Hash::of(kept.written(key, false).as_bytes());
        if self.written.is_some_and(|(last, at)| last == essence && at.elapsed() < REWRITE_EVERY) {
            return;
        }
        if let Err(e) = write_whole(&dir.join("swarm"), current.as_bytes()) {
            eprintln!("chorusdb: cannot write to {}: {e}", dir.display());
        }
        self.written = Some((essence, Instant::now()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_core::{Head, Signer};

    #[test]
    fn who_is_there_is_asked_often_at_first() {
        let waits: Vec<u64> = (1..=8).map(|asked| ask_again_after(asked).as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30, 30]);
        assert_eq!(ask_again_after(u32::MAX), ASK_EVERY);
    }

    fn signed(seed: u8, version: u64) -> SignedHead {
        Signer::from_seed([seed; 32]).sign(Head { version, manifest: Hash::of(&version.to_le_bytes()) })
    }

    #[test]
    fn what_was_kept_is_read_back_and_checked() {
        let dir = std::env::temp_dir().join(format!("chorusdb-kept-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let key = Signer::from_seed([1; 32]).public_key();
        assert_eq!(Kept::load(&dir, &key), None);
        let kept = Kept {
            join: Some("10.0.0.5:7400".parse().unwrap()),
            port: Some(41234),
            note: Some("https://files.example/a/\nask first".into()),
            heads: vec![signed(1, 7)],
            nodes: vec![
                (4, "10.0.0.9:9000".parse().unwrap(), 1_700_000_000),
                (3 << 30, "[fe80::1]:9000".parse().unwrap(), 5),
            ],
        };
        fs::write(dir.join("swarm"), kept.written(&key, true)).unwrap();
        assert_eq!(Kept::load(&dir, &key), Some(kept.clone()));

        // A newer notice was written on its own. One that was not signed by
        // the swarm, and a line cut short, count for nothing.
        let mut heads = head_text(&signed(1, 8)) + "\n" + &head_text(&signed(2, 9)) + "\n";
        heads.push_str(&head_text(&signed(1, 10))[..100]);
        fs::write(dir.join("heads"), heads).unwrap();
        assert_eq!(Kept::load(&dir, &key).unwrap().heads, [signed(1, 7), signed(1, 8)]);

        // A folder that was used in another swarm.
        assert_eq!(Kept::load(&dir, &Signer::from_seed([2; 32]).public_key()), None);
        // Damaged: what can still be read is used.
        let text = kept.written(&key, true).replace("node 4 10.0.0.9:9000", "node 4 10.0.0.9");
        fs::write(dir.join("swarm"), text).unwrap();
        assert_eq!(Kept::load(&dir, &key).unwrap().nodes.len(), 1);
        fs::write(dir.join("swarm"), [0xFF, 0xFE, 0, 0]).unwrap();
        assert_eq!(Kept::load(&dir, &key), None);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_node_writes_a_new_notice_before_it_uses_it() {
        let dir = std::env::temp_dir().join(format!("chorusdb-heads-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let mut note = noting_heads(dir.clone());
        note(&[signed(1, 7)]);
        note(&[signed(1, 9), signed(1, 8)]);
        let text = fs::read_to_string(dir.join("heads")).unwrap();
        assert_eq!(text.lines().filter_map(head_from).collect::<Vec<_>>(), [signed(1, 9), signed(1, 8)]);
        fs::remove_dir_all(&dir).unwrap();
    }
}
