//! Hand a file to the node on this machine, for other nodes to read there.
//!
//! What a program on this machine has just made lies nowhere else yet. A
//! neighbour that wants it would have to wait until it has been sent to
//! the origin, and then fetch it from there. This module is the short way:
//! the bytes go to the node next to the program ([`crate::http`] takes
//! them), the node tells the directory that it holds them, and other nodes
//! fetch them from it like any other block. It is used in two ways:
//!
//! * **By name, without publishing** ([`Near::file`], `chorusdb hand`). The
//!   answer is an address with the file's name in it, `/file/<name>/…`,
//!   and any node of the swarm answers there. The name is the hash of the
//!   file's list of blocks, so whoever reads by it gets exactly the file
//!   that was handed over, or an error. No version is made, the origin has
//!   no copy, and nobody has signed anything: the reader trusts whoever
//!   passed on the name. The file is there for as long as some node keeps
//!   it.
//! * **While publishing** ([`Handing`]). `publish`, `add` and `replace` send
//!   new blocks to the origin, as always, and give each to the node on this
//!   machine too. The new version is made and signed as always. When it
//!   appears, neighbours can read it from here.
//!
//! A node takes files only from programs on its own machine. Which swarm it
//! is in is asked again on every new connection, before anything is sent
//! there: by then another node may have taken its place, and what is meant
//! for one swarm is not to end up in another.

use std::fs;
use std::io::{self, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use chorusdb_core::files::valid_path;
use chorusdb_core::{PublicKey, VerifiedBlob};

use crate::publish::outside_store;
use crate::web::{escaped, read_head};
use crate::{hex32, parse_hex32};

/// Where a node answers unless it was told otherwise.
pub const USUAL_NODE: &str = "127.0.0.1:7979";

/// How long a node may take to say who it is.
const HELLO: Duration = Duration::from_secs(2);
/// How long a node may be silent while it takes one block.
const PER_BLOCK: Duration = Duration::from_secs(10);
/// How long a node may be silent while it takes a file. It keeps each block
/// before it reads the next, and at the end it waits for the coordinator.
const PER_FILE: Duration = Duration::from_secs(60);
/// How long one publish waits for the node on this machine, all waits taken
/// together. Less than a publisher waits for the origin to say something, so
/// that a slow node here is not taken for a silent origin.
const PER_PUBLISH: Duration = Duration::from_secs(20);
/// The longest answer read from a node.
const MAX_ANSWER: u64 = 64 * 1024;
/// Blocks waiting to be given to the node while others are being sent to
/// the origin.
const QUEUE: usize = 4;

/// The node on this machine.
pub struct Near {
    addr: SocketAddr,
    /// A connection left open after the last request.
    idle: Option<BufReader<TcpStream>>,
    /// The key of the swarm it is in.
    pub swarm: PublicKey,
    /// The most bytes it takes at a time.
    pub takes: u64,
}

fn refused(why: &str) -> io::Error {
    io::Error::other(why.trim_end().to_string())
}

/// What was answered to a request.
struct Answer {
    code: u16,
    said: String,
    /// Whether the connection can be used for another.
    stays_open: bool,
}

/// Send one request over `conn`, with `body` and its length if it has one.
fn exchange(
    conn: &mut BufReader<TcpStream>,
    request: &str,
    patience: Duration,
    body: Option<(u64, &mut dyn Read)>,
) -> io::Result<Answer> {
    conn.get_ref().set_read_timeout(Some(patience))?;
    conn.get_ref().set_write_timeout(Some(patience))?;
    let length = body.as_ref().map(|(len, _)| format!("Content-Length: {len}\r\n")).unwrap_or_default();
    let head = format!("{request} HTTP/1.1\r\nHost: {}\r\n{length}\r\n", conn.get_ref().peer_addr()?);
    let mut stream = conn.get_ref();
    stream.write_all(head.as_bytes())?;
    if let Some((len, body)) = body {
        if io::copy(&mut body.take(len), &mut stream)? != len {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the file became shorter while it was read"));
        }
    }
    let head = read_head(conn)?;
    let length = head.length.ok_or_else(|| refused("the answer does not say how long it is"))?;
    let mut said = Vec::new();
    conn.take(length.min(MAX_ANSWER)).read_to_end(&mut said)?;
    let stays_open = !head.close && length <= MAX_ANSWER && said.len() as u64 == length;
    Ok(Answer { code: head.code, said: String::from_utf8_lossy(&said).into_owned(), stays_open })
}

/// Open a connection to the program that answers at `addr`, and ask it
/// whether it is a node that takes files. If so, returns the key of its swarm
/// and the most bytes it takes at a time.
fn open(addr: SocketAddr) -> io::Result<(BufReader<TcpStream>, PublicKey, u64)> {
    let stream = TcpStream::connect_timeout(&addr, HELLO)?;
    stream.set_nodelay(true)?;
    let mut conn = BufReader::new(stream);
    let Answer { code, said, stays_open } = exchange(&mut conn, "GET /hand", HELLO, None)?;
    if code != 200 {
        let no = said.contains("takes no files");
        return Err(refused(if no { &said } else { "it is not a ChorusDB node that takes files" }));
    }
    let fact = |name: &str| said.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(": "));
    let not_a_node = || refused("it is not a ChorusDB node");
    let swarm = fact("swarm").and_then(parse_hex32).map(PublicKey).ok_or_else(not_a_node)?;
    let takes = fact("takes").and_then(|n| n.parse().ok()).ok_or_else(not_a_node)?;
    match stays_open {
        true => Ok((conn, swarm, takes)),
        // (On another connection, somebody else may answer.)
        false => Err(refused("it says who it is and then ends the connection")),
    }
}

impl Near {
    /// Ask the program that answers at `addr` whether it is a node that
    /// takes files, and of which swarm.
    pub fn at(addr: SocketAddr) -> io::Result<Near> {
        let (conn, swarm, takes) = open(addr)?;
        Ok(Near { addr, idle: Some(conn), swarm, takes })
    }

    /// Where the node answers.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Send the node `len` bytes of `body` for `target`; give the answer's
    /// code and text.
    ///
    /// Ensures: whoever is sent anything has said, on that very connection,
    /// that it is a node of the swarm `self.swarm`.
    fn put(&mut self, target: &str, patience: Duration, len: u64, body: &mut dyn Read) -> io::Result<(u16, String)> {
        let mut conn = match self.idle.take() {
            Some(conn) => conn,
            None => match open(self.addr)? {
                (conn, swarm, _) if swarm == self.swarm => conn,
                _ => return Err(refused("the node that answers there by now is in another swarm")),
            },
        };
        let answer = exchange(&mut conn, &format!("PUT {target}"), patience, Some((len, body)))?;
        if answer.stays_open {
            self.idle = Some(conn);
        }
        Ok((answer.code, answer.said))
    }

    /// Hand over the file on disk at `path` under the name `name`, and give
    /// the address to read it at from any node of the swarm:
    /// `/file/<its hash>/<name>`.
    ///
    /// Ensures: on `Ok`, the node held every block of the file and the
    /// coordinator knew it, so a node that is asked for the address from
    /// then on finds them. What was handed over is the file's bytes as
    /// they were read, and the address names exactly those.
    pub fn file(&mut self, path: &Path, name: &str) -> io::Result<String> {
        if !valid_path(name) {
            return Err(refused(&format!("{name:?} cannot be the name of a file")));
        }
        outside_store(path)?;
        // (Looked at before it is opened: to open a pipe is to wait for
        // somebody who writes into it.)
        if !fs::metadata(path)?.is_file() {
            return Err(refused("it is not a file"));
        }
        let mut file = fs::File::open(path)?;
        let len = file.metadata()?.len();
        if len > self.takes {
            return Err(refused(&format!(
                "it has {len} bytes, and this node takes at most {} at a time (half of what it may keep: \
                 --cache-mb on `chorusdb node`)",
                self.takes
            )));
        }
        let target = format!("/hand/{}", escaped(name, b"-._~/"));
        let (code, said) = self.put(&target, PER_FILE, len, &mut file)?;
        match code {
            201 => Ok(said.trim_end().to_string()),
            _ => Err(refused(&said)),
        }
    }

    /// Give the node one block to keep.
    fn block(&mut self, blob: &VerifiedBlob) -> io::Result<()> {
        let target = format!("/block/{}", hex32(blob.name().as_bytes()));
        let reused = self.idle.is_some();
        let mut put = || self.put(&target, PER_BLOCK, blob.len() as u64, &mut blob.bytes());
        let (code, said) = match put() {
            // The node closes a connection on which nothing happens for a
            // while: before the first block, a large folder was read, and
            // between two of them, a slow link kept the publisher waiting.
            Err(_) if reused => put()?,
            answer => answer?,
        };
        match code {
            201 => Ok(()),
            _ => Err(refused(&said)),
        }
    }
}

/// What a publish handed to the node on its machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handed {
    /// Where that node answers.
    pub node: SocketAddr,
    /// Blobs it took.
    pub blobs: u64,
    /// Bytes of those.
    pub bytes: u64,
    /// Blobs not offered to it, because it takes no more than so much.
    pub left_out: u64,
    /// Why it was given no more, if something went wrong.
    pub problem: Option<String>,
}

enum Load {
    Blob(VerifiedBlob),
    /// Say when everything before this is done.
    Flush(SyncSender<()>),
}

/// Blobs on their way to the node on this machine, while the same blobs are
/// sent to the origin.
///
/// Nothing here can make a publish fail, or hold it up for longer than
/// [`PER_PUBLISH`]. If the node stops answering or cannot keep up, it is
/// given no more, and the version is made without it.
pub struct Handing {
    /// To the thread that gives them. `None` once the node was given up on.
    to: Option<SyncSender<Load>>,
    /// Bytes the node still takes.
    room: u64,
    /// How much longer the publish waits for it.
    patience: Duration,
    so_far: Arc<Mutex<Handed>>,
}

impl Handing {
    /// Start giving blobs to `near`.
    pub fn to(near: Near) -> Handing {
        let (to, loads) = mpsc::sync_channel(QUEUE);
        let room = near.takes;
        let nothing = Handed { node: near.addr, blobs: 0, bytes: 0, left_out: 0, problem: None };
        let so_far = Arc::new(Mutex::new(nothing));
        let tell = so_far.clone();
        thread::spawn(move || hand_all(near, loads, &tell));
        Handing { to: Some(to), room, patience: PER_PUBLISH, so_far }
    }

    /// Give it `blob`. Waits if the node is slower than whoever calls this,
    /// as long as there is patience left.
    pub fn give(&mut self, blob: &VerifiedBlob) {
        let len = blob.len() as u64;
        if len > self.room {
            self.so_far.lock().unwrap().left_out += 1;
            return;
        }
        self.room -= len;
        self.send(Load::Blob(blob.clone()));
    }

    /// Wait until the node has all it was given, or is given up on.
    pub fn flush(&mut self) {
        let (done, wait) = mpsc::sync_channel(1);
        self.send(Load::Flush(done));
        let began = Instant::now();
        // Cut off: the thread gave up, and said why.
        if wait.recv_timeout(self.patience) == Err(RecvTimeoutError::Timeout) {
            self.too_slow();
        }
        self.patience = self.patience.saturating_sub(began.elapsed());
    }

    /// Say what was handed over, once the node has it or is given up on.
    pub fn finish(mut self) -> Handed {
        self.flush();
        let handed = self.so_far.lock().unwrap().clone();
        handed
    }

    fn send(&mut self, mut load: Load) {
        let Some(to) = &self.to else { return };
        let began = Instant::now();
        loop {
            load = match to.try_send(load) {
                Ok(()) => break,
                Err(TrySendError::Disconnected(_)) => return self.to = None, // the thread gave up, and said why
                Err(TrySendError::Full(load)) => load,
            };
            if began.elapsed() >= self.patience {
                return self.too_slow();
            }
            thread::sleep(Duration::from_millis(1));
        }
        self.patience = self.patience.saturating_sub(began.elapsed());
    }

    fn too_slow(&mut self) {
        self.to = None;
        self.so_far.lock().unwrap().problem = Some("it is too slow".into());
    }
}

/// Give `near` what comes through `loads`, until there is no more or
/// something goes wrong.
fn hand_all(mut near: Near, loads: Receiver<Load>, so_far: &Mutex<Handed>) {
    for load in loads {
        match load {
            Load::Flush(done) => {
                let _ = done.send(());
            }
            Load::Blob(blob) => {
                let given = near.block(&blob);
                let mut so_far = so_far.lock().unwrap();
                match given {
                    Ok(()) => {
                        so_far.blobs += 1;
                        so_far.bytes += blob.len() as u64;
                    }
                    Err(e) => {
                        so_far.problem.get_or_insert(e.to_string());
                        return; // whoever gives more finds nobody listening
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::BufRead;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Instant;

    use super::*;

    /// Something that answers like a node: at first like one of the swarm
    /// `ab…`, and from its connection number `other_from` on like one of
    /// another swarm. `answer` is given each connection on which a block
    /// arrived, after the block has been read; then the connection ends,
    /// though nothing was said of that. Returns where it is, and how many
    /// blocks it was sent.
    fn like_a_node(
        other_from: usize,
        answer: impl Fn(&mut TcpStream) + Send + Sync + 'static,
    ) -> (SocketAddr, Arc<AtomicU64>) {
        let door = TcpListener::bind("127.0.0.1:0").unwrap();
        let (addr, blocks) = (door.local_addr().unwrap(), Arc::new(AtomicU64::new(0)));
        let (counted, answer) = (blocks.clone(), Arc::new(answer));
        thread::spawn(move || {
            for (i, stream) in door.incoming().enumerate() {
                let (mut stream, answer, blocks) = (stream.unwrap(), answer.clone(), counted.clone());
                let swarm = if i < other_from { "ab" } else { "cd" }.repeat(32);
                thread::spawn(move || {
                    let mut input = BufReader::new(stream.try_clone().unwrap());
                    let mut lines = Vec::new();
                    loop {
                        let mut line = String::new();
                        if input.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        if line != "\r\n" {
                            lines.push(line);
                        } else if lines[0].starts_with("GET ") {
                            let said = format!("swarm: {swarm}\ntakes: 1000000\n");
                            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{said}", said.len()).unwrap();
                            lines.clear();
                        } else {
                            break;
                        }
                    }
                    let length = lines.iter().find_map(|line| line.strip_prefix("Content-Length: ")).unwrap();
                    io::copy(&mut input.take(length.trim().parse().unwrap()), &mut io::sink()).unwrap();
                    blocks.fetch_add(1, Ordering::SeqCst);
                    answer(&mut stream);
                });
            }
        });
        (addr, blocks)
    }

    fn blob(i: u8) -> VerifiedBlob {
        VerifiedBlob::seal(vec![i; 1000].into())
    }

    #[test]
    fn a_connection_that_ended_while_nothing_was_sent_is_opened_again() {
        let (addr, blocks) = like_a_node(usize::MAX, |stream| {
            let _ = stream.write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
        });
        let near = Near::at(addr).unwrap();
        let mut handing = Handing::to(near);
        for i in 0..5 {
            handing.give(&blob(i));
            handing.flush();
            thread::sleep(Duration::from_millis(20)); // the other end goes away meanwhile
        }
        let handed = handing.finish();
        assert_eq!((handed.blobs, handed.bytes, handed.problem), (5, 5000, None));
        assert_eq!(blocks.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn what_is_meant_for_one_swarm_is_not_sent_to_a_node_of_another() {
        // One block, and then a node of another swarm answers there.
        let (addr, blocks) = like_a_node(1, |stream| {
            let _ = stream.write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
        });
        let mut handing = Handing::to(Near::at(addr).unwrap());
        for i in 0..5 {
            handing.give(&blob(i));
            handing.flush();
            thread::sleep(Duration::from_millis(20));
        }
        let handed = handing.finish();
        assert_eq!((handed.blobs, blocks.load(Ordering::SeqCst)), (1, 1));
        assert!(handed.problem.unwrap().contains("another swarm"));
    }

    #[test]
    fn a_node_that_is_very_slow_is_given_up_on() {
        // It says a little all the time, so that no single wait is long.
        let (addr, _) = like_a_node(usize::MAX, |stream| {
            for byte in b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n" {
                thread::sleep(Duration::from_millis(300));
                if stream.write_all(&[*byte]).is_err() {
                    return;
                }
            }
        });
        let near = Near::at(addr).unwrap();
        let began = Instant::now();
        let mut handing = Handing::to(near);
        handing.patience = Duration::from_millis(500);
        for i in 0..20 {
            handing.give(&blob(i));
        }
        handing.flush();
        let handed = handing.finish();
        assert!(began.elapsed() < Duration::from_secs(3), "{:?}", began.elapsed());
        assert_eq!(handed.blobs, 0);
        assert!(handed.problem.unwrap().contains("too slow"));
    }
}
