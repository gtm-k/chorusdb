//! The door: files over HTTP, for readers on this machine.
//!
//! DuckDB, Polars and most other tools can read a file from a web server a
//! piece at a time. This is the smallest server that lets them: `HEAD` and
//! `GET`, with byte ranges, written on the standard library.
//!
//! ## Addresses
//!
//! * `/v/<version>/<path>` is the file at that version, for good. A
//!   question that touches several files should use this form: all of them
//!   are then certain to come from one version. The node answers for the
//!   current version and for each version it has read since it started
//!   ([`crate::reader::Reader::catalog_of`]); for any other it says that
//!   it does not know that version, and lists no files there when asked
//!   the way an S3 bucket is.
//! * `/latest/<path>` is the file at the current version. Each request
//!   that does not name a tag (below) makes the node check with the
//!   coordinator first, so a reader never starts on a stale version.
//! * `/version` asks the coordinator for the current version number.
//! * `/` is a short plain-text status page.
//! * `/latest/` and `/v/<version>/`, alone or with folders after them, give
//!   the list of files there. With `?list-type=2` the list is worded as an
//!   S3 bucket would word it, so tools given `s3://latest/*.parquet` or
//!   `s3://v/<version>/*.parquet` can find the files. See [`crate::listing`].
//! * `/file/<hash>/<name>` is the file whose list of blocks has that hash,
//!   whether or not it is in any version. The hash is the file's tag
//!   (below) and settles which bytes these are; `<name>` is for the reader's
//!   use only (DuckDB goes by the ending).
//!
//! ## Taking files in
//!
//! Programs on this machine, and no others, can hand files to the node
//! ([`crate::hand`]):
//!
//! * `PUT /hand/<name>` with a file as its body: the node cuts it into
//!   blocks, keeps them, makes sure that the coordinator knows, and answers
//!   with the `/file/…` address at which every node of the swarm now has it.
//! * `PUT /block/<hash>` with one block as its body: the node keeps it, if
//!   the bytes have that hash.
//! * `GET /hand` says which swarm the node is in and how much it takes.
//!
//! Such a request must come from this machine and must have
//! been sent to `localhost` or to a numeric address. The second rule is
//! about web pages: a page from elsewhere that is open in a browser here can
//! have its own host name lead to this machine, and is then told no.
//!
//! ## Tags
//!
//! Every answer carries the file's tag (`ETag`): the name of its file list,
//! which changes exactly when the file's bytes change. A reader that sends
//! the tag back (`If-Match`, as DuckDB does on every read after the first)
//! is served that exact file at that path, even if the current version
//! has moved on. The node checks the pair against a signed catalog.
//! That is how "one question, one version" survives the hand-over to
//! another engine, file by file.
//!
//! ## Limits
//!
//! One range per request (several ranges in one request get the whole
//! file, which HTTP allows). No request bodies but those above, and their
//! length must be said at the start. No TLS: the door is meant to listen on
//! this machine only.

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{IpAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use chorusdb_core::files::valid_path;
use chorusdb_core::{Hash, PublicKey, VerifiedBlob};
use chorusdb_net::protocol::MAX_BLOB;

use crate::listing::{self, S3Ask};
use crate::publish::{cut_stream, BLOCK_SIZE};
use crate::reader::{Current, File, ReadError, Reader};
use crate::web::escaped;
use crate::{hex32, parse_hex32};

/// A connection with no request for this long is closed.
const IDLE: Duration = Duration::from_secs(60);
/// Longest request line or header line accepted.
const MAX_LINE: u64 = 8 * 1024;
/// Most header lines accepted.
const MAX_HEADERS: usize = 100;
/// How long the coordinator may take to hear of a file handed over.
const TOLD_WITHIN: Duration = Duration::from_secs(5);
/// Of a body that is not wanted, this much is read before the answer: a
/// sender that is cut off while it sends does not get to see the answer.
const UNWANTED: u64 = 8 << 20;
/// What a reader is told who asks for a file by its hash when nobody has it.
const NOBODY_HAS_IT: &str = "no node that can be reached has this file. A file that was handed over and not published \
                             is there only while a node keeps it";
/// What a reader is told who asks for a version this node cannot name
/// (see [`Reader::catalog_of`]).
const UNKNOWN_VERSION: &str =
    "this node does not know that version: it knows the current one and each one it has read since it started";

/// Counters of one door.
#[derive(Default)]
pub struct HttpStats {
    /// Requests answered.
    pub requests: AtomicU64,
    /// Body bytes sent.
    pub body_bytes: AtomicU64,
    /// Requests answered with a 4xx or 5xx status.
    pub refused: AtomicU64,
    /// Files handed over by programs on this machine.
    pub files_taken: AtomicU64,
    /// Bytes handed over by programs on this machine, in files or blocks.
    pub bytes_taken: AtomicU64,
}

/// What a node takes in from programs on its own machine.
#[derive(Clone, Copy, Debug)]
pub struct Taking {
    /// The key of the swarm the node is in, for a program that means one
    /// swarm to know that this is it.
    pub swarm: PublicKey,
    /// The largest file, in bytes. Less than the node may keep: a file
    /// handed over makes older blocks go.
    pub most: u64,
}

/// What a door needs to answer requests.
pub struct Context {
    /// Where file bytes come from.
    pub reader: Reader,
    /// Counters.
    pub stats: HttpStats,
    /// Text for the status page.
    pub status: Box<dyn Fn() -> String + Send + Sync>,
    /// What the node takes in. `None`: nothing (other nodes could not read
    /// it from there).
    pub taking: Option<Taking>,
}

/// A running door.
pub struct Server {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    /// The address the door listens on.
    pub fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    /// Stop accepting connections. Connections already open end when their
    /// readers close them or go quiet.
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr); // wake the accept loop
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Answer requests arriving on `listener`, one thread per connection.
pub fn serve(listener: TcpListener, ctx: Arc<Context>) -> io::Result<Server> {
    let addr = listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    let thread = thread::spawn(move || {
        for stream in listener.incoming() {
            if flag.load(Ordering::SeqCst) {
                break;
            }
            let Ok(stream) = stream else { continue };
            let ctx = ctx.clone();
            thread::spawn(move || {
                let _ = connection(stream, &ctx);
            });
        }
    });
    Ok(Server { addr, stop, thread: Some(thread) })
}

struct Request {
    method: String,
    target: String,
    keep_alive: bool,
    range: Option<String>,
    if_match: Option<String>,
    if_none_match: Option<String>,
    has_body: bool,
    /// The body's length, if it was said.
    length: Option<u64>,
    /// The sender waits for a word before it sends the body.
    waits: bool,
    host: Option<String>,
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

/// One line, without its line ending. `None` at a clean end of input.
fn read_line(input: &mut impl BufRead) -> io::Result<Option<String>> {
    let mut line = Vec::new();
    if input.take(MAX_LINE).read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    if line.pop() != Some(b'\n') {
        return Err(bad("line too long or cut short"));
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    String::from_utf8(line).map(Some).map_err(|_| bad("line is not UTF-8"))
}

fn read_request(input: &mut impl BufRead) -> io::Result<Option<Request>> {
    let Some(first) = read_line(input)? else { return Ok(None) };
    let mut parts = first.split(' ');
    let (Some(method), Some(target), Some(version), None) = (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad("bad request line"));
    };
    let http11 = match version {
        "HTTP/1.1" => true,
        "HTTP/1.0" => false,
        _ => return Err(bad("not HTTP/1.x")),
    };
    let mut req = Request {
        method: method.to_string(),
        target: target.to_string(),
        keep_alive: http11,
        range: None,
        if_match: None,
        if_none_match: None,
        has_body: false,
        length: None,
        waits: false,
        host: None,
    };
    let mut in_parts = false;
    for _ in 0..MAX_HEADERS {
        let line = read_line(input)?.ok_or_else(|| bad("headers cut short"))?;
        if line.is_empty() {
            if in_parts {
                // A body in parts has no length to go by, whatever else is said.
                req.length = None;
            }
            return Ok(Some(req));
        }
        let (name, value) = line.split_once(':').ok_or_else(|| bad("bad header"))?;
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "range" => req.range = Some(value.to_string()),
            "if-match" => req.if_match = Some(value.to_string()),
            "if-none-match" => req.if_none_match = Some(value.to_string()),
            "connection" => {
                let v = value.to_ascii_lowercase();
                if v.contains("close") {
                    req.keep_alive = false;
                } else if v.contains("keep-alive") {
                    req.keep_alive = true;
                }
            }
            "content-length" => {
                let length = value.bytes().all(|b| b.is_ascii_digit()).then(|| value.parse().ok()).flatten();
                let length: u64 = length.ok_or_else(|| bad("bad Content-Length"))?;
                if req.length.is_some_and(|other| other != length) {
                    return Err(bad("two different lengths"));
                }
                req.length = Some(length);
                req.has_body |= length > 0;
            }
            "transfer-encoding" => {
                in_parts = true;
                req.has_body = true;
            }
            "expect" => req.waits = value.eq_ignore_ascii_case("100-continue"),
            "host" => req.host = Some(value.to_string()),
            _ => {}
        }
    }
    Err(bad("too many headers"))
}

/// A file's tag as it appears in `ETag`: the hash in hex, in quotes.
pub fn tag_text(tag: &Hash) -> String {
    let mut s = String::with_capacity(66);
    s.push('"');
    for b in tag.as_bytes() {
        s.push_str(&format!("{b:02x}"));
    }
    s.push('"');
    s
}

/// The tags in an `If-Match` or `If-None-Match` value that have the form
/// this door gives out. `Err(())` stands for `*`, which matches any tag.
fn tags_in(value: &str) -> Result<Vec<Hash>, ()> {
    let mut out = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        if part == "*" {
            return Err(());
        }
        let Some(hex) = part.strip_prefix('"').and_then(|p| p.strip_suffix('"')) else { continue };
        if hex.len() != 64 || !hex.is_ascii() {
            continue;
        }
        let mut bytes = [0u8; 32];
        let ok = (0..32).all(|i| match u8::from_str_radix(&hex[2 * i..2 * i + 2], 16) {
            Ok(b) => {
                bytes[i] = b;
                true
            }
            Err(_) => false,
        });
        if ok {
            out.push(Hash(bytes));
        }
    }
    Ok(out)
}

/// Undo `%xx` escapes. `None` if the result is not UTF-8 or an escape is
/// malformed.
fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The bytes a `Range` header asks for, in a file of `len` bytes.
#[derive(Debug, PartialEq, Eq)]
enum Wanted {
    /// The whole file.
    All,
    /// These bytes, first and last inclusive.
    Part(u64, u64),
    /// Nothing in the file fits the range.
    Unsatisfiable,
}

fn parse_range(header: Option<&str>, len: u64) -> Wanted {
    let Some(spec) = header.and_then(|h| h.trim().strip_prefix("bytes=")) else { return Wanted::All };
    if spec.contains(',') {
        return Wanted::All;
    }
    let Some((a, b)) = spec.trim().split_once('-') else { return Wanted::All };
    match (a.trim(), b.trim()) {
        ("", "") => Wanted::All,
        ("", n) => match n.parse::<u64>() {
            Ok(0) => Wanted::Unsatisfiable,
            Ok(_) if len == 0 => Wanted::Unsatisfiable,
            Ok(n) => Wanted::Part(len.saturating_sub(n), len - 1),
            Err(_) => Wanted::All,
        },
        (a, b) => {
            let Ok(first) = a.parse::<u64>() else { return Wanted::All };
            let last = match b {
                "" => u64::MAX,
                b => match b.parse::<u64>() {
                    Ok(l) => l,
                    Err(_) => return Wanted::All,
                },
            };
            if last < first {
                Wanted::All // not a valid range: ignore the header
            } else if first >= len {
                Wanted::Unsatisfiable
            } else {
                Wanted::Part(first, last.min(len - 1))
            }
        }
    }
}

struct Reply<'a> {
    out: &'a mut dyn Write,
    head_only: bool,
    keep_alive: bool,
}

impl Reply<'_> {
    /// A complete answer with a short text body.
    fn text(&mut self, status: &str, extra: &str, body: &str) -> io::Result<()> {
        self.whole(status, "text/plain; charset=utf-8", extra, body)
    }

    /// A complete answer whose body is at hand, of the kind named.
    fn whole(&mut self, status: &str, kind: &str, extra: &str, body: &str) -> io::Result<()> {
        write!(
            self.out,
            "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n{extra}{}\r\n",
            body.len(),
            if self.keep_alive { "" } else { "Connection: close\r\n" },
        )?;
        if !self.head_only {
            self.out.write_all(body.as_bytes())?;
        }
        Ok(())
    }
}

fn status_of(e: &ReadError) -> &'static str {
    match e {
        ReadError::NodeGone => "504 Gateway Timeout",
        ReadError::NoVersion
        | ReadError::Unavailable(_)
        | ReadError::CutOff(_)
        | ReadError::MainOut { .. }
        | ReadError::MainBehind { .. } => "503 Service Unavailable",
        ReadError::Damaged(_) | ReadError::Io(_) => "500 Internal Server Error",
        ReadError::OutOfRange => "416 Range Not Satisfiable",
    }
}

/// The header line that goes with an answer from the newest version. It says
/// so if the main system has not confirmed that this is the newest one.
fn said_of(current: &Current) -> String {
    match current.confirmed {
        true => String::new(),
        false => format!("Chorusdb-Unconfirmed: {}\r\n", current.head.version),
    }
}

/// Which file a request is for.
struct Asked<'a> {
    /// Its path in the version asked for. None if it was asked for by its
    /// hash.
    path: Option<&'a str>,
    file: File,
    /// Header lines that say more about the answer.
    said: String,
}

/// What is answered instead of a file.
struct Refusal {
    status: &'static str,
    /// Header lines that say more about the answer.
    said: String,
    why: String,
}

/// Which file a request is for, or the answer to give instead.
fn resolve<'a>(path: &'a str, req: &Request, ctx: &Context) -> Result<Asked<'a>, Refusal> {
    let refusal = |status, why: &str| Refusal { status, said: String::new(), why: format!("{why}\n") };
    let fail = |e: ReadError| refusal(status_of(&e), &e.to_string());
    let not_found = |what: &str| refusal("404 Not Found", what);
    let other_tag = |what: &str| refusal("412 Precondition Failed", what);
    let asked = req.if_match.as_deref().map(tags_in);

    if let Some(rest) = path.strip_prefix("/latest/") {
        let (file, current, otherwise) = if let Some(Ok(tags)) = &asked {
            let (file, current) = ctx.reader.file_matching(rest, tags).map_err(fail)?;
            (file, current, other_tag("no file at this path with that tag"))
        } else {
            let current = ctx.reader.current().map_err(fail)?;
            let catalog = ctx.reader.catalog(current.head.manifest).map_err(fail)?;
            let file = ctx.reader.file_at(&catalog, rest).map_err(fail)?;
            (file, Some(current), not_found("no such file"))
        };
        // (A newer version may have the file.)
        let said = current.as_ref().map(said_of).unwrap_or_default();
        return match file {
            Some(file) => Ok(Asked { path: Some(rest), file, said }),
            None => Err(Refusal { said, ..otherwise }),
        };
    }
    if let Some(rest) = path.strip_prefix("/file/") {
        let hash = rest.split_once('/').map_or(rest, |(hash, _)| hash);
        let tag = parse_hex32(hash).map(Hash).ok_or_else(|| not_found("that is not a file's hash"))?;
        let file = ctx.reader.file(tag).map_err(|e| match e {
            ReadError::Unavailable(_) => not_found(NOBODY_HAS_IT),
            ReadError::Damaged(_) => not_found("that hash is not a file's"),
            e => fail(e),
        })?;
        return match asked {
            Some(Ok(tags)) if !tags.contains(&tag) => Err(other_tag("the file with this hash has another tag")),
            _ => Ok(Asked { path: None, file, said: String::new() }),
        };
    }
    if let Some(rest) = path.strip_prefix("/v/") {
        let (version, rest) = rest.split_once('/').ok_or_else(|| not_found("no such file"))?;
        let version: u64 = version.parse().map_err(|_| not_found("no such version"))?;
        let catalog = ctx.reader.catalog_of(version).map_err(fail)?;
        let catalog = catalog.ok_or_else(|| not_found(UNKNOWN_VERSION))?;
        let file = ctx.reader.file_at(&catalog, rest).map_err(fail)?.ok_or_else(|| not_found("no such file"))?;
        if let Some(Ok(tags)) = &asked {
            if !tags.contains(&file.tag) {
                return Err(other_tag("the file at this version has another tag"));
            }
        }
        return Ok(Asked { path: Some(rest), file, said: String::new() });
    }
    Err(not_found("try /latest/<path>, /v/<version>/<path> or /file/<hash>/<name>"))
}

/// A list of files, worded: its kind, header lines that say more, and its
/// text.
type Listed = Result<(&'static str, String, String), (&'static str, String)>;

/// The answer to a request for a list of files. `None` if the request is
/// for a file (or for nothing this door has).
fn list(path: &str, query: &str, ctx: &Context) -> Option<Listed> {
    let Some(pairs) = listing::query_pairs(query) else {
        return Some(Err(("400 Bad Request", "bad query\n".to_string())));
    };
    let s3 = S3Ask::from_query(&pairs);
    let folder_in = |rest: &str| (rest.starts_with('/') && rest.ends_with('/')).then(|| rest[1..].to_string());
    // Which version (`None`: the current one), which S3 bucket, and for
    // the plain form which folder.
    let (version, bucket, folder) = if let Some(rest) = path.strip_prefix("/latest") {
        match (rest, &s3) {
            ("" | "/", _) => (None, "latest", String::new()),
            (rest, None) => (None, "latest", folder_in(rest)?),
            _ => return None,
        }
    } else {
        let rest = path.strip_prefix("/v")?;
        match (rest, &s3) {
            // The bucket of versions: the version is the first part of the
            // prefix. Without one, the current version is what is listed.
            ("" | "/", Some(ask)) => {
                (ask.prefix.split_once('/').and_then(|(n, _)| n.parse::<u64>().ok()), "v", String::new())
            }
            (rest, None) => {
                let inner = folder_in(rest)?;
                let (n, folder) = inner.split_once('/')?;
                (Some(n.parse::<u64>().ok()?), "v", folder.to_string())
            }
            _ => return None,
        }
    };
    let fail = |e: ReadError| (status_of(&e), format!("{e}\n"));
    let mut said = String::new();
    let found = match version {
        Some(n) => ctx.reader.catalog_of(n).map(|c| c.map(|c| (n, c))),
        None => ctx.reader.current().and_then(|current| {
            said = said_of(&current);
            Ok(Some((current.head.version, ctx.reader.catalog(current.head.manifest)?)))
        }),
    };
    let found = match found {
        Ok(f) => f,
        Err(e) => return Some(Err(fail(e))),
    };
    Some(match (s3, found) {
        (Some(ask), found) => {
            // A version this node does not know holds, as far as it can
            // say, no files: an empty list, as S3 gives for an empty prefix.
            let (n, files) = found.as_ref().map_or((0, &[][..]), |(n, c)| (*n, c.files()));
            let lead = if bucket == "v" { format!("{n}/") } else { String::new() };
            Ok(("application/xml", said, listing::s3_answer(bucket, &lead, files, &ask)))
        }
        (None, Some((_, catalog))) => {
            Ok(("text/tab-separated-values; charset=utf-8", said, listing::plain_answer(catalog.files(), &folder)))
        }
        (None, None) => Err(("404 Not Found", format!("{UNKNOWN_VERSION}\n"))),
    })
}

/// Answer one request. Returns whether the connection may be used again.
fn respond(req: &Request, out: &mut dyn Write, ctx: &Context) -> io::Result<bool> {
    ctx.stats.requests.fetch_add(1, Ordering::Relaxed);
    let head_only = req.method == "HEAD";
    let mut reply = Reply { out, head_only, keep_alive: req.keep_alive && !req.has_body };
    let keep = reply.keep_alive;
    let refused = |reply: &mut Reply, status: &str, extra: &str, body: &str| {
        ctx.stats.refused.fetch_add(1, Ordering::Relaxed);
        reply.text(status, extra, body).map(|_| keep)
    };
    if req.has_body {
        return refused(&mut reply, "400 Bad Request", "", "only PUT may have a body\n");
    }
    if req.method != "GET" && !head_only {
        let allow = "Allow: GET, HEAD, PUT\r\n";
        return refused(&mut reply, "405 Method Not Allowed", allow, "only GET, HEAD and PUT\n");
    }
    let (path, query) = req.target.split_once('?').unwrap_or((&req.target, ""));
    let Some(path) = percent_decode(path) else {
        return refused(&mut reply, "400 Bad Request", "", "bad path\n");
    };
    if path == "/" {
        reply.text("200 OK", "", &(ctx.status)())?;
        return Ok(keep);
    }
    if path == "/version" {
        match ctx.reader.current() {
            Ok(current) => {
                let extra = format!("Cache-Control: no-store\r\n{}", said_of(&current));
                reply.text("200 OK", &extra, &format!("{}\n", current.head.version))?
            }
            Err(e) => return refused(&mut reply, status_of(&e), "", &format!("{e}\n")),
        }
        return Ok(keep);
    }
    if path == "/hand" {
        let Some(taking) = &ctx.taking else {
            return refused(&mut reply, "404 Not Found", "", TAKES_NOTHING);
        };
        let said = format!("swarm: {}\ntakes: {}\n", hex32(&taking.swarm.0), taking.most);
        reply.text("200 OK", "Cache-Control: no-store\r\n", &said)?;
        return Ok(keep);
    }
    match list(&path, query, ctx) {
        Some(Ok((kind, said, body))) => {
            reply.whole("200 OK", kind, &said, &body)?;
            return Ok(keep);
        }
        Some(Err((status, body))) => return refused(&mut reply, status, "", &body),
        None => {}
    }
    let Asked { path, file, said } = match resolve(&path, req, ctx) {
        Ok(f) => f,
        Err(Refusal { status, said, why }) => return refused(&mut reply, status, &said, &why),
    };
    let tag = tag_text(&file.tag);
    let len = file.list.len();
    let common = format!("Accept-Ranges: bytes\r\nETag: {tag}\r\n{said}");
    if let Some(value) = &req.if_none_match {
        if tags_in(value).map_or(true, |tags| tags.contains(&file.tag)) {
            reply.text("304 Not Modified", &common, "")?;
            return Ok(keep);
        }
    }
    let (status, first, last) = match parse_range(req.range.as_deref(), len) {
        Wanted::All => ("200 OK", 0, len.saturating_sub(1)),
        Wanted::Part(a, b) => ("206 Partial Content", a, b),
        Wanted::Unsatisfiable => {
            let extra = format!("{common}Content-Range: bytes */{len}\r\n");
            return refused(&mut reply, "416 Range Not Satisfiable", &extra, "nothing in that range\n");
        }
    };
    let count = if len == 0 { 0 } else { last - first + 1 };
    let body = if count > 0 && !head_only {
        match ctx.reader.prepare(&file, path, first, last) {
            Ok(write_body) => Some(write_body),
            // Asked for by its hash: it is in no version, as far as this node
            // knows, and what the origin has is not the point.
            Err(ReadError::Unavailable(_)) if path.is_none() => {
                return refused(&mut reply, "404 Not Found", "", &format!("{NOBODY_HAS_IT}\n"))
            }
            Err(e) => return refused(&mut reply, status_of(&e), "", &format!("{e}\n")),
        }
    } else {
        None
    };
    write!(
        reply.out,
        "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {count}\r\n{common}"
    )?;
    if status.starts_with("206") {
        write!(reply.out, "Content-Range: bytes {first}-{last}/{len}\r\n")?;
    }
    if !keep {
        write!(reply.out, "Connection: close\r\n")?;
    }
    write!(reply.out, "\r\n")?;
    if let Some(write_body) = body {
        // A failure from here on can only be shown by ending the connection.
        write_body(reply.out).map_err(|e| io::Error::other(e.to_string()))?;
        ctx.stats.body_bytes.fetch_add(count, Ordering::Relaxed);
    }
    Ok(keep)
}

/// What a program is told that wants to hand something to a node that does
/// not share.
const TAKES_NOTHING: &str =
    "this node takes no files: it was started with --no-sharing, so no other node could read them from it\n";

/// What a `PUT` brings.
enum Brought {
    /// A file, and what to call it.
    File(String),
    /// The block with this hash.
    Block(Hash),
}

/// Does a connection from the address `from`, which reached this program at
/// the address `at`, come from this machine? It does if it comes over the
/// loopback, or from the very address it was made to: programs here that
/// call the machine by its outward address are seen under that address, and
/// answers to another machine that claims to have it would never get there.
fn same_machine(from: IpAddr, at: IpAddr) -> bool {
    let (from, at) = (from.to_canonical(), at.to_canonical());
    from.is_loopback() || from == at
}

/// Was the request sent to this machine by a number or as `localhost`? (Any
/// other name may have been made to lead here by whoever owns the name.)
fn sent_to_this_machine(host: Option<&str>) -> bool {
    let Some(host) = host else { return true }; // HTTP/1.0; a browser always says
    let name = match host.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map_or("", |(name, _)| name),
        None => host.split_once(':').map_or(host, |(name, _)| name),
    };
    name.eq_ignore_ascii_case("localhost") || name.parse::<IpAddr>().is_ok()
}

/// What a `PUT` brings and its length, or the answer to give instead.
fn brought(req: &Request, from_here: bool, ctx: &Context) -> Result<(Brought, u64), (&'static str, String)> {
    let no = |status, why: &str| Err((status, format!("{why}\n")));
    if !from_here || !sent_to_this_machine(req.host.as_deref()) {
        return no("403 Forbidden", "a node takes files only from programs on its own machine");
    }
    let Some(taking) = &ctx.taking else { return Err(("409 Conflict", TAKES_NOTHING.to_string())) };
    let path = req.target.split_once('?').map_or(&*req.target, |(path, _)| path);
    let path = percent_decode(path).unwrap_or_default();
    let (what, most) = if let Some(name) = path.strip_prefix("/hand/") {
        if !valid_path(name) {
            return no("400 Bad Request", "that cannot be the name of a file");
        }
        (Brought::File(name.to_string()), taking.most)
    } else if let Some(hash) = path.strip_prefix("/block/").and_then(parse_hex32) {
        (Brought::Block(Hash(hash)), taking.most.min(MAX_BLOB as u64))
    } else {
        return no("404 Not Found", "files are taken at /hand/<name>, blocks at /block/<hash>");
    };
    match req.length {
        None => no("411 Length Required", "say how long it is (Content-Length)"),
        Some(length) if length > most => {
            let why = format!(
                "{length} bytes are more than this node takes at a time: {most} (at most half of what it may keep, \
                 --cache-mb)"
            );
            no("413 Content Too Large", &why)
        }
        Some(length) => Ok((what, length)),
    }
}

/// Take in the `length` bytes that follow in `input`. `Ok` is where the file
/// is to be had now (nothing, for a block).
///
/// Every byte kept was hashed here: a file is cut into blocks named by the
/// hash of their bytes, and a block that has another name than it came under
/// is not kept.
fn keep(what: Brought, length: u64, input: &mut dyn Read, ctx: &Context) -> Result<String, (&'static str, String)> {
    let fail = |e: ReadError| (status_of(&e), format!("{e}\n"));
    let cut_short = || ("400 Bad Request", "the body ended early\n".to_string());
    let mut body = input.take(length);
    let name = match what {
        Brought::Block(hash) => {
            let mut bytes = Vec::new();
            body.read_to_end(&mut bytes).map_err(|_| cut_short())?;
            if bytes.len() as u64 != length {
                return Err(cut_short());
            }
            let blob = VerifiedBlob::verify(hash, bytes.into())
                .map_err(|_| ("400 Bad Request", "these bytes do not have that hash\n".to_string()))?;
            ctx.reader.keep(blob).map_err(fail)?;
            ctx.stats.bytes_taken.fetch_add(length, Ordering::Relaxed);
            return Ok(String::new());
        }
        Brought::File(name) => name,
    };
    let mut refused = None;
    let list = cut_stream(&mut body, BLOCK_SIZE, &mut |block, _| {
        ctx.reader.keep(block.clone()).map_err(|e| {
            refused = Some(e);
            io::Error::other("not kept")
        })
    });
    let list = match (list, refused) {
        (_, Some(e)) => return Err(fail(e)),
        (Ok(list), None) if list.len() == length => list,
        _ => return Err(cut_short()),
    };
    let blocks = list.blocks().to_vec();
    let list = VerifiedBlob::seal(list.encode().into());
    let parts: Vec<Hash> = blocks.into_iter().chain([list.name()]).collect();
    let address = format!("/file/{}/{}", hex32(list.name().as_bytes()), escaped(&name, b"-._~/"));
    ctx.reader.keep(list).map_err(fail)?;
    if !ctx.reader.told_everyone(TOLD_WITHIN) {
        let why = "the coordinator does not answer, so other nodes cannot learn that this node has the file. It is \
                   kept here; hand it over again when the coordinator is back";
        return Err(("504 Gateway Timeout", format!("{why}\n")));
    }
    // What readers here are using stays, and what was just taken in has to
    // make room if that is too much for both.
    if !ctx.reader.holds(parts).map_err(fail)? {
        let why = "this node has no room for the file at the moment, because others are being read here. Hand it over \
                   again in a while, or start the node with a larger --cache-mb";
        return Err(("503 Service Unavailable", format!("{why}\n")));
    }
    ctx.stats.files_taken.fetch_add(1, Ordering::Relaxed);
    ctx.stats.bytes_taken.fetch_add(length, Ordering::Relaxed);
    Ok(address)
}

/// Answer a `PUT`. Returns whether the connection may be used again.
fn take(
    req: &Request,
    input: &mut impl BufRead,
    out: &mut impl Write,
    from_here: bool,
    ctx: &Context,
) -> io::Result<bool> {
    ctx.stats.requests.fetch_add(1, Ordering::Relaxed);
    let kept = match brought(req, from_here, ctx) {
        Ok((what, length)) => {
            if req.waits {
                write!(out, "HTTP/1.1 100 Continue\r\n\r\n")?;
                out.flush()?;
            }
            keep(what, length, input, ctx)
        }
        Err(answer) => {
            // A sender that waits has sent nothing, and sends nothing after a no.
            let coming = if req.waits { 0 } else { req.length.unwrap_or(0) };
            if coming <= UNWANTED {
                io::copy(&mut input.take(coming), &mut io::sink())?;
            }
            Err(answer)
        }
    };
    // After a refusal it is not certain where the next request starts.
    let keep_alive = req.keep_alive && kept.is_ok();
    let mut reply = Reply { out, head_only: false, keep_alive };
    match kept {
        Ok(address) if address.is_empty() => reply.text("201 Created", "", "")?,
        Ok(address) => reply.text("201 Created", &format!("Location: {address}\r\n"), &format!("{address}\n"))?,
        Err((status, why)) => {
            ctx.stats.refused.fetch_add(1, Ordering::Relaxed);
            reply.text(status, "", &why)?;
        }
    }
    Ok(keep_alive)
}

fn connection(stream: TcpStream, ctx: &Context) -> io::Result<()> {
    let from_here = same_machine(stream.peer_addr()?.ip(), stream.local_addr()?.ip());
    stream.set_read_timeout(Some(IDLE))?;
    stream.set_nodelay(true)?;
    let mut input = BufReader::new(stream.try_clone()?);
    let mut out = BufWriter::with_capacity(64 * 1024, stream);
    while let Some(req) = read_request(&mut input)? {
        let keep = match req.method.as_str() {
            "PUT" => take(&req, &mut input, &mut out, from_here, ctx)?,
            _ => respond(&req, &mut out, ctx)?,
        };
        out.flush()?;
        if !keep {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(parse_range(None, 10), Wanted::All);
        assert_eq!(parse_range(Some("bytes=0-3"), 10), Wanted::Part(0, 3));
        assert_eq!(parse_range(Some("bytes=3-3"), 10), Wanted::Part(3, 3));
        assert_eq!(parse_range(Some("bytes=3-"), 10), Wanted::Part(3, 9));
        assert_eq!(parse_range(Some("bytes=3-99"), 10), Wanted::Part(3, 9));
        assert_eq!(parse_range(Some("bytes=-4"), 10), Wanted::Part(6, 9));
        assert_eq!(parse_range(Some("bytes=-99"), 10), Wanted::Part(0, 9));
        assert_eq!(parse_range(Some("bytes=10-"), 10), Wanted::Unsatisfiable);
        assert_eq!(parse_range(Some("bytes=10-12"), 10), Wanted::Unsatisfiable);
        assert_eq!(parse_range(Some("bytes=-0"), 10), Wanted::Unsatisfiable);
        assert_eq!(parse_range(Some("bytes=0-0"), 0), Wanted::Unsatisfiable);
        assert_eq!(parse_range(Some("bytes=-5"), 0), Wanted::Unsatisfiable);
        // Not understood: answer with the whole file, as HTTP allows.
        assert_eq!(parse_range(Some("bytes=5-2"), 10), Wanted::All);
        assert_eq!(parse_range(Some("bytes=0-1,4-5"), 10), Wanted::All);
        assert_eq!(parse_range(Some("rows=0-1"), 10), Wanted::All);
        assert_eq!(parse_range(Some("bytes=a-b"), 10), Wanted::All);
        assert_eq!(parse_range(Some("bytes=-"), 10), Wanted::All);
    }

    #[test]
    fn tags_round_trip() {
        let h = Hash::of(b"x");
        let text = tag_text(&h);
        assert_eq!(text.len(), 66);
        assert_eq!(tags_in(&text), Ok(vec![h]));
        assert_eq!(tags_in(&format!("\"other\", {text}")), Ok(vec![h]));
        assert_eq!(tags_in("W/\"abc\""), Ok(vec![]));
        assert_eq!(tags_in("*"), Err(()));
        assert_eq!(tags_in(&text.replace('"', "")), Ok(vec![]));
    }

    #[test]
    fn paths_decode() {
        assert_eq!(percent_decode("/a%20b/c").as_deref(), Some("/a b/c"));
        assert_eq!(percent_decode("/plain").as_deref(), Some("/plain"));
        assert_eq!(percent_decode("/bad%2"), None);
        assert_eq!(percent_decode("/bad%zz"), None);
        assert_eq!(percent_decode("/%ff"), None);
    }

    #[test]
    fn a_sender_is_here_if_it_uses_the_loopback_or_the_address_it_calls() {
        let ip = |text: &str| text.parse::<IpAddr>().unwrap();
        for (from, at) in [
            ("127.0.0.1", "127.0.0.1"),
            ("127.0.0.9", "10.0.0.5"),
            ("::1", "::1"),
            ("::ffff:127.0.0.1", "::ffff:127.0.0.1"),
            ("10.0.0.5", "10.0.0.5"),
            ("::ffff:10.0.0.5", "10.0.0.5"),
            ("fd00::5", "fd00::5"),
        ] {
            assert!(same_machine(ip(from), ip(at)), "{from} {at}");
        }
        for (from, at) in [
            ("10.0.0.6", "10.0.0.5"),
            ("10.0.0.5", "127.0.0.1"),
            ("::ffff:10.0.0.6", "::ffff:10.0.0.5"),
            ("fd00::6", "fd00::5"),
            ("0.0.0.0", "127.0.0.1"),
        ] {
            assert!(!same_machine(ip(from), ip(at)), "{from} {at}");
        }
    }

    #[test]
    fn only_a_number_or_localhost_is_this_machine() {
        for host in ["127.0.0.1:7979", "127.0.0.1", "localhost", "LocalHost:80", "[::1]:7979", "[::1]", "10.0.0.5:1"] {
            assert!(sent_to_this_machine(Some(host)), "{host}");
        }
        for host in ["a.example", "a.example:7979", "127.0.0.1.a.example:7979", "localhost.a.example", "", ":7979"] {
            assert!(!sent_to_this_machine(Some(host)), "{host}");
        }
    }

    #[test]
    fn the_length_of_a_body_is_taken_only_if_it_is_certain() {
        let read = |headers: &str| read_request(&mut format!("PUT /hand/a HTTP/1.1\r\n{headers}\r\n").as_bytes());
        let length = |headers: &str| read(headers).unwrap().unwrap().length;
        assert_eq!(length("Content-Length: 12\r\n"), Some(12));
        assert_eq!(length("Content-Length: 12\r\nContent-Length: 12\r\n"), Some(12));
        assert_eq!(length(""), None);
        assert_eq!(length("Content-Length: 12\r\nTransfer-Encoding: chunked\r\n"), None);
        assert_eq!(length("Transfer-Encoding: chunked\r\nContent-Length: 12\r\n"), None);
        for bad in ["Content-Length: 12\r\nContent-Length: 13\r\n", "Content-Length: +1\r\n", "Content-Length: x\r\n"] {
            assert!(read(bad).is_err(), "{bad}");
        }
        assert!(read("Expect: 100-continue\r\n").unwrap().unwrap().waits);
    }

    #[test]
    fn request_lines() {
        let mut ok = &b"GET /latest/a HTTP/1.1\r\nRange: bytes=0-1\r\nIf-Match: \"x\"\r\n\r\n"[..];
        let r = read_request(&mut ok).unwrap().unwrap();
        assert_eq!((r.method.as_str(), r.target.as_str(), r.keep_alive), ("GET", "/latest/a", true));
        assert_eq!(r.range.as_deref(), Some("bytes=0-1"));
        assert_eq!(r.if_match.as_deref(), Some("\"x\""));
        let mut old = &b"HEAD / HTTP/1.0\r\n\r\n"[..];
        assert!(!read_request(&mut old).unwrap().unwrap().keep_alive);
        let mut close = &b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n"[..];
        assert!(!read_request(&mut close).unwrap().unwrap().keep_alive);
        let mut body = &b"GET / HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc"[..];
        assert!(read_request(&mut body).unwrap().unwrap().has_body);
        assert!(read_request(&mut &b""[..]).unwrap().is_none());
        assert!(read_request(&mut &b"GET /\r\n\r\n"[..]).is_err());
        assert!(read_request(&mut &b"GET / HTTP/2\r\n\r\n"[..]).is_err());
        assert!(read_request(&mut &b"GET / HTTP/1.1\r\nRange"[..]).is_err());
        let long = format!("GET /{} HTTP/1.1\r\n\r\n", "a".repeat(9000));
        assert!(read_request(&mut long.as_bytes()).is_err());
    }
}
