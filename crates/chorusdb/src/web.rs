//! Reading files from a web address.
//!
//! A swarm can leave its files where they already are (a web server, or a
//! bucket that answers HTTP) and have its nodes read them from there
//! ([`crate::source`]). This module is the reading: a whole file, a range
//! of its bytes, and a list of what is there.
//!
//! ## What it speaks
//!
//! HTTP/1.1 `GET` over `http://` and `https://`. A connection is used
//! again for the next request where the server allows it. Bodies that come
//! with a length, in chunks, or that end with the connection are read.
//!
//! ## `https://`
//!
//! The encryption, and the checking of who the server is, are done by the
//! `rustls` library (with `aws-lc-rs` under it), not by code written here: this
//! project does not write its own cryptography. A server's certificate is
//! checked against the certificate authorities this machine trusts, for
//! the host's name and for its dates. `rustls-native-certs` reads the
//! machine's list; the environment variable `SSL_CERT_FILE` names another
//! (a PEM file), which is how an authority of your own is trusted. There
//! is no way to switch the check off. Whether a certificate was withdrawn
//! since it was signed is not looked up.
//!
//! ## What it does not
//!
//! * No redirect is followed: the error names where the server pointed.
//! * No proxy is used: `HTTPS_PROXY` and its like are not read.
//! * No secret in the address. It is handed to every node of a swarm, so
//!   one with a user name or a `?` part is refused.
//!
//! ## Private buckets
//!
//! A bucket that wants its requests signed gets them signed, with a key
//! that each machine keeps for itself: see [`crate::sign_in`]. No other way
//! of signing in is known here.
//!
//! Nothing read here is trusted because of where it came from. A node
//! checks every block against its name before using it.

use std::collections::BTreeSet;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, SystemTime};

use rustls::pki_types::ServerName;

use crate::sign_in::{plain_target, SignIn};

/// How long connecting may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A server that sends nothing for this long is given up on.
const QUIET_TIMEOUT: Duration = Duration::from_secs(60);
/// Longest line of an answer's head.
const MAX_LINE: u64 = 16 * 1024;
/// Most header lines of an answer.
const MAX_HEADERS: usize = 200;
/// Most bytes read of what a bucket says about a request it refused.
const MAX_REASON: u64 = 8 * 1024;
/// Pauses before a request that failed in a passing way is made again.
const PAUSES: [Duration; 2] = [Duration::from_millis(200), Duration::from_secs(1)];

/// A web address files are read from: `http://host[:port]/folders/`, or
/// the same with `https://`.
///
/// **Invariant:** `base` starts and ends with `/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Address {
    /// The address starts with `https://`: the server is spoken to inside
    /// TLS, and has to show a certificate for `host`.
    secure: bool,
    /// The host as it was written, lower case; an IPv6 address in brackets.
    host: String,
    port: u16,
    base: String,
}

impl Address {
    /// Take `text` apart.
    ///
    /// Ensures: `Ok` only for an `http://` or `https://` address with a
    /// host, no user name, no `?` part and no `#` part. A missing `/` at
    /// the end is added: the address always names a folder.
    pub fn parse(text: &str) -> Result<Address, String> {
        let text = text.trim();
        let lower = text.to_ascii_lowercase();
        let (secure, rest) = if lower.starts_with("https://") {
            (true, &text["https://".len()..])
        } else if lower.starts_with("http://") {
            (false, &text["http://".len()..])
        } else {
            return Err(format!("{text:?} is not a web address: it must start with http:// or https://"));
        };
        let usual = if secure { 443 } else { 80 };
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, "/"),
        };
        if authority.contains('@') {
            return Err(format!(
                "{text}: an address with a user name or password cannot be used: it is handed to every node"
            ));
        }
        if path.contains('?') || path.contains('#') {
            return Err(format!(
                "{text}: an address with a ? or # part cannot be used: it must name a folder, and it is handed \
                 to every node, so it must not hold a secret"
            ));
        }
        if path.chars().any(|c| c.is_control() || c == ' ') {
            return Err(format!("{text:?}: write a space in the address as %20"));
        }
        let bad_port = || format!("{text}: the port is not a number");
        let (host, port) = if authority.starts_with('[') {
            let end = authority.find(']').ok_or(format!("{text}: the [ has no ]"))?;
            match &authority[end + 1..] {
                "" => (&authority[..=end], usual),
                after => {
                    (&authority[..=end], after.strip_prefix(':').ok_or_else(bad_port)?.parse().map_err(|_| bad_port())?)
                }
            }
        } else {
            match authority.rsplit_once(':') {
                Some((host, port)) => (host, port.parse().map_err(|_| bad_port())?),
                None => (authority, usual),
            }
        };
        let name = host.trim_start_matches('[').trim_end_matches(']');
        let fits = |c: char| c.is_ascii_alphanumeric() || "-._".contains(c) || (host.starts_with('[') && c == ':');
        if name.is_empty() || !name.chars().all(fits) {
            return Err(format!("{text}: {host:?} is not a host name"));
        }
        let mut base = path.to_string();
        if !base.ends_with('/') {
            base.push('/');
        }
        Ok(Address { secure, host: host.to_ascii_lowercase(), port, base })
    }

    /// True for an `https://` address.
    pub fn is_secure(&self) -> bool {
        self.secure
    }

    /// The host, with the port if it is not the usual one (80, or 443 for
    /// `https://`): what goes in a request's `Host` line.
    fn host_line(&self) -> String {
        if self.port == if self.secure { 443 } else { 80 } {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// The folder part of the address. Starts and ends with `/`.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// What to ask the server for to get the file at `path` under this
    /// address. Bytes that cannot stand in a web address as they are, are
    /// written `%xx`.
    pub fn target(&self, path: &str) -> String {
        format!("{}{}", self.base, escaped(path, b"-._~/!$&'()*+,;=:@"))
    }

    /// True if `other` is on the same server, reached the same way, and
    /// its folder is this address's folder or lies inside it.
    pub fn holds(&self, other: &Address) -> bool {
        self.secure == other.secure
            && self.host == other.host
            && self.port == other.port
            && other.base.starts_with(&self.base)
    }

    /// The host without the brackets of an IPv6 address.
    pub fn name(&self) -> &str {
        self.host.trim_start_matches('[').trim_end_matches(']')
    }

    fn reach(&self) -> io::Result<TcpStream> {
        let name = self.name();
        let mut last = None;
        for addr in (name, self.port).to_socket_addrs()? {
            match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
                Ok(stream) => {
                    stream.set_read_timeout(Some(QUIET_TIMEOUT))?;
                    stream.set_write_timeout(Some(QUIET_TIMEOUT))?;
                    stream.set_nodelay(true)?;
                    return Ok(stream);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("no address for {name}"))))
    }

    /// A connection to the server, ready for a request.
    ///
    /// `trust`: how an `https://` server is checked; `None` for the way
    /// this machine does it ([`the_machines_trust`]).
    ///
    /// Ensures: for an `https://` address, `Ok` only after the server has
    /// shown a certificate for this address's host that `trust` accepts.
    fn connect(&self, trust: Option<&Arc<rustls::ClientConfig>>) -> Result<Conn, WebError> {
        let mut stream = self.reach()?;
        if !self.secure {
            return Ok(Conn::Plain(stream));
        }
        let trust = match trust {
            Some(given) => given.clone(),
            None => the_machines_trust().map_err(WebError::Secure)?,
        };
        let name = self.name();
        let server = ServerName::try_from(name.to_string())
            .map_err(|_| WebError::Secure(format!("{name:?} is not a name a certificate can be checked for")))?;
        let mut session = rustls::ClientConnection::new(trust, server)
            .map_err(|e| WebError::Secure(format!("no secure connection could be set up: {e}")))?;
        while session.is_handshaking() {
            session.complete_io(&mut stream).map_err(|e| not_secure(e, name))?;
        }
        Ok(Conn::Secure(Box::new(rustls::StreamOwned::new(session, stream))))
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = if self.secure { "https" } else { "http" };
        write!(f, "{scheme}://{}{}", self.host_line(), self.base)
    }
}

/// A web address, and how this machine signs in there.
#[derive(Clone, Debug)]
pub struct Site {
    /// The address.
    pub address: Address,
    /// `None`: requests are sent as they are, which anyone may do.
    pub sign_in: Option<Arc<SignIn>>,
}

impl From<Address> for Site {
    fn from(address: Address) -> Site {
        Site { address, sign_in: None }
    }
}

impl From<&Address> for Site {
    fn from(address: &Address) -> Site {
        address.clone().into()
    }
}

/// How `https://` servers are checked when a reader is given nothing else:
/// against the certificate authorities this machine trusts. The list is
/// read once in a process.
fn the_machines_trust() -> Result<Arc<rustls::ClientConfig>, String> {
    static TRUST: OnceLock<Result<Arc<rustls::ClientConfig>, String>> = OnceLock::new();
    TRUST
        .get_or_init(|| {
            let found = rustls_native_certs::load_native_certs();
            let mut roots = rustls::RootCertStore::empty();
            let (usable, _) = roots.add_parsable_certificates(found.certs);
            if usable == 0 {
                let mut why = String::from(
                    "an https:// address needs the list of certificate authorities this machine trusts, and none was found",
                );
                if let Some(e) = found.errors.first() {
                    why.push_str(&format!(" ({e})"));
                }
                why.push_str(". Install the system's CA certificates, or name a PEM file of them in SSL_CERT_FILE");
                return Err(why);
            }
            trusting(roots)
        })
        .clone()
}

/// Settings for the TLS library that accept a server whose certificate
/// leads back to one of `roots`, and no other.
///
/// TLS 1.2 and 1.3, the library's own choice of ciphers, and HTTP/1.1 as
/// the only thing spoken inside.
fn trusting(roots: rustls::RootCertStore) -> Result<Arc<rustls::ClientConfig>, String> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("the TLS library could not be set up: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// Why setting up a secure connection to `host` failed: said in words if
/// the TLS library refused the server, passed on as it is if the
/// connection broke.
fn not_secure(e: io::Error, host: &str) -> WebError {
    use rustls::{CertificateError as Cert, Error as Tls};
    let Some(why) = e.get_ref().and_then(|inner| inner.downcast_ref::<Tls>()) else {
        return WebError::Io(e);
    };
    WebError::Secure(match why {
        Tls::InvalidCertificate(Cert::UnknownIssuer) => format!(
            "the certificate of {host} is not signed by an authority this machine trusts. If it is signed by an \
             authority of your own, name that authority's certificate (a PEM file) in SSL_CERT_FILE"
        ),
        Tls::InvalidCertificate(Cert::NotValidForName | Cert::NotValidForNameContext { .. }) => {
            format!("the server's certificate is not for the name {host}")
        }
        Tls::InvalidCertificate(Cert::Expired | Cert::ExpiredContext { .. }) => {
            format!("the certificate of {host} has run out")
        }
        Tls::InvalidCertificate(Cert::NotValidYet | Cert::NotValidYetContext { .. }) => {
            format!("the certificate of {host} is not valid yet (is this machine's clock right?)")
        }
        Tls::InvalidCertificate(_) => format!("the certificate of {host} was refused ({why})"),
        Tls::InvalidMessage(_) => format!(
            "{host} did not answer the way an https:// server does. If it speaks plain http://, write the \
             address that way"
        ),
        _ => format!("no secure connection to {host} could be set up ({why})"),
    })
}

/// A connection to a server.
enum Conn {
    /// As it is: `http://`.
    Plain(TcpStream),
    /// Inside TLS: `https://`.
    Secure(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Read for Conn {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Conn::Plain(stream) => stream.read(buf),
            Conn::Secure(stream) => stream.read(buf),
        }
    }
}

impl Write for Conn {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Conn::Plain(stream) => stream.write(buf),
            Conn::Secure(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Conn::Plain(stream) => stream.flush(),
            Conn::Secure(stream) => stream.flush(),
        }
    }
}

impl Drop for Conn {
    /// TLS asks that an end is announced. Nothing here depends on the
    /// announcement arriving.
    fn drop(&mut self) {
        if let Conn::Secure(stream) = self {
            stream.conn.send_close_notify();
            let _ = stream.conn.write_tls(&mut stream.sock);
        }
    }
}

/// `text` with every byte that is neither a letter, a digit nor one of
/// `keep` written as `%XX`.
pub(crate) fn escaped(text: &str, keep: &[u8]) -> String {
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || keep.contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// `text` with `%xx` escapes undone. `None` if one is malformed or the
/// result is not UTF-8.
pub(crate) fn unescaped(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            out.push(u8::from_str_radix(text.get(i + 1..i + 3)?, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Why a read from a web address failed.
#[derive(Debug)]
pub enum WebError {
    /// The server could not be reached, or the connection broke.
    Io(io::Error),
    /// The server answered, with a status that is not the one hoped for.
    Status {
        /// The status code.
        code: u16,
        /// Where the server pointed, if it did.
        location: Option<String>,
        /// To a signed request: the word the bucket has for what is wrong
        /// (`AccessDenied`, say). Letters and digits only.
        reason: Option<String>,
    },
    /// The request could not be signed, so it was not sent.
    SignIn(String),
    /// The answer could not be understood, or is not what was asked for.
    Answer(String),
    /// An `https://` server was reached, and refused: its certificate is
    /// not one to trust, or it does not speak TLS. Nothing was asked of it.
    Secure(String),
}

impl WebError {
    /// True if the same request may well work a moment later.
    pub fn may_pass(&self) -> bool {
        match self {
            WebError::Io(_) => true,
            WebError::Status { code, .. } => matches!(code, 408 | 429 | 500 | 502 | 503 | 504),
            WebError::Answer(_) | WebError::Secure(_) | WebError::SignIn(_) => false,
        }
    }
}

/// What a bucket means by `reason`, one of the words S3 has for refusing a
/// signed request.
fn in_words(reason: &str) -> &'static str {
    match reason {
        "AccessDenied" | "AllAccessDisabled" => {
            "this machine's key does not open this, or there is no such file and the key may not know that"
        }
        "InvalidAccessKeyId" => "the server does not know this machine's key",
        "SignatureDoesNotMatch" => "the secret half of this machine's key is not the right one for its id",
        "ExpiredToken" | "TokenRefreshRequired" => "this machine's key has run out: put a new one in its place",
        "InvalidToken" => "the session token (AWS_SESSION_TOKEN) does not go with this machine's key",
        "RequestTimeTooSkewed" | "RequestExpired" => "this machine's clock is wrong, so its signature does not count",
        "AuthorizationHeaderMalformed" => {
            "the request was signed for the wrong region, most likely: name the bucket's own with --region"
        }
        "PermanentRedirect" | "TemporaryRedirect" => {
            "the bucket is in another region: give the address that has its region in it"
        }
        "NoSuchBucket" => "there is no bucket of that name there",
        "SlowDown" => "the server asks for fewer requests",
        _ => "the server refused",
    }
}

impl fmt::Display for WebError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WebError::Io(e) => write!(f, "{e}"),
            WebError::Status { code: 404, .. } => write!(f, "there is no such file there (404)"),
            WebError::Status { code, reason: Some(reason), .. } => {
                write!(f, "{} ({code}, {reason})", in_words(reason))
            }
            WebError::Status { code: code @ (401 | 403), .. } => {
                write!(f, "the server does not let this be read without signing in ({code})")
            }
            WebError::Status { code: 416, .. } => {
                write!(f, "the file there is shorter than the part asked for (416)")
            }
            WebError::Status { code, location: Some(to), .. } => {
                write!(f, "the server points to another address ({code}, {to}); give that address instead")
            }
            WebError::Status { code, location: None, .. } => write!(f, "the server answered {code}"),
            WebError::Answer(what) | WebError::Secure(what) | WebError::SignIn(what) => write!(f, "{what}"),
        }
    }
}

impl From<io::Error> for WebError {
    fn from(e: io::Error) -> WebError {
        WebError::Io(e)
    }
}

/// Do `ask`; if it fails in a way that may pass, wait a little and do it
/// again, up to three times in all.
pub fn patiently<T>(mut ask: impl FnMut() -> Result<T, WebError>) -> Result<T, WebError> {
    let mut pauses = PAUSES.iter();
    loop {
        match ask() {
            Err(e) if e.may_pass() => match pauses.next() {
                Some(pause) => thread::sleep(*pause),
                None => return Err(e),
            },
            other => return other,
        }
    }
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_string())
}

fn cut_short() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "the answer was cut short")
}

/// One line, without its line ending.
fn read_line(input: &mut impl BufRead) -> io::Result<String> {
    let mut line = Vec::new();
    if input.take(MAX_LINE).read_until(b'\n', &mut line)? == 0 {
        return Err(cut_short());
    }
    if line.pop() != Some(b'\n') {
        return Err(bad("a line of the answer is too long or cut short"));
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(String::from_utf8_lossy(&line).into_owned())
}

/// What stands before the body of an answer.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) code: u16,
    /// The body's length, if the server said it.
    pub(crate) length: Option<u64>,
    chunked: bool,
    /// The connection ends with this answer.
    pub(crate) close: bool,
    /// First and last byte of the part sent, if the server said it.
    part: Option<(u64, u64)>,
    location: Option<String>,
}

/// `bytes 0-99/1234` as (0, 99).
fn parse_part(value: &str) -> Option<(u64, u64)> {
    let range = value.trim().strip_prefix("bytes")?.trim_start().split('/').next()?;
    let (first, last) = range.split_once('-')?;
    Some((first.trim().parse().ok()?, last.trim().parse().ok()?))
}

pub(crate) fn read_head(input: &mut impl BufRead) -> io::Result<Head> {
    loop {
        let first = read_line(input)?;
        let mut parts = first.split_whitespace();
        let (Some(version), Some(code)) = (parts.next(), parts.next()) else {
            return Err(bad("the answer is not HTTP"));
        };
        let mut head = Head {
            code: code.parse().map_err(|_| bad("the answer is not HTTP"))?,
            close: match version {
                "HTTP/1.1" => false,
                "HTTP/1.0" => true,
                _ => return Err(bad("the answer is not HTTP/1.x")),
            },
            ..Head::default()
        };
        let mut lines = 0;
        loop {
            let line = read_line(input)?;
            if line.is_empty() {
                break;
            }
            lines += 1;
            if lines > MAX_HEADERS {
                return Err(bad("the answer has too many header lines"));
            }
            let Some((name, value)) = line.split_once(':') else { continue };
            let value = value.trim();
            match name.trim().to_ascii_lowercase().as_str() {
                "content-length" => head.length = Some(value.parse().map_err(|_| bad("bad Content-Length"))?),
                "transfer-encoding" => head.chunked = value.to_ascii_lowercase().contains("chunked"),
                "content-range" => head.part = parse_part(value),
                "location" => head.location = Some(value.to_string()),
                "connection" => {
                    let value = value.to_ascii_lowercase();
                    if value.contains("close") {
                        head.close = true;
                    } else if value.contains("keep-alive") {
                        head.close = false;
                    }
                }
                _ => {}
            }
        }
        // "Carry on" answers come before the real one.
        if !(100..200).contains(&head.code) {
            return Ok(head);
        }
    }
}

/// The word in `<Code>` of a bucket's answer to a request it refused.
///
/// Only a plain word is taken: the answer may repeat parts of the request
/// that signed it, and those are nobody's to see.
fn reason_in(answer: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(answer);
    let word = text.split_once("<Code>")?.1.split_once("</Code>")?.0.trim();
    let plain = !word.is_empty() && word.len() <= 64 && word.bytes().all(|b| b.is_ascii_alphanumeric());
    plain.then(|| word.to_string())
}

enum Framing {
    /// This many bytes are left.
    Length(u64),
    /// In chunks: this many bytes are left of the current one.
    Chunked { left: u64, done: bool },
    /// Up to the end of the connection.
    ToClose,
}

/// The body of an answer, as a stream.
pub struct Body {
    conn: BufReader<Conn>,
    framing: Framing,
    /// The server keeps the connection open after this body.
    lasting: bool,
}

impl Body {
    fn new(conn: BufReader<Conn>, head: &Head) -> Body {
        let framing = if head.chunked {
            Framing::Chunked { left: 0, done: false }
        } else if let Some(length) = head.length {
            Framing::Length(length)
        } else {
            Framing::ToClose
        };
        Body { conn, framing, lasting: !head.close }
    }

    /// The connection, if the body has been read to its end and the
    /// server keeps it open.
    fn into_idle(mut self) -> Option<BufReader<Conn>> {
        if !self.lasting {
            return None;
        }
        if let Framing::Chunked { done: false, .. } = self.framing {
            // What is left must be the closing chunk and nothing else.
            if !matches!(self.read(&mut [0u8; 1]), Ok(0)) {
                return None;
            }
        }
        match self.framing {
            Framing::Length(0) | Framing::Chunked { done: true, .. } => Some(self.conn),
            _ => None,
        }
    }
}

impl Read for Body {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let Body { conn, framing, .. } = self;
        if buf.is_empty() {
            return Ok(0);
        }
        match framing {
            Framing::ToClose => conn.read(buf),
            Framing::Length(left) => {
                if *left == 0 {
                    return Ok(0);
                }
                let want = buf.len().min(usize::try_from(*left).unwrap_or(usize::MAX));
                let n = conn.read(&mut buf[..want])?;
                if n == 0 {
                    return Err(cut_short());
                }
                *left -= n as u64;
                Ok(n)
            }
            Framing::Chunked { left, done } => {
                if *done {
                    return Ok(0);
                }
                if *left == 0 {
                    let line = read_line(conn)?;
                    let size = line.split(';').next().unwrap_or("").trim();
                    *left = u64::from_str_radix(size, 16).map_err(|_| bad("bad chunk size"))?;
                    if *left == 0 {
                        // Lines after the last chunk, up to an empty one.
                        while !read_line(conn)?.is_empty() {}
                        *done = true;
                        return Ok(0);
                    }
                }
                let want = buf.len().min(usize::try_from(*left).unwrap_or(usize::MAX));
                let n = conn.read(&mut buf[..want])?;
                if n == 0 {
                    return Err(cut_short());
                }
                *left -= n as u64;
                if *left == 0 && !read_line(conn)?.is_empty() {
                    return Err(bad("bad end of chunk"));
                }
                Ok(n)
            }
        }
    }
}

/// Reads from one web address, one request at a time.
pub struct Fetcher {
    address: Address,
    /// How this machine signs in there, if it does.
    sign_in: Option<Arc<SignIn>>,
    /// A connection the server left open, to use for the next request.
    idle: Option<BufReader<Conn>>,
    /// How an `https://` server is checked. `None`: the way this machine
    /// does it.
    trust: Option<Arc<rustls::ClientConfig>>,
}

impl Fetcher {
    /// A reader of `site`. Nothing is connected until the first read.
    ///
    /// An `https://` server is checked against the certificate authorities
    /// this machine trusts.
    pub fn new(site: impl Into<Site>) -> Fetcher {
        let Site { address, sign_in } = site.into();
        Fetcher { address, sign_in, idle: None, trust: None }
    }

    /// A reader of `address` that accepts an `https://` server only if its
    /// certificate leads back to one of `roots`.
    #[cfg(test)]
    fn trusting(address: Address, roots: rustls::RootCertStore) -> Fetcher {
        Fetcher { trust: Some(trusting(roots).expect("settings")), ..Fetcher::new(address) }
    }

    /// The address read from.
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// The request for `target`, or for bytes `part.0 ..= part.1` of it:
    /// signed, if this machine signs in at this address.
    fn request(&self, target: &str, part: Option<(u64, u64)>) -> Result<String, WebError> {
        let host = self.address.host_line();
        let range = part.map(|(first, last)| format!("bytes={first}-{last}"));
        let (target, signature) = match &self.sign_in {
            None => (target.to_string(), Vec::new()),
            Some(sign_in) => {
                let target = plain_target(target)
                    .ok_or_else(|| WebError::Answer(format!("{}: bad % in the address", self.address)))?;
                let lines =
                    sign_in.lines(SystemTime::now(), &host, &target, range.as_deref()).map_err(WebError::SignIn)?;
                (target, lines)
            }
        };
        let mut request = format!(
            "GET {target} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: chorusdb/{}\r\nAccept: */*\r\nAccept-Encoding: identity\r\n",
            env!("CARGO_PKG_VERSION")
        );
        if let Some(range) = range {
            request.push_str(&format!("Range: {range}\r\n"));
        }
        for (name, value) in signature {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        request.push_str("\r\n");
        Ok(request)
    }

    /// Ask for `target`, or for bytes `part.0 ..= part.1` of it, and read
    /// the head of the answer.
    fn ask(&mut self, target: &str, part: Option<(u64, u64)>) -> Result<(Head, BufReader<Conn>), WebError> {
        let request = self.request(target, part)?;
        // A connection left open may have been closed by the server since:
        // a request that fails on one is made once more on a new one.
        let mut idle = self.idle.take();
        loop {
            let (mut conn, used_before) = match idle.take() {
                Some(conn) => (conn, true),
                None => (BufReader::new(self.address.connect(self.trust.as_ref())?), false),
            };
            let sent = conn.get_mut().write_all(request.as_bytes()).and_then(|()| conn.get_mut().flush());
            let exchange = sent.and_then(|()| read_head(&mut conn));
            match exchange {
                Ok(head) => return Ok((head, conn)),
                Err(_) if used_before => {}
                Err(e) => return Err(WebError::Io(e)),
            }
        }
    }

    /// The answer with this head is not the one hoped for. A bucket says why
    /// it refused a signed request in the body; without that, a wrong clock
    /// and a wrong key look the same.
    fn refused(&self, head: Head, conn: BufReader<Conn>) -> WebError {
        let mut text = Vec::new();
        if self.sign_in.is_some() {
            // Whatever part of it can be read will do.
            let _ = Body::new(conn, &head).take(MAX_REASON).read_to_end(&mut text);
        }
        WebError::Status { code: head.code, location: head.location, reason: reason_in(&text) }
    }

    /// Bytes `first .. first + len` of the file at `path`.
    ///
    /// Requires: `len` is at least 1.
    /// Ensures: on `Ok`, exactly `len` bytes, which the server said are
    /// the ones asked for. (Whether they are the bytes the swarm expects
    /// is for the caller to check against the block's name.)
    pub fn range(&mut self, path: &str, first: u64, len: u32) -> Result<Vec<u8>, WebError> {
        let last = first + u64::from(len) - 1;
        let (head, conn) = self.ask(&self.address.target(path), Some((first, last)))?;
        match head.code {
            206 => {
                if head.part.is_some_and(|sent| sent != (first, last)) {
                    return Err(WebError::Answer(format!(
                        "the server sent other bytes of {path} than were asked for: the file there is not the one that was indexed"
                    )));
                }
            }
            // A server may send a whole file when the range is all of it.
            200 if first == 0 && head.length == Some(u64::from(len)) => {}
            200 => {
                return Err(WebError::Answer(format!(
                    "asked for a part of {path}, the server sent the whole file: either it does not answer \
                     requests for a part, or the file there is not the one that was indexed"
                )))
            }
            _ => return Err(self.refused(head, conn)),
        }
        if head.length.is_some_and(|n| n != u64::from(len)) {
            return Err(WebError::Answer(format!("asked for {len} bytes of {path}, the server sent another amount")));
        }
        let mut body = Body::new(conn, &head);
        let mut bytes = vec![0u8; len as usize];
        body.read_exact(&mut bytes)?;
        self.idle = body.into_idle();
        Ok(bytes)
    }

    /// The whole file at `path`, as a stream, and its length if the
    /// server said it.
    pub fn whole(&mut self, path: &str) -> Result<(Body, Option<u64>), WebError> {
        let (head, conn) = self.ask(&self.address.target(path), None)?;
        if head.code != 200 {
            return Err(self.refused(head, conn));
        }
        let length = if head.chunked { None } else { head.length };
        Ok((Body::new(conn, &head), length))
    }

    /// Give a completely read whole file back to the fetcher it came from.
    /// Only a connection with a known end to the body can be reused.
    pub(crate) fn finish(&mut self, body: Body) {
        self.idle = body.into_idle();
    }

    /// Everything the server answers when asked for `target` (a path,
    /// with a `?` part if wanted), if that is at most `most` bytes.
    pub fn text(&mut self, target: &str, most: usize) -> Result<Vec<u8>, WebError> {
        let (head, conn) = self.ask(target, None)?;
        if head.code != 200 {
            return Err(self.refused(head, conn));
        }
        let mut body = Body::new(conn, &head);
        let mut bytes = Vec::new();
        (&mut body).take(most as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > most {
            return Err(WebError::Answer("the answer is too long".into()));
        }
        self.idle = body.into_idle();
        Ok(bytes)
    }

    /// Every file under this reader's address, as (its path below the
    /// address, its size), asked for the way an S3 bucket is asked what it
    /// holds. `bucket` is where that question goes: the bucket's own
    /// address, which is this address or one that holds it.
    ///
    /// Names that end in `/` (folders as some tools write them) are left
    /// out.
    pub fn list(&mut self, bucket: &Address) -> Result<Vec<(String, u64)>, WebError> {
        if !bucket.holds(&self.address) {
            return Err(WebError::Answer(format!("{} is not inside {bucket}", self.address)));
        }
        let prefix = unescaped(&self.address.base[bucket.base.len()..])
            .ok_or_else(|| WebError::Answer(format!("{}: bad % in the address", self.address)))?;
        let mut found = Vec::new();
        let mut token: Option<String> = None;
        let mut used = BTreeSet::new();
        loop {
            let mut target = format!("{}?list-type=2&prefix={}", bucket.base, escaped(&prefix, b"-._~"));
            if let Some(token) = &token {
                target.push_str(&format!("&continuation-token={}", escaped(token, b"-._~")));
            }
            let answer = patiently(|| self.text(&target, 16 << 20))?;
            let xml =
                std::str::from_utf8(&answer).map_err(|_| WebError::Answer("the list of files is not UTF-8".into()))?;
            let page = parse_list(xml).map_err(WebError::Answer)?;
            for (key, size) in page.files {
                if let Some(path) = key.strip_prefix(&prefix).filter(|path| !path.is_empty() && !path.ends_with('/')) {
                    found.push((path.to_string(), size));
                }
            }
            match page.next {
                Some(next) if used.insert(next.clone()) => token = Some(next),
                Some(_) => return Err(WebError::Answer("the list of files does not move on".into())),
                None => return Ok(found),
            }
        }
    }
}

/// One answer to "what does this bucket hold".
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    /// Names and sizes.
    pub files: Vec<(String, u64)>,
    /// What to send to get the names after these. `None`: these were the
    /// last.
    pub next: Option<String>,
}

/// One text field of a list answer. Repeated fields or fields with
/// nested tags are ambiguous, so they cannot be used to publish a version.
fn field(node: roxmltree::Node<'_, '_>, name: &str) -> Result<Option<String>, String> {
    let mut fields = node.children().filter(|n| n.has_tag_name(name));
    let Some(value) = fields.next() else { return Ok(None) };
    if fields.next().is_some() || value.children().any(|n| n.is_element()) {
        return Err(format!("the list of files has an invalid {name}"));
    }
    Ok(Some(value.children().filter(|n| n.is_text()).filter_map(|n| n.text()).collect()))
}

/// Read an answer in the form S3 gives to a list request (version 2).
///
/// A complete list replaces the whole catalog. Parse the entire XML page
/// before using any entry, even when the server returned HTTP 200.
pub fn parse_list(xml: &str) -> Result<Page, String> {
    let options = roxmltree::ParsingOptions { nodes_limit: 1 << 20, ..Default::default() };
    let document = roxmltree::Document::parse_with_options(xml, options)
        .map_err(|e| format!("the list of files is not complete XML: {e}"))?;
    let root = document.root_element();
    if !root.has_tag_name("ListBucketResult") {
        return Err("the address did not answer with a list of files in the form an S3 bucket uses".into());
    }
    let mut files = Vec::new();
    for entry in root.children().filter(|n| n.has_tag_name("Contents")) {
        let key = field(entry, "Key")?.filter(|key| !key.is_empty()).ok_or("a file in the list has no name")?;
        let size = field(entry, "Size")?
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(|| format!("the list gives no valid size for {key:?}"))?;
        files.push((key, size));
    }
    // This reader asks without a delimiter, so each item must be a file.
    if root.children().any(|n| n.has_tag_name("CommonPrefixes")) {
        return Err("the list of files groups some files by folder".into());
    }
    if let Some(count) = field(root, "KeyCount")? {
        if count.trim().parse::<usize>().ok() != Some(files.len()) {
            return Err("the number of files does not match the list's KeyCount".into());
        }
    }
    let next = field(root, "NextContinuationToken")?.filter(|s| !s.trim().is_empty());
    match field(root, "IsTruncated")?.as_deref().map(str::trim) {
        Some("true") if next.is_none() => {
            return Err("the list of files says there is more, but not how to ask for it".into())
        }
        Some("false") if next.is_some() => return Err("the list of files gives a next page after the last".into()),
        Some("true" | "false") => {}
        _ => return Err("the list of files does not say whether there is another page".into()),
    }
    Ok(Page { files, next })
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    use super::*;

    // Made for these tests and good for nothing else: see `tests/tls/README.md`.
    /// The certificate of an authority.
    const AUTHORITY: &[u8] = include_bytes!("../tests/tls/ca.pem");
    /// A certificate that authority signed for the name `localhost`, and its key.
    const LOCALHOST: &[u8] = include_bytes!("../tests/tls/server.pem");
    const LOCALHOST_KEY: &[u8] = include_bytes!("../tests/tls/server.key");
    /// The certificate of an authority that signed nothing.
    const ANOTHER_AUTHORITY: &[u8] = include_bytes!("../tests/tls/other-ca.pem");

    fn roots(pem: &[u8]) -> rustls::RootCertStore {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(pem) {
            roots.add(cert.unwrap()).unwrap();
        }
        roots
    }

    /// A TLS server's settings: it shows the certificate for `localhost`.
    fn as_localhost() -> Arc<rustls::ServerConfig> {
        let chain = CertificateDer::pem_slice_iter(LOCALHOST).collect::<Result<Vec<_>, _>>().unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCALHOST_KEY).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
        Arc::new(config)
    }

    #[test]
    fn addresses_are_taken_apart_and_put_back() {
        let a = Address::parse("http://Files.Example:8080/data/2024").unwrap();
        assert_eq!(a.to_string(), "http://files.example:8080/data/2024/");
        assert_eq!(a.base(), "/data/2024/");
        assert_eq!(a.target("sales/june.parquet"), "/data/2024/sales/june.parquet");
        assert_eq!(a.target("year=2024/a b.parquet"), "/data/2024/year=2024/a%20b.parquet");
        assert_eq!(a.target("né?#.csv"), "/data/2024/n%C3%A9%3F%23.csv");

        assert_eq!(Address::parse("http://host").unwrap().to_string(), "http://host/");
        assert_eq!(Address::parse(" http://host:80/x/ ").unwrap().to_string(), "http://host/x/");
        assert_eq!(Address::parse("http://[::1]:9000/b").unwrap().to_string(), "http://[::1]:9000/b/");
        assert_eq!(Address::parse("HTTP://10.0.0.7/").unwrap().host_line(), "10.0.0.7");

        let a = Address::parse("HTTPS://Bucket.Example/lake").unwrap();
        assert_eq!((a.to_string().as_str(), a.is_secure()), ("https://bucket.example/lake/", true));
        assert_eq!(Address::parse("https://host:443/").unwrap().host_line(), "host");
        assert_eq!(Address::parse("https://host:80/x").unwrap().to_string(), "https://host:80/x/");
        assert_eq!(Address::parse("http://host:443/").unwrap().to_string(), "http://host:443/");
        assert_eq!(Address::parse("https://[::1]/").unwrap().port, 443);
        assert!(!Address::parse("http://host/").unwrap().is_secure());

        for (text, says) in [
            ("s3://bucket/data/", "must start with http:// or https://"),
            ("https://user:pw@host/data/", "user name"),
            ("http://user:pw@host/data/", "user name"),
            ("http://host/data/?X-Amz-Signature=abc", "secret"),
            ("http://host/data/#top", "? or #"),
            ("http://host/my data/", "%20"),
            ("http://host:port/", "port"),
            ("http:///data/", "host name"),
            ("http://ho st/", "host name"),
            ("http://[::1/", "]"),
        ] {
            let why = Address::parse(text).unwrap_err();
            assert!(why.contains(says), "{text}: {why}");
        }

        let bucket = Address::parse("http://host:9000/lake").unwrap();
        assert!(bucket.holds(&Address::parse("http://host:9000/lake/sales/").unwrap()));
        assert!(bucket.holds(&bucket));
        assert!(!bucket.holds(&Address::parse("http://host:9000/other/").unwrap()));
        assert!(!bucket.holds(&Address::parse("http://host/lake/sales/").unwrap()));
        assert!(!bucket.holds(&Address::parse("https://host:9000/lake/sales/").unwrap()));
    }

    #[test]
    fn heads_are_read() {
        let mut text: &[u8] = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 100\r\n\
            Content-Range: bytes 200-299/1234\r\nServer: x\r\n\r\nbody";
        let head = read_head(&mut text).unwrap();
        assert_eq!((head.code, head.length, head.part, head.close), (206, Some(100), Some((200, 299)), false));
        assert_eq!(text, b"body");

        let mut text: &[u8] = b"HTTP/1.0 301 Moved\nLocation: https://elsewhere/x\n\n";
        let head = read_head(&mut text).unwrap();
        assert_eq!((head.code, head.close, head.location.as_deref()), (301, true, Some("https://elsewhere/x")));

        let mut text: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\
            Connection: close\r\n\r\n";
        let head = read_head(&mut text).unwrap();
        assert_eq!((head.code, head.chunked, head.close), (200, true, true));

        assert!(read_head(&mut &b""[..]).is_err());
        assert!(read_head(&mut &b"SSH-2.0-OpenSSH\r\n\r\n"[..]).is_err());
        assert!(read_head(&mut &b"HTTP/1.1 200 OK\r\nContent-Length: many\r\n\r\n"[..]).is_err());
        assert!(read_head(&mut &b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n"[..]).is_err(), "no empty line");
        assert_eq!(parse_part("bytes 0-0/*"), Some((0, 0)));
        assert_eq!(parse_part("bytes */1234"), None);
    }

    #[test]
    fn a_list_in_the_form_of_s3_is_read() {
        let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"x\"><Name>lake</Name>\
            <Prefix>sales/</Prefix><KeyCount>3</KeyCount><IsTruncated>true</IsTruncated>\
            <NextContinuationToken>a&amp;b</NextContinuationToken>\
            <Contents><Key>sales/</Key><Size>0</Size></Contents>\
            <Contents><Key>sales/q1&amp;q2 &#39;x&#x27;.parquet</Key><LastModified>z</LastModified><Size>1234</Size></Contents>\
            <Contents><Size>7</Size><Key>sales/2024/&lt;odd&gt;.csv</Key></Contents></ListBucketResult>";
        let page = parse_list(xml).unwrap();
        assert_eq!(
            page.files,
            [
                ("sales/".to_string(), 0),
                ("sales/q1&q2 'x'.parquet".to_string(), 1234),
                ("sales/2024/<odd>.csv".to_string(), 7)
            ]
        );
        assert_eq!(page.next.as_deref(), Some("a&b"));

        let last = parse_list("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>").unwrap();
        assert_eq!(last, Page { files: vec![], next: None });
        assert!(parse_list("<html><body>Index of /</body></html>").is_err());
        assert!(parse_list("<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>").is_err());
        assert!(parse_list("<ListBucketResult><Contents><Key>a</Key>").is_err());
    }

    #[test]
    fn partial_or_ambiguous_bucket_pages_cannot_replace_the_catalog() {
        let first = "<ListBucketResult><KeyCount>2</KeyCount><IsTruncated>false</IsTruncated>\
                     <Contents><Key>a</Key><Size>1</Size></Contents>";
        assert!(parse_list(first).is_err(), "cut between entries");
        assert!(parse_list(&format!("{first}</ListBucketResult>")).is_err(), "wrong number of entries");
        for bad in [
            "<IsTruncated>no</IsTruncated>",
            "<IsTruncated>true</IsTruncated><NextContinuationToken/>",
            "<IsTruncated>false</IsTruncated><IsTruncated>true</IsTruncated>",
            "<Contents><Key>a</Key><Size>1</Size></Contents>",
            "<IsTruncated>false</IsTruncated><Contents><Key>a</Key></Contents>",
            "<IsTruncated>false</IsTruncated><Contents><Key>a</Key><Size>oops</Size></Contents>",
            "<IsTruncated>false</IsTruncated><Contents><Key>a</Key><Key>b</Key><Size>1</Size></Contents>",
        ] {
            assert!(parse_list(&format!("<ListBucketResult>{bad}</ListBucketResult>")).is_err(), "{bad}");
        }
    }

    /// The door's own S3 answer is one this reader understands.
    #[test]
    fn the_doors_own_list_is_read_back() {
        use crate::listing::{s3_answer, S3Ask};
        use chorusdb_core::{FileEntry, Hash};
        // In the order a version lists its files: by the bytes of the path.
        let files: Vec<FileEntry> = ["a b.parquet", "sales/<x>.csv", "sales/q1&q2.parquet"]
            .iter()
            .enumerate()
            .map(|(i, path)| FileEntry { path: path.to_string(), len: 10 + i as u64, list: Hash::of(&[i as u8]) })
            .collect();
        // Two names at a time, so that the list comes in two parts.
        let query = [("list-type".to_string(), "2".to_string()), ("max-keys".to_string(), "2".to_string())];
        let mut ask = S3Ask::from_query(&query).unwrap();
        let first = parse_list(&s3_answer("latest", "", &files, &ask)).unwrap();
        assert_eq!(first.files.len(), 2);
        ask.token = first.next.clone().expect("there is more");
        let second = parse_list(&s3_answer("latest", "", &files, &ask)).unwrap();
        assert_eq!(second.next, None);
        let want: Vec<(String, u64)> = files.iter().map(|f| (f.path.clone(), f.len)).collect();
        assert_eq!([first.files, second.files].concat(), want);
    }

    /// Anything that can be read from and written to: a connection, as it
    /// is or inside TLS.
    trait Duplex: Read + Write {}
    impl<T: Read + Write> Duplex for T {}

    /// A server that answers each connection's requests from a script:
    /// for every request it reads, it sends the next answer. When it is
    /// done it hands back the requests it saw and how many connections
    /// they came over.
    fn scripted(answers: Vec<Vec<u8>>) -> (Address, thread::JoinHandle<(Vec<String>, usize)>) {
        scripted_as("http://127.0.0.1", None, answers)
    }

    /// The same, at an address that starts with `start` (`https://localhost`,
    /// say), speaking TLS if `tls` says how.
    fn scripted_as(
        start: &str,
        tls: Option<Arc<rustls::ServerConfig>>,
        answers: Vec<Vec<u8>>,
    ) -> (Address, thread::JoinHandle<(Vec<String>, usize)>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = Address::parse(&format!("{start}:{}/base", listener.local_addr().unwrap().port())).unwrap();
        let server = thread::spawn(move || {
            let mut seen = Vec::new();
            let mut connections = 0;
            let mut answers = answers.into_iter();
            'connections: while answers.len() > 0 {
                let (stream, _) = listener.accept().unwrap();
                let stream: Box<dyn Duplex> = match &tls {
                    Some(how) => {
                        let session = rustls::ServerConnection::new(how.clone()).unwrap();
                        Box::new(rustls::StreamOwned::new(session, stream))
                    }
                    None => Box::new(stream),
                };
                let mut conn = BufReader::new(stream);
                let mut unused = true;
                loop {
                    let mut request = String::new();
                    loop {
                        let mut line = String::new();
                        if conn.read_line(&mut line).unwrap_or(0) == 0 {
                            continue 'connections;
                        }
                        if line == "\r\n" {
                            break;
                        }
                        request.push_str(&line);
                    }
                    seen.push(request);
                    // A connection counts once a request has come over it.
                    connections += usize::from(std::mem::take(&mut unused));
                    let Some(answer) = answers.next() else { break 'connections };
                    // An empty answer: hang up without a word.
                    if answer.is_empty() {
                        continue 'connections;
                    }
                    conn.get_mut().write_all(&answer).unwrap();
                    conn.get_mut().flush().unwrap();
                    if answers.len() == 0 {
                        break 'connections;
                    }
                }
            }
            (seen, connections)
        });
        (address, server)
    }

    #[test]
    fn ranges_are_fetched_over_one_connection_and_bad_answers_refused() {
        let part = |range: &str, body: &str| {
            format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {range}/100\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        };
        let (address, server) = scripted(vec![
            part("10-14", "hello"),
            // In chunks, and the whole file because the range is all of it.
            b"HTTP/1.1 206 Partial Content\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nwor\r\n2;x=y\r\nld\r\n0\r\nTrailer: 1\r\n\r\n".to_vec(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nall".to_vec(),
            // Other bytes than asked for; the whole of a longer file; gone.
            part("0-4", "wrong"),
            b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nwholefile".to_vec(),
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
            b"HTTP/1.1 301 Moved\r\nLocation: https://elsewhere/base/a\r\nContent-Length: 0\r\n\r\n".to_vec(),
        ]);
        let mut fetcher = Fetcher::new(address);
        assert_eq!(fetcher.range("a.bin", 10, 5).unwrap(), b"hello");
        assert_eq!(fetcher.range("dir/b c.bin", 20, 5).unwrap(), b"world");
        assert_eq!(fetcher.range("a.bin", 0, 3).unwrap(), b"all");
        let why = fetcher.range("a.bin", 50, 5).unwrap_err();
        assert!(matches!(&why, WebError::Answer(_)) && !why.may_pass(), "{why}");
        let why = fetcher.range("a.bin", 2, 3).unwrap_err().to_string();
        assert!(why.contains("the whole file"), "{why}");
        assert!(matches!(fetcher.range("a.bin", 0, 1), Err(WebError::Status { code: 404, .. })));
        let why = fetcher.range("a.bin", 0, 1).unwrap_err().to_string();
        assert!(why.contains("https://elsewhere/base/a"), "{why}");

        // The first three came over one connection; each refused answer
        // ended the one it came over.
        let (seen, connections) = server.join().unwrap();
        assert_eq!((seen.len(), connections), (7, 4));
        assert!(seen[0].starts_with("GET /base/a.bin HTTP/1.1\r\n"), "{}", seen[0]);
        assert!(seen[0].contains("Range: bytes=10-14\r\n") && seen[0].contains("Host: 127.0.0.1:"));
        assert!(seen[1].starts_with("GET /base/dir/b%20c.bin HTTP/1.1\r\n"));
        assert!(seen[1].contains("Range: bytes=20-24\r\n"));
    }

    #[test]
    fn a_private_bucket_gets_signed_requests_and_its_reason_for_refusing_one_is_told() {
        let refusal = |code: u16, body: &str| {
            format!("HTTP/1.1 {code} No\r\nContent-Length: {}\r\n\r\n{body}", body.len()).into_bytes()
        };
        let error = |word: &str| {
            format!("<?xml version=\"1.0\"?><Error><Code>{word}</Code><StringToSign>private</StringToSign></Error>")
        };
        let (address, server) = scripted(vec![
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\n\r\nab".to_vec(),
            refusal(403, &error("SignatureDoesNotMatch")),
            refusal(400, &error("ExpiredToken")),
            refusal(403, &error("private words")),
            refusal(403, ""),
            b"HTTP/1.1 307 Elsewhere\r\nLocation: http://127.0.0.1:1/\r\nContent-Length: 0\r\n\r\n".to_vec(),
        ]);
        let secret = "do-not-send-this";
        let sign_in = Some(Arc::new(crate::sign_in::tests::sign_in_with(secret)));
        let mut fetcher = Fetcher::new(Site { address: address.clone(), sign_in });
        assert_eq!(fetcher.range("year=2024/a.bin", 0, 2).unwrap(), b"ab");
        // A refusal that is about the key is final, and is told in words.
        let mut tries = 0;
        let why = patiently(|| {
            tries += 1;
            fetcher.range("a.bin", 0, 2)
        });
        let why = why.unwrap_err().to_string();
        assert!(why.contains("secret half") && why.contains("403, SignatureDoesNotMatch"), "{why}");
        assert_eq!(tries, 1);
        assert!(fetcher.whole("a.bin").err().unwrap().to_string().contains("has run out"));
        // Only a plain word is repeated.
        for _ in 0..2 {
            let why = fetcher.text("/", 100).unwrap_err().to_string();
            assert!(why.contains("(403)") && !why.contains("private"), "{why}");
        }
        // A signed request is not taken to another server.
        let why = fetcher.range("a.bin", 0, 2).unwrap_err().to_string();
        assert!(why.contains("points to another address"), "{why}");

        let (seen, _) = server.join().unwrap();
        assert_eq!(seen.len(), 6);
        // It is sent in the one spelling that is signed, and says by whom.
        assert!(seen[0].starts_with("GET /base/year%3D2024/a.bin HTTP/1.1\r\n"), "{}", seen[0]);
        for request in &seen {
            assert!(
                request.contains("\r\nAuthorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/"),
                "{request}"
            );
            assert!(!request.contains(secret), "{request}");
        }

        // Without a key, nothing is signed, and a refusal says what is missing.
        let (address, server) = scripted(vec![refusal(403, &error("AccessDenied"))]);
        let why = Fetcher::new(address).range("a.bin", 0, 2).unwrap_err().to_string();
        assert!(why.contains("without signing in"), "{why}");
        assert!(!server.join().unwrap().0[0].contains("Authorization"));
    }

    #[test]
    fn a_connection_the_server_closed_meanwhile_is_replaced_and_whole_files_stream() {
        let (address, server) = scripted(vec![
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\n\r\nab".to_vec(),
            Vec::new(), // the server hangs up on the second request
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\n\r\ncd".to_vec(),
            b"HTTP/1.0 200 OK\r\n\r\nup to the end".to_vec(),
        ]);
        let mut fetcher = Fetcher::new(address);
        assert_eq!(fetcher.range("f", 0, 2).unwrap(), b"ab");
        assert_eq!(fetcher.range("f", 2, 2).unwrap(), b"cd");
        let (mut body, length) = fetcher.whole("f").unwrap();
        let mut all = Vec::new();
        body.read_to_end(&mut all).unwrap();
        assert_eq!((all.as_slice(), length), (&b"up to the end"[..], None));
        let (seen, connections) = server.join().unwrap();
        assert_eq!((seen.len(), connections), (4, 2));

        // Nobody there: an error that may pass, tried three times.
        let mut gone = Fetcher::new(Address::parse("http://127.0.0.1:1/").unwrap());
        let mut tries = 0;
        let end = patiently(|| {
            tries += 1;
            gone.range("f", 0, 1)
        });
        assert!(matches!(end, Err(WebError::Io(_))));
        assert_eq!(tries, 3);
    }

    #[test]
    fn indexing_checks_the_listed_size_even_without_a_content_length() {
        for answer in [
            "HTTP/1.0 200 OK\r\n\r\na",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nab",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabcde\r\n0\r\n\r\n",
        ] {
            let (address, server) = scripted(vec![answer.as_bytes().to_vec()]);
            let files = vec![("file".to_owned(), Some(4))];
            let why =
                crate::source::scan_index(&address, files, 2, &|_, _| panic!("accepted a changed file")).err().unwrap();
            assert!(why.contains("listed 4 bytes"), "{why}");
            server.join().unwrap();
        }
    }

    #[test]
    fn a_body_cut_short_is_an_error_not_a_short_file() {
        let (address, server) = scripted(vec![b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort".to_vec()]);
        let mut fetcher = Fetcher::new(address);
        let (mut body, length) = fetcher.whole("f").unwrap();
        assert_eq!(length, Some(10));
        let mut all = Vec::new();
        assert!(body.read_to_end(&mut all).is_err());
        server.join().unwrap();
    }

    #[test]
    fn an_https_server_is_read_once_it_has_shown_a_trusted_certificate_for_its_name() {
        let part = |range: &str, body: &str| {
            format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {range}/100\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        };
        let (address, server) = scripted_as(
            "https://localhost",
            Some(as_localhost()),
            vec![
                part("10-14", "hello"),
                b"HTTP/1.1 206 Partial Content\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nwor\r\n2\r\nld\r\n0\r\n\r\n"
                    .to_vec(),
                b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nall".to_vec(),
            ],
        );
        assert!(address.is_secure() && address.to_string().starts_with("https://localhost:"), "{address}");
        let mut fetcher = Fetcher::trusting(address, roots(AUTHORITY));
        assert_eq!(fetcher.range("a.bin", 10, 5).unwrap(), b"hello");
        assert_eq!(fetcher.range("a.bin", 20, 5).unwrap(), b"world");
        let (mut body, length) = fetcher.whole("a.bin").unwrap();
        let mut all = Vec::new();
        body.read_to_end(&mut all).unwrap();
        assert_eq!((all.as_slice(), length), (&b"all"[..], Some(3)));

        // All three came over one connection: TLS was set up once.
        let (seen, connections) = server.join().unwrap();
        assert_eq!((seen.len(), connections), (3, 1));
        assert!(seen[0].starts_with("GET /base/a.bin HTTP/1.1\r\n") && seen[0].contains("Host: localhost:"));
        assert!(seen[1].contains("Range: bytes=20-24\r\n"), "{}", seen[1]);
    }

    #[test]
    fn an_https_server_that_cannot_show_who_it_is_gets_no_request_and_is_not_tried_again() {
        let answers = || vec![b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecret".to_vec()];
        let refused = |fetcher: &mut Fetcher| {
            let mut tries = 0;
            let why = patiently(|| {
                tries += 1;
                fetcher.range("a.bin", 0, 6)
            })
            .unwrap_err();
            assert!(matches!(why, WebError::Secure(_)) && !why.may_pass(), "{why}");
            assert_eq!(tries, 1, "{why}");
            why.to_string()
        };

        // Its certificate is signed by an authority the reader does not trust.
        let (address, _server) = scripted_as("https://localhost", Some(as_localhost()), answers());
        let why = refused(&mut Fetcher::trusting(address.clone(), roots(ANOTHER_AUTHORITY)));
        assert!(
            why.contains("not signed by an authority this machine trusts") && why.contains("SSL_CERT_FILE"),
            "{why}"
        );
        // The same server, read by one who trusts that authority.
        assert_eq!(Fetcher::trusting(address, roots(AUTHORITY)).range("a.bin", 0, 6).unwrap(), b"secret");

        // Its certificate is trusted, and is for another name than the one in the address.
        let (address, _server) = scripted_as("https://127.0.0.1", Some(as_localhost()), answers());
        let why = refused(&mut Fetcher::trusting(address, roots(AUTHORITY)));
        assert!(why.contains("not for the name 127.0.0.1"), "{why}");

        // It is no https:// server: it answers in plain HTTP.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = Address::parse(&format!("https://localhost:{}/", listener.local_addr().unwrap().port())).unwrap();
        thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                let _ = stream.read(&mut [0u8; 512]);
                let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
            }
        });
        let why = refused(&mut Fetcher::trusting(address, roots(AUTHORITY)));
        assert!(why.contains("plain http://"), "{why}");
    }
}
