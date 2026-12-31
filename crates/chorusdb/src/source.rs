//! A swarm whose files stay where they already are.
//!
//! Normally the origin holds every block. A swarm can instead leave the
//! files at a web address every node can reach (a bucket, a web server)
//! and keep only what describes them: which files a version has, and
//! which blocks, by name, each file is made of. Nothing is copied.
//!
//! * [`scan`] reads the files once at the address and works out those
//!   lists. `chorusdb index` sends them to the swarm as a new version.
//! * A node of such a swarm sends its requests for blocks to the web
//!   address instead of the origin ([`divert`]): it knows from a file's
//!   list where in the file each block lies, and asks for exactly those
//!   bytes. Everything else is as in any swarm: it asks other nodes first
//!   where that is sooner, keeps what it fetched, and serves it on.
//!
//! ## What keeps this safe
//!
//! The lists are named by the catalog, and the catalog by the signed
//! head. A node checks every block against its name, wherever it came
//! from. So the web address is trusted no more than another node is: if a
//! file there changes after it was indexed, its blocks no longer match
//! their names and are refused. Readers get an error for that file until
//! it is indexed again; they never get other bytes.
//!
//! ## What it gives up
//!
//! The origin no longer holds the blocks, so it cannot stand in for the
//! web address, and a version stays readable only as long as its files
//! stay unchanged at the address (or some node still holds their blocks).
//!
//! A web address also cannot tell a node that it is busy with others.
//! Where the operator has said how much the address can send, the origin
//! says it instead, and nodes ask it first ([`ViaSource`]).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use chorusdb_core::{FileList, Hash};
use chorusdb_net::tcp::Door;
use chorusdb_net::{LocalRequest, Message, Micros, Net, Node, NodeId, Work, SECOND};
use chorusdb_node::client::SILENCE;

use crate::publish::{cut_stream, listed, Scanned};
use crate::web::{patiently, Fetcher, Site, WebError};

/// Places remembered for one block. (The same bytes can lie at several
/// places; one is enough, a few make a stale one harmless.)
const PLACES_PER_BLOCK: usize = 4;
/// Files read at once while indexing.
const INDEX_STREAMS: usize = 4;
/// Problems with the web address are written out at most this often.
const SAY_EVERY: Duration = Duration::from_secs(2);

/// Where a block lies at the web address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    /// The file's path below the address.
    pub path: Arc<str>,
    /// Offset of the block's first byte in the file.
    pub offset: u64,
    /// Length of the block in bytes.
    pub len: u32,
}

/// Where blocks lie at the web address, as far as this node has learned
/// from the lists of the files its readers asked for.
#[derive(Default)]
pub struct Places {
    known: Mutex<BTreeMap<Hash, Vec<Place>>>,
    /// The (list, path) pairs taken in so far.
    noted: Mutex<BTreeSet<(Hash, String)>>,
}

impl Places {
    /// Take in that the file at `path` is made up as `list` (whose name
    /// is `tag`) says.
    ///
    /// Learn all the places once. On later reads only the blocks the
    /// reader needs are refreshed, by [`Self::note_range`].
    pub fn note(&self, path: &str, tag: Hash, list: &FileList) {
        if self.noted.lock().unwrap().insert((tag, path.to_string())) {
            self.note_range(path, list, 0..list.blocks().len());
        }
    }

    /// Prefer this file for the blocks about to be read. Other copies
    /// may since have displaced it, and some of those may be gone.
    pub fn note_range(&self, path: &str, list: &FileList, blocks: std::ops::Range<usize>) {
        let path: Arc<str> = Arc::from(path);
        let size = u64::from(list.block_size());
        let mut known = self.known.lock().unwrap();
        for i in blocks {
            let Some(name) = list.blocks().get(i) else { break };
            let Some(len) = list.block_len(i) else { continue };
            let place = Place { path: path.clone(), offset: i as u64 * size, len };
            let places = known.entry(*name).or_default();
            places.retain(|p| *p != place);
            places.insert(0, place);
            places.truncate(PLACES_PER_BLOCK);
        }
    }

    /// The places known for the block named `name`, newest first.
    pub fn of(&self, name: &Hash) -> Vec<Place> {
        self.known.lock().unwrap().get(name).cloned().unwrap_or_default()
    }

    /// Is a place known for the block named `name`? (Once one is, there is
    /// one for good.)
    pub fn has(&self, name: &Hash) -> bool {
        self.known.lock().unwrap().contains_key(name)
    }

    /// How many blocks a place is known for.
    pub fn len(&self) -> usize {
        self.known.lock().unwrap().len()
    }

    /// True if no place is known.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// What one node has fetched from the web address.
pub struct SourceStats {
    /// Blocks fetched and found to be what their names say.
    pub blocks: AtomicU64,
    /// Bytes of those.
    pub bytes: AtomicU64,
    /// Blocks the address could not supply: every place known for them
    /// failed or held other bytes.
    pub failed: AtomicU64,
    /// Answers whose bytes were not the ones that were indexed.
    pub changed: AtomicU64,
    /// What went wrong last, in words.
    last_error: Mutex<Option<String>>,
    last_said: Mutex<Option<Instant>>,
}

impl Default for SourceStats {
    fn default() -> SourceStats {
        SourceStats {
            blocks: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            changed: AtomicU64::new(0),
            last_error: Mutex::new(None),
            last_said: Mutex::new(None),
        }
    }
}

impl SourceStats {
    /// What went wrong last, if anything has.
    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    fn failed(&self, why: String) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        let mut said = self.last_said.lock().unwrap();
        if said.is_none_or(|at| at.elapsed() >= SAY_EVERY) {
            eprintln!("chorusdb: {why}");
            *said = Some(Instant::now());
        }
        *self.last_error.lock().unwrap() = Some(why);
    }
}

/// A block to fetch from the web address.
struct Job {
    name: Hash,
    places: Vec<Place>,
}

/// How a fetch from the web address ended. Handed to the node as a local
/// request, on the node's own thread.
pub struct Fetched {
    name: Hash,
    /// The block's bytes, already checked against `name`. `None`: the
    /// address could not supply it.
    bytes: Option<Arc<[u8]>>,
}

/// Fetch the block of `job` from one of its places.
///
/// Ensures: `Some(bytes)` implies `Hash::of(bytes) == job.name`.
fn fetch(fetcher: &mut Fetcher, job: &Job, stats: &SourceStats) -> Option<Arc<[u8]>> {
    let mut why = String::from("no place is known for this block");
    for place in &job.places {
        let at = format!("{}{}", fetcher.address(), place.path);
        match patiently(|| fetcher.range(&place.path, place.offset, place.len)) {
            Ok(bytes) if Hash::of(&bytes) == job.name => {
                stats.blocks.fetch_add(1, Ordering::Relaxed);
                stats.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                return Some(Arc::from(bytes));
            }
            Ok(_) => {
                stats.changed.fetch_add(1, Ordering::Relaxed);
                why = format!(
                    "{at} is not the file that was indexed (its bytes from {} on differ): \
                     run `chorusdb index` again to take in the file as it is now",
                    place.offset
                );
            }
            Err(e) => why = format!("cannot read {at}: {e}"),
        }
    }
    stats.failed(why);
    None
}

fn worker(site: Site, jobs: Arc<Mutex<Receiver<Job>>>, done: Sender<Fetched>, stats: Arc<SourceStats>) {
    let mut fetcher = Fetcher::new(site);
    loop {
        // The lock is held while waiting: the other workers are busy or
        // wait behind this one, which is the same thing.
        let job = jobs.lock().unwrap().recv();
        let Ok(job) = job else { return };
        let bytes = fetch(&mut fetcher, &job, &stats);
        if done.send(Fetched { name: job.name, bytes }).is_err() {
            return;
        }
    }
}

/// An origin that is out of reach, or did not answer a question, is tried
/// again this long after the last time. Nobody waits for that.
const UNASKED_FOR: Micros = 30 * SECOND;
/// The timer of [`ViaSource`] itself. The node inside never uses this token.
const TOKEN_UNANSWERED: u64 = u64::MAX;

/// The line of a swarm's note that tells nodes to ask the origin before
/// they fetch a block at the web address.
const ASK_FIRST: &str = "ask first";
/// The line that tells nodes that the address answers only those who sign
/// in there, each with a key of its own.
const SIGN_IN: &str = "sign in";
/// What the line that names the region to sign in for starts with.
const REGION: &str = "region ";

/// What a swarm tells its nodes about where its files are.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Note {
    /// The web address its files are read from.
    pub address: String,
    /// Nodes are to ask the origin before they fetch a block there.
    pub ask_first: bool,
    /// The address answers only those who sign in. The note never holds
    /// what to sign in with.
    pub sign_in: bool,
    /// The region to sign in for, if the operator named one.
    pub region: Option<String>,
}

impl Note {
    /// The note as it is handed out (`chorusdb_net::registry`): the
    /// address, then lines that say more.
    pub fn written(&self) -> String {
        let mut text = self.address.clone();
        if self.ask_first {
            text.push_str(&format!("\n{ASK_FIRST}"));
        }
        if self.sign_in {
            text.push_str(&format!("\n{SIGN_IN}"));
        }
        if let Some(region) = &self.region {
            text.push_str(&format!("\n{REGION}{region}"));
        }
        text
    }

    /// Read a note. `None` if it names no address. A line this program does
    /// not know is passed over, so that a later one can say more.
    pub fn read(text: &str) -> Option<Note> {
        let mut lines = text.lines().map(str::trim);
        let address = lines.next().filter(|line| !line.is_empty())?.to_string();
        let mut note = Note { address, ..Note::default() };
        for line in lines {
            match line {
                ASK_FIRST => note.ask_first = true,
                SIGN_IN => note.sign_in = true,
                _ => {
                    if let Some(region) = line.strip_prefix(REGION) {
                        note.region = Some(region.trim().to_string());
                    }
                }
            }
        }
        Some(note)
    }
}

/// A node whose requests to the origin for blocks of files go to a web
/// address instead.
///
/// The node inside does not know: it sends `Get` to the origin as always
/// and is handed `Blob` or `Missing` from the origin as always. So its
/// rules for choosing between the origin and other nodes, its counters
/// and its check of every block stay as they are.
///
/// ## Asking first
///
/// A web address cannot tell a node "I am busy with others, take this
/// block from another node", which is how an origin keeps a block from
/// crossing a slow link twice. Where the origin keeps count on the
/// address's behalf (the swarm says so), a request the node inside sent
/// as `GetIfIdle`, "if you are not busy", goes to the origin first. The
/// origin answers `Busy`, which the node inside is handed as always, or
/// `Missing`: "not here". Only then is the block fetched at the address.
/// A plain `Get` is what the node sends when nobody else can have the
/// block. It goes to the address at once, and to the origin as well, so
/// that the origin counts this block too.
///
/// Asking first is a courtesy to the address and must not become a way to
/// be kept from it. An origin that cannot be reached, or that leaves a
/// question unanswered for [`SILENCE`], is not waited for: every block that
/// waits for its word is fetched, and so are those asked for from then on,
/// until something is heard from the origin again.
///
/// ## What the node inside can rely on
///
/// A request for a block with a known place is answered, whatever becomes
/// of the origin ([`Net::elsewhere`]). So the node does not take it as lost
/// when the origin is. Any other request does go to the origin: for a list,
/// or for a block of a file that one node handed to the others, which is in
/// no list this node has read and may not be at the address at all.
pub struct ViaSource {
    inner: Box<dyn Node>,
    origin: NodeId,
    places: Arc<Places>,
    jobs: Jobs,
    asking: Option<Asking>,
}

/// The way to those who fetch.
struct Jobs {
    queue: Sender<Job>,
    /// Blocks that nobody fetches, because all of them have stopped. The
    /// node inside is told so before anything else happens.
    refused: Vec<Hash>,
}

impl Jobs {
    fn fetch(&mut self, name: Hash, places: Vec<Place>) {
        if self.queue.send(Job { name, places }).is_err() {
            self.refused.push(name);
        }
    }
}

/// What the origin is asked before a block is fetched.
#[derive(Default)]
struct Asking {
    /// The questions it has not answered: where the block lies, and when
    /// the question was put.
    waiting: BTreeMap<Hash, (Vec<Place>, Micros)>,
    /// The timer for them is running.
    timed: bool,
    /// The origin could not be reached or did not answer, and has not been
    /// heard from since. Its word is not waited for.
    silent: bool,
    /// While it is silent: when to send it something again.
    try_at: Micros,
}

impl Asking {
    /// The origin does not answer: go ahead without it.
    fn give_up(&mut self, now: Micros, jobs: &mut Jobs) {
        (self.silent, self.try_at) = (true, now + UNASKED_FOR);
        for (name, (places, _)) in std::mem::take(&mut self.waiting) {
            jobs.fetch(name, places);
        }
    }
}

/// The network as the node inside sees it.
struct Diverting<'a> {
    net: &'a mut dyn Net,
    origin: NodeId,
    places: &'a Places,
    jobs: &'a mut Jobs,
    asking: Option<&'a mut Asking>,
}

impl ViaSource {
    /// Let the node inside do something, and tell it of the blocks that
    /// nobody fetches.
    fn inside(&mut self, net: &mut dyn Net, work: impl FnOnce(&mut dyn Node, &mut dyn Net)) {
        let mut net = Diverting {
            net,
            origin: self.origin,
            places: &self.places,
            jobs: &mut self.jobs,
            asking: self.asking.as_mut(),
        };
        work(self.inner.as_mut(), &mut net);
        while let Some(name) = net.jobs.refused.pop() {
            self.inner.on_message(self.origin, Message::Missing { name }, &mut net);
        }
    }

    /// Whether `msg` from the origin is for the node inside. An answer to
    /// a question this layer asked is dealt with here.
    ///
    /// Ensures: the node inside never sees the origin's `Missing` for a
    /// block of a file. The origin holds none of those, so its "not here"
    /// says nothing about whether the block can be had.
    fn for_the_node(&mut self, msg: &Message) -> bool {
        let Some(asking) = &mut self.asking else { return true };
        asking.silent = false;
        match msg {
            Message::Missing { name } => match asking.waiting.remove(name) {
                // The address is not busy with others: fetch it there.
                Some((places, _)) => {
                    self.jobs.fetch(*name, places);
                    false
                }
                None => !self.places.has(name),
            },
            // "Busy" answers a question; one nobody is waiting for (the
            // block is on its way from the address by now) would only
            // make the node drop a fetch that is under way.
            Message::Busy { name, .. } => asking.waiting.remove(name).is_some() || !self.places.has(name),
            _ => true,
        }
    }

    /// The timer for the questions to the origin.
    fn on_unanswered(&mut self, net: &mut dyn Net) {
        let Some(asking) = &mut self.asking else { return };
        asking.timed = false;
        let Some(oldest) = asking.waiting.values().map(|(_, asked)| *asked).min() else { return };
        let waited = net.now().saturating_sub(oldest);
        if waited < SILENCE {
            asking.timed = true;
            net.set_timer(SILENCE - waited, TOKEN_UNANSWERED);
            return;
        }
        asking.give_up(net.now(), &mut self.jobs);
    }
}

impl Net for Diverting<'_> {
    fn me(&self) -> NodeId {
        self.net.me()
    }

    fn now(&self) -> Micros {
        self.net.now()
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        if to == self.origin {
            if let Message::Get { name } | Message::GetIfIdle { name } = &msg {
                let places = self.places.of(name);
                // A blob no place is known for is one the origin holds: a
                // list of files, or a file's list of blocks.
                if !places.is_empty() {
                    let now = self.net.now();
                    match &mut self.asking {
                        // "If you are not busy": the origin answers that
                        // for the address. The block is fetched when it
                        // has said "not here".
                        Some(asking) if matches!(msg, Message::GetIfIdle { .. }) && !asking.silent => {
                            asking.waiting.insert(*name, (places, now));
                            if !std::mem::replace(&mut asking.timed, true) {
                                self.net.set_timer(SILENCE, TOKEN_UNANSWERED);
                            }
                        }
                        // Fetched at once, and the origin is told, so
                        // that it knows what the address is busy with.
                        // Its "not here" is not passed on.
                        Some(asking) if !asking.silent || now >= asking.try_at => {
                            asking.try_at = now + UNASKED_FOR;
                            self.jobs.fetch(*name, places);
                        }
                        _ => return self.jobs.fetch(*name, places),
                    }
                }
            }
        }
        self.net.send(to, msg);
    }

    fn set_timer(&mut self, after: Micros, token: u64) {
        self.net.set_timer(after, token);
    }

    fn cpu_time(&self, work: Work) -> Micros {
        self.net.cpu_time(work)
    }

    fn reset(&mut self, peer: NodeId) {
        self.net.reset(peer);
    }

    fn elsewhere(&self, peer: NodeId, name: &Hash) -> bool {
        peer == self.origin && self.places.has(name)
    }
}

impl Node for ViaSource {
    fn on_start(&mut self, net: &mut dyn Net) {
        self.inside(net, |inner, net| inner.on_start(net));
    }

    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
        let for_the_node = from != self.origin || self.for_the_node(&msg);
        self.inside(net, |inner, net| {
            if for_the_node {
                inner.on_message(from, msg, net);
            }
        });
    }

    fn on_timer(&mut self, token: u64, net: &mut dyn Net) {
        if token == TOKEN_UNANSWERED {
            self.on_unanswered(net);
        }
        self.inside(net, |inner, net| {
            if token != TOKEN_UNANSWERED {
                inner.on_timer(token, net);
            }
        });
    }

    fn on_local(&mut self, request: LocalRequest, net: &mut dyn Net) {
        let origin = self.origin;
        self.inside(net, |inner, net| match request.downcast::<Fetched>() {
            // The answer the origin would have given.
            Ok(fetched) => {
                let Fetched { name, bytes } = *fetched;
                let msg = match bytes {
                    Some(bytes) => Message::Blob { name, bytes },
                    None => Message::Missing { name },
                };
                inner.on_message(origin, msg, net);
            }
            Err(request) => inner.on_local(request, net),
        });
    }

    fn on_unreachable(&mut self, peer: NodeId, net: &mut dyn Net) {
        if peer == self.origin {
            // The questions are lost. The address may well answer.
            if let Some(asking) = &mut self.asking {
                asking.give_up(net.now(), &mut self.jobs);
            }
        }
        self.inside(net, |inner, net| inner.on_unreachable(peer, net));
    }

    fn on_progress(&mut self, peer: NodeId, net: &mut dyn Net) {
        self.inside(net, |inner, net| inner.on_progress(peer, net));
    }
}

/// The fetches that have ended, on their way back to the node.
pub struct Results(Receiver<Fetched>);

impl Results {
    /// Hand every result to the node behind `door`, from a thread of its
    /// own, until the node or the fetching has stopped.
    pub fn deliver_through(self, door: Door) {
        thread::spawn(move || {
            for fetched in self.0 {
                if !door.send(Box::new(fetched)) {
                    break;
                }
            }
        });
    }
}

/// A node set up to read its blocks from a web address.
pub struct Diverted {
    /// The node to put on the network in place of the one given.
    pub node: ViaSource,
    /// Where blocks lie: to be told by whoever reads file lists
    /// ([`crate::reader::Reader::noting`]).
    pub places: Arc<Places>,
    /// What has been fetched.
    pub stats: Arc<SourceStats>,
    /// To be connected to the node once it runs
    /// ([`Results::deliver_through`]).
    pub results: Results,
}

/// Make `inner` fetch blocks of files from `site` instead of from
/// `origin`, with up to `streams` requests there at a time. With
/// `ask_first`, the origin is asked before a block is fetched that the
/// node could also wait for from another node ([`ViaSource`]).
///
/// Ensures: the node inside is handed a block "from the origin" only if
/// its bytes hash to the name asked for.
pub fn divert(
    inner: Box<dyn Node>,
    origin: NodeId,
    site: impl Into<Site>,
    streams: usize,
    ask_first: bool,
) -> Diverted {
    let site = site.into();
    let (jobs, queue) = mpsc::channel();
    let (done, results) = mpsc::channel();
    let queue = Arc::new(Mutex::new(queue));
    let stats = Arc::new(SourceStats::default());
    for _ in 0..streams.max(1) {
        let (site, queue, done, stats) = (site.clone(), queue.clone(), done.clone(), stats.clone());
        thread::spawn(move || worker(site, queue, done, stats));
    }
    let places = Arc::new(Places::default());
    Diverted {
        node: ViaSource {
            inner,
            origin,
            places: places.clone(),
            jobs: Jobs { queue: jobs, refused: Vec::new() },
            asking: ask_first.then(Asking::default),
        },
        places,
        stats,
        results: Results(results),
    }
}

/// Read the file at `path` once and work out its list of blocks.
fn list_of(fetcher: &mut Fetcher, path: &str, expected: Option<u64>, block_size: u32) -> Result<FileList, WebError> {
    let (mut body, announced) = fetcher.whole(path)?;
    if let Some(len) = announced {
        crate::publish::check_file_size(len, block_size)?;
    }
    let check = |actual: u64| {
        if let Some(len) = expected {
            if actual != len {
                return Err(WebError::Answer(format!("the bucket listed {len} bytes but the file has {actual}")));
            }
        }
        Ok(())
    };
    if let Some(n) = announced {
        check(n)?;
    }
    // When there is no Content-Length, read one extra byte at most to
    // distinguish a complete file from one that grew since the listing.
    let limit = expected.unwrap_or(u64::MAX).saturating_add(1);
    let list = cut_stream(&mut (&mut body).take(limit), block_size, &mut |_, _| Ok(()))?;
    if announced.is_some_and(|n| n != list.len()) {
        return Err(WebError::Io(io::Error::new(io::ErrorKind::UnexpectedEof, "the file was cut short")));
    }
    check(list.len())?;
    fetcher.finish(body);
    Ok(list)
}

/// Read each of the files at `paths` below the address of `site` once, and work out
/// the lists that describe them: what `chorusdb index` sends to a swarm.
/// `seen` is told each file's path and length as it is done.
///
/// No file is kept: what is held in memory is one block per file being
/// read, and the lists.
///
/// Requires: `block_size` as for [`crate::publish::scan_dir`].
/// Ensures: on `Ok`, the result names every path given, and each list
/// names the blocks of the bytes the address sent for that path, in
/// order. It holds no blocks ([`listed`]).
pub fn scan(
    site: impl Into<Site>,
    paths: &[String],
    block_size: u32,
    seen: &(dyn Fn(&str, u64) + Sync),
) -> Result<Scanned, String> {
    scan_index(site, paths.iter().map(|path| (path.clone(), None)).collect(), block_size, seen)
}

/// As [`scan`], checking the file lengths where a bucket listed them.
/// A changed or incomplete file stops the index before publication.
pub fn scan_index(
    site: impl Into<Site>,
    files: Vec<(String, Option<u64>)>,
    block_size: u32,
    seen: &(dyn Fn(&str, u64) + Sync),
) -> Result<Scanned, String> {
    let site = site.into();
    let address = &site.address;
    crate::publish::check_catalog_size(files.iter().map(|(path, _)| path.as_str())).map_err(|e| e.to_string())?;
    for (path, size) in &files {
        if let Some(len) = size {
            crate::publish::check_file_size(*len, block_size).map_err(|e| format!("{path}: {e}"))?;
        }
    }
    let next = AtomicUsize::new(0);
    let lists: Mutex<Vec<Option<FileList>>> = Mutex::new(vec![None; files.len()]);
    let failure: Mutex<Option<String>> = Mutex::new(None);
    thread::scope(|scope| {
        for _ in 0..INDEX_STREAMS.min(files.len()) {
            scope.spawn(|| {
                let mut fetcher = Fetcher::new(site.clone());
                loop {
                    let i = next.fetch_add(1, Ordering::SeqCst);
                    if i >= files.len() || failure.lock().unwrap().is_some() {
                        return;
                    }
                    let (path, expected) = &files[i];
                    match patiently(|| list_of(&mut fetcher, path, *expected, block_size)) {
                        Ok(list) => {
                            seen(path, list.len());
                            lists.lock().unwrap()[i] = Some(list);
                        }
                        Err(e) => {
                            let why = format!("cannot read {address}{path}: {e}");
                            failure.lock().unwrap().get_or_insert(why);
                            return;
                        }
                    }
                }
            });
        }
    });
    if let Some(why) = failure.into_inner().unwrap() {
        return Err(why);
    }
    let lists = lists.into_inner().unwrap();
    let found: Option<Vec<(String, FileList)>> =
        files.into_iter().zip(lists).map(|((path, _), list)| list.map(|list| (path, list))).collect();
    listed(found.ok_or("a file was not read")?).map_err(|e| e.to_string())
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    use chorusdb_core::VerifiedBlob;

    use super::*;
    use crate::web::Address;

    /// Serves `files` over HTTP, with ranges, until the test ends. Counts
    /// requests.
    pub(crate) struct WebServer {
        pub address: Address,
        pub files: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
        pub requests: Arc<AtomicU64>,
        connections: Arc<AtomicU64>,
    }

    pub(crate) fn web_server(files: &[(&str, Vec<u8>)]) -> WebServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = Address::parse(&format!("http://{}/data/", listener.local_addr().unwrap())).unwrap();
        let files: BTreeMap<String, Vec<u8>> = files.iter().map(|(p, b)| (format!("/data/{p}"), b.clone())).collect();
        let files = Arc::new(Mutex::new(files));
        let requests = Arc::new(AtomicU64::new(0));
        let connections = Arc::new(AtomicU64::new(0));
        let (shared, count, opened) = (files.clone(), requests.clone(), connections.clone());
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                opened.fetch_add(1, Ordering::SeqCst);
                let (shared, count) = (shared.clone(), count.clone());
                thread::spawn(move || {
                    let mut input = BufReader::new(stream.try_clone().unwrap());
                    let mut out = stream;
                    loop {
                        let (mut first, mut range) = (String::new(), None);
                        if input.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        loop {
                            let mut line = String::new();
                            if input.read_line(&mut line).unwrap_or(0) == 0 {
                                return;
                            }
                            if line == "\r\n" {
                                break;
                            }
                            if let Some(value) = line.strip_prefix("Range: bytes=") {
                                let (a, b) = value.trim().split_once('-').unwrap();
                                range = Some((a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()));
                            }
                        }
                        count.fetch_add(1, Ordering::SeqCst);
                        let target = crate::web::unescaped(first.split(' ').nth(1).unwrap_or("")).unwrap_or_default();
                        let file = shared.lock().unwrap().get(&target).cloned();
                        let answer = match (file, range) {
                            (None, _) => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
                            (Some(bytes), Some((a, _))) if a >= bytes.len() => {
                                let _ = bytes;
                                b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\n\r\n".to_vec()
                            }
                            (Some(bytes), Some((a, b))) => {
                                let b = b.min(bytes.len() - 1);
                                let mut answer = format!(
                                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {a}-{b}/{}\r\n\r\n",
                                    b - a + 1,
                                    bytes.len()
                                )
                                .into_bytes();
                                answer.extend_from_slice(&bytes[a..=b]);
                                answer
                            }
                            (Some(bytes), None) => {
                                let mut answer =
                                    format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", bytes.len()).into_bytes();
                                answer.extend_from_slice(&bytes);
                                answer
                            }
                        };
                        if out.write_all(&answer).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        WebServer { address, files, requests, connections }
    }

    fn bytes(seed: u8, len: usize) -> Vec<u8> {
        (0..len).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) ^ (i >> 8) as u8).collect()
    }

    #[test]
    fn indexing_reads_each_file_once_and_gives_the_lists_a_folder_scan_gives() {
        let (a, b) = (bytes(1, 2500), bytes(2, 1000));
        let server = web_server(&[("a.bin", a.clone()), ("sub/b c.bin", b.clone()), ("empty", Vec::new())]);
        let paths = vec!["sub/b c.bin".to_string(), "empty".to_string(), "a.bin".to_string()];
        let seen = Mutex::new(Vec::new());
        let scanned = scan(&server.address, &paths, 1000, &|path, len| {
            seen.lock().unwrap().push((path.to_string(), len));
        })
        .unwrap();
        assert_eq!(server.requests.load(Ordering::SeqCst), 3, "one request per file");
        let mut seen = seen.into_inner().unwrap();
        seen.sort();
        assert_eq!(seen, [("a.bin".to_string(), 2500), ("empty".to_string(), 0), ("sub/b c.bin".to_string(), 1000)]);
        assert_eq!((scanned.file_bytes, scanned.block_count), (3500, 4));
        assert!(scanned.blocks.is_empty(), "no block is kept or sent");

        // The same files in a folder give the same version.
        let dir = crate::disk::tests::scratch("source-scan");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("a.bin"), &a).unwrap();
        std::fs::write(dir.join("sub").join("b c.bin"), &b).unwrap();
        std::fs::write(dir.join("empty"), b"").unwrap();
        let folder = crate::publish::scan_dir(&dir, 1000, &mut |_| Ok(())).unwrap();
        assert_eq!(scanned.catalog.name(), folder.catalog.name());
        std::fs::remove_dir_all(&dir).unwrap();

        // A file that is not there stops the index and names the file.
        let why =
            scan(&server.address, &["a.bin".to_string(), "nope.bin".to_string()], 1000, &|_, _| {}).err().unwrap();
        assert!(why.contains("/data/nope.bin") && why.contains("no such file"), "{why}");
    }

    #[test]
    fn indexing_reuses_whole_file_connections() {
        let files = ["a", "b", "c", "d", "e", "f", "g", "h"].map(|path| (path, vec![1, 2, 3]));
        let server = web_server(&files);
        let listed = files.iter().map(|(path, _)| (path.to_string(), Some(3))).collect();
        scan_index(&server.address, listed, 2, &|_, _| {}).unwrap();
        assert_eq!(server.requests.load(Ordering::SeqCst), files.len() as u64);
        assert!(server.connections.load(Ordering::SeqCst) <= INDEX_STREAMS as u64);
    }

    #[test]
    fn reading_a_range_restores_a_place_displaced_by_other_copies() {
        let server = web_server(&[("a", b"abcdef".to_vec())]);
        let list = cut_stream(&mut &b"abcdef"[..], 3, &mut |_, _| Ok(())).unwrap();
        let tag = Hash::of(&list.encode());
        let places = Places::default();
        places.note("a", tag, &list);
        for i in 0..PLACES_PER_BLOCK {
            places.note(&format!("gone-{i}"), tag, &list);
        }
        let name = list.blocks()[1];
        assert!(places.of(&name).iter().all(|place| place.path.as_ref() != "a"));
        places.note_range("a", &list, 1..2);
        let job = Job { name, places: places.of(&name) };
        let mut fetcher = Fetcher::new(server.address.clone());
        let found = fetch(&mut fetcher, &job, &SourceStats::default()).unwrap();
        assert_eq!(found.as_ref(), b"def");
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }

    /// The network of a node in a test: what it sent, in order.
    #[derive(Default)]
    struct FakeNet {
        sent: Vec<(NodeId, Message)>,
        /// The timers it set: when each is due, and its token.
        timers: Vec<(Micros, u64)>,
        now: Micros,
    }

    impl Net for FakeNet {
        fn me(&self) -> NodeId {
            7
        }
        fn now(&self) -> Micros {
            self.now
        }
        fn send(&mut self, to: NodeId, msg: Message) {
            self.sent.push((to, msg));
        }
        fn set_timer(&mut self, after: Micros, token: u64) {
            self.timers.push((self.now + after, token));
        }
        fn cpu_time(&self, _work: Work) -> Micros {
            0
        }
    }

    /// A node that asks the origin for whatever it is told to, and writes
    /// down what it hears.
    struct Asker {
        heard: Arc<Mutex<Vec<(NodeId, Message)>>>,
    }

    impl Node for Asker {
        fn on_start(&mut self, _net: &mut dyn Net) {}
        fn on_message(&mut self, from: NodeId, msg: Message, _net: &mut dyn Net) {
            self.heard.lock().unwrap().push((from, msg));
        }
        fn on_timer(&mut self, _token: u64, _net: &mut dyn Net) {}
        fn on_local(&mut self, request: LocalRequest, net: &mut dyn Net) {
            if let Ok(ask) = request.downcast::<(NodeId, Message)>() {
                net.send(ask.0, ask.1);
            }
        }
    }

    const ORIGIN: NodeId = 0;

    #[test]
    fn requests_for_known_blocks_go_to_the_web_address_and_come_back_as_the_origins_answer() {
        let file = bytes(3, 2500);
        let server = web_server(&[("a.bin", file.clone())]);
        let list = cut_stream(&mut &file[..], 1000, &mut |_, _| Ok(())).unwrap();
        let tag = Hash::of(&list.encode());

        let heard = Arc::new(Mutex::new(Vec::new()));
        let diverted = divert(Box::new(Asker { heard: heard.clone() }), ORIGIN, &server.address, 2, false);
        let Diverted { mut node, places, stats, results } = diverted;
        let mut net = FakeNet::default();
        let ask = |node: &mut ViaSource, net: &mut FakeNet, to: NodeId, msg: Message| {
            node.on_local(Box::new((to, msg)), net);
        };
        // Deliver one finished fetch to the node, as the door would.
        let deliver = |node: &mut ViaSource, net: &mut FakeNet| {
            let fetched = results.0.recv_timeout(Duration::from_secs(20)).expect("a fetch ends");
            node.on_local(Box::new(fetched), net);
        };

        // Before the file's list is known, everything goes to the origin.
        let third = list.blocks()[2];
        ask(&mut node, &mut net, ORIGIN, Message::Get { name: third });
        assert_eq!(net.sent.pop(), Some((ORIGIN, Message::Get { name: third })));
        assert!(places.is_empty());

        places.note("a.bin", tag, &list);
        assert_eq!(places.len(), 3);
        assert_eq!(places.of(&third), [Place { path: "a.bin".into(), offset: 2000, len: 500 }]);

        // Now a block's request goes to the web address, in either form.
        ask(&mut node, &mut net, ORIGIN, Message::Get { name: third });
        ask(&mut node, &mut net, ORIGIN, Message::GetIfIdle { name: list.blocks()[0] });
        assert!(net.sent.is_empty(), "nothing was sent to the origin");
        deliver(&mut node, &mut net);
        deliver(&mut node, &mut net);
        let mut got: Vec<(NodeId, Hash, Vec<u8>)> = heard
            .lock()
            .unwrap()
            .drain(..)
            .map(|(from, msg)| match msg {
                Message::Blob { name, bytes } => (from, name, bytes.to_vec()),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        got.sort_by_key(|(_, _, bytes)| bytes.len());
        assert_eq!(got[0], (ORIGIN, third, file[2000..].to_vec()));
        assert_eq!(got[1], (ORIGIN, list.blocks()[0], file[..1000].to_vec()));
        assert_eq!((stats.blocks.load(Ordering::Relaxed), stats.bytes.load(Ordering::Relaxed)), (2, 1500));

        // What is not a block of a file (the list itself) and what goes to
        // other nodes is left alone.
        ask(&mut node, &mut net, ORIGIN, Message::Get { name: tag });
        ask(&mut node, &mut net, 9, Message::Get { name: third });
        assert_eq!(net.sent, [(ORIGIN, Message::Get { name: tag }), (9, Message::Get { name: third })]);
        net.sent.clear();

        // The file changes at the address: its blocks are no longer what
        // their names say, and the node hears "missing", never other bytes.
        let mut changed = file.clone();
        changed[1500] ^= 1;
        server.files.lock().unwrap().insert("/data/a.bin".into(), changed);
        ask(&mut node, &mut net, ORIGIN, Message::Get { name: list.blocks()[1] });
        deliver(&mut node, &mut net);
        assert_eq!(heard.lock().unwrap().pop(), Some((ORIGIN, Message::Missing { name: list.blocks()[1] })));
        assert_eq!((stats.changed.load(Ordering::Relaxed), stats.failed.load(Ordering::Relaxed)), (1, 1));
        let why = stats.last_error().unwrap();
        assert!(why.contains("/data/a.bin") && why.contains("chorusdb index"), "{why}");

        // The same block also lies in another file: that place is tried.
        server.files.lock().unwrap().insert("/data/copy.bin".into(), file[1000..2000].to_vec());
        let copy = cut_stream(&mut &file[1000..2000], 1000, &mut |_, _| Ok(())).unwrap();
        places.note("copy.bin", Hash::of(&copy.encode()), &copy);
        assert_eq!(places.of(&list.blocks()[1]).len(), 2);
        // Taken in again, the stale place stays behind the good one.
        places.note("copy.bin", Hash::of(&copy.encode()), &copy);
        assert_eq!(places.of(&list.blocks()[1])[0].path.as_ref(), "copy.bin");
        ask(&mut node, &mut net, ORIGIN, Message::Get { name: list.blocks()[1] });
        deliver(&mut node, &mut net);
        let (from, msg) = heard.lock().unwrap().pop().unwrap();
        assert_eq!(from, ORIGIN);
        assert!(matches!(msg, Message::Blob { name, bytes } if VerifiedBlob::verify(name, bytes.clone()).is_ok()));

        // A file that is gone, or shorter than indexed: missing, with a reason.
        server.files.lock().unwrap().insert("/data/a.bin".into(), file[..100].to_vec());
        ask(&mut node, &mut net, ORIGIN, Message::Get { name: third });
        deliver(&mut node, &mut net);
        assert_eq!(heard.lock().unwrap().pop(), Some((ORIGIN, Message::Missing { name: third })));
        assert!(stats.last_error().unwrap().contains("shorter"), "{:?}", stats.last_error());
        assert!(net.sent.is_empty());
    }

    #[test]
    fn where_the_swarm_says_so_the_origin_is_asked_before_a_block_is_fetched() {
        let file = bytes(5, 2500);
        let server = web_server(&[("a.bin", file.clone())]);
        let list = cut_stream(&mut &file[..], 1000, &mut |_, _| Ok(())).unwrap();
        let tag = Hash::of(&list.encode());
        let (first, second, third) = (list.blocks()[0], list.blocks()[1], list.blocks()[2]);

        let heard = Arc::new(Mutex::new(Vec::new()));
        let diverted = divert(Box::new(Asker { heard: heard.clone() }), ORIGIN, &server.address, 2, true);
        let Diverted { mut node, places, results, .. } = diverted;
        places.note("a.bin", tag, &list);
        let mut net = FakeNet::default();
        let ask = |node: &mut ViaSource, net: &mut FakeNet, msg: Message| node.on_local(Box::new((ORIGIN, msg)), net);
        let deliver = |node: &mut ViaSource, net: &mut FakeNet| {
            let fetched = results.0.recv_timeout(Duration::from_secs(20)).expect("a fetch ends");
            node.on_local(Box::new(fetched), net);
        };
        let fetches = || server.requests.load(Ordering::SeqCst);
        let heard_last = || heard.lock().unwrap().pop();
        let busy = |name| Message::Busy { name, retry_after_ms: 70 };

        // "If you are not busy" is put to the origin. Nothing is fetched.
        ask(&mut node, &mut net, Message::GetIfIdle { name: first });
        assert_eq!(net.sent.pop(), Some((ORIGIN, Message::GetIfIdle { name: first })));
        assert_eq!(fetches(), 0);
        // The origin: not here. That is the go-ahead, and the node inside
        // hears only the block.
        node.on_message(ORIGIN, Message::Missing { name: first }, &mut net);
        deliver(&mut node, &mut net);
        assert!(matches!(heard_last(), Some((ORIGIN, Message::Blob { name, .. })) if name == first));
        assert_eq!((fetches(), heard.lock().unwrap().len()), (1, 0));

        // The origin: busy. The node inside hears that, and nothing is
        // fetched.
        ask(&mut node, &mut net, Message::GetIfIdle { name: second });
        assert_eq!(net.sent.pop(), Some((ORIGIN, Message::GetIfIdle { name: second })));
        node.on_message(ORIGIN, busy(second), &mut net);
        assert_eq!(heard_last(), Some((ORIGIN, busy(second))));
        assert_eq!(fetches(), 1);

        // A request that cannot be refused is not asked about: the block
        // is fetched at once. The origin is told, to keep its count.
        ask(&mut node, &mut net, Message::Get { name: second });
        assert_eq!(net.sent.pop(), Some((ORIGIN, Message::Get { name: second })));
        deliver(&mut node, &mut net);
        assert!(matches!(heard_last(), Some((ORIGIN, Message::Blob { name, .. })) if name == second));

        // An answer nobody is waiting for is not passed on: "not here"
        // would make the node give the block up, "busy" drop a fetch.
        node.on_message(ORIGIN, Message::Missing { name: first }, &mut net);
        node.on_message(ORIGIN, busy(second), &mut net);
        assert_eq!((heard_last(), fetches()), (None, 2));
        // What the origin says about its own blobs is.
        node.on_message(ORIGIN, Message::Missing { name: tag }, &mut net);
        assert_eq!(heard_last(), Some((ORIGIN, Message::Missing { name: tag })));
        node.on_message(ORIGIN, busy(tag), &mut net);
        assert_eq!(heard_last(), Some((ORIGIN, busy(tag))));

        // An answer that arrives after all changes nothing. But the origin
        // is there: it is asked again.
        node.on_message(ORIGIN, Message::Missing { name: third }, &mut net);
        assert_eq!((heard_last(), fetches()), (None, 2));
        ask(&mut node, &mut net, Message::GetIfIdle { name: first });
        assert_eq!(net.sent.pop(), Some((ORIGIN, Message::GetIfIdle { name: first })));
        assert_eq!(fetches(), 2);
    }

    #[test]
    fn an_origin_that_does_not_say_whether_the_address_is_busy_is_not_waited_for() {
        let file = bytes(6, 2500);
        let server = web_server(&[("a.bin", file.clone())]);
        let list = cut_stream(&mut &file[..], 1000, &mut |_, _| Ok(())).unwrap();
        let (first, second, third) = (list.blocks()[0], list.blocks()[1], list.blocks()[2]);
        for refuses in [true, false] {
            let heard = Arc::new(Mutex::new(Vec::new()));
            let diverted = divert(Box::new(Asker { heard: heard.clone() }), ORIGIN, &server.address, 1, true);
            let Diverted { mut node, places, results, .. } = diverted;
            places.note("a.bin", Hash::of(&list.encode()), &list);
            let mut net = FakeNet::default();
            let ask = |node: &mut ViaSource, net: &mut FakeNet, name: Hash| {
                node.on_local(Box::new((ORIGIN, Message::GetIfIdle { name })), net);
                net.sent.pop()
            };
            let deliver = |node: &mut ViaSource, net: &mut FakeNet| {
                let fetched = results.0.recv_timeout(Duration::from_secs(20)).expect("a fetch ends");
                node.on_local(Box::new(fetched), net);
                match heard.lock().unwrap().pop() {
                    Some((ORIGIN, Message::Blob { name, .. })) => name,
                    other => panic!("{other:?}"),
                }
            };
            let question = |name| Some((ORIGIN, Message::GetIfIdle { name }));

            // Two questions, the second a second later.
            assert_eq!(ask(&mut node, &mut net, first), question(first));
            net.now += SECOND;
            assert_eq!(ask(&mut node, &mut net, second), question(second));
            assert_eq!(net.timers, [(SILENCE, TOKEN_UNANSWERED)]);
            if refuses {
                node.on_unreachable(ORIGIN, &mut net);
            } else {
                net.now = SILENCE;
                node.on_timer(TOKEN_UNANSWERED, &mut net);
            }
            // Both blocks are fetched: what the first question did not get,
            // the second will not get either.
            let both = BTreeSet::from([deliver(&mut node, &mut net), deliver(&mut node, &mut net)]);
            assert_eq!(both, BTreeSet::from([first, second]));
            // From now on nothing is asked.
            let silent_since = net.now;
            assert_eq!(ask(&mut node, &mut net, third), None);
            assert_eq!(deliver(&mut node, &mut net), third);
            // After a while the origin is sent something, to see whether it
            // is back. Nobody waits for that.
            net.now = silent_since + UNASKED_FOR;
            assert_eq!(ask(&mut node, &mut net, first), question(first));
            assert_eq!(deliver(&mut node, &mut net), first);
            assert_eq!(ask(&mut node, &mut net, second), None);
            assert_eq!(deliver(&mut node, &mut net), second);
            // It is.
            node.on_message(ORIGIN, Message::Missing { name: first }, &mut net);
            assert_eq!(ask(&mut node, &mut net, third), question(third));
            node.on_message(ORIGIN, Message::Missing { name: third }, &mut net);
            assert_eq!(deliver(&mut node, &mut net), third);
            assert!(heard.lock().unwrap().is_empty());
        }
        // (Six each time, and nothing was fetched twice.)
        assert_eq!(server.requests.load(Ordering::SeqCst), 12);
    }

    #[test]
    fn when_nobody_fetches_any_more_the_node_is_told_that_the_block_cannot_be_had() {
        let server = web_server(&[]);
        let list = cut_stream(&mut &b"abc"[..], 3, &mut |_, _| Ok(())).unwrap();
        for ask_first in [false, true] {
            let heard = Arc::new(Mutex::new(Vec::new()));
            let diverted = divert(Box::new(Asker { heard: heard.clone() }), ORIGIN, &server.address, 1, ask_first);
            let Diverted { mut node, places, results, .. } = diverted;
            places.note("a.bin", Hash::of(&list.encode()), &list);
            // The one that fetches stops when nobody takes what it has.
            drop(results);
            let mut net = FakeNet::default();
            let name = list.blocks()[0];
            let until = Instant::now() + Duration::from_secs(20);
            while heard.lock().unwrap().is_empty() {
                assert!(Instant::now() < until);
                node.on_local(Box::new((ORIGIN, Message::Get { name })), &mut net);
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(*heard.lock().unwrap(), [(ORIGIN, Message::Missing { name })]);
        }
    }

    #[test]
    fn a_note_says_what_it_was_given_and_passes_over_what_it_does_not_know() {
        let plain = Note { address: "http://h/f/".into(), ..Note::default() };
        assert_eq!(plain.written(), "http://h/f/");
        let private = Note { sign_in: true, region: Some("eu-west-1".into()), ..plain.clone() };
        let all = Note { ask_first: true, ..private.clone() };
        for note in [&plain, &private, &all] {
            assert_eq!(Note::read(&note.written()).as_ref(), Some(note));
        }
        let later = Note::read("http://h/f/\nsomething new\nask first\n").unwrap();
        assert_eq!(later, Note { ask_first: true, ..plain });
        assert_eq!(Note::read(""), None);
    }
}
