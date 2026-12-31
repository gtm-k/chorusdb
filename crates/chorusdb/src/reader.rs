//! From "bytes of a file at a version" to verified blocks.
//!
//! A [`Reader`] sits between the HTTP door and one node. It asks the node
//! for blobs by name (the node fetches them from other nodes or the origin
//! and verifies each one), decodes catalogs and file lists with
//! `chorusdb_core::files`, and writes out exactly the bytes asked for.
//!
//! Every byte it writes comes out of a `VerifiedBlob` that was checked
//! against a name taken from a file list, which was checked against a name
//! taken from a catalog, which was named by a head signed by the
//! coordinator.

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Write};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use chorusdb_core::{Catalog, FileList, Hash, Head, VerifiedBlob};
use chorusdb_net::tcp::Door;
use chorusdb_node::client::{Local, Lost, Newest, Out, Reply, SILENCE};

use crate::source::{Places, SourceStats};

/// Blocks asked of the node in one go while streaming a range. Bounds the
/// memory one request holds to this many blocks.
const WINDOW: usize = 8;
/// How long a reader who asks for the newest version waits for a main system
/// that has just gone: it may only be starting again.
const WAIT_FOR_MAIN: Duration = Duration::from_micros(SILENCE);
/// How often the node is asked meanwhile whether it is back.
const LOOK_AGAIN: Duration = Duration::from_millis(50);

/// Why a read failed.
#[derive(Debug)]
pub enum ReadError {
    /// The node has stopped or did not answer in time.
    NodeGone,
    /// The node has not learned of any version yet.
    NoVersion,
    /// The swarm could not supply a blob (the origin does not have it).
    Unavailable(String),
    /// The main system cannot be reached, and no node in reach has a blob
    /// that is needed. It may well exist.
    CutOff(String),
    /// The main system cannot be reached, so the node cannot say which
    /// version is the newest.
    MainOut {
        /// The newest version the node can still read, if it knows one.
        known: Option<u64>,
        /// Since when, in seconds.
        since: u64,
    },
    /// The main system answers, but does not know the version this node goes
    /// by: it was put back to an older state. Which version is the newest is
    /// then for its operator to say.
    MainBehind {
        /// The newest version the node can still read, if it knows one.
        known: Option<u64>,
        /// The version the main system names as the newest.
        names: u64,
    },
    /// A catalog or file list did not decode, or a block did not fit its
    /// file list. The data published under this version is not usable.
    Damaged(String),
    /// The bytes asked for are not inside the file.
    OutOfRange,
    /// Writing to the reader failed (it went away).
    Io(io::Error),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadError::NodeGone => write!(f, "the node did not answer"),
            ReadError::NoVersion => write!(f, "the node knows no version yet"),
            ReadError::Unavailable(why) | ReadError::CutOff(why) => write!(f, "not available: {why}"),
            ReadError::MainOut { known, since } => {
                write!(f, "the main system has not answered for {since} s, so this node cannot say which version is ")?;
                match known {
                    Some(n) => write!(
                        f,
                        "the newest. Version {n} can still be read, under /v/{n}/ in place of /latest/. (A node \
                         started with --keep-reading goes on answering /latest/ with the newest version it knows.)"
                    ),
                    None => write!(f, "the newest, and it holds none from before"),
                }
            }
            ReadError::MainBehind { known, names } => {
                write!(
                    f,
                    "the main system says that version {names} is the newest, but this node goes by a later one, or \
                     by another with that number, which the main system does not know any more. Its folder seems to \
                     have been put back to an older state, so this node cannot say which version is the newest."
                )?;
                if let Some(n) = known {
                    write!(f, " Version {n} can still be read, under /v/{n}/ in place of /latest/.")?;
                }
                write!(f, " Start this node again to go by what the main system says.")
            }
            ReadError::Damaged(why) => write!(f, "damaged: {why}"),
            ReadError::OutOfRange => write!(f, "range is outside the file"),
            ReadError::Io(e) => write!(f, "write failed: {e}"),
        }
    }
}

/// A file at one version.
#[derive(Clone)]
pub struct File {
    /// The name of the file's list. It changes exactly when the file's
    /// bytes (or its block size) change, so it serves as the file's tag.
    pub tag: Hash,
    /// The file's blocks.
    pub list: Arc<FileList>,
}

/// The newest version, as far as the node can say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Current {
    /// The version and its catalog's name.
    pub head: Head,
    /// The main system said just now that this is the newest. If not, it
    /// cannot be reached, or does not know of this one, and there may be a
    /// newer one.
    pub confirmed: bool,
}

/// Reads files through one node.
pub struct Reader {
    door: Door,
    timeout: Duration,
    /// Go on answering for the newest version while the main system cannot
    /// be reached.
    keep_reading: bool,
    /// Catalog name of each version this reader has seen.
    versions: Mutex<BTreeMap<u64, Hash>>,
    catalogs: Mutex<BTreeMap<Hash, Arc<Catalog>>>,
    lists: Mutex<BTreeMap<Hash, Arc<FileList>>>,
    /// In a swarm whose files stay at a web address: where the node looks
    /// up the place of each block, and what it says went wrong there.
    source: Option<(Arc<Places>, Arc<SourceStats>)>,
}

impl Reader {
    /// A reader on the node behind `door`. A request the node has not
    /// answered after `timeout` fails with [`ReadError::NodeGone`].
    pub fn new(door: Door, timeout: Duration) -> Reader {
        Reader {
            door,
            timeout,
            keep_reading: false,
            versions: Mutex::new(BTreeMap::new()),
            catalogs: Mutex::new(BTreeMap::new()),
            lists: Mutex::new(BTreeMap::new()),
            source: None,
        }
    }

    /// With `keep_reading`, [`Reader::current`] goes on answering while the
    /// main system cannot be reached, with the newest version the node knows.
    pub fn keep_reading(mut self, keep_reading: bool) -> Reader {
        self.keep_reading = keep_reading;
        self
    }

    /// For a node that reads its blocks from a web address
    /// ([`crate::source`]): tell `places` where the blocks of every file
    /// lie, as soon as a reader asks for the file by its path.
    pub fn noting(mut self, places: Arc<Places>, stats: Arc<SourceStats>) -> Reader {
        self.source = Some((places, stats));
        self
    }

    /// Take in that `file` is the file at `path`.
    pub fn note_place(&self, path: &str, file: &File) {
        if let Some((places, _)) = &self.source {
            places.note(path, file.tag, &file.list);
        }
    }

    fn ask<T: Send + 'static>(&self, make: impl FnOnce(Reply<T>) -> Local) -> Result<T, ReadError> {
        self.ask_within(self.timeout, make)
    }

    fn ask_within<T: Send + 'static>(
        &self,
        within: Duration,
        make: impl FnOnce(Reply<T>) -> Local,
    ) -> Result<T, ReadError> {
        let (tx, rx) = mpsc::channel();
        let reply: Reply<T> = Box::new(move |answer| {
            let _ = tx.send(answer);
        });
        if !self.door.send(Box::new(make(reply))) {
            return Err(ReadError::NodeGone);
        }
        rx.recv_timeout(within).map_err(|_| ReadError::NodeGone)
    }

    /// The newest version the node knows, and whether the main system has
    /// confirmed it. If that can be reached, it is asked first.
    fn newest(&self) -> Result<Newest, ReadError> {
        let newest = self.ask(|reply| Local::Head { fresh: true, reply })?;
        if let Some(head) = newest.head {
            self.versions.lock().unwrap().insert(head.version, head.manifest);
        }
        Ok(newest)
    }

    /// The newest version (the check before a question).
    ///
    /// Ensures: while the main system cannot be reached, the answer comes
    /// within [`WAIT_FOR_MAIN`] of its going. It is then
    /// [`ReadError::MainOut`], or, for a reader that keeps reading, the
    /// newest version whose list of files the node holds, at once and marked
    /// as not confirmed. The same goes for a main system that answers but
    /// does not know the version this node goes by
    /// ([`ReadError::MainBehind`]). A reader that keeps reading never answers
    /// with an older version than it did before.
    pub fn current(&self) -> Result<Current, ReadError> {
        let asked = Instant::now();
        loop {
            let newest = self.newest()?;
            let mut known = newest.head.filter(|_| newest.held);
            if let Some((head, confirmed)) = newest.to_name(self.keep_reading) {
                // Named only when its list of files is at hand: should
                // the main system go now, this version can still be read.
                // If it is gone already, the node may have dropped a list
                // that is large for its cache, and a neighbour have it.
                let list = if self.keep_reading { self.catalog(head.manifest).map(|_| ()) } else { Ok(()) };
                match list {
                    Ok(()) => return Ok(Current { head, confirmed }),
                    Err(ReadError::CutOff(_)) if confirmed => continue,
                    Err(ReadError::CutOff(_) | ReadError::Unavailable(_)) if !confirmed => known = None,
                    Err(e) => return Err(e),
                }
            }
            let known = known.filter(|head| self.has_catalog(head.manifest)).map(|head| head.version);
            match newest {
                Newest { out: Some(Out { since, settled }), .. } => {
                    // It may be back in a moment, or a neighbour may have the
                    // list of files of a version this node knows of.
                    if settled || asked.elapsed() >= WAIT_FOR_MAIN {
                        return Err(ReadError::MainOut { known, since: since / 1_000_000 });
                    }
                    thread::sleep(LOOK_AGAIN);
                }
                Newest { head: Some(_), other: Some(names), .. } => {
                    return Err(ReadError::MainBehind { known, names });
                }
                _ => return Err(ReadError::NoVersion),
            }
        }
    }

    /// Verified blobs, in the order asked for.
    pub fn blobs(&self, blobs: Vec<(Hash, Option<u32>)>) -> Result<Vec<VerifiedBlob>, ReadError> {
        let n = blobs.len();
        let got = self.ask(|reply| Local::Need { blobs, reply })?.map_err(|lost| {
            let why = lost.to_string();
            if let Lost::CutOff { .. } = lost {
                return ReadError::CutOff(why);
            }
            // The node only knows that the block did not come. Why the web
            // address could not supply it is what the reader needs to hear.
            match self.source.as_ref().and_then(|(_, stats)| stats.last_error()) {
                Some(said) => ReadError::Unavailable(format!("{why}; {said}")),
                None => ReadError::Unavailable(why),
            }
        })?;
        if got.len() != n {
            return Err(ReadError::Damaged("the node handed over the wrong number of blobs".into()));
        }
        Ok(got)
    }

    /// Have the node keep `blob` and offer it to other nodes. (The type
    /// carries the check: its name is the hash of its bytes.)
    pub fn keep(&self, blob: VerifiedBlob) -> Result<(), ReadError> {
        self.ask(|reply| Local::Keep { blob, reply })
    }

    /// Does the node hold all of these blobs at this moment?
    pub fn holds(&self, names: Vec<Hash>) -> Result<bool, ReadError> {
        self.ask(|reply| Local::Holds { names, reply })
    }

    /// Wait, at most for `within`, until the coordinator has taken in all
    /// the node has told it up to now, so that whoever asks it from then on
    /// is told of every blob kept before this call. Returns whether it has.
    ///
    /// The coordinator reads what a node sends in the order it was sent, so
    /// its answer to a question asked now shows that it has read the rest.
    ///
    /// While the coordinator cannot be reached there is nobody to tell, and
    /// nothing to wait for: nodes ask each other then.
    pub fn told_everyone(&self, within: Duration) -> bool {
        let answer = self.ask_within(within, |reply| Local::Head { fresh: true, reply });
        answer.is_ok_and(|newest| newest.head.is_some() || newest.out.is_some())
    }

    /// Is the catalog named `name` here, so that nobody has to be asked for
    /// it?
    fn has_catalog(&self, name: Hash) -> bool {
        self.catalogs.lock().unwrap().contains_key(&name) || self.holds(vec![name]).unwrap_or(false)
    }

    /// The catalog named `name`.
    pub fn catalog(&self, name: Hash) -> Result<Arc<Catalog>, ReadError> {
        if let Some(c) = self.catalogs.lock().unwrap().get(&name) {
            return Ok(c.clone());
        }
        let blob = self.blobs(vec![(name, None)])?.remove(0);
        let catalog = Catalog::decode(&blob).map_err(|e| ReadError::Damaged(format!("catalog {name:?}: {e:?}")))?;
        let catalog = Arc::new(catalog);
        self.catalogs.lock().unwrap().insert(name, catalog.clone());
        Ok(catalog)
    }

    /// The catalog of `version`, if this reader has seen that version.
    pub fn catalog_of(&self, version: u64) -> Result<Option<Arc<Catalog>>, ReadError> {
        let mut name = self.versions.lock().unwrap().get(&version).copied();
        if name.is_none() {
            // Perhaps it is the current one and nobody has asked yet. (A
            // fixed version is what it is, whoever can be reached.)
            let head = self.newest()?.head.ok_or(ReadError::NoVersion)?;
            name = (head.version == version).then_some(head.manifest);
        }
        name.map(|n| self.catalog(n)).transpose()
    }

    /// The file list named `tag`.
    pub fn file(&self, tag: Hash) -> Result<File, ReadError> {
        if let Some(list) = self.lists.lock().unwrap().get(&tag) {
            return Ok(File { tag, list: list.clone() });
        }
        let blob = self.blobs(vec![(tag, None)])?.remove(0);
        let list = FileList::decode(&blob).map_err(|e| ReadError::Damaged(format!("file list {tag:?}: {e:?}")))?;
        let list = Arc::new(list);
        self.lists.lock().unwrap().insert(tag, list.clone());
        Ok(File { tag, list })
    }

    /// The file at `path` in `catalog`, or `None` if the version has no
    /// such file.
    pub fn file_at(&self, catalog: &Catalog, path: &str) -> Result<Option<File>, ReadError> {
        let Some(entry) = catalog.find(path) else { return Ok(None) };
        let file = self.file(entry.list)?;
        if file.list.len() != entry.len {
            return Err(ReadError::Damaged(format!("{path}: the catalog and the file list disagree on its length")));
        }
        self.note_place(path, &file);
        Ok(Some(file))
    }

    /// Look up a conditional read by both path and tag. A previously seen
    /// signed catalog is sufficient to finish a read across a publication,
    /// even when the coordinator is temporarily unavailable. If the newest
    /// version had to be asked for, that is returned too.
    pub(crate) fn file_matching(
        &self,
        path: &str,
        tags: &[Hash],
    ) -> Result<(Option<File>, Option<Current>), ReadError> {
        if tags.is_empty() {
            return Ok((None, None));
        }
        let matches = |c: &Catalog| c.find(path).is_some_and(|entry| tags.contains(&entry.list));
        let known = {
            let versions = self.versions.lock().unwrap();
            let catalogs = self.catalogs.lock().unwrap();
            versions.values().rev().filter_map(|name| catalogs.get(name)).find(|c| matches(c)).cloned()
        };
        if let Some(catalog) = known {
            return Ok((self.file_at(&catalog, path)?, None));
        }
        // A different node may have supplied the tag. Only a signed head
        // can establish that this path has the requested file.
        let current = self.current()?;
        let catalog = self.catalog(current.head.manifest)?;
        let file = match matches(&catalog) {
            true => self.file_at(&catalog, path)?,
            false => None,
        };
        Ok((file, Some(current)))
    }

    /// Write bytes `first..=last` of `file` to `out`.
    ///
    /// Ensures: on `Ok`, exactly `last - first + 1` bytes were written and
    /// each came from a block that was verified against its name and
    /// checked against the file list.
    pub fn read(&self, file: &File, first: u64, last: u64, out: &mut dyn Write) -> Result<(), ReadError> {
        self.prepare(file, None, first, last)?(out)
    }

    /// Check the start of a range before the HTTP door sends its status.
    /// The returned writer keeps those verified blocks and streams the rest
    /// a window at a time, without a second trip through the disk cache.
    pub(crate) fn prepare<'a>(
        &'a self,
        file: &'a File,
        path: Option<&'a str>,
        first: u64,
        last: u64,
    ) -> Result<impl FnOnce(&mut dyn Write) -> Result<(), ReadError> + 'a, ReadError> {
        let list = &file.list;
        let blocks = list.blocks_for(first, last).map_err(|_| ReadError::OutOfRange)?;
        let size = list.block_size() as u64;
        let fetch = move |range: std::ops::Range<usize>| {
            if let (Some((places, _)), Some(path)) = (&self.source, path) {
                places.note_range(path, list, range.clone());
            }
            let wanted = range.clone().map(|i| (list.blocks()[i], list.block_len(i))).collect();
            let blobs = self.blobs(wanted)?;
            for (i, blob) in range.zip(&blobs) {
                list.check_block(i, blob).map_err(|e| ReadError::Damaged(format!("block {i}: {e:?}")))?;
            }
            // The list is read once and remembered here. The node must not
            // take it for something nobody uses, and evict it before the
            // blocks it describes.
            self.door.send(Box::new(Local::Used(file.tag)));
            Ok::<_, ReadError>(blobs)
        };
        // Cover up to one block's worth of bytes before sending headers.
        // An unaligned range can straddle two blocks. Finish both here.
        let mut next = blocks.start;
        let mut upto = (next + 1 + usize::from(!first.is_multiple_of(size))).min(blocks.end);
        let mut window = fetch(next..upto)?;
        Ok(move |out: &mut dyn Write| loop {
            for (i, blob) in (next..upto).zip(window) {
                let start = i as u64 * size;
                let from = first.saturating_sub(start) as usize;
                let to = (last - start).min(blob.len() as u64 - 1) as usize;
                out.write_all(&blob.bytes()[from..=to]).map_err(ReadError::Io)?;
            }
            if upto == blocks.end {
                return Ok(());
            }
            next = upto;
            upto = (next + WINDOW).min(blocks.end);
            window = fetch(next..upto)?;
        })
    }
}
