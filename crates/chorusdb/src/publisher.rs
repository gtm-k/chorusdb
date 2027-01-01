//! Send a change to a running swarm: a whole folder, or a few files.
//!
//! The publisher is a node like any other as far as the network goes. It
//! asks the coordinator for the current head, fetches that version's list
//! of files from the origin, works out the next list, asks the origin which
//! blocks it lacks, uploads exactly those, and asks the coordinator to make
//! the result the next version.
//!
//! Every change is based on the version it read. If someone else published
//! in the meantime the coordinator refuses, and nothing has changed. What
//! happens then depends on what was asked for:
//!
//! * **A whole folder** ([`Job::Folder`]) stands for every file of the
//!   version, so it would undo the other writer's change. It is refused;
//!   running it again publishes on top of the new version.
//! * **Changes to named files** ([`Job::Changes`]) are made again on top
//!   of the new version, without asking, if the other writer left those
//!   paths alone (`chorusdb_core::files::first_conflict`). If not, the change
//!   is refused and says which file.
//!
//! A swarm takes changes only from the writers on its list (unless it is
//! open to anyone). A publisher that was given a writer's key
//! ([`Publisher::signing`]) signs every blob it uploads and every request
//! for a new version with it (`chorusdb_core::writer`). Looking — the head,
//! the list of files, what the origin lacks — needs no key.
//!
//! A publisher that is told of a node on its own machine ([`Target::near`])
//! gives that node every blob it uploads ([`crate::hand`]), before it asks
//! for the new version: whoever then reads the version can have the new
//! blocks from there and need not wait for the origin.
//!
//! In a swarm whose files stay at a web address (`crate::source`) the
//! same steps send only the lists that describe the files ([`index`]):
//! the publisher was handed no blocks, so it has none to send.

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;

use chorusdb_core::files::{first_conflict, Change, ChangeError};
use chorusdb_core::head::{adopt, Adopt};
use chorusdb_core::{Catalog, Hash, Head, PublicKey, Refused, SignedHead, Signer, VerifiedBlob};
use chorusdb_net::protocol::MAX_NAMES;
use chorusdb_net::registry::Remote;
use chorusdb_net::tcp::{self, Setup};
use chorusdb_net::{Message, Micros, Net, Node, NodeId, SECOND};
use chorusdb_node::cluster::{COORDINATOR, ORIGIN};

use crate::hand::{Handed, Handing, Near};
use crate::publish::{check_catalog_size, listed, scan_dir, scan_files, RereadError, Scanned};

/// Most blobs on their way to the origin at once.
const WINDOW: usize = 8;
/// Give up when nothing has been heard for this long.
const PATIENCE: Micros = 60 * SECOND;
/// How often to check for that.
const CHECK_EVERY: Micros = 5 * SECOND;
/// How many times a change to named files is made again because someone
/// else published first, before it gives up.
const MAX_RETRIES: u32 = 50;

/// What is to be made of the current version.
pub enum Job {
    /// The scanned folder becomes the next version, whatever files the
    /// current one has.
    Folder,
    /// These changes are made to the current version. Every file they do
    /// not name stays as it is.
    Changes(Vec<Change>),
}

/// What happened, or would happen, to one file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// The version did not have it; now it does.
    Added,
    /// The version had a file at this path; now it has another.
    Replaced,
    /// The version had it; now it does not.
    Removed,
}

/// How a publish ended well.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// The version that now holds the change. After a dry run, or when
    /// there was nothing to change: the version that is current.
    pub version: u64,
    /// True if a new version was made.
    pub changed: bool,
    /// True if nothing was sent or changed because only a look was asked for.
    pub dry_run: bool,
    /// Blobs sent to the origin (dry run: that would be sent).
    pub uploaded_blobs: u64,
    /// Bytes of those.
    pub uploaded_bytes: u64,
    /// Distinct blobs the files given bring, with their lists and the new
    /// list of files (the catalog); and one more catalog for each time
    /// the change was made again.
    pub total_blobs: u64,
    /// Bytes of those.
    pub total_bytes: u64,
    /// Bytes of the files given.
    pub file_bytes: u64,
    /// The files that differ between the version the change was made to
    /// and its result, in path order.
    pub files: Vec<(String, Kind)>,
    /// How many times someone else published first and the change was
    /// made again on top of theirs.
    pub retries: u32,
    /// The files of `version`.
    pub catalog: Catalog,
    /// What was also handed to the node on this machine, if there is one.
    pub handed: Option<Handed>,
}

/// Why a publish failed.
#[derive(Debug)]
pub enum PublishError {
    /// Reading the files or setting up the connection failed.
    Io(io::Error),
    /// A file changed between being read and being sent.
    Reread(RereadError),
    /// Someone else published first. Nothing was changed.
    Stale {
        /// The version that is current now.
        current: u64,
    },
    /// Someone else published first and touched a file this change names.
    /// Nothing was changed.
    Conflict {
        /// The file both writers touched.
        path: String,
        /// The version that is current now.
        current: u64,
    },
    /// The change does not fit the current version: a file to add is
    /// already there, or a file to replace or remove is not.
    Change(String),
    /// The coordinator refused: the origin does not hold all of the data,
    /// or the new head could not be saved.
    Rejected,
    /// The coordinator sent a head that its key did not sign, or accepted
    /// something other than what was asked.
    BadHead,
    /// The origin does not have the current version's list of files, or
    /// sent one that cannot be read.
    BadCatalog,
    /// This swarm takes changes only from the writers on its list, and
    /// this was not one of them. Nothing was changed.
    NotAllowed {
        /// What the serving side found wrong.
        why: Refused,
        /// The public key this change was signed with, if any.
        writer: Option<PublicKey>,
    },
    /// The origin or the coordinator could not be reached.
    Unreachable(&'static str),
    /// Nothing was heard for too long.
    Silent,
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PublishError::Io(e) => write!(f, "{e}"),
            PublishError::Reread(e) => write!(f, "{e}"),
            PublishError::Stale { current } => {
                write!(f, "someone else published version {current} meanwhile; nothing was changed. Run it again to publish on top of that")
            }
            PublishError::Conflict { path, current } => {
                write!(f, "someone else changed {path} meanwhile (version {current}); nothing was changed. Look at it and run this again if it is still wanted")
            }
            PublishError::Change(why) => write!(f, "{why}"),
            PublishError::Rejected => write!(f, "the coordinator refused the new version"),
            PublishError::BadHead => write!(f, "the coordinator's answer was not signed with the key given"),
            PublishError::BadCatalog => write!(f, "the origin could not give the current version's list of files"),
            PublishError::NotAllowed { why: Refused::Unsigned, .. } | PublishError::NotAllowed { writer: None, .. } => {
                write!(
                    f,
                    "this swarm takes changes only from writers its operator has allowed, and no writer key was given. \
                     Make one with `chorusdb keygen`, send the public key it prints to whoever runs `chorusdb serve`, \
                     and ask them to run `chorusdb allow <that key> --store <their store folder>`"
                )
            }
            PublishError::NotAllowed { why: Refused::NotListed, writer: Some(writer) } => {
                let key = crate::hex32(&writer.0);
                write!(
                    f,
                    "this writer key is not allowed to change this swarm. \
                     Ask whoever runs `chorusdb serve` to run: chorusdb allow {key} --store <their store folder>"
                )
            }
            PublishError::NotAllowed { why: Refused::BadSignature, .. } => {
                write!(f, "the serving side could not check this writer's signature; nothing was changed")
            }
            PublishError::Unreachable(who) => write!(f, "the {who} cannot be reached"),
            PublishError::Silent => write!(f, "the swarm stopped answering"),
        }
    }
}

impl From<io::Error> for PublishError {
    fn from(e: io::Error) -> PublishError {
        PublishError::Io(e)
    }
}

/// Why `changes` cannot be made, in words.
fn describe(error: ChangeError, changes: &[Change]) -> String {
    let path = |i: usize| changes.get(i).map_or("?", Change::path);
    match error {
        ChangeError::BadPath(i) => format!("{:?} cannot be a path in a version", path(i)),
        ChangeError::Exists(i) => {
            format!("{} is already there: use `replace` to put another file in its place", path(i))
        }
        ChangeError::Missing(i) => format!("there is no {} in the current version", path(i)),
        ChangeError::Twice(i) => format!("{} is named twice", path(i)),
    }
}

/// The paths at which `next` differs from `current`, in path order.
fn differences(current: &Catalog, next: &Catalog) -> Vec<(String, Kind)> {
    let mut out: Vec<(String, Kind)> = Vec::new();
    for file in next.files() {
        match current.find(&file.path) {
            None => out.push((file.path.clone(), Kind::Added)),
            Some(old) if old != file => out.push((file.path.clone(), Kind::Replaced)),
            Some(_) => {}
        }
    }
    for file in current.files() {
        if next.find(&file.path).is_none() {
            out.push((file.path.clone(), Kind::Removed));
        }
    }
    out.sort();
    out
}

enum Step {
    /// Waiting for the head.
    Head,
    /// Waiting for the current version's catalog.
    Catalog,
    /// Waiting for this many answers about what the origin lacks.
    Checking(usize),
    /// Sending blobs.
    Uploading,
    /// Waiting for the coordinator's verdict.
    Committing,
    Done,
}

/// The node that publishes one change and then reports how it went.
pub struct Publisher {
    /// The files given: a whole folder, or the files to add and replace.
    scanned: Scanned,
    job: Job,
    dry_run: bool,
    key: PublicKey,
    /// The writer's key, to sign uploads and commits with. `None`: send
    /// them unsigned, which only a swarm open to anyone accepts.
    writer: Option<Signer>,
    origin: NodeId,
    coordinator: NodeId,
    step: Step,
    /// The version the change is being made to.
    base: u64,
    /// That version's catalog, once it has been fetched.
    base_files: Option<Catalog>,
    /// The name of the catalog being fetched.
    wanted: Option<Hash>,
    /// The catalog that is to be the next version.
    next: VerifiedBlob,
    next_files: Catalog,
    /// What differs between `base` and `next`.
    report: Vec<(String, Kind)>,
    todo: VecDeque<Hash>,
    in_flight: usize,
    uploaded_blobs: u64,
    uploaded_bytes: u64,
    retries: u32,
    /// Bytes of the catalogs made for attempts that someone else beat.
    lost_bytes: u64,
    heard_at: Micros,
    /// The node on this machine, which gets what the origin gets.
    handing: Option<Handing>,
    done: Sender<Result<Outcome, PublishError>>,
}

impl Publisher {
    /// A publisher of `job`, which reports once through `done`.
    ///
    /// `scanned` holds the files the job brings: for [`Job::Folder`] the
    /// whole folder; for [`Job::Changes`] the files its `Add` and `Replace`
    /// entries name (and no others).
    pub fn new(
        scanned: Scanned,
        job: Job,
        dry_run: bool,
        key: PublicKey,
        origin: NodeId,
        coordinator: NodeId,
        done: Sender<Result<Outcome, PublishError>>,
    ) -> Publisher {
        let (next, next_files) = (scanned.catalog.clone(), scanned.files.clone());
        Publisher {
            scanned,
            job,
            dry_run,
            key,
            writer: None,
            origin,
            coordinator,
            step: Step::Head,
            base: 0,
            base_files: None,
            wanted: None,
            next,
            next_files,
            report: Vec::new(),
            todo: VecDeque::new(),
            in_flight: 0,
            uploaded_blobs: 0,
            uploaded_bytes: 0,
            retries: 0,
            lost_bytes: 0,
            heard_at: 0,
            handing: None,
            done,
        }
    }

    /// Give every blob that is uploaded to the node on this machine too.
    pub fn handing_to(mut self, near: Option<Near>) -> Publisher {
        self.handing = near.map(Handing::to);
        self
    }

    /// Sign every upload and every request for a new version with
    /// `writer`'s key.
    pub fn signing(mut self, writer: Option<Signer>) -> Publisher {
        self.writer = writer;
        self
    }

    fn read(&self, name: &Hash) -> Result<VerifiedBlob, RereadError> {
        if *name == self.next.name() {
            return Ok(self.next.clone());
        }
        self.scanned.read(name)
    }

    fn size(&self, name: &Hash) -> u64 {
        if *name == self.next.name() {
            return self.next.len() as u64;
        }
        self.scanned
            .blocks
            .get(name)
            .map_or_else(|| self.scanned.file_list(name).map_or(0, |list| list.len() as u64), |place| place.len as u64)
    }

    fn fail(&mut self, why: PublishError) {
        if !matches!(self.step, Step::Done) {
            self.step = Step::Done;
            let _ = self.done.send(Err(why));
        }
    }

    /// The serving side refused an upload or the commit.
    fn not_allowed(&mut self, why: Refused) {
        let writer = self.writer.as_ref().map(Signer::public_key);
        self.fail(PublishError::NotAllowed { why, writer });
    }

    fn succeed(&mut self, version: u64, changed: bool, catalog: Catalog) {
        if matches!(self.step, Step::Done) {
            return;
        }
        self.step = Step::Done;
        let (total_blobs, total_bytes) = self
            .scanned
            .blobs_for(&self.next)
            .fold((u64::from(self.retries), self.lost_bytes), |(count, bytes), (_, len)| (count + 1, bytes + len));
        let _ = self.done.send(Ok(Outcome {
            version,
            changed,
            dry_run: self.dry_run,
            uploaded_blobs: self.uploaded_blobs,
            uploaded_bytes: self.uploaded_bytes,
            total_blobs,
            total_bytes,
            file_bytes: self.scanned.file_bytes,
            files: std::mem::take(&mut self.report),
            retries: self.retries,
            catalog,
            handed: self.handing.take().map(Handing::finish),
        }));
    }

    /// `signed`, if the swarm's key signed it.
    fn checked(&self, signed: &SignedHead) -> Option<Head> {
        match adopt(None, signed, &self.key) {
            Adopt::Newer(head) => Some(head),
            _ => None,
        }
    }

    /// Start (or start again) from `head`: fetch its catalog.
    fn base_on(&mut self, head: Head, net: &mut dyn Net) {
        self.base = head.version;
        self.wanted = Some(head.manifest);
        self.step = Step::Catalog;
        net.send(self.origin, Message::Get { name: head.manifest });
    }

    /// The catalog of version `base` has arrived: work out the next one and
    /// ask the origin what it lacks.
    fn plan(&mut self, current: Catalog, net: &mut dyn Net) {
        match &self.job {
            Job::Folder => self.report = differences(&current, &self.next_files),
            Job::Changes(changes) => {
                if changes.is_empty() && self.scanned.files.files().is_empty() {
                    // An ls has no local bytes to restore.
                    return self.succeed(self.base, false, current);
                }
                // Made before, on an older version: only carried over if the
                // other writer left these paths alone.
                if let Some(seen) = &self.base_files {
                    if let Some(i) = first_conflict(seen, &current, changes) {
                        let (path, current) = (changes[i].path().to_string(), self.base);
                        return self.fail(PublishError::Conflict { path, current });
                    }
                }
                let next = match current.apply(changes) {
                    Ok(next) => next,
                    Err(e) => {
                        let why = describe(e, changes);
                        return self.fail(PublishError::Change(why));
                    }
                };
                // Each input can fit separately while the merged catalog
                // exceeds the largest blob accepted on the wire.
                if let Err(e) = check_catalog_size(next.files().iter().map(|file| file.path.as_str())) {
                    return self.fail(PublishError::Io(e));
                }
                self.report = differences(&current, &next);
                self.next = VerifiedBlob::seal(Arc::from(next.encode()));
                self.next_files = next;
            }
        }
        self.base_files = Some(current);
        self.check(net);
    }

    /// A matching catalog does not guarantee that the origin still has
    /// its blocks. Check those too, so a repeat publish repairs a loss.
    fn check(&mut self, net: &mut dyn Net) {
        self.todo.clear();
        let mut names = self.scanned.blobs_for(&self.next).map(|(name, _)| name);
        let mut parts = 0;
        loop {
            let batch: Vec<_> = names.by_ref().take(MAX_NAMES).collect();
            if batch.is_empty() {
                break;
            }
            parts += 1;
            net.send(self.origin, Message::Check { names: batch });
        }
        self.step = Step::Checking(parts);
    }

    /// Send blobs until the window is full; commit once none is left.
    fn upload(&mut self, net: &mut dyn Net) {
        while self.in_flight < WINDOW {
            let Some(name) = self.todo.pop_front() else { break };
            match self.read(&name) {
                Ok(blob) => {
                    self.in_flight += 1;
                    if let Some(handing) = &mut self.handing {
                        handing.give(&blob);
                    }
                    let by = self.writer.as_ref().map(|writer| writer.sign_upload(&self.key, &blob.name()));
                    net.send(self.origin, Message::Put { bytes: blob.share(), by });
                }
                Err(e) => return self.fail(PublishError::Reread(e)),
            }
        }
        if self.in_flight == 0 && self.todo.is_empty() {
            if self.report.is_empty() {
                // Only the origin's copy needed repair. Do not make a
                // new version or risk overwriting a concurrent change.
                return self.succeed(self.base, false, self.next_files.clone());
            }
            if let Some(handing) = &mut self.handing {
                handing.flush();
            }
            self.step = Step::Committing;
            let manifest = self.next.name();
            let by = self.writer.as_ref().map(|writer| writer.sign_commit(&self.key, self.base, &manifest));
            net.send(self.coordinator, Message::Commit { base_version: self.base, manifest, by });
        }
    }
}

impl Node for Publisher {
    fn on_start(&mut self, net: &mut dyn Net) {
        self.heard_at = net.now();
        net.send(self.coordinator, Message::GetHead);
        net.set_timer(CHECK_EVERY, 0);
    }

    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
        self.heard_at = net.now();
        match (&self.step, msg) {
            (Step::Head, Message::HeadIs { head }) if from == self.coordinator => {
                let Some(head) = self.checked(&head) else { return self.fail(PublishError::BadHead) };
                if matches!(self.job, Job::Folder) && head.manifest == self.next.name() {
                    self.base = head.version;
                    return self.check(net);
                }
                self.base_on(head, net);
            }
            (Step::Catalog, Message::Blob { name, bytes }) if from == self.origin && Some(name) == self.wanted => {
                let decoded = VerifiedBlob::verify(name, bytes).ok().and_then(|blob| Catalog::decode(&blob).ok());
                match decoded {
                    Some(current) => self.plan(current, net),
                    None => self.fail(PublishError::BadCatalog),
                }
            }
            (Step::Catalog, Message::Missing { name }) if from == self.origin && Some(name) == self.wanted => {
                self.fail(PublishError::BadCatalog);
            }
            (Step::Checking(left), Message::Lacking { names }) if from == self.origin => {
                let left = left - 1;
                self.todo.extend(names);
                if left > 0 {
                    self.step = Step::Checking(left);
                } else if self.dry_run {
                    self.uploaded_blobs = self.todo.len() as u64;
                    self.uploaded_bytes = self.todo.iter().map(|name| self.size(name)).sum();
                    let current = self.base_files.clone().unwrap_or_else(|| self.next_files.clone());
                    self.succeed(self.base, false, current);
                } else {
                    self.step = Step::Uploading;
                    self.upload(net);
                }
            }
            (Step::Uploading, Message::Stored { name }) if from == self.origin => {
                self.in_flight = self.in_flight.saturating_sub(1);
                self.uploaded_blobs += 1;
                self.uploaded_bytes += self.size(&name);
                self.upload(net);
            }
            (Step::Committing, Message::Committed { head }) if from == self.coordinator => match self.checked(&head) {
                Some(head) if head.manifest == self.next.name() => {
                    let files = self.next_files.clone();
                    self.succeed(head.version, true, files);
                }
                _ => self.fail(PublishError::BadHead),
            },
            (Step::Committing, Message::Stale { head }) if from == self.coordinator => match self.checked(&head) {
                Some(head) if head.version <= self.base => self.fail(PublishError::BadHead),
                None => self.fail(PublishError::BadHead),
                Some(head) if matches!(self.job, Job::Folder) || self.retries >= MAX_RETRIES => {
                    self.fail(PublishError::Stale { current: head.version });
                }
                Some(head) => {
                    self.retries += 1;
                    self.lost_bytes += self.next.len() as u64;
                    self.base_on(head, net);
                }
            },
            (Step::Committing, Message::Rejected { .. }) if from == self.coordinator => {
                self.fail(PublishError::Rejected);
            }
            (Step::Uploading, Message::NotAllowed { why }) if from == self.origin => self.not_allowed(why),
            (Step::Committing, Message::NotAllowed { why }) if from == self.coordinator => self.not_allowed(why),
            _ => {}
        }
    }

    fn on_timer(&mut self, _token: u64, net: &mut dyn Net) {
        if matches!(self.step, Step::Done) {
            return;
        }
        if net.now().saturating_sub(self.heard_at) > PATIENCE {
            return self.fail(PublishError::Silent);
        }
        net.set_timer(CHECK_EVERY, 0);
    }

    fn on_unreachable(&mut self, peer: NodeId, _net: &mut dyn Net) {
        if peer == self.origin {
            self.fail(PublishError::Unreachable("origin"));
        } else if peer == self.coordinator {
            self.fail(PublishError::Unreachable("coordinator"));
        }
    }
}

/// The swarm to change and the key to sign the change with.
pub struct Target {
    /// Where the swarm's coordinator listens.
    pub join: SocketAddr,
    /// The swarm's key: heads are checked against it.
    pub key: PublicKey,
    /// The writer's own key. `None`: unsigned, which only a swarm open to
    /// anyone accepts (and which is enough for a dry run or a listing).
    pub writer: Option<Signer>,
    /// The node on this machine, if it is to have what the origin is sent.
    /// It must be one of the same swarm to be of use to anyone.
    pub near: Option<Near>,
}

/// Join the swarm at `target`, do `job`, leave.
fn run(scanned: Scanned, job: Job, dry_run: bool, target: Target) -> Result<Outcome, PublishError> {
    let Target { join, key, writer, near } = target;
    let near = near.filter(|_| !dry_run);
    let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], 0)))?;
    let (id, book) = Remote::join(join, listener.local_addr()?.port())?;
    let (done, outcome) = mpsc::channel();
    let node = Publisher::new(scanned, job, dry_run, key, ORIGIN, COORDINATOR, done).signing(writer).handing_to(near);
    let setup = Setup { id, listener, book: Arc::new(book), link: None, registry: None };
    let endpoint = tcp::start(Box::new(node), setup)?;
    let result = outcome.recv().unwrap_or(Err(PublishError::Silent));
    endpoint.shutdown();
    result
}

/// Publish `folder` to the swarm at `target`. With `dry_run`, only say
/// what would change and what would be sent.
///
/// Ensures: on `Ok` with `changed`, the coordinator's head (signed with
/// the swarm's key) names exactly this folder's catalog, and the origin has
/// confirmed that it holds every blob of it. On `Err`, and after a dry run,
/// the current version is unchanged (blobs already uploaded stay at the
/// origin, unused).
pub fn publish(folder: &Path, target: Target, block_size: u32, dry_run: bool) -> Result<Outcome, PublishError> {
    let scanned = scan_dir(folder, block_size, &mut |_| Ok(()))?;
    run(scanned, Job::Folder, dry_run, target)
}

/// One change to one path, as a person asks for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edit {
    /// Put the file on disk at `file` into the version at `path`, where
    /// there must be no file yet.
    Add {
        /// The file on disk.
        file: PathBuf,
        /// Its path in the version.
        path: String,
    },
    /// Put the file on disk at `file` in place of the one at `path`.
    Replace {
        /// The file on disk.
        file: PathBuf,
        /// The path in the version.
        path: String,
    },
    /// Take the file at `path` out of the version.
    Remove {
        /// The path in the version.
        path: String,
    },
}

/// Make `edits` to the current version of the swarm at `target`, as one
/// new version. With `dry_run`, only say what would change and what would
/// be sent. With no edits, nothing is changed and the outcome holds the
/// current version's files.
///
/// Ensures: on `Ok` with `changed`, the new version differs from the one
/// before it at exactly the paths the edits name: files nobody named are
/// the same as before, including files another writer changed while this
/// call ran. On `Err`, and after a dry run, the current version is
/// unchanged.
pub fn change(edits: &[Edit], target: Target, block_size: u32, dry_run: bool) -> Result<Outcome, PublishError> {
    let given: Vec<(String, PathBuf)> = edits
        .iter()
        .filter_map(|edit| match edit {
            Edit::Add { file, path } | Edit::Replace { file, path } => Some((path.clone(), file.clone())),
            Edit::Remove { .. } => None,
        })
        .collect();
    let scanned = scan_files(given, block_size, &mut |_| Ok(()))?;
    let entry = |path: &String| scanned.files.find(path).cloned();
    let changes: Option<Vec<Change>> = edits
        .iter()
        .map(|edit| match edit {
            Edit::Add { path, .. } => entry(path).map(Change::Add),
            Edit::Replace { path, .. } => entry(path).map(Change::Replace),
            Edit::Remove { path } => Some(Change::Remove(path.clone())),
        })
        .collect();
    let changes = changes.ok_or_else(|| PublishError::Io(io::Error::other("a file given was not scanned")))?;
    run(scanned, Job::Changes(changes), dry_run, target)
}

/// Which files of a swarm an index is to describe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Indexed {
    /// The files given are all the files of the next version.
    Everything,
    /// The files given are added, or put in place of the files at their
    /// paths. Every other file stays as it is.
    Named,
}

/// Make files that lie at a web address part of the swarm at `target`,
/// which reads its files from that address. `scanned` holds their lists
/// and no blocks (`crate::source::scan`): the lists are all that is sent.
///
/// Ensures: as [`publish`] for [`Indexed::Everything`] and as [`change`]
/// for [`Indexed::Named`], with "blob" meaning a list. No block is sent.
pub fn index(scanned: Scanned, which: Indexed, target: Target, dry_run: bool) -> Result<Outcome, PublishError> {
    if !scanned.blocks.is_empty() {
        return Err(PublishError::Io(io::Error::other("an index holds lists, not blocks")));
    }
    if which == Indexed::Everything {
        return run(scanned, Job::Folder, dry_run, target);
    }
    // Which of the files are new and which take another's place is read
    // off the current version. If that changes before this change is in,
    // the coordinator says so and nothing is changed.
    let look = Target { join: target.join, key: target.key, writer: None, near: None };
    let current = run(listed(Vec::new())?, Job::Changes(Vec::new()), true, look)?.catalog;
    let changes = scanned
        .files
        .files()
        .iter()
        .filter(|file| current.find(&file.path) != Some(file))
        .map(|file| match current.find(&file.path) {
            Some(_) => Change::Replace(file.clone()),
            None => Change::Add(file.clone()),
        })
        .collect();
    run(scanned, Job::Changes(changes), dry_run, target)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::mpsc::Receiver;

    use chorusdb_core::{FileEntry, Signer};
    use chorusdb_net::Work;

    use super::*;
    use crate::disk::tests::scratch;

    const ORIGIN: NodeId = 0;
    const COORDINATOR: NodeId = 1;

    #[derive(Default)]
    struct FakeNet {
        sent: Vec<(NodeId, Message)>,
    }

    impl Net for FakeNet {
        fn me(&self) -> NodeId {
            7
        }
        fn now(&self) -> Micros {
            0
        }
        fn send(&mut self, to: NodeId, msg: Message) {
            self.sent.push((to, msg));
        }
        fn set_timer(&mut self, _after: Micros, _token: u64) {}
        fn cpu_time(&self, _work: Work) -> Micros {
            0
        }
    }

    fn signer() -> Signer {
        Signer::from_seed([7; 32])
    }

    fn sealed(catalog: &Catalog) -> VerifiedBlob {
        VerifiedBlob::seal(Arc::from(catalog.encode()))
    }

    fn head(version: u64, catalog: &Catalog) -> SignedHead {
        signer().sign(Head { version, manifest: sealed(catalog).name() })
    }

    fn other_file(path: &str, tag: u8) -> FileEntry {
        FileEntry { path: path.into(), len: tag as u64, list: Hash::of(&[tag]) }
    }

    /// A publisher that is to add one small file at `path`, with the
    /// messages it has sent so far and where it will report.
    struct Bench {
        publisher: Publisher,
        net: FakeNet,
        outcome: Receiver<Result<Outcome, PublishError>>,
        /// The entry the added file will have.
        added: FileEntry,
        /// What the origin played by `up_to_commit` has been sent.
        held: Vec<Hash>,
        /// The writer's key the publisher was given, if any: everything it
        /// sends must then be signed with it.
        writer: Option<Signer>,
    }

    /// The key of the writer in these tests.
    fn writer() -> Signer {
        Signer::from_seed([5; 32])
    }

    fn adding(name: &str, path: &str, dry_run: bool) -> Bench {
        adding_as(name, path, dry_run, None)
    }

    fn adding_as(name: &str, path: &str, dry_run: bool, signed_by: Option<Signer>) -> Bench {
        let dir = scratch(name);
        let file = dir.join("new.bin");
        // Three blocks of 1024 that all differ.
        fs::write(&file, (0..3000u32).map(|i| (i % 251) as u8).collect::<Vec<u8>>()).unwrap();
        let scanned = scan_files(vec![(path.to_string(), file)], 1024, &mut |_| Ok(())).unwrap();
        let added = scanned.files.find(path).unwrap().clone();
        let (done, outcome) = mpsc::channel();
        let job = Job::Changes(vec![Change::Add(added.clone())]);
        let mut publisher = Publisher::new(scanned, job, dry_run, signer().public_key(), ORIGIN, COORDINATOR, done)
            .signing(signed_by.as_ref().map(|_| writer()));
        let mut net = FakeNet::default();
        publisher.on_start(&mut net);
        Bench { publisher, net, outcome, added, held: Vec::new(), writer: signed_by }
    }

    impl Bench {
        fn sent(&mut self) -> Vec<(NodeId, Message)> {
            std::mem::take(&mut self.net.sent)
        }

        fn hear(&mut self, from: NodeId, msg: Message) {
            self.publisher.on_message(from, msg, &mut self.net);
        }

        /// What was sent carries exactly the proof `expected` makes, or
        /// none if the publisher was given no writer's key.
        fn check_proof(
            &self,
            by: Option<chorusdb_core::Proof>,
            expected: impl Fn(&Signer, &PublicKey) -> chorusdb_core::Proof,
        ) {
            let swarm = signer().public_key();
            assert_eq!(by, self.writer.as_ref().map(|writer| expected(writer, &swarm)));
        }

        /// Play the coordinator and the origin from "the head is `version`"
        /// up to the commit the publisher asks for, with an origin that
        /// holds what it was sent before and nothing else. Returns that
        /// commit.
        fn up_to_commit(&mut self, version: u64, current: &Catalog, first: bool) -> (u64, Hash) {
            if first {
                assert!(matches!(self.sent()[..], [(COORDINATOR, Message::GetHead)]));
                self.hear(COORDINATOR, Message::HeadIs { head: head(version, current) });
            }
            let blob = sealed(current);
            match &self.sent()[..] {
                [(ORIGIN, Message::Get { name })] => assert_eq!(*name, blob.name()),
                other => panic!("expected one request for the catalog, got {} messages", other.len()),
            }
            self.hear(ORIGIN, Message::Blob { name: blob.name(), bytes: blob.share() });
            let asked: Vec<Hash> = self
                .sent()
                .into_iter()
                .flat_map(|(to, msg)| match msg {
                    Message::Check { names } if to == ORIGIN => names,
                    _ => panic!("expected only questions to the origin"),
                })
                .collect();
            let asked: Vec<Hash> = asked.into_iter().filter(|name| !self.held.contains(name)).collect();
            self.hear(ORIGIN, Message::Lacking { names: asked.clone() });
            let mut stored = 0;
            loop {
                let sent = self.sent();
                if let [(COORDINATOR, Message::Commit { base_version, manifest, by })] = sent[..] {
                    self.check_proof(by, |writer, swarm| writer.sign_commit(swarm, base_version, &manifest));
                    assert_eq!(stored, asked.len(), "everything the origin lacked was sent before the commit");
                    return (base_version, manifest);
                }
                assert!(!sent.is_empty(), "the publisher stopped before committing");
                for (to, msg) in sent {
                    let Message::Put { bytes, by } = msg else { panic!("expected blobs for the origin") };
                    assert_eq!(to, ORIGIN);
                    let name = VerifiedBlob::seal(bytes).name();
                    self.check_proof(by, |writer, swarm| writer.sign_upload(swarm, &name));
                    assert!(asked.contains(&name), "a blob nobody asked for was sent");
                    stored += 1;
                    self.held.push(name);
                    self.hear(ORIGIN, Message::Stored { name });
                }
            }
        }
    }

    #[test]
    fn a_change_is_made_again_on_top_of_another_writers_when_their_files_differ() {
        let mut b = adding("publisher-retry", "sales/new.bin", false);
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        let (base, first) = b.up_to_commit(1, &v1, true);
        let mine_on_v1 = Catalog::new(vec![other_file("a", 1), b.added.clone()]).unwrap();
        assert_eq!((base, first), (1, sealed(&mine_on_v1).name()));

        // Someone else got in first: version 2 replaced `a` and added `z`.
        let v2 = Catalog::new(vec![other_file("a", 2), other_file("z", 3)]).unwrap();
        b.hear(COORDINATOR, Message::Stale { head: head(2, &v2) });
        let (base, second) = b.up_to_commit(2, &v2, false);
        let mine_on_v2 = Catalog::new(vec![other_file("a", 2), b.added.clone(), other_file("z", 3)]).unwrap();
        assert_eq!((base, second), (2, sealed(&mine_on_v2).name()), "the other writer's files are kept");

        b.hear(COORDINATOR, Message::Committed { head: head(3, &mine_on_v2) });
        let outcome = b.outcome.try_recv().unwrap().unwrap();
        assert_eq!((outcome.version, outcome.changed, outcome.retries), (3, true, 1));
        // Three blocks, the file's list and a catalog the first time; the
        // second time only the catalog, which is another one.
        assert_eq!((outcome.uploaded_blobs, outcome.total_blobs), (6, 6));
        assert_eq!(outcome.uploaded_bytes, outcome.total_bytes);
        assert_eq!(outcome.catalog, mine_on_v2);
        assert_eq!(outcome.files, vec![("sales/new.bin".to_string(), Kind::Added)]);
        assert!(b.sent().is_empty());
    }

    #[test]
    fn a_change_is_refused_when_another_writer_touched_the_same_path() {
        let mut b = adding("publisher-conflict", "sales/new.bin", false);
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        b.up_to_commit(1, &v1, true);
        // Version 2 put a different file at the very path this change adds.
        let v2 = Catalog::new(vec![other_file("a", 1), other_file("sales/new.bin", 9)]).unwrap();
        b.hear(COORDINATOR, Message::Stale { head: head(2, &v2) });
        let blob = sealed(&v2);
        assert!(matches!(b.sent()[..], [(ORIGIN, Message::Get { .. })]));
        b.hear(ORIGIN, Message::Blob { name: blob.name(), bytes: blob.share() });
        match b.outcome.try_recv().unwrap() {
            Err(PublishError::Conflict { path, current }) => assert_eq!((path.as_str(), current), ("sales/new.bin", 2)),
            other => panic!("expected a conflict, got {other:?}"),
        }
        assert!(b.sent().is_empty(), "nothing more is sent after a conflict");
    }

    #[test]
    fn a_change_that_does_not_fit_the_current_version_is_refused_before_anything_is_sent() {
        let mut b = adding("publisher-exists", "a", false);
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        assert!(matches!(b.sent()[..], [(COORDINATOR, Message::GetHead)]));
        b.hear(COORDINATOR, Message::HeadIs { head: head(1, &v1) });
        let blob = sealed(&v1);
        b.sent();
        b.hear(ORIGIN, Message::Blob { name: blob.name(), bytes: blob.share() });
        match b.outcome.try_recv().unwrap() {
            Err(PublishError::Change(why)) => assert!(why.contains("already there"), "{why}"),
            other => panic!("expected a refusal, got {other:?}"),
        }
        assert!(b.sent().is_empty());
    }

    #[test]
    fn a_dry_run_says_what_would_be_sent_and_sends_nothing() {
        let mut b = adding("publisher-dry", "new.bin", true);
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        assert!(matches!(b.sent()[..], [(COORDINATOR, Message::GetHead)]));
        b.hear(COORDINATOR, Message::HeadIs { head: head(4, &v1) });
        let blob = sealed(&v1);
        b.sent();
        b.hear(ORIGIN, Message::Blob { name: blob.name(), bytes: blob.share() });
        let asked: Vec<Hash> = b
            .sent()
            .into_iter()
            .flat_map(|(_, msg)| match msg {
                Message::Check { names } => names,
                _ => panic!("expected only questions"),
            })
            .collect();
        // Three blocks of the file (3000 bytes in blocks of 1024), its list, the catalog.
        assert_eq!(asked.len(), 5);
        b.hear(ORIGIN, Message::Lacking { names: asked });
        let outcome = b.outcome.try_recv().unwrap().unwrap();
        assert!(outcome.dry_run && !outcome.changed);
        assert_eq!((outcome.version, outcome.uploaded_blobs), (4, 5));
        assert!(outcome.uploaded_bytes > 3000);
        assert_eq!(outcome.catalog, v1, "a dry run reports the version as it is");
        assert_eq!(outcome.files, vec![("new.bin".to_string(), Kind::Added)]);
        assert!(b.sent().is_empty(), "no blob and no commit");
    }

    #[test]
    fn a_head_or_a_catalog_that_does_not_check_out_stops_the_change() {
        // A head signed with another key.
        let mut b = adding("publisher-badhead", "new.bin", false);
        let v1 = Catalog::new(vec![]).unwrap();
        let forged = Signer::from_seed([8; 32]).sign(Head { version: 1, manifest: sealed(&v1).name() });
        b.hear(COORDINATOR, Message::HeadIs { head: forged });
        assert!(matches!(b.outcome.try_recv().unwrap(), Err(PublishError::BadHead)));

        // A catalog whose bytes are not the ones the head names.
        let mut b = adding("publisher-badcatalog", "new.bin", false);
        b.hear(COORDINATOR, Message::HeadIs { head: head(1, &v1) });
        let wrong = sealed(&Catalog::new(vec![other_file("x", 1)]).unwrap());
        b.hear(ORIGIN, Message::Blob { name: sealed(&v1).name(), bytes: wrong.share() });
        assert!(matches!(b.outcome.try_recv().unwrap(), Err(PublishError::BadCatalog)));
    }

    #[test]
    fn publishing_the_same_folder_repairs_missing_blobs_once_without_a_new_version() {
        let dir = scratch("publisher-repair");
        fs::write(dir.join("one"), b"shared").unwrap();
        fs::write(dir.join("two"), b"shared").unwrap();

        for (dry_run, missing) in [(true, true), (false, true), (false, false)] {
            let scanned = scan_dir(&dir, 1024, &mut |_| Ok(())).unwrap();
            let folder = scanned.files.clone();
            let names = scanned.names();
            assert_eq!(names.len(), 3, "one block, one shared list and one catalog");
            let bytes: u64 = names.iter().map(|name| scanned.read(name).unwrap().len() as u64).sum();
            let (done, outcome) = mpsc::channel();
            let mut publisher =
                Publisher::new(scanned, Job::Folder, dry_run, signer().public_key(), ORIGIN, COORDINATOR, done);
            let mut net = FakeNet::default();
            publisher.on_start(&mut net);
            assert!(matches!(net.sent.pop(), Some((COORDINATOR, Message::GetHead))));
            publisher.on_message(COORDINATOR, Message::HeadIs { head: head(7, &folder) }, &mut net);
            assert!(matches!(&net.sent[..], [(ORIGIN, Message::Check { names: asked })] if asked == &names));
            net.sent.clear();
            let lacking = if missing { names.clone() } else { vec![] };
            publisher.on_message(ORIGIN, Message::Lacking { names: lacking }, &mut net);
            if missing && !dry_run {
                assert_eq!(net.sent.len(), names.len());
                for (to, msg) in std::mem::take(&mut net.sent) {
                    assert_eq!(to, ORIGIN);
                    let Message::Put { bytes, .. } = msg else { panic!("expected a repair upload") };
                    let name = VerifiedBlob::seal(bytes).name();
                    assert!(names.contains(&name));
                    publisher.on_message(ORIGIN, Message::Stored { name }, &mut net);
                }
            }
            assert!(net.sent.is_empty(), "no commit for a repair");
            let out = outcome.try_recv().unwrap().unwrap();
            assert_eq!((out.version, out.changed, out.dry_run), (7, false, dry_run));
            assert!(out.files.is_empty());
            assert_eq!((out.total_blobs, out.total_bytes), (3, bytes));
            assert_eq!((out.uploaded_blobs, out.uploaded_bytes), if missing { (3, bytes) } else { (0, 0) });
            assert_eq!(out.file_bytes, 12);
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn replacing_a_file_with_itself_also_checks_for_lost_blocks() {
        let mut b = adding("publisher-replace-repair", "new.bin", false);
        b.publisher.job = Job::Changes(vec![Change::Replace(b.added.clone())]);
        let current = Catalog::new(vec![b.added.clone(), other_file("untouched", 1)]).unwrap();
        b.sent();
        b.hear(COORDINATOR, Message::HeadIs { head: head(5, &current) });
        let catalog = sealed(&current);
        b.sent();
        b.hear(ORIGIN, Message::Blob { name: catalog.name(), bytes: catalog.share() });
        assert!(matches!(&b.sent()[..], [(ORIGIN, Message::Check { names })] if names.len() == 5));
        let lost = b.added.list;
        b.hear(ORIGIN, Message::Lacking { names: vec![lost] });
        assert!(matches!(&b.sent()[..], [(ORIGIN, Message::Put { bytes, .. })] if Hash::of(bytes) == lost));
        b.hear(ORIGIN, Message::Stored { name: lost });
        let out = b.outcome.try_recv().unwrap().unwrap();
        assert_eq!((out.version, out.changed, out.uploaded_blobs), (5, false, 1));
        assert_eq!(out.catalog, current);
        assert!(b.sent().is_empty());
    }

    #[test]
    fn a_whole_folder_is_not_published_over_another_writers_version() {
        let dir = scratch("publisher-folder");
        fs::write(dir.join("f.bin"), vec![1u8; 100]).unwrap();
        let scanned = scan_dir(&dir, 1024, &mut |_| Ok(())).unwrap();
        let folder = scanned.files.clone();
        let (done, outcome) = mpsc::channel();
        let mut publisher =
            Publisher::new(scanned, Job::Folder, false, signer().public_key(), ORIGIN, COORDINATOR, done);
        let mut net = FakeNet::default();
        publisher.on_start(&mut net);
        let mut b = Bench { publisher, net, outcome, added: other_file("unused", 0), held: Vec::new(), writer: None };
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        let (base, manifest) = b.up_to_commit(1, &v1, true);
        assert_eq!((base, manifest), (1, sealed(&folder).name()));
        let v2 = Catalog::new(vec![other_file("a", 2)]).unwrap();
        b.hear(COORDINATOR, Message::Stale { head: head(2, &v2) });
        assert!(matches!(b.outcome.try_recv().unwrap(), Err(PublishError::Stale { current: 2 })));
        assert!(b.sent().is_empty());
    }

    #[test]
    fn a_writer_signs_every_upload_and_every_commit_for_this_swarm() {
        let mut b = adding_as("publisher-signed", "new.bin", false, Some(writer()));
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        // `up_to_commit` checks the proof on each blob and on the commit.
        let (base, _) = b.up_to_commit(1, &v1, true);
        assert_eq!(base, 1);
        // Made again on another base: signed again, for that base.
        let v2 = Catalog::new(vec![other_file("a", 1), other_file("z", 3)]).unwrap();
        b.hear(COORDINATOR, Message::Stale { head: head(2, &v2) });
        let (base, manifest) = b.up_to_commit(2, &v2, false);
        assert_eq!(base, 2);
        b.hear(COORDINATOR, Message::Committed { head: signer().sign(Head { version: 3, manifest }) });
        assert_eq!(b.outcome.try_recv().unwrap().unwrap().version, 3);
    }

    #[test]
    fn a_refusal_stops_the_change_and_says_which_key_was_refused() {
        // The origin turns the first blob away.
        let mut b = adding_as("publisher-refused-upload", "new.bin", false, Some(writer()));
        let v1 = Catalog::new(vec![other_file("a", 1)]).unwrap();
        assert!(matches!(b.sent()[..], [(COORDINATOR, Message::GetHead)]));
        b.hear(COORDINATOR, Message::HeadIs { head: head(1, &v1) });
        let blob = sealed(&v1);
        b.sent();
        b.hear(ORIGIN, Message::Blob { name: blob.name(), bytes: blob.share() });
        let asked: Vec<Hash> = b
            .sent()
            .into_iter()
            .flat_map(|(_, msg)| match msg {
                Message::Check { names } => names,
                _ => panic!("expected only questions"),
            })
            .collect();
        b.hear(ORIGIN, Message::Lacking { names: asked });
        assert!(!b.sent().is_empty(), "blobs are on their way");
        b.hear(ORIGIN, Message::NotAllowed { why: Refused::NotListed });
        match b.outcome.try_recv().unwrap() {
            Err(e @ PublishError::NotAllowed { why: Refused::NotListed, writer: Some(key) }) => {
                assert_eq!(key, writer().public_key());
                let said = e.to_string();
                assert!(said.contains(&crate::hex32(&key.0)) && said.contains("chorusdb allow"), "{said}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        b.hear(ORIGIN, Message::Stored { name: Hash::of(b"late") });
        assert!(b.sent().is_empty(), "nothing more is sent after a refusal");

        // The coordinator turns the commit away; no key was given.
        let mut b = adding("publisher-refused-commit", "new.bin", false);
        b.up_to_commit(1, &v1, true);
        b.hear(COORDINATOR, Message::NotAllowed { why: Refused::Unsigned });
        match b.outcome.try_recv().unwrap() {
            Err(e @ PublishError::NotAllowed { why: Refused::Unsigned, writer: None }) => {
                assert!(e.to_string().contains("chorusdb keygen"), "{e}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }

        // A refusal from someone who is neither is not believed.
        let mut b = adding("publisher-refused-stranger", "new.bin", false);
        b.up_to_commit(1, &v1, true);
        b.hear(42, Message::NotAllowed { why: Refused::Unsigned });
        assert!(b.outcome.try_recv().is_err(), "still waiting for the coordinator");
    }
}
