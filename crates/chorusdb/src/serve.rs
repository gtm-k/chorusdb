//! The always-on side of a swarm as one program: the origin and the
//! coordinator, with what they must not lose kept in a folder.
//!
//! ```text
//! <store>/.chorusdb-store  the file locked by the running server
//! <store>/key      the seed of the signing key, in hex (secret)
//! <store>/head     the current signed head
//! <store>/writers  the public keys that may change the swarm (see `crate::writers`)
//! <store>/history  one line per version made here: who asked for it, and when
//! <store>/nodes    the id and address of every node that has registered
//! <store>/source   the web address the files are read from, if they stay there
//! <store>/blocks/  every blob of every version (see `crate::disk`)
//! ```
//!
//! Given a folder of files, the program reads it once at the start: blocks
//! the store lacks are added, and if the folder differs from the current
//! version it becomes the next one. Without a folder it carries on with
//! the version in the store. Later changes come from `chorusdb publish`.
//!
//! Nothing is ever removed from the store: every version ever published
//! stays readable, and the disk fills by what each change adds.
//!
//! ## Files that stay where they are
//!
//! With [`ServeOptions::source`] the swarm reads its files from a web
//! address that already holds them (`crate::source`). The store then
//! holds only the lists that describe them; nodes are told the address
//! when they join and fetch the blocks there. Such a swarm starts with a
//! version that has no files, and `chorusdb index` makes the next ones.
//! The address is kept in `<store>/source`, so a restart needs no option;
//! naming another address replaces it. If the address is a private bucket
//! ([`ServeOptions::sign_in`]), nodes are told that they must sign in there.
//! Each does so with a key of its own ([`crate::sign_in`]): this program
//! needs none, never asks for one and keeps none.
//!
//! ## Who may change it
//!
//! Only writers whose public key is in `<store>/writers`, each of which
//! signs every upload and every request for a new version. With no such
//! file, nobody can change the swarm over the network; the folder given at
//! the start is still published, because whoever starts this program owns
//! the store. The list is read again every half second, so `chorusdb allow`
//! and `chorusdb deny` take effect while the program runs.
//! [`ServeOptions::open`] turns all of this off: anyone who can reach the
//! ports can publish, as before writers existed.
//!
//! Reading is open to anyone who can reach the ports, and so is
//! registering as a node. Run it on a network you trust with that.

use std::fs;
use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chorusdb_core::head::commit;
use chorusdb_core::{Catalog, Hash, Head, PublicKey, SignedHead, Signer, VerifiedBlob, Writers};
use chorusdb_net::registry::{Local, Registry};
use chorusdb_net::tcp::{self, Endpoint, Link, Setup};
use chorusdb_net::{NodeId, MILLI};
use chorusdb_node::cluster::{COORDINATOR, ORIGIN};
use chorusdb_node::coordinator::{Coordinator, CoordinatorStats};
use chorusdb_node::origin::{Admission, Origin, OriginStats};
use chorusdb_node::store::Store;
use chorusdb_node::{shared, Shared};

use crate::disk::Disk;
use crate::publish::scan_dir;
use crate::sign_in::check_region;
use crate::source::Note;
use crate::web::Address;
use crate::writers::{as_rule, read_list};
use crate::{hex32, listen_on, parse_hex32, random_seed, write_whole};

/// How the serving side is set up.
pub struct ServeOptions {
    /// The folder that holds the key, the head and the blocks.
    pub store: PathBuf,
    /// A folder of files to publish at the start. `None`: carry on with
    /// the version in the store.
    pub folder: Option<PathBuf>,
    /// Where the coordinator (and the registry) listens. The origin
    /// listens on the next port, or on a port of the operating system's
    /// choosing if this port is 0.
    pub listen: SocketAddr,
    /// Slow the origin down, to see on one machine what a far origin does.
    pub origin_link: Option<Link>,
    /// Block size for a folder published at the start.
    pub block_size: u32,
    /// Take changes from anyone who can reach the ports, signed or not.
    /// Otherwise only from the writers listed in `<store>/writers`.
    pub open: bool,
    /// A web address that already holds the files: nodes read the blocks
    /// from there and the store keeps only the lists. `None`: as the
    /// store says (most stores say nothing: the origin holds the blocks).
    pub source: Option<String>,
    /// How much that web address can send in total, in megabits a second,
    /// if the operator knows. The origin then keeps count of what nodes
    /// fetch there and tells a node to take a block from another node
    /// while the address is busy with others, as an origin that knows its
    /// own link does. `Some(0)`: not known. `None`: as the store says.
    pub source_mbit: Option<u64>,
    /// That address is a private bucket: nodes are told to sign in there.
    /// `None`: as the store says about this address, else no.
    pub sign_in: Option<bool>,
    /// The region to sign in for, if it has to be named. `None`: as the
    /// store says about this address, else it is left to each node.
    pub region: Option<String>,
}

/// What the start-up scan of a folder found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanSummary {
    /// Files in the folder.
    pub files: usize,
    /// Bytes of all files.
    pub file_bytes: u64,
    /// Blobs the store did not hold yet.
    pub new_blobs: u64,
    /// Bytes of those.
    pub new_bytes: u64,
}

/// A running origin and coordinator.
pub struct Serving {
    /// Where the coordinator and the registry listen.
    pub coordinator: SocketAddr,
    /// Where the origin listens.
    pub origin: SocketAddr,
    /// The key heads are signed with.
    pub key: PublicKey,
    /// The head at the start.
    pub head: Head,
    /// What reading the folder found, if one was given.
    pub scan: Option<ScanSummary>,
    /// The origin's counters.
    pub origin_stats: Shared<OriginStats>,
    /// The coordinator's counters.
    pub coordinator_stats: Shared<CoordinatorStats>,
    /// Who has registered.
    pub registry: Arc<Registry>,
    /// Who may change the swarm, as of now.
    pub writers: Shared<Writers>,
    /// The web address the files are read from, if they stay at one.
    pub source: Option<String>,
    /// How many megabits a second that address is taken to send in total
    /// (0: not known, and the origin never says it is busy).
    pub source_mbit: u64,
    /// Nodes are told to sign in at that address.
    pub sign_in: bool,
    endpoints: Vec<Endpoint>,
    /// The thread that follows `<store>/writers`, and how to stop it.
    watcher: Option<(Arc<AtomicBool>, JoinHandle<()>)>,
    /// Keep the lock until both endpoints have stopped, including on drop.
    _store_lock: fs::File,
}

fn invalid(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// A coordinator owns its store even when another server uses different ports.
/// Leave the marker in place. Removing it would let a new opener lock a different inode.
fn lock_store(options: &ServeOptions) -> io::Result<fs::File> {
    let folder = options.folder.as_ref().map(fs::canonicalize).transpose()?;
    fs::create_dir_all(&options.store)?;
    let store = fs::canonicalize(&options.store)?;
    if let Some(folder) = folder {
        if store.starts_with(&folder) || folder.starts_with(&store) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "use separate directories for the store {} and published folder {}",
                    store.display(),
                    folder.display()
                ),
            ));
        }
    }
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(store.join(crate::STORE_MARKER))?;
    file.try_lock().map_err(|err| match err {
        fs::TryLockError::WouldBlock => {
            io::Error::new(io::ErrorKind::WouldBlock, format!("another server is already using {}", store.display()))
        }
        fs::TryLockError::Error(e) => e,
    })?;
    Ok(file)
}

/// How often `<store>/writers` is read again.
const WRITERS_EVERY: Duration = Duration::from_millis(500);

/// Follow the list of writers in `store`: whenever the file says something
/// else than `writers` holds, `writers` is replaced. A file that cannot be
/// read, or has a line that is not a key, changes nothing: the list in
/// force stays, and the problem is printed once.
fn follow_writers(store: PathBuf, writers: Shared<Writers>, stop: Arc<AtomicBool>) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut complained = String::new();
        let mut waited = Duration::ZERO;
        let step = Duration::from_millis(50);
        while !stop.load(Ordering::Relaxed) {
            thread::sleep(step);
            waited += step;
            if waited < WRITERS_EVERY {
                continue;
            }
            waited = Duration::ZERO;
            match read_list(&store) {
                Ok(list) => {
                    complained.clear();
                    let rule = as_rule(&list);
                    let mut current = writers.lock().unwrap();
                    if *current != rule {
                        *current = rule;
                        eprintln!("chorusdb: the list of writers changed: {} may change this swarm now", list.len());
                    }
                }
                Err(e) => {
                    let why = e.to_string();
                    if why != complained {
                        eprintln!(
                            "chorusdb: the list of writers was not read again, so the last one stays in force: {why}"
                        );
                        complained = why;
                    }
                }
            }
        }
    })
}

/// Note in `<store>/history` that `head` was made, by whom and when. The
/// head file is what counts; this is a record for people, kept on a best
/// effort.
fn note_version(store: &Path, version: u64, manifest: &Hash, who: &str) {
    let seconds = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs());
    let line = format!("{version} {seconds} {} {who}\n", hex32(&manifest.0));
    let written = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(store.join("history"))
        .and_then(|mut file| file.write_all(line.as_bytes()));
    if let Err(e) = written {
        eprintln!("chorusdb: version {version} was made, but could not be noted in the history: {e}");
    }
}

/// The signing key kept in `store`, made on first use.
fn signer(store: &Path) -> io::Result<Signer> {
    let path = store.join("key");
    let seed = match fs::read_to_string(&path) {
        Ok(text) => parse_hex32(text.trim()).ok_or_else(|| invalid(format!("{} is not a key", path.display())))?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let seed = random_seed()?;
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600); // the owner only
            }
            let mut file = options.open(&path)?;
            file.write_all(format!("{}\n", hex32(&seed)).as_bytes())?;
            file.sync_all()?;
            seed
        }
        Err(e) => return Err(e),
    };
    Ok(Signer::from_seed(seed))
}

/// The head kept in `store`, if there is one. It must carry `key`'s
/// signature.
fn saved_head(store: &Path, key: &PublicKey) -> io::Result<Option<Head>> {
    let path = store.join("head");
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let head = SignedHead::decode(&bytes)
        .and_then(|signed| signed.verify(key))
        .map_err(|e| invalid(format!("{} was not signed with the key in this folder: {e:?}", path.display())))?;
    Ok(Some(head))
}

/// The nodes written down in `store` by earlier runs.
fn saved_nodes(store: &Path) -> io::Result<Vec<(NodeId, SocketAddr)>> {
    let text = match fs::read_to_string(store.join("nodes")) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    // A line cut short by a crash is skipped.
    Ok(text
        .lines()
        .filter_map(|line| {
            let (id, addr) = line.split_once(' ')?;
            Some((id.parse().ok()?, addr.parse().ok()?))
        })
        .filter(|(id, _)| *id != ORIGIN && *id != COORDINATOR)
        .collect())
}

/// Where a swarm's files are read from, as the operator says.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Source {
    address: Address,
    /// How many megabits a second it can send in total (0: not known).
    mbit: u64,
    sign_in: bool,
    region: Option<String>,
}

impl Source {
    /// As it is kept in `<store>/source`: the address, then a line for each
    /// thing there is to say about it.
    fn written(&self) -> String {
        let mut text = format!("{}\n", self.address);
        if self.mbit > 0 {
            text.push_str(&format!("mbit {}\n", self.mbit));
        }
        if self.sign_in {
            text.push_str("sign in\n");
        }
        if let Some(region) = &self.region {
            text.push_str(&format!("region {region}\n"));
        }
        text
    }
}

/// The web address this store's files are read from, and what is known
/// about it: what `options` say now, else what was written down before. What
/// was written down about signing in counts only for the address it was
/// written down for. Do not persist rejected options.
fn source_of(options: &ServeOptions) -> io::Result<Option<Source>> {
    let saved = match fs::read_to_string(options.store.join("source")) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e),
    };
    let wrong = |why: String| io::Error::new(io::ErrorKind::InvalidInput, why);
    let mut lines = saved.lines().map(str::trim);
    let saved_address = lines.next().filter(|line| !line.is_empty());
    let (mut mbit, mut sign_in, mut region) = (0, false, None);
    for line in lines {
        if let Some(n) = line.strip_prefix("mbit ") {
            mbit = n.trim().parse().unwrap_or(0);
        } else if let Some(name) = line.strip_prefix("region ") {
            region = Some(name.trim().to_string());
        } else if line == "sign in" {
            sign_in = true;
        }
    }
    let Some(text) = options.source.as_deref().or(saved_address) else {
        let about = if options.source_mbit.is_some() {
            "--source-mbit says how much the web address of --source can send"
        } else if options.sign_in.is_some() || options.region.is_some() {
            "--sign-in, --no-sign-in and --region say how the web address of --source is read"
        } else {
            return Ok(None);
        };
        return Err(invalid(format!("{about}, and this store has none")));
    };
    let address = Address::parse(text).map_err(wrong)?;
    if saved_address.and_then(|saved| Address::parse(saved).ok()).as_ref() != Some(&address) {
        (sign_in, region) = (false, None);
    }
    let sign_in = options.sign_in.unwrap_or(sign_in);
    if let Some(named) = &options.region {
        if !sign_in {
            return Err(wrong("--region goes with --sign-in".into()));
        }
        check_region(named).map_err(wrong)?;
    }
    let region = options.region.clone().or(region).filter(|_| sign_in);
    Ok(Some(Source { address, mbit: options.source_mbit.unwrap_or(mbit), sign_in, region }))
}

/// Start the origin and the coordinator.
///
/// Ensures: on success the head in the store is the head the coordinator
/// hands out, the origin holds every blob that head leads to as far as
/// their sizes can tell (with the files at a web address: the list of
/// files, as far as its size can tell), and both are accepting connections.
pub fn start(options: &ServeOptions) -> io::Result<Serving> {
    let store_lock = lock_store(options)?;
    let read_from = source_of(options)?;
    let source_mbit = read_from.as_ref().map_or(0, |source| source.mbit);
    let source_rate = source_mbit.checked_mul(125_000).ok_or_else(|| invalid("--source-mbit is too large".into()))?;
    let source = read_from.as_ref().map(|source| source.address.clone());
    if let (Some(address), Some(_)) = (&source, &options.folder) {
        return Err(invalid(format!(
            "this swarm reads its files from {address}: put the files there and run `chorusdb index`, \
             instead of naming a folder"
        )));
    }
    let mut disk = Disk::open(&options.store.join("blocks"), true)?;

    // The folder, if any: every blob the store lacks goes in now.
    let mut scan = None;
    let mut catalog = None;
    if let Some(folder) = &options.folder {
        let (mut new_blobs, mut new_bytes) = (0u64, 0u64);
        let scanned = scan_dir(folder, options.block_size, &mut |blob| {
            // An explicit rescan can also restore a damaged copy, even
            // when its length still matches the original.
            if disk.get(&blob.name()).is_none() {
                if !disk.put(blob) {
                    return Err(io::Error::other(format!("cannot write to {}", options.store.display())));
                }
                new_blobs += 1;
                new_bytes += blob.len() as u64;
            }
            Ok(())
        })?;
        catalog = Some(scanned.catalog.name());
        scan = Some(ScanSummary {
            files: scanned.files.files().len(),
            file_bytes: scanned.file_bytes,
            new_blobs,
            new_bytes,
        });
    }

    // Who may change the swarm from now on. A list that cannot be read
    // stops the start: guessing would let someone in or shut someone out.
    let writers = shared(if options.open { Writers::Anyone } else { as_rule(&read_list(&options.store)?) });

    let signer = signer(&options.store)?;
    let key = signer.public_key();
    let saved = saved_head(&options.store, &key)?;
    // A swarm whose files stay at a web address starts with no files:
    // `chorusdb index` makes the first version that has some.
    if saved.is_none() && source.is_some() {
        let empty = Catalog::new(Vec::new()).map_err(|e| invalid(format!("catalog: {e:?}")))?;
        let empty = VerifiedBlob::seal(Arc::from(empty.encode()));
        if disk.size(&empty.name()).is_none() && !disk.put(&empty) {
            return Err(io::Error::other(format!("cannot write to {}", options.store.display())));
        }
        catalog = Some(empty.name());
    }
    let head = match (saved, catalog) {
        (None, None) => {
            return Err(invalid(format!("{} holds no version yet: name a folder to publish", options.store.display())))
        }
        (None, Some(catalog)) => Head::genesis(catalog),
        (Some(head), None) => head,
        (Some(head), Some(catalog)) if head.manifest == catalog => head,
        (Some(head), Some(catalog)) => {
            commit(&head, head.version, catalog).map_err(|e| invalid(format!("cannot make a new version: {e:?}")))?
        }
    };
    let coordinator_listener = listen_on(options.listen, "--listen HOST:PORT")?;
    let coordinator_addr = coordinator_listener.local_addr()?;
    let origin_port = if options.listen.port() == 0 { 0 } else { options.listen.port().checked_add(1).unwrap_or(0) };
    let origin_listener = listen_on(
        SocketAddr::new(options.listen.ip(), origin_port),
        "--listen HOST:PORT (the port after it is used too)",
    )?;
    let origin_addr = origin_listener.local_addr()?;

    // Both are "on this host" for whoever asks the registry: a node on
    // another machine puts in the address it reached the registry by.
    let this_host = |addr: SocketAddr| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), addr.port());
    let mut known = saved_nodes(&options.store)?;
    known.push((ORIGIN, this_host(origin_addr)));
    known.push((COORDINATOR, this_host(coordinator_addr)));
    let nodes_file = options.store.join("nodes");
    let registry = Registry::new(known, COORDINATOR + 1).saving(move |id, addr| {
        // If a line is lost, the node says where it is again. But its id may
        // have been given to another one by then.
        if let Ok(mut file) = fs::OpenOptions::new().append(true).create(true).open(&nodes_file) {
            let _ = writeln!(file, "{id} {addr}").and_then(|()| file.sync_data());
        }
    });
    // Nodes ask who else is there, to find each other while this program is
    // not running.
    let coordinator_stats = shared(CoordinatorStats::default());
    let joined = coordinator_stats.clone();
    let registry = registry.naming(move || joined.lock().unwrap().members.iter().copied().collect());
    // Every node that joins is told where the files are read from.
    let source = source.map(|address| address.to_string());
    // Nodes are told the address, and to ask the origin before they fetch
    // there if the origin keeps count of what the address is sending.
    let registry = Arc::new(match &read_from {
        Some(source) => registry.noting(
            &Note {
                address: source.address.to_string(),
                ask_first: source_rate > 0,
                sign_in: source.sign_in,
                region: source.region.clone(),
            }
            .written(),
        ),
        None => registry,
    });
    // How this program itself reaches nodes "on this host".
    let own_host = match options.listen.ip() {
        ip if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        ip => ip,
    };
    let book = Arc::new(Local::new(registry.clone(), own_host));

    let origin_stats = shared(OriginStats::default());
    // An origin that knows its link is slow tells nodes "busy" once it has
    // 60 ms of sending queued, as in the experiments. With the files at a
    // web address, the link that counts is that address's.
    let uplink = match (&source, options.origin_link) {
        (Some(_), _) => source_rate,
        (None, Some(link)) => link.rate,
        (None, None) => 0,
    };
    let admission = match uplink {
        0 => Admission::default(),
        uplink => Admission { uplink, busy_after: 60 * MILLI },
    };
    let mut origin = Origin::with_store(origin_stats.clone(), admission, Box::new(disk)).allowing(writers.clone(), key);
    if source.is_some() {
        origin = origin.with_blocks_elsewhere(u64::from(options.block_size));
    }
    if !origin.holds_catalog(&head.manifest) {
        let action = if source.is_some() {
            "restore the missing lists from a backup"
        } else {
            "restore the store or start with the original folder to repair it"
        };
        return Err(invalid(format!(
            "{} cannot serve version {} because its catalog, file lists or blocks are missing or invalid. {action}",
            options.store.display(),
            head.version
        )));
    }

    let seed = u64::from_le_bytes(random_seed()?[..8].try_into().expect("eight bytes"));
    let head_file = options.store.join("head");
    let save_to = head_file.clone();
    let history = options.store.clone();
    let coordinator = Coordinator::resume(signer, head, ORIGIN, seed, coordinator_stats.clone())
        .naming_fetchers()
        .allowing(writers.clone())
        .on_commit(Box::new(move |signed, by| match write_whole(&save_to, &signed.encode()) {
            Ok(()) => {
                let made = signed.claimed();
                let who = by.map_or_else(|| "anyone".to_string(), |writer| hex32(&writer.0));
                note_version(&history, made.version, &made.manifest, &who);
                true
            }
            Err(e) => {
                eprintln!("chorusdb: cannot save the new head, so the change is refused: {e}");
                false
            }
        }));
    write_whole(&head_file, &coordinator.head().encode())?;
    // All options, saved state and listener bindings have passed validation.
    if let Some(source) = &read_from {
        let said = options.source.is_some()
            || options.source_mbit.is_some()
            || options.sign_in.is_some()
            || options.region.is_some();
        if said {
            write_whole(&options.store.join("source"), source.written().as_bytes())?;
        }
    }
    // A version made here at the start, from the folder given, is the
    // operator's own.
    if saved != Some(head) {
        note_version(&options.store, head.version, &head.manifest, "operator");
    }

    let origin_setup =
        Setup { id: ORIGIN, listener: origin_listener, book: book.clone(), link: options.origin_link, registry: None };
    let coordinator_setup =
        Setup { id: COORDINATOR, listener: coordinator_listener, book, link: None, registry: Some(registry.clone()) };
    let endpoints =
        vec![tcp::start(Box::new(origin), origin_setup)?, tcp::start(Box::new(coordinator), coordinator_setup)?];
    let watcher = (!options.open).then(|| {
        let stop = Arc::new(AtomicBool::new(false));
        (stop.clone(), follow_writers(options.store.clone(), writers.clone(), stop))
    });
    Ok(Serving {
        coordinator: coordinator_addr,
        origin: origin_addr,
        key,
        head,
        scan,
        origin_stats,
        coordinator_stats,
        registry,
        writers,
        source,
        source_mbit,
        sign_in: read_from.is_some_and(|source| source.sign_in),
        endpoints,
        watcher,
        _store_lock: store_lock,
    })
}

impl Serving {
    /// The address a node on this machine joins at.
    pub fn join_here(&self) -> SocketAddr {
        match self.coordinator.ip() {
            ip if ip.is_unspecified() => SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.coordinator.port()),
            _ => self.coordinator,
        }
    }

    /// Stop both nodes.
    pub fn shutdown(self) {
        drop(self);
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.watcher.take() {
            stop.store(true, Ordering::Relaxed);
            let _ = thread.join();
        }
        for endpoint in self.endpoints.drain(..) {
            endpoint.shutdown();
        }
    }
}
