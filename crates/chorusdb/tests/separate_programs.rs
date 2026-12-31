//! End to end with every piece as its own program, each with its own
//! folder: `chorusdb serve`, `chorusdb node` and `chorusdb publish` are
//! started as separate processes, files are read back through the nodes'
//! HTTP doors and compared byte for byte, and programs are killed and
//! started again along the way.

mod common;

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use chorusdb_core::{Hash, Head, SignedHead, Signer};
use chorusdb_net::registry::Remote;
use chorusdb_net::tcp::{self, Endpoint, Setup};
use chorusdb_net::{HolderEntry, Message, Net, Node, NodeId};
use chorusdb_node::cluster::COORDINATOR;

use common::{content, http, put, send, Folder};

const CHORUSDB: &str = env!("CARGO_BIN_EXE_chorusdb");
/// The program cuts files into blocks of this size.
const MIB: usize = 1 << 20;

/// `command`, without any key to a bucket that whoever runs these tests has.
fn clean(command: &mut Command) -> &mut Command {
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
        command.env_remove(name);
    }
    command
}

/// A running `chorusdb` program. Killed when dropped.
struct Program {
    child: Child,
    /// The `name: value` lines it printed before `ready`.
    facts: HashMap<String, String>,
}

impl Program {
    /// Start `chorusdb` with `args` and wait until it prints `ready`.
    fn start(args: &[&str]) -> Program {
        Program::start_with(args, &[])
    }

    /// The same, with these environment variables set for it.
    fn start_with(args: &[&str], env: &[(&str, &str)]) -> Program {
        let mut child = clean(Command::new(CHORUSDB).args(args))
            .envs(env.iter().copied())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start chorusdb");
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        // Keeps reading after `ready` so the program never blocks on a full pipe.
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
        let mut facts = HashMap::new();
        loop {
            let line = rx.recv_timeout(Duration::from_secs(60)).unwrap_or_else(|_| {
                let _ = child.kill();
                panic!("chorusdb {args:?} never said ready; so far: {facts:?}")
            });
            if line == "ready" {
                break;
            }
            if let Some((name, value)) = line.split_once(": ") {
                facts.insert(name.to_string(), value.to_string());
            }
        }
        Program { child, facts }
    }

    fn fact(&self, name: &str) -> &str {
        self.facts.get(name).unwrap_or_else(|| panic!("the program printed no {name:?}: {:?}", self.facts))
    }

    /// The address of a node's door.
    fn http(&self) -> SocketAddr {
        self.fact("http").parse().unwrap()
    }

    /// Stop it the hard way, as a crash or a pulled plug would.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn path(p: &Path) -> &str {
    p.to_str().unwrap()
}

/// Run `chorusdb <args>` to the end, with no writer's key lying around in
/// a home folder; returns whether it succeeded and what it printed.
fn run(args: &[&str]) -> (bool, String) {
    run_with(args, &[])
}

/// The same, with these environment variables set for it.
fn run_with(args: &[&str], env: &[(&str, &str)]) -> (bool, String) {
    let mut command = Command::new(CHORUSDB);
    let out = clean(command.args(args)).env("HOME", "/nonexistent").envs(env.iter().copied()).output().unwrap();
    (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr))
}

/// What a program printed after `name: `.
fn printed<'a>(output: &'a str, name: &str) -> &'a str {
    let found = output.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(": "));
    found.unwrap_or_else(|| panic!("no {name:?} in {output}"))
}

/// `chorusdb keygen --out <file>`; returns the public key it printed.
fn keygen(file: &Path) -> String {
    let (ok, said) = run(&["keygen", "--out", path(file)]);
    assert!(ok, "{said}");
    printed(&said, "writer key").to_string()
}

/// The writer these tests publish as: where its key is kept, and its
/// public key. Made once, by `chorusdb keygen`.
fn test_writer() -> &'static (PathBuf, String) {
    static WRITER: OnceLock<(PathBuf, String)> = OnceLock::new();
    WRITER.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("chorusdb-test-writer-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("writer.key");
        let key = keygen(&file);
        (file, key)
    })
}

/// `chorusdb serve`, on ports the operating system chooses, taking changes
/// from the writer of these tests: its key is on the store's list before
/// the program starts.
fn serve(folder: Option<&Path>, store: &Path, listen: &str) -> Program {
    let list = store.join("writers");
    if !list.exists() {
        fs::write(&list, format!("{}  the tests\n", test_writer().1)).unwrap();
    }
    let mut args = vec!["serve", "--store", path(store), "--listen", listen];
    if let Some(folder) = folder {
        args.push(path(folder));
    }
    Program::start(&args)
}

/// `chorusdb node` joined to `serving`, with its door on a free port.
fn node(serving: &Program, cache: Option<&Path>) -> Program {
    let mut args = vec!["node", "--join", serving.fact("join"), "--key", serving.fact("key"), "--http", "127.0.0.1:0"];
    if let Some(cache) = cache {
        args.extend(["--cache", path(cache)]);
    }
    Program::start(&args)
}

/// Run `chorusdb <args>` against the swarm `serving` serves, to the end, as
/// the writer of these tests; returns whether it succeeded and what it
/// printed.
fn chorusdb(serving: &Program, args: &[&str]) -> (bool, String) {
    chorusdb_as(serving, Some(&test_writer().0), args)
}

/// The same, signing with the key kept in `writer_key`, or with none.
fn chorusdb_as(serving: &Program, writer_key: Option<&Path>, args: &[&str]) -> (bool, String) {
    let mut all = args.to_vec();
    all.extend(["--join", serving.fact("join"), "--key", serving.fact("key")]);
    if let Some(file) = writer_key {
        all.extend(["--writer-key", path(file)]);
    }
    run(&all)
}

/// `chorusdb publish`; returns whether it succeeded and what it printed.
fn publish(serving: &Program, folder: &Path) -> (bool, String) {
    chorusdb(serving, &["publish", path(folder)])
}

/// A number from a node's status page.
fn status(addr: SocketAddr, line: &str) -> u64 {
    let page = String::from_utf8(http(addr, "GET", "/", &[]).body).unwrap();
    let found = page
        .lines()
        .find_map(|l| l.strip_prefix(line)?.strip_prefix(": "))
        .unwrap_or_else(|| panic!("no {line:?} in {page}"));
    found.parse().unwrap()
}

fn fetched(addr: SocketAddr) -> u64 {
    status(addr, "bytes fetched from other nodes") + status(addr, "bytes fetched from the origin")
}

/// Every file comes back whole through the door at `addr`.
fn assert_serves(addr: SocketAddr, form: &str, files: &[(&str, Vec<u8>)]) {
    for (name, bytes) in files {
        let answer = http(addr, "GET", &format!("{form}{}", name.replace(' ', "%20")), &[]);
        assert_eq!(answer.status, 200, "{form}{name} through {addr}");
        assert!(answer.body == *bytes, "{form}{name} through {addr} differs from the file");
    }
}

fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

fn three_files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("sales/big.parquet", content(1, 5 * MIB + 12_345)),
        ("small.csv", content(2, 700)),
        ("exact.bin", content(3, MIB)),
    ]
}

#[test]
fn separate_programs_serve_every_byte_and_nodes_share_blocks() {
    let files = three_files();
    let data = Folder::new("sp-bytes-data", &files);
    let store = Folder::new("sp-bytes-store", &[]);
    // Every answer of the origin is 40 ms late, as from far away, so that
    // which source a node prefers does not hang on chance.
    let serving = Program::start(&[
        "serve",
        "--store",
        path(&store.0),
        "--listen",
        "127.0.0.1:0",
        "--origin-delay-ms",
        "40",
        path(&data.0),
    ]);
    assert_eq!(serving.fact("version"), "1");
    // The key file is the owner's alone.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(store.0.join("key")).unwrap().permissions().mode() & 0o777, 0o600);
    }

    let first = node(&serving, None);
    assert_serves(first.http(), "/latest/", &files);
    assert_eq!(status(first.http(), "bytes fetched from other nodes"), 0);

    // The second node finds the first through the registry and takes most
    // of its blocks from it.
    let second = node(&serving, None);
    assert_ne!(first.fact("node"), second.fact("node"));
    assert_serves(second.http(), "/v/1/", &files);
    let from_nodes = status(second.http(), "bytes fetched from other nodes");
    assert!(from_nodes >= 4 * MIB as u64, "only {from_nodes} bytes came from the other node");
    assert_eq!(status(second.http(), "blocks that failed their check"), 0);

    // A range across a block edge, through the second node.
    let big = &files[0].1;
    let range = format!("bytes={}-{}", MIB - 10, 2 * MIB + 10);
    let part = http(second.http(), "GET", "/latest/sales/big.parquet", &[("Range", &range)]);
    assert_eq!(part.status, 206);
    assert!(part.body == big[MIB - 10..=2 * MIB + 10]);
}

#[test]
fn killing_a_node_breaks_nothing_and_a_restarted_node_finds_its_cache() {
    let files = three_files();
    let data = Folder::new("sp-kill-data", &files);
    let store = Folder::new("sp-kill-store", &[]);
    let cache = Folder::new("sp-kill-cache", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");

    let kept = node(&serving, Some(&cache.0));
    assert_eq!(kept.fact("cache"), format!("0 blocks found in {}", path(&cache.0)));
    assert_serves(kept.http(), "/latest/", &files);
    let other = node(&serving, None);
    assert_serves(other.http(), "/latest/", &files);

    // The node with the cache folder is killed. The other still answers,
    // and a node that starts now gets everything, whoever it asks.
    kept.kill();
    assert_serves(other.http(), "/latest/", &files);
    let late = node(&serving, None);
    assert_serves(late.http(), "/latest/", &files);
    assert_eq!(status(late.http(), "blocks that failed their check"), 0);

    // Started again on the same folder, it has its blocks and fetches
    // nothing to answer the same requests.
    let again = node(&serving, Some(&cache.0));
    let found: u64 = again.fact("cache").split(' ').next().unwrap().parse().unwrap();
    assert_eq!(found, 8 + 3 + 1, "eight blocks, three lists, one catalog");
    assert_serves(again.http(), "/latest/", &files);
    assert_eq!(fetched(again.http()), 0);
    // And it serves them on: a new node takes blocks from other nodes.
    let newcomer = node(&serving, None);
    assert_serves(newcomer.http(), "/latest/", &files);
    assert!(status(newcomer.http(), "bytes fetched from other nodes") > 0);

    // A block damaged on disk while the node was down is noticed when it
    // is read, fetched again, and never handed to a reader.
    again.kill();
    let mut damaged = 0;
    for sub in fs::read_dir(&cache.0).unwrap() {
        let sub = sub.unwrap().path();
        // (Beside the blocks: `tmp`, and what the node wrote down.)
        if sub.file_name().unwrap().len() != 2 {
            continue;
        }
        for file in fs::read_dir(&sub).unwrap() {
            let file = file.unwrap().path();
            if damaged == 0 && fs::metadata(&file).unwrap().len() == MIB as u64 {
                let mut bytes = fs::read(&file).unwrap();
                bytes[1234] ^= 0xFF;
                fs::write(&file, bytes).unwrap();
                damaged += 1;
            }
        }
    }
    assert_eq!(damaged, 1);
    let third = node(&serving, Some(&cache.0));
    assert_serves(third.http(), "/latest/", &files);
    assert_eq!(status(third.http(), "blocks lost from the cache folder and fetched again"), 1);
    assert_eq!(fetched(third.http()), MIB as u64);
}

#[test]
fn a_change_published_while_nodes_run_reaches_them_and_old_versions_stay() {
    let v1 = three_files();
    let data = Folder::new("sp-change-data", &v1);
    let store = Folder::new("sp-change-store", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let (a, b) = (node(&serving, None), node(&serving, None));
    assert_serves(a.http(), "/latest/", &v1);
    assert_serves(b.http(), "/latest/", &v1);

    // Nothing changed: nothing is sent and the version stays.
    let (ok, said) = publish(&serving, &data.0);
    assert!(ok && said.contains("version 1 is already this folder"), "{said}");

    // One block of the big file changes, one file is added, one removed.
    let mut big = v1[0].1.clone();
    big[3 * MIB + 5] ^= 0xFF;
    let added = content(9, MIB + 17);
    fs::write(data.0.join("sales/big.parquet"), &big).unwrap();
    fs::write(data.0.join("added.bin"), &added).unwrap();
    fs::remove_file(data.0.join("small.csv")).unwrap();
    let v2 = vec![("sales/big.parquet", big), ("added.bin", added), ("exact.bin", v1[2].1.clone())];

    let (ok, said) = publish(&serving, &data.0);
    assert!(ok, "{said}");
    // The changed block, two blocks of the new file, three lists (two
    // new, one changed)... of the version's blobs only these are sent.
    assert!(said.contains("published version 2: sent 6 of 13 blocks"), "{said}");

    for door in [a.http(), b.http()] {
        assert_serves(door, "/latest/", &v2);
        assert_serves(door, "/v/2/", &v2);
        assert_eq!(http(door, "GET", "/latest/small.csv", &[]).status, 404);
        // The old version is still whole, for whoever is in the middle of it.
        assert_serves(door, "/v/1/", &v1);
        assert_eq!(status(door, "current version"), 2);
        assert_eq!(status(door, "blocks that failed their check"), 0);
    }
    // A node that only knew version 1 took just the difference.
    let after_change = fetched(a.http());
    assert!(after_change < (7 + 4) * MIB as u64, "a node fetched {after_change} bytes; the change is about 3 MiB");

    // A key that is not the swarm's: the publisher refuses the answer.
    let wrong = "00".repeat(32);
    let out = Command::new(CHORUSDB)
        .args(["publish", path(&data.0), "--join", serving.fact("join"), "--key", &wrong])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("not signed with the key given"));
}

/// Two free ports next to each other, as `serve` needs when it is to come
/// back at the same address.
fn two_free_ports() -> u16 {
    for _ in 0..50 {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = first.local_addr().unwrap().port();
        if port < u16::MAX && TcpListener::bind(("127.0.0.1", port + 1)).is_ok() {
            return port;
        }
    }
    panic!("no two free ports next to each other");
}

#[test]
fn the_serving_program_comes_back_from_its_store() {
    let v1 = three_files();
    let data = Folder::new("sp-restart-data", &v1);
    let store = Folder::new("sp-restart-store", &[]);
    let listen = format!("127.0.0.1:{}", two_free_ports());

    // Nothing to serve yet and no folder named: it says so and stops.
    let none = Command::new(CHORUSDB).args(["serve", "--store", path(&store.0), "--listen", &listen]).output().unwrap();
    assert!(!none.status.success());
    assert!(String::from_utf8_lossy(&none.stderr).contains("holds no version yet"));

    let serving = serve(Some(&data.0), &store.0, &listen);
    let key = serving.fact("key").to_string();
    let a = node(&serving, None);
    // The node reads one file only, so the rest is still to fetch.
    assert_serves(a.http(), "/latest/", &v1[1..2]);

    // The serving program is killed. What the node holds it still serves,
    // at the version it knows.
    let join = serving.fact("join").to_string();
    serving.kill();
    assert_serves(a.http(), "/v/1/", &v1[1..2]);

    // Back on the same store, without a folder: the same key and version.
    let serving = serve(None, &store.0, &listen);
    assert_eq!(
        (serving.fact("key"), serving.fact("version"), serving.fact("join")),
        (key.as_str(), "1", join.as_str())
    );
    // The node that ran through the outage joins again by itself and
    // fetches what it did not have.
    assert_serves(a.http(), "/latest/", &v1);
    // Ids go on from where they were: a new node is not mistaken for an
    // old one.
    let b = node(&serving, None);
    assert!(b.fact("node").parse::<u32>().unwrap() > a.fact("node").parse::<u32>().unwrap());
    assert_serves(b.http(), "/latest/", &v1);
    wait_for("the second node to take blocks from the first", || {
        status(b.http(), "bytes fetched from other nodes") > 0
    });

    // A change published after the restart is version 2, on both nodes.
    let extra = content(7, 2 * MIB);
    fs::write(data.0.join("extra.bin"), &extra).unwrap();
    let (ok, said) = publish(&serving, &data.0);
    assert!(ok && said.contains("published version 2"), "{said}");
    let mut v2 = v1.clone();
    v2.push(("extra.bin", extra));
    assert_serves(a.http(), "/latest/", &v2);
    assert_serves(b.http(), "/latest/", &v2);

    // Stopped again and started with a folder that has changed meanwhile:
    // that folder becomes version 3.
    serving.kill();
    fs::write(data.0.join("small.csv"), content(8, 900)).unwrap();
    let serving = serve(Some(&data.0), &store.0, &listen);
    assert_eq!(serving.fact("version"), "3");
    v2[1].1 = content(8, 900);
    assert_serves(a.http(), "/latest/", &v2);
    assert_eq!(status(a.http(), "current version"), 3);
    // Started once more with the same folder: nothing new, still 3.
    serving.kill();
    let serving = serve(Some(&data.0), &store.0, &listen);
    assert_eq!(serving.fact("version"), "3");
    assert!(serving.fact("folder").contains("; 0 new blocks"), "{}", serving.fact("folder"));
}

#[test]
fn single_files_are_added_replaced_and_removed_without_the_other_files() {
    let v1 = three_files();
    let data = Folder::new("sp-files-data", &v1);
    let store = Folder::new("sp-files-store", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let door = node(&serving, None);
    let door = door.http();
    assert_serves(door, "/latest/", &v1);

    let (ok, said) = chorusdb(&serving, &["ls"]);
    assert!(ok && said.contains("version 1: 3 files"), "{said}");
    for (name, bytes) in &v1 {
        assert!(said.contains(&format!("{}  {name}\n", bytes.len())), "{name} in {said}");
    }

    // The writer has two files of its own and nothing else of the version.
    let june = content(11, 2 * MIB + 99);
    let small = content(12, 900);
    let mine = Folder::new("sp-files-mine", &[("june.parquet", june.clone()), ("other.csv", small.clone())]);
    let june_file = mine.0.join("june.parquet");

    // A dry run says what would happen, and nothing happens.
    let (ok, said) = chorusdb(&serving, &["add", path(&june_file), "--as", "sales/", "--dry-run"]);
    assert!(ok && said.contains("dry run") && said.contains("Version 2 would follow version 1"), "{said}");
    assert!(said.contains("would be added: sales/june.parquet"), "{said}");
    // Three blocks, the file's list, the new list of files.
    assert!(said.contains("would send 5 of 5 blocks"), "{said}");
    let (_, said) = chorusdb(&serving, &["ls"]);
    assert!(said.contains("version 1: 3 files"), "{said}");
    assert_eq!(http(door, "GET", "/latest/sales/june.parquet", &[]).status, 404);

    // Add: the others stay, the new one is there, the old version is as it was.
    let (ok, said) = chorusdb(&serving, &["add", path(&june_file), "--as", "sales/"]);
    assert!(ok && said.contains("published version 2: sent 5 of 5 blocks"), "{said}");
    assert!(said.contains("added: sales/june.parquet"), "{said}");
    let mut v2 = v1.clone();
    v2.push(("sales/june.parquet", june.clone()));
    assert_serves(door, "/latest/", &v2);
    assert_serves(door, "/v/1/", &v1);
    assert_eq!(http(door, "GET", "/v/1/sales/june.parquet", &[]).status, 404);

    // A path that is taken is not overwritten by `add`.
    let (ok, said) = chorusdb(&serving, &["add", path(&june_file), "--as", "sales/"]);
    assert!(!ok && said.contains("sales/june.parquet is already there") && said.contains("replace"), "{said}");

    // Replace: another file under the same path.
    let (ok, said) = chorusdb(&serving, &["replace", path(&mine.0.join("other.csv")), "--as", "small.csv"]);
    assert!(ok && said.contains("published version 3") && said.contains("replaced: small.csv"), "{said}");
    let mut v3 = v2.clone();
    v3[1].1 = small;
    assert_serves(door, "/latest/", &v3);
    assert_serves(door, "/v/2/", &v2);
    // The same again changes nothing and makes no version.
    let (ok, said) = chorusdb(&serving, &["replace", path(&mine.0.join("other.csv")), "--as", "small.csv"]);
    assert!(ok && said.contains("version 3 is already like that; nothing sent"), "{said}");
    // There must be something to replace.
    let (ok, said) = chorusdb(&serving, &["replace", path(&june_file), "--as", "nope.parquet"]);
    assert!(!ok && said.contains("there is no nope.parquet in the current version"), "{said}");

    // Remove two files at once: one version.
    let (ok, said) = chorusdb(&serving, &["rm", "exact.bin", "sales/june.parquet", "--dry-run"]);
    assert!(ok && said.contains("would be removed: exact.bin") && said.contains("would send 1 of 1 blocks"), "{said}");
    let (ok, said) = chorusdb(&serving, &["rm", "exact.bin", "sales/june.parquet"]);
    assert!(ok && said.contains("published version 4"), "{said}");
    assert!(said.contains("removed: exact.bin") && said.contains("removed: sales/june.parquet"), "{said}");
    assert_serves(door, "/latest/", &v3[..2]);
    assert_eq!(http(door, "GET", "/latest/exact.bin", &[]).status, 404);
    assert_eq!(http(door, "GET", "/latest/sales/june.parquet", &[]).status, 404);
    // Whoever is in the middle of version 3 still has all of it.
    assert_serves(door, "/v/3/", &v3);
    let (ok, said) = chorusdb(&serving, &["rm", "exact.bin"]);
    assert!(!ok && said.contains("there is no exact.bin in the current version"), "{said}");

    // Several files in one command: all of them or none.
    let (ok, said) =
        chorusdb(&serving, &["add", path(&june_file), path(&mine.0.join("other.csv")), "--as", "small.csv"]);
    assert!(!ok && said.contains("names one file"), "{said}");
    let (ok, said) = chorusdb(&serving, &["add", path(&june_file), path(&mine.0.join("other.csv"))]);
    assert!(ok && said.contains("published version 5"), "{said}");
    let (ok, said) = chorusdb(&serving, &["ls"]);
    assert!(ok && said.contains("version 5: 4 files"), "{said}");
    assert_eq!(status(door, "blocks that failed their check"), 0);
}

#[test]
fn writers_at_the_same_moment_each_get_their_own_file_in() {
    const WRITERS: usize = 6;
    // A swarm that starts with no file at all.
    let empty = Folder::new("sp-writers-data", &[]);
    let store = Folder::new("sp-writers-store", &[]);
    let serving = serve(Some(&empty.0), &store.0, "127.0.0.1:0");
    let door = node(&serving, None);
    let door = door.http();

    let names: Vec<String> = (0..WRITERS).map(|i| format!("part-{i}.bin")).collect();
    let files: Vec<(&str, Vec<u8>)> =
        names.iter().enumerate().map(|(i, name)| (name.as_str(), content(20 + i as u64, MIB + 1000 * i))).collect();
    let mine = Folder::new("sp-writers-mine", &files);

    // Each writer has one file and knows nothing of the others.
    let said: Vec<(bool, String)> = thread::scope(|scope| {
        let writers: Vec<_> = names
            .iter()
            .map(|name| {
                let file = mine.0.join(name);
                let serving = &serving;
                scope.spawn(move || chorusdb(serving, &["add", path(&file)]))
            })
            .collect();
        writers.into_iter().map(|writer| writer.join().unwrap()).collect()
    });
    for (ok, said) in &said {
        assert!(*ok && said.contains("published version"), "{said}");
    }
    // One version each, and nobody's file was lost to somebody else's.
    let (ok, listing) = chorusdb(&serving, &["ls"]);
    assert!(ok && listing.contains(&format!("version {}: {WRITERS} files", 1 + WRITERS)), "{listing}");
    assert_serves(door, "/latest/", &files);

    // Two writers put different files in the same place at the same
    // moment. Whichever way it goes, the result is one of the two, whole,
    // and a writer who was refused is told which file it was about.
    let (one, two) = (content(40, 2 * MIB), content(41, 2 * MIB));
    let theirs = Folder::new("sp-writers-clash", &[("one.bin", one.clone()), ("two.bin", two.clone())]);
    let said: Vec<(bool, String)> = thread::scope(|scope| {
        let writers: Vec<_> = ["one.bin", "two.bin"]
            .into_iter()
            .map(|name| {
                let file = theirs.0.join(name);
                let serving = &serving;
                scope.spawn(move || chorusdb(serving, &["replace", path(&file), "--as", "part-0.bin"]))
            })
            .collect();
        writers.into_iter().map(|writer| writer.join().unwrap()).collect()
    });
    assert!(said.iter().any(|(ok, _)| *ok), "{said:?}");
    for (ok, said) in &said {
        assert!(*ok || said.contains("someone else changed part-0.bin meanwhile"), "{said}");
    }
    let now = http(door, "GET", "/latest/part-0.bin", &[]);
    assert_eq!(now.status, 200);
    assert!(now.body == one || now.body == two, "the file is neither of the two that were sent");
    assert_serves(door, "/latest/", &files[1..]);
    assert_eq!(status(door, "blocks that failed their check"), 0);
}

/// Every file under `dir`, however deep.
fn count_files(dir: &Path) -> usize {
    fs::read_dir(dir)
        .map(|entries| {
            entries
                .map(|entry| entry.unwrap().path())
                .map(|path| if path.is_dir() { count_files(&path) } else { 1 })
                .sum()
        })
        .unwrap_or(0)
}

#[test]
fn only_writers_the_operator_allowed_can_change_a_swarm() {
    let v1 = vec![("a.bin", content(60, MIB + 5))];
    let data = Folder::new("sp-allow-data", &v1);
    let store = Folder::new("sp-allow-store", &[]);
    let june = content(61, 2 * MIB + 9);
    let mine = Folder::new("sp-allow-mine", &[("june.bin", june.clone()), ("july.bin", content(62, 900))]);
    let keys = Folder::new("sp-allow-keys", &[]);
    let (june_file, july_file) = (mine.0.join("june.bin"), mine.0.join("july.bin"));
    let port = two_free_ports();
    let listen = format!("127.0.0.1:{port}");

    // Started with no list at all: nobody may change it over the network.
    // The folder given at the start is still published.
    let serving = Program::start(&["serve", "--store", path(&store.0), "--listen", &listen, path(&data.0)]);
    assert_eq!((serving.fact("version"), serving.fact("writers")), ("1", "nobody yet"));
    let reader = node(&serving, None);
    assert_serves(reader.http(), "/latest/", &v1);
    let blocks_at_start = count_files(&store.0.join("blocks"));
    let version = |serving: &Program| {
        let (ok, said) = chorusdb_as(serving, None, &["ls"]);
        assert!(ok, "looking needs no key: {said}");
        said.lines().next().unwrap().to_string()
    };
    assert!(version(&serving).starts_with("version 1: 1 files"));

    // No key: refused, and told what to do.
    let (ok, said) = chorusdb_as(&serving, None, &["add", path(&june_file)]);
    assert!(!ok && said.contains("nothing changed") && said.contains("chorusdb keygen"), "{said}");
    // A dry run needs no key either, and says what would happen.
    let (ok, said) = chorusdb_as(&serving, None, &["add", path(&june_file), "--dry-run"]);
    assert!(ok && said.contains("would be added: june.bin"), "{said}");

    // A key the operator has not allowed: refused, with the line to send them.
    let key_file = keys.0.join("maria.key");
    let key = keygen(&key_file);
    assert_eq!(keygen(&key_file), key, "asking again keeps the key");
    for change in [vec!["add", path(&june_file)], vec!["publish", path(&mine.0)], vec!["rm", "a.bin"]] {
        let (ok, said) = chorusdb_as(&serving, Some(&key_file), &change);
        assert!(!ok && said.contains(&format!("chorusdb allow {key}")), "{change:?}: {said}");
    }
    assert!(version(&serving).starts_with("version 1: 1 files"), "nothing changed");
    assert_eq!(count_files(&store.0.join("blocks")), blocks_at_start, "nothing a stranger sent was kept");

    // The operator allows the key; the running program follows.
    let (ok, said) = run(&["allow", &key, "--name", "maria", "--store", path(&store.0)]);
    assert!(ok && said.contains("allowed") && said.contains("1 writer may"), "{said}");
    let (ok, said) = run(&["writers", "--store", path(&store.0)]);
    assert!(ok && said.contains(&key) && said.contains("maria"), "{said}");
    wait_for("the allowed writer to be let in", || {
        chorusdb_as(&serving, Some(&key_file), &["add", path(&june_file)]).0
    });
    assert!(version(&serving).starts_with("version 2: 2 files"));
    assert_serves(reader.http(), "/latest/", &[("june.bin", june.clone()), ("a.bin", v1[0].1.clone())]);

    // Another key is still a stranger.
    let other_file = keys.0.join("other.key");
    let other = keygen(&other_file);
    assert_ne!(other, key);
    let (ok, said) = chorusdb_as(&serving, Some(&other_file), &["rm", "a.bin"]);
    assert!(!ok && said.contains(&format!("chorusdb allow {other}")), "{said}");

    // Who made which version is written down.
    let history = fs::read_to_string(store.0.join("history")).unwrap();
    let lines: Vec<Vec<&str>> = history.lines().map(|line| line.split(' ').collect()).collect();
    assert_eq!(lines.len(), 2, "{history}");
    assert_eq!((lines[0][0], lines[0][3]), ("1", "operator"));
    assert_eq!((lines[1][0], lines[1][3]), ("2", key.as_str()));

    // Taken off the list: refused again.
    let (ok, said) = run(&["deny", "maria", "--store", path(&store.0)]);
    assert!(ok && said.contains("no longer allowed") && said.contains("nobody may"), "{said}");
    let (ok, _) = run(&["deny", "maria", "--store", path(&store.0)]);
    assert!(!ok, "nobody of that name is left");
    // (Until the running program has read the list again, a change may
    // still get in; each try adds a file under a name of its own.)
    let mut tries = 0;
    wait_for("the writer to be shut out", || {
        tries += 1;
        let place = format!("probe/{tries}.bin");
        let (ok, said) = chorusdb_as(&serving, Some(&key_file), &["add", path(&july_file), "--as", &place]);
        assert!(ok || said.contains("chorusdb allow"), "{said}");
        !ok
    });
    let before = version(&serving);
    let (ok, said) = chorusdb_as(&serving, Some(&key_file), &["add", path(&july_file)]);
    assert!(!ok && said.contains("chorusdb allow"), "{said}");
    assert_eq!(version(&serving), before, "nothing changed");
    let versions: u64 = before.strip_prefix("version ").unwrap().split(':').next().unwrap().parse().unwrap();

    // A list with a line that is not a key stops the start: no guessing.
    serving.kill();
    fs::write(store.0.join("writers"), "not a key\n").unwrap();
    let (ok, said) = run(&["serve", "--store", path(&store.0), "--listen", &listen]);
    assert!(!ok && said.contains("line 1"), "{said}");

    // Served with --open, the same store takes changes from anyone.
    let serving = Program::start(&["serve", "--store", path(&store.0), "--listen", &listen, "--open"]);
    assert_eq!(serving.fact("writers"), "anyone who can reach this address (--open)");
    assert_eq!(serving.fact("version"), versions.to_string());
    let (ok, said) = chorusdb_as(&serving, None, &["add", path(&july_file)]);
    assert!(ok && said.contains(&format!("published version {}", versions + 1)), "{said}");
    let history = fs::read_to_string(store.0.join("history")).unwrap();
    assert!(history.lines().last().unwrap().ends_with(" anyone"), "{history}");
}

/// Anything that can be read from and written to: a connection, as it is
/// or inside TLS.
trait Duplex: std::io::Read + std::io::Write + Send {}
impl<T: std::io::Read + std::io::Write + Send> Duplex for T {}

/// The certificate authority made for these tests (`tests/tls/README.md`),
/// and one that signed nothing: what a program is told to trust, by the
/// name of the file in `SSL_CERT_FILE`.
const AUTHORITY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls/ca.pem");
const ANOTHER_AUTHORITY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls/other-ca.pem");

/// A TLS server's settings: it shows the test certificate for `localhost`.
fn as_localhost() -> std::sync::Arc<rustls::ServerConfig> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let chain = CertificateDer::pem_slice_iter(include_bytes!("tls/server.pem")).collect::<Result<Vec<_>, _>>();
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("tls/server.key")).unwrap();
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain.unwrap(), key)
        .unwrap();
    std::sync::Arc::new(config)
}

/// A web server that already holds files, as a bucket would: it answers
/// requests for a file or a part of one, each 40 ms late (as from far
/// away), and lists what it holds the way S3 does, two names at a time.
/// The bucket is `/lake/`.
struct Web {
    addr: SocketAddr,
    files: std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>>,
    /// Bytes of files sent so far.
    sent: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// If the bucket is private: the id of the key that opens it. Whether a
    /// signature is right is not looked at here (the tests of `sign_in` and
    /// `examples/private/check.py` do that), only whose it says it is.
    opens: std::sync::Arc<std::sync::Mutex<Option<String>>>,
    /// The head of every request so far.
    heads: std::sync::Arc<std::sync::Mutex<String>>,
    /// Whoever asks for bytes from here on in a file is kept waiting.
    stuck_from: std::sync::Arc<std::sync::Mutex<Option<usize>>>,
}

impl Web {
    fn start(files: &[(&str, Vec<u8>)]) -> Web {
        Web::start_as(files, None)
    }

    /// The same server; with `tls`, it speaks only inside TLS, as an
    /// `https://` server does.
    fn start_as(files: &[(&str, Vec<u8>)], tls: Option<std::sync::Arc<rustls::ServerConfig>>) -> Web {
        use std::io::Write;
        use std::sync::atomic::Ordering;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let held = files.iter().map(|(key, bytes)| (key.to_string(), bytes.clone())).collect();
        let files = std::sync::Arc::new(std::sync::Mutex::new(held));
        let sent = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (opens, heads, stuck_from) = Default::default();
        let (shared, count) = (files.clone(), sent.clone());
        let web = Web { addr, files, sent, opens, heads, stuck_from };
        let (opens, heads, stuck_from) = (web.opens.clone(), web.heads.clone(), web.stuck_from.clone());
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let (shared, count) = (shared.clone(), count.clone());
                let (opens, heads, stuck_from) = (opens.clone(), heads.clone(), stuck_from.clone());
                let stream: Box<dyn Duplex> = match &tls {
                    Some(how) => {
                        let session = rustls::ServerConnection::new(how.clone()).unwrap();
                        Box::new(rustls::StreamOwned::new(session, stream))
                    }
                    None => Box::new(stream),
                };
                thread::spawn(move || {
                    let mut input = BufReader::new(stream);
                    loop {
                        let (mut first, mut range, mut signed_by) = (String::new(), None, None);
                        if input.read_line(&mut first).unwrap_or(0) == 0 {
                            return;
                        }
                        heads.lock().unwrap().push_str(&first);
                        loop {
                            let mut line = String::new();
                            if input.read_line(&mut line).unwrap_or(0) == 0 {
                                return;
                            }
                            if line == "\r\n" {
                                break;
                            }
                            heads.lock().unwrap().push_str(&line);
                            if let Some(by) = line.strip_prefix("Authorization: AWS4-HMAC-SHA256 Credential=") {
                                signed_by = by.split('/').next().map(str::to_string);
                            }
                            if let Some(value) = line.strip_prefix("Range: bytes=") {
                                let (a, b) = value.trim().split_once('-').unwrap();
                                range = Some((a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()));
                            }
                        }
                        let target = first.split(' ').nth(1).unwrap_or("");
                        let (path, query) = target.split_once('?').unwrap_or((target, ""));
                        let wanted = opens.lock().unwrap().clone();
                        let answer = if wanted.is_some() && wanted != signed_by {
                            let why = if signed_by.is_some() { "InvalidAccessKeyId" } else { "AccessDenied" };
                            let body = format!("<Error><Code>{why}</Code><Message>no</Message></Error>");
                            format!("HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\n\r\n{body}", body.len())
                                .into_bytes()
                        } else if query.contains("list-type=2") {
                            Web::list(&shared.lock().unwrap(), path, query)
                        } else {
                            thread::sleep(Duration::from_millis(40));
                            let from = range.map_or(0, |(a, _)| a);
                            while stuck_from.lock().unwrap().is_some_and(|stuck| from >= stuck) {
                                thread::sleep(Duration::from_millis(5));
                            }
                            let key = Web::unescape(path.strip_prefix("/lake/").unwrap_or("\n"));
                            let file = shared.lock().unwrap().get(&key).cloned();
                            match (file, range) {
                                (None, _) => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
                                (Some(bytes), Some((a, _))) if a >= bytes.len() => {
                                    b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\n\r\n".to_vec()
                                }
                                (Some(bytes), Some((a, b))) => {
                                    let b = b.min(bytes.len() - 1);
                                    count.fetch_add((b - a + 1) as u64, Ordering::SeqCst);
                                    let mut answer = format!(
                                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\n\
                                         Content-Range: bytes {a}-{b}/{}\r\n\r\n",
                                        b - a + 1,
                                        bytes.len()
                                    )
                                    .into_bytes();
                                    answer.extend_from_slice(&bytes[a..=b]);
                                    answer
                                }
                                (Some(bytes), None) => {
                                    count.fetch_add(bytes.len() as u64, Ordering::SeqCst);
                                    let mut answer =
                                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", bytes.len())
                                            .into_bytes();
                                    answer.extend_from_slice(&bytes);
                                    answer
                                }
                            }
                        };
                        let out = input.get_mut();
                        if out.write_all(&answer).and_then(|()| out.flush()).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        web
    }

    fn unescape(text: &str) -> String {
        let bytes = text.as_bytes();
        let (mut out, mut i) = (Vec::new(), 0);
        while i < bytes.len() {
            if bytes[i] == b'%' {
                out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap());
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(out).unwrap()
    }

    /// The answer to a list request: at most two names, in chunks, as S3
    /// sends it.
    fn list(files: &std::collections::BTreeMap<String, Vec<u8>>, path: &str, query: &str) -> Vec<u8> {
        if path != "/lake/" {
            return b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec();
        }
        let part = |name: &str| {
            query.split('&').find_map(|pair| pair.strip_prefix(name)?.strip_prefix('=')).map(Web::unescape)
        };
        let prefix = part("prefix").unwrap_or_default();
        let after = part("continuation-token").unwrap_or_default();
        let fitting: Vec<(&String, &Vec<u8>)> =
            files.iter().filter(|(key, _)| key.starts_with(&prefix) && **key > after).collect();
        let xml = |text: &str| text.replace('&', "&amp;").replace('<', "&lt;");
        let mut body = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult><Name>lake</Name>");
        body.push_str(&format!("<IsTruncated>{}</IsTruncated>", fitting.len() > 2));
        if fitting.len() > 2 {
            body.push_str(&format!("<NextContinuationToken>{}</NextContinuationToken>", xml(fitting[1].0)));
        }
        for (key, bytes) in fitting.iter().take(2) {
            body.push_str(&format!("<Contents><Key>{}</Key><Size>{}</Size></Contents>", xml(key), bytes.len()));
        }
        body.push_str("</ListBucketResult>");
        let (head, tail) = body.split_at(body.len() / 2);
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nTransfer-Encoding: chunked\r\n\r\n\
             {:x}\r\n{head}\r\n{:x}\r\n{tail}\r\n0\r\n\r\n",
            head.len(),
            tail.len()
        )
        .into_bytes()
    }

    fn sent(&self) -> u64 {
        self.sent.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn put(&self, key: &str, bytes: &[u8]) {
        self.files.lock().unwrap().insert(key.to_string(), bytes.to_vec());
    }
}

#[test]
fn files_left_at_a_web_address_are_indexed_and_read_through_nodes() {
    // What the web server holds: four files of the swarm under tables/,
    // a folder marker, and a file that is not the swarm's business.
    let files: Vec<(&str, Vec<u8>)> = {
        let mut files = three_files();
        files.push(("odd name&=1.bin", content(4, 300)));
        files
    };
    let total: u64 = files.iter().map(|(_, bytes)| bytes.len() as u64).sum();
    let mut held: Vec<(String, Vec<u8>)> =
        files.iter().map(|(path, bytes)| (format!("tables/{path}"), bytes.clone())).collect();
    held.push(("tables/".into(), Vec::new()));
    held.push(("elsewhere/secret.bin".into(), content(5, 500)));
    let held: Vec<(&str, Vec<u8>)> = held.iter().map(|(key, bytes)| (key.as_str(), bytes.clone())).collect();
    let web = Web::start(&held);
    let source = format!("http://{}/lake/tables", web.addr);
    let bucket = format!("http://{}/lake", web.addr);

    let store = Folder::new("sp-web-store", &[]);
    fs::write(store.0.join("writers"), format!("{}  the tests\n", test_writer().1)).unwrap();
    let listen = format!("127.0.0.1:{}", two_free_ports());
    let serve_args = ["serve", "--store", path(&store.0), "--listen", listen.as_str()];
    let serving = Program::start(&[&serve_args[..], &["--source", &source]].concat());
    // It starts with a version that has no files, and says where they are.
    assert_eq!(serving.fact("version"), "1");
    assert!(serving.fact("files are read from").starts_with(&format!("{source}/ ")), "{:?}", serving.facts);
    let first = node(&serving, None);
    assert_eq!(first.fact("files are read from"), format!("{source}/"));
    assert_eq!(http(first.http(), "GET", "/latest/small.csv", &[]).status, 404);

    // A folder cannot be published into such a swarm, nor a file added:
    // the nodes would look for its blocks at the web address.
    let data = Folder::new("sp-web-data", &[("local.bin", content(6, 100))]);
    let (ok, said) = publish(&serving, &data.0);
    assert!(!ok && said.contains("reads its files from") && said.contains("chorusdb index"), "{said}");
    let (ok, said) = chorusdb(&serving, &["add", path(&data.0.join("local.bin"))]);
    assert!(!ok && said.contains("reads its files from"), "{said}");

    // Indexing needs a writer's key like any change, and a dry run sends nothing.
    let (ok, said) = chorusdb_as(&serving, None, &["index", "small.csv"]);
    assert!(!ok && said.contains("no writer key was given"), "{said}");
    let (ok, said) = chorusdb(&serving, &["index", "--all", "--bucket", &bucket, "--dry-run"]);
    assert!(ok && said.contains("dry run") && said.contains("would be added: sales/big.parquet"), "{said}");
    assert!(chorusdb(&serving, &["ls"]).1.contains("version 1: 0 files"));

    // Index everything the address lists. Each file is read once; what is
    // sent to the swarm is four lists and the list of files, and no data.
    let before = web.sent();
    let (ok, said) = chorusdb(&serving, &["index", "--all", "--bucket", &bucket]);
    assert!(ok && said.contains("indexed as version 2: sent 5 lists"), "{said}");
    assert!(said.contains("no file data") && said.contains("added: odd name&=1.bin"), "{said}");
    assert!(!said.contains("secret"), "a file outside the address was indexed: {said}");
    assert_eq!(web.sent() - before, total, "each file was read once");
    let kept: u64 = {
        fn size(dir: &Path) -> u64 {
            fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .fold(0, |sum, p| sum + if p.is_dir() { size(&p) } else { fs::metadata(&p).unwrap().len() })
        }
        size(&store.0.join("blocks"))
    };
    assert!(kept < 10_000, "the store keeps lists only, but holds {kept} bytes");
    // The same again changes nothing.
    let (ok, said) = chorusdb(&serving, &["index", "--all", "--bucket", &bucket]);
    assert!(ok && said.contains("version 2 is already an index of these files"), "{said}");

    // The first node reads every file: the blocks come from the web
    // address, each once, and are the files' bytes.
    let before = web.sent();
    assert_serves(first.http(), "/latest/", &files);
    assert_eq!(web.sent() - before, total, "each block was fetched once");
    assert_eq!(status(first.http(), "bytes fetched from other nodes"), 0);
    assert_eq!(status(first.http(), "bytes fetched from that address (counted with the origin's above)"), total);
    assert!(status(first.http(), "bytes fetched from the origin") > total, "the lists come from the origin");

    // The second node can read them from the first. (How much it takes from
    // which of the two depends on who is faster. So that it does not depend
    // on that here, the address answers nobody meanwhile.)
    let before = web.sent();
    *web.opens.lock().unwrap() = Some("nobody has this key".into());
    let second = node(&serving, None);
    assert_serves(second.http(), "/v/2/", &files);
    *web.opens.lock().unwrap() = None;
    assert!(status(second.http(), "bytes fetched from other nodes") >= total);
    assert_eq!(web.sent(), before);
    assert_eq!(status(second.http(), "bytes fetched from that address (counted with the origin's above)"), 0);
    let range = format!("bytes={}-{}", MIB - 10, 2 * MIB + 10);
    let part = http(second.http(), "GET", "/latest/sales/big.parquet", &[("Range", &range)]);
    assert_eq!(part.status, 206);
    assert!(part.body == files[0].1[MIB - 10..=2 * MIB + 10]);

    // A new file appears at the address and is indexed by name: the others stay.
    let late = content(7, 2 * MIB + 99);
    web.put("tables/late.bin", &late);
    let (ok, said) = chorusdb(&serving, &["index", "late.bin"]);
    assert!(ok && said.contains("indexed as version 3: sent 2 lists") && said.contains("added: late.bin"), "{said}");

    // It changes at the address before anyone has read it, and is not
    // indexed again: its bytes are refused, with the reason, and the node
    // hands out none of them. The other files are not touched by this.
    let mut changed = late.clone();
    changed[MIB + 5] ^= 0xFF;
    web.put("tables/late.bin", &changed);
    let answer = http(first.http(), "GET", "/latest/late.bin", &[("Range", &format!("bytes={}-{}", MIB, MIB + 9))]);
    assert_eq!(answer.status, 503);
    let why = String::from_utf8_lossy(&answer.body).into_owned();
    assert!(why.contains("is not the file that was indexed") && why.contains("chorusdb index"), "{why}");
    assert_eq!(status(first.http(), "blocks that address could not supply"), 1);
    assert_eq!(status(first.http(), "blocks that failed their check"), 0);
    assert_serves(first.http(), "/latest/", &files[1..2]);

    // Indexed again, the file as it is now is the next version, and reads.
    let (ok, said) = chorusdb(&serving, &["index", "late.bin"]);
    assert!(ok && said.contains("indexed as version 4") && said.contains("replaced: late.bin"), "{said}");
    // (A node asks for the current version before it answers a reader.)
    assert_serves(second.http(), "/latest/", &[("late.bin", changed.clone())]);
    assert_serves(first.http(), "/latest/", &[("late.bin", changed.clone())]);
    assert_eq!(status(first.http(), "current version"), 4);

    // A file handed over goes from node to node here too. It lies at no
    // address, and nobody goes looking for it there.
    let asked = web.sent();
    let made = Folder::new("sp-web-made", &[("made.bin", content(9, MIB + 1)), ("again.parquet", files[0].1.clone())]);
    for (name, bytes) in [("made.bin", &content(9, MIB + 1)), ("again.parquet", &files[0].1)] {
        let (ok, said) = hand(&first, &[path(&made.0.join(name))]);
        assert!(ok, "{said}");
        assert!(http(second.http(), "GET", said.trim_end(), &[]).body == *bytes, "{name}");
    }
    assert_eq!(web.sent(), asked);

    // Taking a file out and listing work as in any swarm.
    let (ok, said) = chorusdb(&serving, &["rm", "small.csv"]);
    assert!(ok && said.contains("published version 5") && said.contains("removed: small.csv"), "{said}");
    let (ok, said) = chorusdb(&serving, &["ls"]);
    assert!(ok && said.contains("version 5: 4 files") && !said.contains("small.csv"), "{said}");

    // Started again without the option, the serving side still knows the
    // address, and a node that joins now reads through it.
    serving.kill();
    let serving = Program::start(&serve_args);
    assert_eq!(serving.fact("version"), "5");
    assert!(serving.fact("files are read from").starts_with(&source), "{:?}", serving.facts);
    let third = node(&serving, None);
    assert_serves(third.http(), "/latest/", &[("late.bin", changed.clone()), files[3].clone()]);
    assert_eq!(status(third.http(), "blocks that failed their check"), 0);

    // Told how much the address can send, the serving side keeps count on
    // its behalf, and a node asks it before fetching a block there. A node
    // with nobody beside it is never sent elsewhere: it reads as before.
    serving.kill();
    drop(third);
    let serving = Program::start(&[&serve_args[..], &["--source-mbit", "80"]].concat());
    let says = serving.fact("that address is taken to send 80 megabits a second");
    assert!(says.contains("nodes ask here"), "{:?}", serving.facts);
    assert_eq!(fs::read_to_string(store.0.join("source")).unwrap(), format!("{source}/\nmbit 80\n"));
    // What nodes are told about asking is not mixed into what people are told.
    let (ok, said) = chorusdb(&serving, &["add", path(&data.0.join("local.bin"))]);
    assert!(!ok && said.contains(&format!("reads its files from {source}/ and keeps")), "{said}");
    let fourth = node(&serving, None);
    let before = status(fourth.http(), "bytes fetched from that address (counted with the origin's above)");
    assert_serves(fourth.http(), "/latest/", &[("late.bin", changed.clone()), files[3].clone()]);
    let after = status(fourth.http(), "bytes fetched from that address (counted with the origin's above)");
    assert!(after - before >= changed.len() as u64, "{before} to {after}");
    assert_eq!(status(fourth.http(), "blocks that failed their check"), 0);
    // The store remembers the number too, until it is told 0.
    serving.kill();
    let serving = Program::start(&serve_args);
    assert!(serving.facts.iter().any(|(fact, _)| fact.starts_with("that address is taken to send 80")));
    serving.kill();
    let serving = Program::start(&[&serve_args[..], &["--source-mbit", "0"]].concat());
    assert!(!serving.facts.iter().any(|(fact, _)| fact.starts_with("that address is taken")), "{:?}", serving.facts);
    assert_eq!(fs::read_to_string(store.0.join("source")).unwrap(), format!("{source}/\n"));
    drop(serving);

    // An address that cannot be read is refused at the start, with the reason.
    let other = Folder::new("sp-web-other", &[]);
    for (address, says) in
        [("s3://bucket/data/", "must start with http:// or https://"), ("https://user:pw@host/data/", "user name")]
    {
        let (ok, said) = run(&["serve", "--store", path(&other.0), "--listen", "127.0.0.1:0", "--source", address]);
        assert!(!ok && said.contains(says), "{address}: {said}");
    }
}

#[test]
fn a_private_bucket_is_read_by_machines_that_have_a_key_and_no_key_leaves_them() {
    const SECRET: &str = "keep-this-on-your-machine";
    let files = three_files();
    let held: Vec<(String, Vec<u8>)> =
        files.iter().map(|(path, bytes)| (format!("tables/{path}"), bytes.clone())).collect();
    let held: Vec<(&str, Vec<u8>)> = held.iter().map(|(key, bytes)| (key.as_str(), bytes.clone())).collect();
    let web = Web::start(&held);
    *web.opens.lock().unwrap() = Some("first-key".into());
    let (source, bucket) = (format!("http://{}/lake/tables/", web.addr), format!("http://{}/lake", web.addr));

    // The serving side needs no key: it says that one is needed.
    let store = Folder::new("sp-private-store", &[]);
    fs::write(store.0.join("writers"), format!("{}  the tests\n", test_writer().1)).unwrap();
    let serve = ["serve", "--store", path(&store.0), "--listen", "127.0.0.1:0", "--source", &source, "--sign-in"];
    let serving = Program::start(&[&serve[..], &["--region", "eu-west-1"]].concat());
    assert!(serving.fact("that address is a private bucket").contains("a key of its own"), "{:?}", serving.facts);
    let join = ["--join", serving.fact("join"), "--key", serving.fact("key")];
    let index = [&["index", "--all", "--bucket", &bucket, "--writer-key", path(&test_writer().0)], &join[..]].concat();
    let index_signed = [&index[..], &["--sign-in"]].concat();
    let node = [&["node", "--http", "127.0.0.1:0"], &join[..]].concat();
    let node_signed = [&node[..], &["--sign-in"]].concat();

    // This machine's key is used only if the person at it says so, and
    // what is missing is said before anything is asked of the bucket.
    let by_env = [("AWS_ACCESS_KEY_ID", "first-key"), ("AWS_SECRET_ACCESS_KEY", SECRET)];
    for command in [&index, &node] {
        let (ok, said) = run_with(command, &by_env);
        assert!(!ok && said.contains("private bucket") && said.contains("--sign-in"), "{said}");
    }
    for command in [&index_signed, &node_signed] {
        let (ok, said) = run(command);
        assert!(!ok && said.contains("no key to sign in with") && said.contains("AWS_ACCESS_KEY_ID"), "{said}");
    }
    assert_eq!(*web.heads.lock().unwrap(), "");
    let (ok, said) = run_with(&index_signed, &[("AWS_ACCESS_KEY_ID", "another"), by_env[1]]);
    assert!(!ok && said.contains("does not know this machine's key") && !said.contains("Name the files"), "{said}");

    // With the right key the files are indexed and read.
    let (ok, said) = run_with(&index_signed, &by_env);
    assert!(ok && said.contains("indexed as version 2"), "{said}");
    let keys = Folder::new("sp-private-keys", &[]);
    let key_file = keys.0.join("credentials");
    let write_key = |id: &str| {
        let text = format!("[default]\naws_access_key_id = {id}\naws_secret_access_key = {SECRET}\n");
        fs::write(&key_file, text).unwrap();
    };
    write_key("first-key");
    let by_file = [("AWS_SHARED_CREDENTIALS_FILE", path(&key_file))];
    let first = Program::start_with(&node_signed, &by_file);
    assert!(first.fact("signing in with the key from").contains(path(&key_file)), "{:?}", first.facts);
    assert_serves(first.http(), "/latest/", &files);
    // A node to which the bucket gives nothing, because it does not know its
    // key, reads them all the same: from the first node.
    let sent = web.sent();
    let second = Program::start_with(&node_signed, &[("AWS_ACCESS_KEY_ID", "third-key"), by_env[1]]);
    assert_eq!(second.fact("signing in with the key from"), "the environment");
    assert_serves(second.http(), "/latest/", &files);
    let total: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
    assert!(status(second.http(), "bytes fetched from other nodes") >= total as u64);
    assert_eq!(web.sent(), sent);

    // The bucket's owner takes the key back. A node keeps what it has and
    // says why it cannot read on; a new key put in the file is used by the
    // running node.
    web.put("tables/late.bin", &content(8, MIB));
    let named = [&["index", "late.bin", "--sign-in", "--writer-key", path(&test_writer().0)], &join[..]].concat();
    let (ok, said) = run_with(&named, &by_env);
    assert!(ok && said.contains("indexed as version 3"), "{said}");
    *web.opens.lock().unwrap() = Some("second-key".into());
    let answer = http(first.http(), "GET", "/latest/late.bin", &[]);
    let why = String::from_utf8_lossy(&answer.body).into_owned();
    assert!(answer.status == 503 && why.contains("does not know this machine's key"), "{} {why}", answer.status);
    assert_serves(first.http(), "/latest/", &files);
    write_key("second-key");
    assert_serves(first.http(), "/latest/", &[("late.bin", content(8, MIB))]);

    // Every request was signed, for the region the swarm named, and the
    // secret is in none of them, nor in anything the swarm keeps or shows.
    let heads = web.heads.lock().unwrap().clone();
    let count = |what: &str| heads.matches(what).count();
    assert!(count("GET ") > 10);
    assert_eq!(count("GET "), count("/eu-west-1/s3/aws4_request,"), "{heads}");
    let page = String::from_utf8(http(first.http(), "GET", "/", &[]).body).unwrap();
    let kept = fs::read_to_string(store.0.join("source")).unwrap();
    assert_eq!(kept, format!("{source}\nsign in\nregion eu-west-1\n"));
    for text in [heads, page, kept, format!("{:?} {:?}", serving.facts, first.facts)] {
        assert!(!text.contains(SECRET), "{text}");
    }
}

#[test]
fn files_at_an_https_address_are_read_from_a_server_that_shows_a_trusted_certificate() {
    let files = three_files();
    let total: u64 = files.iter().map(|(_, bytes)| bytes.len() as u64).sum();
    let held: Vec<(String, Vec<u8>)> =
        files.iter().map(|(path, bytes)| (format!("tables/{path}"), bytes.clone())).collect();
    let held: Vec<(&str, Vec<u8>)> = held.iter().map(|(key, bytes)| (key.as_str(), bytes.clone())).collect();
    // The server shows a certificate for the name `localhost`, signed by
    // the authority made for these tests.
    let web = Web::start_as(&held, Some(as_localhost()));
    let source = format!("https://localhost:{}/lake/tables", web.addr.port());
    let bucket = format!("https://localhost:{}/lake", web.addr.port());
    // What a program trusts is what its machine trusts, or the file named here.
    let trusting = [("SSL_CERT_FILE", AUTHORITY)];
    let not_trusting = [("SSL_CERT_FILE", ANOTHER_AUTHORITY)];

    let store = Folder::new("sp-tls-store", &[]);
    fs::write(store.0.join("writers"), format!("{}  the tests\n", test_writer().1)).unwrap();
    let listen = format!("127.0.0.1:{}", two_free_ports());
    let serving = Program::start(&["serve", "--store", path(&store.0), "--listen", &listen, "--source", &source]);
    assert!(serving.fact("files are read from").starts_with(&format!("{source}/ ")), "{:?}", serving.facts);
    let join = [serving.fact("join"), serving.fact("key")];
    let index = ["index", "--all", "--bucket", &bucket, "--join", join[0], "--key", join[1]];
    let index = [&index[..], &["--writer-key", path(&test_writer().0)]].concat();
    let node = ["node", "--join", join[0], "--key", join[1], "--http", "127.0.0.1:0"];

    // Indexing from a machine that does not trust the server's certificate
    // is refused with the reason, before a byte of a file is read.
    let (ok, said) = run_with(&index, &not_trusting);
    assert!(!ok && said.contains("not signed by an authority this machine trusts"), "{said}");
    // The same under the address 127.0.0.1: the certificate is for another name.
    let by_number = [format!("https://{}/lake/tables", web.addr), format!("https://{}/lake", web.addr)];
    let (ok, said) = run_with(
        &["index", "--all", "--source", &by_number[0], "--bucket", &by_number[1], "--join", join[0], "--key", join[1]],
        &trusting,
    );
    assert!(!ok && said.contains("not for the name 127.0.0.1"), "{said}");
    assert_eq!(web.sent(), 0);

    // From one that does, every file is read once and indexed.
    let (ok, said) = run_with(&index, &trusting);
    assert!(ok && said.contains("indexed as version 2: sent 4 lists"), "{said}");
    assert_eq!(web.sent(), total, "each file was read once");

    // A node on a machine that does not trust the certificate fetches
    // nothing there, and says why.
    let wary = Program::start_with(&node, &not_trusting);
    assert_eq!(wary.fact("files are read from"), format!("{source}/"));
    let answer = http(wary.http(), "GET", "/latest/small.csv", &[]);
    assert_eq!(answer.status, 503);
    let why = String::from_utf8_lossy(&answer.body).into_owned();
    assert!(why.contains("not signed by an authority this machine trusts"), "{why}");
    assert_eq!(status(wary.http(), "bytes fetched from that address (counted with the origin's above)"), 0);
    assert_eq!(web.sent(), total);

    // A node on a machine that does reads every file through TLS: each
    // block once, checked against its name like any other.
    let first = Program::start_with(&node, &trusting);
    assert_serves(first.http(), "/latest/", &files);
    assert_eq!(web.sent(), 2 * total, "each block was fetched once");
    assert_eq!(status(first.http(), "bytes fetched from that address (counted with the origin's above)"), total);
    assert_eq!(status(first.http(), "blocks that address could not supply"), 0);
    assert_eq!(status(first.http(), "blocks that failed their check"), 0);

    // The wary node can now read too: from the other node, whose blocks
    // it checks against their names. It still fetches nothing at the address.
    assert_serves(wary.http(), "/latest/", &files[1..]);
    assert_eq!(status(wary.http(), "bytes fetched from that address (counted with the origin's above)"), 0);
    assert_eq!(status(wary.http(), "blocks that failed their check"), 0);
    assert_eq!(web.sent(), 2 * total);
}

#[test]
fn a_repeat_publish_restores_a_lost_block_without_advancing_the_version() {
    let files = [("data.bin", b"recover this".to_vec())];
    let data = Folder::new("sp-repair-data", &files);
    let store = Folder::new("sp-repair-store", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let name = chorusdb_core::Hash::of(&files[0].1).to_string();
    let block = store.0.join("blocks").join(&name[..2]).join(name);
    fs::remove_file(&block).unwrap();

    let (ok, said) = chorusdb(&serving, &["publish", path(&data.0), "--dry-run"]);
    assert!(ok && said.contains("would restore 1 of 3 blocks"), "{said}");
    assert!(!block.exists());
    let (ok, said) = publish(&serving, &data.0);
    assert!(ok && said.contains("version 1 unchanged, restored 1 of 3 blocks"), "{said}");
    assert_eq!(fs::read(&block).unwrap(), files[0].1);
    let reader = node(&serving, None);
    assert_serves(reader.http(), "/latest/", &files);
    assert_eq!(status(reader.http(), "current version"), 1);
}

/// `chorusdb hand <args>` to the node with its door at `node`.
fn hand(node: &Program, args: &[&str]) -> (bool, String) {
    let door = node.http().to_string();
    run(&[&["hand"], args, &["--node", &door]].concat())
}

#[test]
fn a_file_handed_over_is_read_on_other_nodes_and_is_in_no_version() {
    let data = Folder::new("sp-hand-data", &[("first.csv", content(1, 900))]);
    let store = Folder::new("sp-hand-store", &[]);
    let made =
        [("result.parquet", content(70, 3 * MIB + 77)), ("two words+é.bin", content(71, 5000)), ("none", vec![])];
    let out = Folder::new("sp-hand-out", &made);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let blocks = store.0.join("blocks");
    let stored = count_files(&blocks);
    let (maker, neighbour, third) = (node(&serving, None), node(&serving, None), node(&serving, None));

    // One address for each file, in the order given.
    let files: Vec<PathBuf> = made.iter().map(|(name, _)| out.0.join(name)).collect();
    let (ok, said) = hand(&maker, &files.iter().map(|file| path(file)).collect::<Vec<_>>());
    assert!(ok, "{said}");
    let addresses: Vec<&str> = said.lines().collect();
    assert_eq!(addresses.len(), 3, "{said}");
    assert!(addresses[1].ends_with("/two%20words%2B%C3%A9.bin"), "{said}");
    for (address, (_, bytes)) in addresses.iter().zip(&made) {
        let answer = http(neighbour.http(), "GET", address, &[]);
        assert_eq!(answer.status, 200, "{address}");
        assert!(answer.body == *bytes, "{address} is not the file");
    }
    // Every byte came from the maker's node; none is at the origin.
    assert_eq!(status(neighbour.http(), "bytes fetched from the origin"), 0);
    assert!(stored > 0);
    assert_eq!(count_files(&blocks), stored);
    assert_eq!(status(maker.http(), "files handed over on this machine"), 3);

    // It reads like any file: parts, a tag, a question about its size.
    let (big, bytes) = (addresses[0], &made[0].1);
    let range = format!("bytes={}-{}", MIB - 5, MIB + 5);
    let part = http(neighbour.http(), "GET", big, &[("Range", &range)]);
    assert_eq!((part.status, &part.body[..]), (206, &bytes[MIB - 5..=MIB + 5]));
    let tag = part.header("etag").unwrap().to_string();
    assert!(big.contains(tag.trim_matches('"')), "{tag} {big}");
    assert_eq!(http(neighbour.http(), "GET", big, &[("If-Match", &tag)]).status, 200);
    assert_eq!(http(neighbour.http(), "GET", big, &[("If-Match", &format!("\"{}\"", "0".repeat(64)))]).status, 412);
    let size = http(neighbour.http(), "HEAD", big, &[]);
    assert_eq!((size.status, size.header("content-length")), (200, Some(&*bytes.len().to_string())));

    // It is in no version, and the hash is what counts, not the name.
    let listed = String::from_utf8(http(neighbour.http(), "GET", "/latest/", &[]).body).unwrap();
    assert!(listed.contains("first.csv") && !listed.contains("result"), "{listed}");
    let bare = big.rsplit_once('/').unwrap().0;
    assert!(http(neighbour.http(), "GET", &format!("{bare}/called-otherwise"), &[]).body == *bytes);
    assert!(http(neighbour.http(), "GET", bare, &[]).body == *bytes);

    // The maker's node is gone: whoever has read the file passes it on.
    maker.kill();
    assert!(http(third.http(), "GET", big, &[]).body == *bytes);
    // Nobody is left who has it: that is said, and soon.
    neighbour.kill();
    third.kill();
    let late = node(&serving, None);
    let began = Instant::now();
    let answer = http(late.http(), "GET", big, &[]);
    assert_eq!(answer.status, 404);
    assert!(String::from_utf8_lossy(&answer.body).contains("no node that can be reached has this file"));
    assert!(began.elapsed() < Duration::from_secs(20), "{:?}", began.elapsed());

    // Handed over again it has the same address, and `--as` names it.
    let (ok, said) = hand(&late, &[path(&files[0]), "--as", "june/a.parquet"]);
    assert_eq!((ok, said.trim_end()), (true, &*format!("{bare}/june/a.parquet")));
    assert!(http(late.http(), "GET", big, &[]).body == *bytes);
    // A node with a cache folder still has what it was handed after a restart.
    let kept = Folder::new("sp-hand-cache", &[]);
    let with_folder = node(&serving, Some(&kept.0));
    let (ok, said) = hand(&with_folder, &[path(&files[1])]);
    assert!(ok, "{said}");
    with_folder.kill();
    assert_eq!(http(late.http(), "GET", said.trim_end(), &[]).status, 404);
    let _with_folder = node(&serving, Some(&kept.0));
    // (It is ready a moment before the coordinator has heard what it holds.)
    wait_for("the file on the restarted node", || http(late.http(), "GET", said.trim_end(), &[]).body == made[1].1);
    // Nothing that is not a file's hash is taken for one.
    let block = chorusdb::hex32(chorusdb_core::Hash::of(&bytes[..MIB]).as_bytes());
    for wrong in
        [format!("/file/{block}/x"), format!("/file/{}/x", "0".repeat(64)), "/file/abc/x".into(), "/file/".into()]
    {
        assert_eq!(http(late.http(), "GET", &wrong, &[]).status, 404, "{wrong}");
    }
}

#[test]
fn a_node_takes_only_what_it_should_and_only_from_its_own_machine() {
    let data = Folder::new("sp-take-data", &[("first.csv", content(1, 900))]);
    let store = Folder::new("sp-take-store", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let swarm = ["node", "--join", serving.fact("join"), "--key", serving.fact("key")];
    let door = Program::start(&[&swarm[..], &["--http", "0.0.0.0:0", "--cache-mb", "4"]].concat());
    let port = door.http().port();
    let here = SocketAddr::from(([127, 0, 0, 1], port));
    let took = |what: &str| status(here, &format!("{what} handed over on this machine"));
    let host = here.to_string();

    let bytes = content(80, 3000);
    let (len, hash) = (bytes.len().to_string(), chorusdb::hex32(chorusdb_core::Hash::of(&bytes).as_bytes()));
    let refused = |target: &str, headers: &[(&str, &str)], body: &[u8], status: u16| {
        let answer = send(here, "PUT", target, headers, body);
        assert_eq!(answer.status, status, "{target} {headers:?}: {}", String::from_utf8_lossy(&answer.body));
    };
    let fine = [("Host", &*host), ("Content-Length", &*len)];
    // A web page whose host name leads to this machine.
    refused("/hand/a", &[("Host", "page.example:7979"), fine[1]], &bytes, 403);
    refused(&format!("/block/{hash}"), &[("Host", "page.example"), fine[1]], &bytes, 403);
    // The length is not known, or is too much (half of 4 MiB is the most).
    refused("/hand/a", &fine[..1], &[], 411);
    refused("/hand/a", &[fine[0], ("Transfer-Encoding", "chunked")], b"1\r\na\r\n0\r\n\r\n", 411);
    let much = content(81, 2 * MIB + 1);
    refused("/hand/a", &[fine[0], ("Content-Length", &much.len().to_string())], &much, 413);
    // Not a place, a name or a hash.
    refused("/latest/first.csv", &fine, &bytes, 404);
    refused("/block/abc", &fine, &bytes, 404);
    refused("/hand/", &fine, &bytes, 400);
    refused("/hand/../key", &fine, &bytes, 400);
    // A block that is not what its name says, and bodies that end early.
    refused(&format!("/block/{}", "0".repeat(64)), &fine, &bytes, 400);
    refused(&format!("/block/{hash}"), &fine, &bytes[..2999], 400);
    refused("/hand/a", &fine, &bytes[..2999], 400);
    assert_eq!(http(here, "POST", "/hand/a", &[("Content-Length", "0")]).status, 405);
    assert_eq!(http(here, "OPTIONS", "/hand/a", &[]).status, 405);
    assert_eq!((took("files"), took("bytes")), (0, 0));

    // By another address of this machine: it is still this machine.
    let mut before = (0, 0);
    let outward =
        std::net::UdpSocket::bind("0.0.0.0:0").and_then(|s| s.connect("192.0.2.1:9").and_then(|_| s.local_addr()));
    if let Some(ip) = outward.ok().map(|a| a.ip()).filter(|ip| !ip.is_loopback() && !ip.is_unspecified()) {
        // (That a sender on another machine is refused is in python/check.py,
        // which can choose the address it sends from.)
        let there = SocketAddr::new(ip, port);
        assert_eq!(put(there, "/hand/a", &bytes).status, 201);
        assert_eq!(http(there, "GET", "/latest/first.csv", &[]).status, 200);
        before = (1, bytes.len() as u64);
    }

    // As much as it takes, from a sender that waits to be asked for it.
    let full = content(82, 2 * MIB);
    let mut stream = std::net::TcpStream::connect(here).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let head = format!(
        "PUT /hand/full HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
        full.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    let mut go_on = [0u8; 25];
    stream.read_exact(&mut go_on).unwrap();
    assert_eq!(&go_on, b"HTTP/1.1 100 Continue\r\n\r\n");
    stream.write_all(&full).unwrap();
    // The connection can be used again after it.
    stream.write_all(format!("GET /version HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n").as_bytes()).unwrap();
    let mut said = String::new();
    stream.read_to_string(&mut said).unwrap();
    assert!(said.starts_with("HTTP/1.1 201 Created") && said.contains("HTTP/1.1 200 OK"), "{said}");
    let address = said.lines().find_map(|line| line.strip_prefix("Location: ")).unwrap();
    assert!(http(here, "GET", address, &[]).body == full);
    assert_eq!((took("files"), took("bytes")), (before.0 + 1, before.1 + 2 * MIB as u64));

    // A node that does not share takes nothing: nobody could read it there.
    let alone = Program::start(&[&swarm[..], &["--http", "127.0.0.1:0", "--no-sharing"]].concat());
    assert_eq!(put(alone.http(), "/hand/a", &bytes).status, 409);
    let file = Folder::new("sp-take-out", &[("a.bin", bytes.clone()), ("much.bin", much)]);
    let (ok, said) = hand(&alone, &[path(&file.0.join("a.bin"))]);
    assert!(!ok && said.contains("--no-sharing"), "{said}");
    let (ok, said) = hand(&door, &[path(&file.0.join("much.bin"))]);
    assert!(!ok && said.contains("2097153 bytes") && said.contains("--cache-mb"), "{said}");
    // Two files that fit one by one, but would drive each other out: neither.
    let pair = Folder::new("sp-take-pair", &[("a", content(83, 2 * MIB - 5)), ("b", content(84, 6))]);
    let before = (took("files"), took("bytes"));
    let (ok, said) = hand(&door, &[path(&pair.0.join("a")), path(&pair.0.join("b"))]);
    assert!(!ok && said.contains("2097153 bytes together") && !said.contains("/file/"), "{said}");
    assert_eq!((took("files"), took("bytes")), before);
    // Nor does the program hand over what is in a store: its key is there.
    let (ok, said) = hand(&door, &[path(&store.0.join("key"))]);
    assert!(!ok && said.contains("store"), "{said}");

    // The main system is gone, and there is nobody to tell. The file is
    // taken all the same: other nodes ask this one.
    serving.kill();
    let (ok, said) = hand(&door, &[path(&file.0.join("a.bin"))]);
    assert!(ok && said.ends_with("/a.bin\n"), "{said}");
}

/// The answer to a request, and how long it took.
fn timed(node: &Program, target: &str) -> (common::Answer, Duration) {
    let began = Instant::now();
    (http(node.http(), "GET", target, &[]), began.elapsed())
}

/// The version an answer goes by that nobody could confirm.
fn unconfirmed(answer: &common::Answer) -> Option<&str> {
    answer.header("chorusdb-unconfirmed")
}

/// The first line of a refusal.
fn words(answer: &common::Answer) -> String {
    String::from_utf8_lossy(&answer.body).into_owned()
}

#[test]
fn without_the_main_system_nodes_read_from_each_other_even_after_a_restart() {
    let mut files = three_files();
    files.push(("nobody.bin", content(90, MIB + 1)));
    let data = Folder::new("sp-alone-data", &files);
    let store = Folder::new("sp-alone-store", &[]);
    let listen = format!("127.0.0.1:{}", two_free_ports());
    let serving = serve(Some(&data.0), &store.0, &listen);
    let (join, key) = (serving.fact("join").to_string(), serving.fact("key").to_string());
    let caches: Vec<Folder> = (0..4).map(|i| Folder::new(&format!("sp-alone-cache-{i}"), &[])).collect();
    let start = |i: usize, more: &[&str]| {
        let args = ["node", "--join", &join, "--key", &key, "--http", "127.0.0.1:0", "--cache", path(&caches[i].0)];
        Program::start(&[&args[..], more].concat())
    };
    let start_three = || [start(0, &[]), start(1, &["--keep-reading"]), start(2, &["--keep-reading"])];
    let [plain, one, two] = start_three();
    assert_serves(plain.http(), "/latest/", &files[..1]);
    assert_serves(one.http(), "/latest/", &files[1..3]);
    let (answer, _) = timed(&one, "/latest/small.csv");
    assert_eq!(unconfirmed(&answer), None);
    // (Each node has the list of files of the newest version a moment after
    // it joins, whether anybody reads there or not. The third reads nothing.)
    wait_for("the third node to be ready", || files_named(&caches[2].0, "heads") == 1 && blocks_in(&caches[2].0) == 1);
    wait_for("all to have written down who is there", || {
        (0..3).all(|i| fs::read_to_string(caches[i].0.join("swarm")).is_ok_and(|s| s.matches("\nnode ").count() == 4))
    });

    serving.kill();
    let check = |plain: &Program, one: &Program, two: &Program| {
        // A version asked for by its number is read as ever.
        assert_serves(plain.http(), "/v/1/", &files[..3]);
        // Which one is the newest, only the main system can say. A node
        // says that, and what it can do, or goes by what it knows.
        let (answer, took) = timed(plain, "/latest/small.csv");
        assert_eq!(answer.status, 503);
        assert!(words(&answer).contains("Version 1 can still be read, under /v/1/"), "{}", words(&answer));
        assert!(took < Duration::from_secs(4), "{took:?}");
        for node in [two, one] {
            let (answer, took) = timed(node, "/latest/sales/big.parquet");
            assert!((answer.status, &answer.body) == (200, &files[0].1), "{}", answer.status);
            assert_eq!(unconfirmed(&answer), Some("1"));
            assert!(took < Duration::from_secs(4), "{took:?}");
            let (answer, _) = timed(node, "/latest/");
            assert!(words(&answer).contains("nobody.bin") && unconfirmed(&answer) == Some("1"));
            let (answer, _) = timed(node, "/version");
            assert_eq!((&*words(&answer), unconfirmed(&answer)), ("1\n", Some("1")));
            // Perhaps there is such a file by now.
            let (answer, _) = timed(node, "/latest/new.bin");
            assert_eq!((answer.status, unconfirmed(&answer)), (404, Some("1")));
            let other = [("If-Match", "\"0000000000000000000000000000000000000000000000000000000000000000\"")];
            let answer = http(node.http(), "GET", "/latest/small.csv", &other);
            assert_eq!((answer.status, unconfirmed(&answer)), (412, Some("1")));
        }
        // Nobody has read this one: that is said, and soon.
        let (answer, took) = timed(two, "/latest/nobody.bin");
        assert_eq!(answer.status, 503);
        assert!(words(&answer).contains("the main system cannot be reached, and none of the 2"), "{}", words(&answer));
        assert!(took < Duration::from_secs(4), "{took:?}");
        let (answer, _) = timed(two, &format!("/file/{}/x", "0".repeat(64)));
        assert_eq!(answer.status, 503, "{}", words(&answer));
        assert_eq!(status(two.http(), "blocks that failed their check"), 0);
    };
    check(&plain, &one, &two);

    // A file made now is handed over and read on another node.
    let made = content(91, 2 * MIB + 9);
    let out = Folder::new("sp-alone-out", &[("made.bin", made.clone())]);
    let (ok, handed) = hand(&plain, &[path(&out.0.join("made.bin"))]);
    assert!(ok, "{handed}");
    let handed = handed.trim_end();
    assert!(timed(&two, handed).0.body == made);

    // Every node is stopped and started again. The main system is still out.
    for node in [plain, one, two] {
        node.kill();
    }
    let [plain, one, two] = start_three();
    for node in [&plain, &one, &two] {
        let said = node.fact("main system");
        assert!(said.contains("cannot be reached") && said.contains("with version 1 and 2 other nodes"), "{said}");
    }
    check(&plain, &one, &two);
    assert!(timed(&one, handed).0.body == made);
    // A node that was never in this swarm has nothing to start from, and one
    // that was in another swarm must not take that for this one.
    let empty = path(&caches[3].0);
    for (key, cache) in [(&*key, empty), (&*test_writer().1, path(&caches[0].0))] {
        let (ok, said) = run(&["node", "--join", &join, "--key", key, "--http", "127.0.0.1:0", "--cache", cache]);
        assert!(!ok && said.contains("cannot reach the main system at") && said.contains("joined once"), "{said}");
    }

    // The main system is back, with a newer version. Nobody is told.
    files[1].1 = content(92, 800);
    fs::write(data.0.join("small.csv"), &files[1].1).unwrap();
    let serving = serve(Some(&data.0), &store.0, &listen);
    assert_eq!(serving.fact("version"), "2");
    for node in [&plain, &one, &two] {
        wait_for("the newer version", || {
            let answer = timed(node, "/latest/small.csv").0;
            answer.status == 200 && unconfirmed(&answer).is_none() && answer.body == files[1].1
        });
        assert_serves(node.http(), "/latest/", &files);
        assert_eq!(status(node.http(), "current version"), 2);
    }
    // It has been told what the nodes hold: a new one finds the file that
    // was handed over meanwhile.
    let late = start(3, &[]);
    assert!(timed(&late, handed).0.body == made);
}

#[test]
fn a_main_system_that_comes_back_elsewhere_or_without_its_list_of_nodes_is_found() {
    let files = three_files();
    let data = Folder::new("sp-moved-data", &files);
    let store = Folder::new("sp-moved-store", &[]);
    let [before, after] = [(); 2].map(|()| format!("127.0.0.1:{}", two_free_ports()));
    let serving = serve(Some(&data.0), &store.0, &before);
    let key = serving.fact("key").to_string();
    let caches: Vec<Folder> = (0..2).map(|i| Folder::new(&format!("sp-moved-cache-{i}"), &[])).collect();
    let start = |i: usize, join: &str| {
        Program::start(&["node", "--join", join, "--key", &key, "--http", "127.0.0.1:0", "--cache", path(&caches[i].0)])
    };
    let latest = |node: &Program| timed(node, "/latest/small.csv").0.status;
    let nodes = [start(0, &before), start(1, &before)];
    for (i, node) in nodes.iter().enumerate() {
        assert_serves(node.http(), "/latest/", &files);
        let swarm = caches[i].0.join("swarm");
        wait_for("it to be written down", || {
            fs::read_to_string(&swarm).is_ok_and(|s| s.matches("\nnode ").count() == 3)
        });
    }

    // Its power failed before the list of nodes was on the disk.
    serving.kill();
    wait_for("the nodes to notice", || nodes.iter().all(|node| latest(node) == 503));
    fs::remove_file(store.0.join("nodes")).unwrap();
    let serving = serve(Some(&data.0), &store.0, &before);
    for node in &nodes {
        wait_for("the main system to be found", || latest(node) == 200);
    }

    // It gets another address. A node is started with that before the main
    // system is there, from a folder that names the old one.
    serving.kill();
    for node in nodes {
        node.kill();
    }
    let node = start(0, &after);
    assert_eq!(latest(&node), 503);
    let _serving = serve(Some(&data.0), &store.0, &after);
    wait_for("the main system to be found", || latest(&node) == 200);
    assert_serves(node.http(), "/latest/", &files);
}

/// Put the files of the folder `from` into the folder `to`, and nothing else.
fn copy_over(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().map(|entry| entry.unwrap()) {
        let there = to.join(entry.file_name());
        match entry.file_type().unwrap().is_dir() {
            true => copy_over(&entry.path(), &there),
            false => fs::copy(entry.path(), there).map(|_| ()).unwrap(),
        }
    }
}

#[test]
fn a_main_system_put_back_to_an_older_state_does_not_confirm_a_newer_version() {
    let (old, new) = (content(100, 900), content(101, 950));
    let data = Folder::new("sp-older-data", &[("a.csv", old.clone())]);
    let [store, backup] = ["sp-older-store", "sp-older-backup"].map(|name| Folder::new(name, &[]));
    let listen = format!("127.0.0.1:{}", two_free_ports());
    serve(Some(&data.0), &store.0, &listen).kill();
    copy_over(&store.0, &backup.0);
    fs::write(data.0.join("a.csv"), &new).unwrap();
    let serving = serve(Some(&data.0), &store.0, &listen);
    assert_eq!(serving.fact("version"), "2");

    let caches: Vec<Folder> = (0..3).map(|i| Folder::new(&format!("sp-older-cache-{i}"), &[])).collect();
    let (join, key) = (serving.fact("join").to_string(), serving.fact("key").to_string());
    let start = |i: usize, more: &[&str]| {
        let args = ["node", "--join", &join, "--key", &key, "--http", "127.0.0.1:0", "--cache", path(&caches[i].0)];
        Program::start(&[&args[..], more].concat())
    };
    let [runs_on, plain, keeps] = [start(0, &[]), start(1, &[]), start(2, &["--keep-reading"])];
    for (i, node) in [&runs_on, &plain, &keeps].into_iter().enumerate() {
        assert_serves(node.http(), "/latest/", &[("a.csv", new.clone())]);
        let swarm = caches[i].0.join("swarm");
        wait_for("it to be written down", || {
            fs::read_to_string(&swarm).is_ok_and(|s| s.matches("\nnode ").count() == 4)
        });
    }

    // Its folder is lost and an older one put in its place. One of the nodes
    // has been started again meanwhile.
    serving.kill();
    plain.kill();
    let plain = start(1, &[]);
    assert_eq!(timed(&plain, "/latest/a.csv").0.status, 503);
    copy_over(&backup.0, &store.0);
    let serving = serve(None, &store.0, &listen);
    assert_eq!(serving.fact("version"), "1");
    for node in [&runs_on, &plain, &keeps] {
        wait_for("the main system to be found again", || {
            String::from_utf8(http(node.http(), "GET", "/", &[]).body).unwrap().contains("main system: in reach")
        });
    }

    // It cannot say of a version it does not know that this is the newest.
    let check = |node: &Program| {
        let (answer, _) = timed(node, "/latest/a.csv");
        assert_eq!((answer.status, unconfirmed(&answer)), (503, None), "{}", words(&answer));
        assert!(words(&answer).contains("Version 2 can still be read, under /v/2/"), "{}", words(&answer));
        assert_eq!(timed(node, "/version").0.status, 503);
        assert_serves(node.http(), "/v/2/", &[("a.csv", new.clone())]);
    };
    let check_kept = || {
        let (answer, _) = timed(&keeps, "/latest/a.csv");
        assert_eq!((answer.status, unconfirmed(&answer)), (200, Some("2")), "{}", words(&answer));
        assert!(answer.body == new);
    };
    check(&runs_on);
    check(&plain);
    check_kept();

    // Started again it goes by what the main system says, and stays with it,
    // although the others still speak of the version that is no more.
    plain.kill();
    let plain = start(1, &[]);
    let until = Instant::now() + Duration::from_secs(4);
    while Instant::now() < until {
        let (answer, _) = timed(&plain, "/latest/a.csv");
        assert_eq!((answer.status, unconfirmed(&answer)), (200, None), "{}", words(&answer));
        assert!(answer.body == old);
        thread::sleep(Duration::from_millis(50));
    }

    // There is another version 2 now, and then one that all agree on.
    let out = Folder::new("sp-older-out", &[("b.csv", content(102, 500)), ("c.csv", content(103, 600))]);
    let (ok, said) = chorusdb(&serving, &["add", path(&out.0.join("b.csv"))]);
    assert!(ok && said.contains("published version 2"), "{said}");
    assert_serves(plain.http(), "/latest/", &[("a.csv", old.clone()), ("b.csv", content(102, 500))]);
    assert_eq!(timed(&runs_on, "/latest/a.csv").0.status, 503);
    check_kept();
    let (ok, said) = chorusdb(&serving, &["add", path(&out.0.join("c.csv"))]);
    assert!(ok && said.contains("published version 3"), "{said}");
    for node in [&runs_on, &plain, &keeps] {
        let (answer, _) = timed(node, "/latest/a.csv");
        assert_eq!((answer.status, unconfirmed(&answer)), (200, None), "{}", words(&answer));
        assert!(answer.body == old);
    }
}

#[test]
fn a_version_whose_list_of_files_was_dropped_from_the_cache_is_not_named() {
    // So many files that their list takes more than a quarter of the cache.
    let files: Vec<(String, Vec<u8>)> = (0..1500).map(|i| (format!("{}/{i}.csv", "x".repeat(200)), vec![7])).collect();
    let files: Vec<(&str, Vec<u8>)> = files.iter().map(|(name, bytes)| (name.as_str(), bytes.clone())).collect();
    let data = Folder::new("sp-dropped-data", &files);
    let store = Folder::new("sp-dropped-store", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let args = ["node", "--join", serving.fact("join"), "--key", serving.fact("key"), "--http", "127.0.0.1:0"];
    let start = |more: &[&str]| Program::start(&[&args[..], more].concat());
    let nodes = [0, 1].map(|_| start(&["--cache-mb", "1", "--keep-reading"]));
    let plain = start(&["--cache-mb", "1"]);
    for node in nodes.iter().chain([&plain]) {
        // It is fetched ahead, and then other things take its place.
        wait_for("the list of files", || fetched(node.http()) > 300_000);
        for i in 0..4 {
            assert_eq!(put(node.http(), &format!("/hand/{i}"), &content(130 + i, MIB / 2)).status, 201);
        }
    }
    let roomy = start(&[]);
    assert_eq!(http(roomy.http(), "GET", "/version", &[]).status, 200);
    wait_for("the list of files", || fetched(roomy.http()) > 300_000);
    serving.kill();
    // One that still holds it is in reach.
    let (answer, _) = timed(&nodes[0], "/version");
    assert_eq!((answer.status, unconfirmed(&answer)), (200, Some("1")), "{}", words(&answer));
    roomy.kill();
    let [first, second] = nodes;
    first.kill();
    for (node, path) in [(&second, "/version"), (&second, "/latest/nothing"), (&plain, "/version")] {
        let (answer, _) = timed(node, path);
        assert_eq!(answer.status, 503, "{path}: {}", words(&answer));
        assert!(!words(&answer).contains("can still be read"), "{path}: {}", words(&answer));
    }
}

/// A swarm whose files stay in a bucket: the bucket, its serving side and
/// two nodes with a cache. `big.bin` is indexed.
fn beside_a_bucket(name: &str, big: &[u8], more: &[&str]) -> (Web, [Folder; 3], Program, [Program; 2]) {
    let web = Web::start(&[("tables/big.bin", big.to_vec())]);
    let folders = ["store", "one", "two"].map(|part| Folder::new(&format!("sp-{name}-{part}"), &[]));
    fs::write(folders[0].0.join("writers"), format!("{}  the tests\n", test_writer().1)).unwrap();
    let source = format!("http://{}/lake/tables", web.addr);
    let args = ["serve", "--store", path(&folders[0].0), "--listen", "127.0.0.1:0", "--source", &source];
    let serving = Program::start(&[&args[..], more].concat());
    let (ok, said) = chorusdb(&serving, &["index", "big.bin"]);
    assert!(ok, "{said}");
    let nodes = [1, 2].map(|i| node(&serving, Some(&folders[i].0)));
    (web, folders, serving, nodes)
}

#[test]
fn a_file_handed_over_beside_a_bucket_is_not_waited_for_when_nobody_is_left_to_send_it() {
    let big = content(110, MIB + 7);
    let (_web, _folders, serving, [one, two]) = beside_a_bucket("handed", &big, &[]);
    let made = content(111, MIB + 9);
    let out = Folder::new("sp-handed-out", &[("made.bin", made)]);
    let (ok, handed) = hand(&one, &[path(&out.0.join("made.bin"))]);
    assert!(ok, "{handed}");
    // The second node knows of which blocks it is made, and holds none.
    assert_eq!(http(two.http(), "HEAD", handed.trim_end(), &[]).status, 200);
    assert_eq!(http(two.http(), "HEAD", "/v/2/big.bin", &[]).status, 200);
    one.kill();
    serving.kill();
    let (answer, took) = timed(&two, handed.trim_end());
    assert_eq!(answer.status, 503, "{}", words(&answer));
    assert!(took < Duration::from_secs(8), "{took:?}");
    // The bucket is still there.
    let (answer, took) = timed(&two, "/v/2/big.bin");
    assert!(answer.status == 200 && answer.body == big, "{}", words(&answer));
    assert!(took < Duration::from_secs(4), "{took:?}");
}

#[cfg(unix)]
#[test]
fn a_bucket_is_read_although_the_main_system_does_not_say_whether_it_is_busy() {
    let big = content(112, 12 * MIB + 7);
    let (web, folders, serving, [one, two]) = beside_a_bucket("asked", &big, &["--source-mbit", "8000"]);
    assert_eq!(http(two.http(), "HEAD", "/v/2/big.bin", &[]).status, 200);
    two.kill();
    let two = node(&serving, Some(&folders[2].0));
    for node in [&one, &two] {
        assert_eq!(http(node.http(), "HEAD", "/v/2/big.bin", &[]).status, 200);
    }
    let sent = web.sent();
    signal(&serving, "STOP");
    let (answer, took) = timed(&two, "/v/2/big.bin");
    assert!(answer.status == 200 && answer.body == big, "{}", words(&answer));
    assert!(took < Duration::from_secs(8), "{took:?}");
    assert_eq!(web.sent() - sent, big.len() as u64, "each block was fetched once");
    // It is not waited for again.
    let (answer, took) = timed(&one, "/v/2/big.bin");
    assert!(answer.status == 200 && answer.body == big, "{}", words(&answer));
    assert!(took < Duration::from_secs(8), "{took:?}");
    signal(&serving, "CONT");
    wait_for("the main system to be found again", || timed(&two, "/latest/big.bin").0.status == 200);
}

#[test]
fn a_file_is_not_said_to_be_taken_if_there_was_no_room_for_it() {
    const FROM_THERE: &str = "bytes fetched from that address (counted with the origin's above)";
    let big = content(113, 2 * MIB);
    let (web, _folders, serving, _nodes) = beside_a_bucket("room", &big, &[]);
    let args = ["node", "--join", serving.fact("join"), "--key", serving.fact("key"), "--http", "127.0.0.1:0"];
    let near = Program::start(&[&args[..], &["--cache-mb", "1"]].concat());
    // Somebody reads across two blocks. The node has the first, which is all
    // it has room for, and waits for the second.
    *web.stuck_from.lock().unwrap() = Some(MIB);
    let range = format!("bytes={}-{}", MIB - 5, MIB + 5);
    thread::scope(|scope| {
        let read = scope.spawn(|| http(near.http(), "GET", "/v/2/big.bin", &[("Range", &range)]));
        wait_for("the first block", || status(near.http(), FROM_THERE) == MIB as u64);
        let said = put(near.http(), "/hand/small.txt", b"abc");
        if said.status == 201 {
            let answer = http(near.http(), "GET", words(&said).trim_end(), &[]);
            *web.stuck_from.lock().unwrap() = None;
            panic!("it is said to be taken, but reading it gives {}", answer.status);
        }
        *web.stuck_from.lock().unwrap() = None;
        assert!(said.status == 503 && words(&said).contains("again"), "{} {}", said.status, words(&said));
        assert!(read.join().unwrap().body == big[MIB - 5..=MIB + 5]);
    });
    assert_eq!(status(near.http(), "files handed over on this machine"), 0);
    // Now there is room.
    let said = put(near.http(), "/hand/small.txt", b"abc");
    assert_eq!(said.status, 201, "{}", words(&said));
    assert_eq!(http(near.http(), "GET", words(&said).trim_end(), &[]).body, b"abc");
}

/// A member of the swarm that lies: it shows version notices nobody signed
/// and an old one, says that it holds whatever it is asked about, and sends
/// something else.
#[derive(Default)]
struct Liar {
    /// Genuine, but not the newest for long.
    old: Option<SignedHead>,
    asked_for: Arc<AtomicUsize>,
}

impl Liar {
    /// Join the swarm `serving` serves; returns how many blocks this node has
    /// been asked for so far.
    fn join(serving: &Program) -> (Endpoint, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let main = serving.fact("join").parse().unwrap();
        let (id, book) = Remote::join(main, listener.local_addr().unwrap().port()).unwrap();
        let (liar, setup) = (Liar::default(), Setup { id, listener, book: Arc::new(book), link: None, registry: None });
        let asked_for = liar.asked_for.clone();
        (tcp::start(Box::new(liar), setup).unwrap(), asked_for)
    }

    fn show_heads(&self, to: NodeId, net: &mut dyn Net) {
        let Some(old) = self.old else { return };
        // Signed by somebody else, and a genuine one with another number.
        let forged = Signer::from_seed([66; 32]).sign(Head { version: 99, manifest: Hash::of(b"99") });
        let mut altered = old.encode();
        altered[0] = 77;
        for head in [old, forged, SignedHead::decode(&altered).unwrap()] {
            net.send(to, Message::HeadAnnounce { head });
            net.send(to, Message::HeadIs { head });
        }
    }
}

impl Node for Liar {
    fn on_start(&mut self, net: &mut dyn Net) {
        net.send(COORDINATOR, Message::Join);
    }

    fn on_message(&mut self, from: NodeId, msg: Message, net: &mut dyn Net) {
        match msg {
            Message::Welcome { head, .. } => self.old = Some(head),
            Message::GetHead => self.show_heads(from, net),
            Message::WhoHas { names } => {
                self.show_heads(from, net);
                let holders = vec![net.me()];
                let entries = names.iter().map(|&name| HolderEntry { name, replicas: 1, holders: holders.clone() });
                net.send(from, Message::Holders { entries: entries.collect() });
            }
            Message::Get { name } | Message::GetIfIdle { name } => {
                self.asked_for.fetch_add(1, Ordering::SeqCst);
                net.send(from, Message::Blob { name, bytes: vec![66; MIB].into() });
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, _token: u64, _net: &mut dyn Net) {}
}

#[test]
fn without_the_main_system_a_node_that_lies_is_not_believed() {
    let mut files = vec![("big.bin", content(96, 12 * MIB)), ("nobody.bin", content(97, 3 * MIB))];
    let data = Folder::new("sp-liar-data", &files);
    let store = Folder::new("sp-liar-store", &[]);
    let serving = serve(Some(&data.0), &store.0, "127.0.0.1:0");
    let (liar, asked_for) = Liar::join(&serving);
    let caches: Vec<Folder> = (0..2).map(|i| Folder::new(&format!("sp-liar-cache-{i}"), &[])).collect();
    let [holder, reader] = [0, 1].map(|i| {
        let (join, key) = (serving.fact("join"), serving.fact("key"));
        let node = ["node", "--join", join, "--key", key, "--http", "127.0.0.1:0", "--cache", path(&caches[i].0)];
        Program::start(&[&node[..], &["--keep-reading"]].concat())
    });
    // The liar has seen version 1. This is version 2.
    wait_for("the liar to be a member", || liar.traffic().recv_msgs > 0);
    files[0].1 = content(98, 12 * MIB);
    fs::write(data.0.join("big.bin"), &files[0].1).unwrap();
    let (ok, said) = publish(&serving, &data.0);
    assert!(ok, "{said}");
    let newest = |node: &Program| timed(node, "/version").0;
    for node in [&holder, &reader] {
        wait_for("the newest version", || words(&newest(node)) == "2\n");
    }
    assert_serves(holder.http(), "/latest/", &files[..1]);
    wait_for("all to have written down who is there", || {
        caches
            .iter()
            .all(|dir| fs::read_to_string(dir.0.join("swarm")).is_ok_and(|s| s.matches("\nnode ").count() == 4))
    });

    serving.kill();
    // Only the liar says that it has this one.
    let (answer, took) = timed(&reader, "/latest/nobody.bin");
    assert_eq!(answer.status, 503, "{}", words(&answer));
    assert!(took < Duration::from_secs(8), "{took:?}");
    assert!(asked_for.load(Ordering::SeqCst) > 0, "the liar has not been asked");
    assert!(status(reader.http(), "blocks that failed their check") > 0);
    // Whoever says so too, the right bytes come from the one that has them.
    let (answer, took) = timed(&reader, "/latest/big.bin");
    assert!(answer.status == 200 && answer.body == files[0].1, "{}", answer.status);
    assert!(took < Duration::from_secs(8), "{took:?}");
    // And no version but the newest that was signed counts.
    for node in [&holder, &reader] {
        let answer = newest(node);
        assert_eq!((&*words(&answer), unconfirmed(&answer)), ("2\n", Some("2")));
    }
    liar.shutdown();
}

/// How many files there are called `name` in the folder `dir` itself.
fn files_named(dir: &Path, name: &str) -> usize {
    fs::read_dir(dir).unwrap().filter(|entry| entry.as_ref().unwrap().file_name() == name).count()
}

/// How many blocks a cache folder holds.
fn blocks_in(dir: &Path) -> usize {
    let subs = fs::read_dir(dir).unwrap().map(|sub| sub.unwrap());
    subs.filter(|sub| sub.file_name().len() == 2).map(|sub| fs::read_dir(sub.path()).unwrap().count()).sum()
}

/// Stop a program where it stands (`STOP`), or let it go on (`CONT`): its
/// connections stay open, and nothing answers.
#[cfg(unix)]
fn signal(program: &Program, signal: &str) {
    let done = Command::new("kill").args([&format!("-{signal}"), &program.child.id().to_string()]).status().unwrap();
    assert!(done.success());
}

#[cfg(unix)]
#[test]
fn a_main_system_that_goes_silent_in_the_middle_of_a_read_is_noticed_in_seconds() {
    let files = [("big.bin", content(95, 40 * MIB))];
    let data = Folder::new("sp-silent-data", &files);
    let store = Folder::new("sp-silent-store", &[]);
    // Far away, so that the read is under way for a while.
    let serving = Program::start(&[
        "serve",
        path(&data.0),
        "--store",
        path(&store.0),
        "--listen",
        "127.0.0.1:0",
        "--origin-delay-ms",
        "60",
    ]);
    let (first, second) = (node(&serving, None), node(&serving, None));
    assert_serves(first.http(), "/v/1/", &files);
    assert_serves(second.http(), "/latest/", &[]);

    let began = Instant::now();
    let (stop, read) = thread::scope(|scope| {
        let read = scope.spawn(|| http(second.http(), "GET", "/v/1/big.bin", &[]));
        thread::sleep(Duration::from_millis(40));
        signal(&serving, "STOP");
        (began.elapsed(), read.join().unwrap())
    });
    assert!(read.status == 200 && read.body == files[0].1, "stopped after {stop:?}, {}", read.status);
    assert!(began.elapsed() < Duration::from_secs(12), "{:?}", began.elapsed());
    // Having noticed, neither waits again.
    let (answer, took) = timed(&second, "/latest/big.bin");
    assert_eq!(answer.status, 503, "{}", words(&answer));
    assert!(took < Duration::from_secs(4), "{took:?}");
    let (answer, took) = timed(&second, "/latest/big.bin");
    assert!(answer.status == 503 && took < Duration::from_millis(500), "{} {took:?}", answer.status);

    // It goes on as if nothing had happened, and so do they.
    signal(&serving, "CONT");
    for node in [&first, &second] {
        wait_for("the main system to be found again", || timed(node, "/latest/big.bin").0.status == 200);
    }
}

/// Something that says it is a node of the swarm with this key and goes
/// away when it is given a block.
fn a_node_that_fails(key: &str) -> SocketAddr {
    let door = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = door.local_addr().unwrap();
    let said = format!("swarm: {key}\ntakes: 1000000000\n");
    thread::spawn(move || {
        for stream in door.incoming() {
            let mut stream = stream.unwrap();
            let mut asked = [0u8; 4096];
            let n = stream.read(&mut asked).unwrap_or(0);
            if asked[..n].starts_with(b"GET /hand ") {
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{said}", said.len());
                stream.write_all(head.as_bytes()).unwrap();
                let _ = stream.read(&mut asked); // the first block, or its start
            }
        }
    });
    addr
}

/// A door that leads to a node of the swarm `key` once, for as long as it
/// takes to say so, and from then on to the node at `other`.
fn a_node_that_is_replaced(key: &str, other: SocketAddr) -> SocketAddr {
    let door = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = door.local_addr().unwrap();
    let said = format!("swarm: {key}\ntakes: 1000000000\n");
    thread::spawn(move || {
        for (i, stream) in door.incoming().enumerate() {
            let mut stream = stream.unwrap();
            if i == 0 {
                let _ = stream.read(&mut [0u8; 4096]);
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{said}", said.len());
                stream.write_all(head.as_bytes()).unwrap();
                continue;
            }
            let there = std::net::TcpStream::connect(other).unwrap();
            let ways = [(&stream, &there), (&there, &stream)].map(|(a, b)| (a.try_clone(), b.try_clone()));
            for (from, to) in ways {
                let (mut from, mut to) = (from.unwrap(), to.unwrap());
                thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(std::net::Shutdown::Write);
                });
            }
        }
    });
    addr
}

#[test]
fn a_publish_gives_nothing_to_a_node_of_another_swarm_that_took_the_place_of_its_own() {
    let data = Folder::new("sp-replaced-data", &[("first.csv", content(1, 900))]);
    let out = Folder::new("sp-replaced-out", &[("a.bin", content(120, 3 * MIB))]);
    let stores = ["ours", "theirs"].map(|name| Folder::new(&format!("sp-replaced-{name}"), &[]));
    let [ours, theirs] = [0, 1].map(|i| serve(Some(&data.0), &stores[i].0, "127.0.0.1:0"));
    let stranger = node(&theirs, None);
    let door = a_node_that_is_replaced(ours.fact("key"), stranger.http()).to_string();
    let (ok, said) = chorusdb(&ours, &["add", path(&out.0.join("a.bin")), "--node", &door]);
    assert_eq!(status(stranger.http(), "bytes handed over on this machine"), 0, "{said}");
    assert!(ok && said.contains("published version") && said.contains("another swarm"), "{said}");
    let reader = node(&ours, None);
    assert_serves(reader.http(), "/latest/", &[("a.bin", content(120, 3 * MIB))]);
}

#[test]
fn what_is_published_can_be_read_from_the_node_next_to_the_writer() {
    let data = Folder::new("sp-near-data", &[("first.csv", content(1, 900))]);
    let store = Folder::new("sp-near-store", &[]);
    // A far origin, so that which source a node prefers does not hang on chance.
    let far = ["--origin-delay-ms", "150"];
    fs::write(store.0.join("writers"), format!("{}  the tests\n", test_writer().1)).unwrap();
    let args = ["serve", path(&data.0), "--store", path(&store.0), "--listen", "127.0.0.1:0"];
    let serving = Program::start(&[&args[..], &far].concat());
    let (near, neighbour) = (node(&serving, None), node(&serving, None));
    assert_eq!(http(neighbour.http(), "GET", "/latest/first.csv", &[]).status, 200);
    let door = near.http().to_string();
    let made = [content(90, 6 * MIB + 5), content(91, 6 * MIB + 6), content(92, 3 * MIB)];
    let out = Folder::new(
        "sp-near-out",
        &[("a.bin", made[0].clone()), ("b.bin", made[1].clone()), ("c.bin", made[2].clone())],
    );
    let file = |name: &str| out.0.join(name).to_str().unwrap().to_string();
    let count = |line: &str| status(neighbour.http(), line);

    // The node named is not one, or is one of another swarm: nothing is done.
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
    let stranger = a_node_that_fails(&"ab".repeat(32)).to_string();
    for (wrong, why) in [(&nobody, "no node takes files at"), (&stranger, "is in another swarm")] {
        let (ok, said) = chorusdb(&serving, &["add", &file("a.bin"), "--node", wrong]);
        assert!(!ok && said.contains(why), "{said}");
    }
    assert_eq!(http(neighbour.http(), "GET", "/version", &[]).body, b"1\n");

    // A dry run gives nothing to anyone.
    let (ok, said) = chorusdb(&serving, &["add", &file("a.bin"), "--node", &door, "--dry-run"]);
    assert!(ok && !said.contains("handed"), "{said}");
    assert_eq!(status(near.http(), "bytes handed over on this machine"), 0);

    // Seven blocks, the file's list and the new list of files.
    let (ok, said) = chorusdb(&serving, &["add", &file("a.bin"), "--node", &door]);
    assert!(ok && said.contains("published version 2") && said.contains("also handed 9 blocks"), "{said}");
    let from_origin = count("bytes fetched from the origin");
    assert!(http(neighbour.http(), "GET", "/latest/a.bin", &[]).body == made[0]);
    let asked_of_it = count("bytes fetched from the origin") - from_origin;
    assert!(asked_of_it <= 2 * MIB as u64, "{asked_of_it} bytes came from the far origin all the same");
    // The version holds without that node: the origin has it all.
    near.kill();
    let late = node(&serving, None);
    assert!(http(late.http(), "GET", "/v/2/a.bin", &[]).body == made[0]);

    // A node that goes away while it is given blocks does not stop a publish.
    let failing = a_node_that_fails(serving.fact("key")).to_string();
    let (ok, said) = chorusdb(&serving, &["add", &file("b.bin"), "--node", &failing]);
    assert!(ok && said.contains("published version 3") && said.contains("took no more"), "{said}");
    assert!(http(neighbour.http(), "GET", "/latest/b.bin", &[]).body == made[1]);

    // A node with little room is given what fits, and the rest is at the origin.
    let small = ["node", "--join", serving.fact("join"), "--key", serving.fact("key"), "--http", "127.0.0.1:0"];
    let small = Program::start(&[&small[..], &["--cache-mb", "4"]].concat());
    let (ok, said) = chorusdb(&serving, &["add", &file("c.bin"), "--node", &small.http().to_string()]);
    assert!(ok && said.contains("were too much for that node"), "{said}");
    assert!(http(neighbour.http(), "GET", "/latest/c.bin", &[]).body == made[2]);
    assert_eq!(count("blocks that failed their check"), 0);
}
