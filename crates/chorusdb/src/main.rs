//! The `chorusdb` program.

use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use chorusdb::hand::{Near, USUAL_NODE};
use chorusdb::kept::Kept;
use chorusdb::local::{self, Options};
use chorusdb::node::{self, NodeOptions};
use chorusdb::publish::{publish_dir, BLOCK_SIZE};
use chorusdb::publisher::{self, Edit, Indexed, Kind, Outcome, Target};
use chorusdb::serve::{self, ServeOptions};
use chorusdb::source::{self, Note};
use chorusdb::web::{Address, Fetcher, Site, WebError};
use chorusdb::{hex32, parse_hex32, writers};
use chorusdb_core::files::valid_path;
use chorusdb_core::{PublicKey, Signer, Writers};
use chorusdb_net::registry;
use chorusdb_net::tcp::Link;

const USAGE: &str = "\
chorusdb: serve files to DuckDB, Polars or anything that reads HTTP byte ranges

Across machines (or several programs on one machine):

  chorusdb serve [<folder>] --store DIR [--listen HOST:PORT] [--open]
                [--origin-mbit R] [--origin-delay-ms D] [--source URL [--sign-in]]

    The always-on side: the origin and the coordinator. Keeps the signing
    key, the current head and every block in DIR. With <folder>, publishes
    its files at the start (as the first version, or as the next one if it
    differs from the current). Listens on HOST:PORT (default 0.0.0.0:7400)
    and on the port after it. Prints the line to start a node with.
    Takes changes only from the writers allowed in DIR (see below);
    --open takes them from anyone who can reach it.

  chorusdb node --join HOST:PORT --key KEY [--http HOST:PORT] [--cache DIR]
               [--cache-mb M] [--listen HOST:PORT] [--no-sharing] [--keep-reading]
               [--source URL] [--sign-in [--region R]]

    A node, on each machine that reads. Joins the swarm served at
    HOST:PORT and answers readers on --http (default 127.0.0.1:7979):

      SELECT count(*) FROM read_parquet('http://127.0.0.1:7979/latest/<file>');

    /latest/ is the current version and /v/<number>/ a fixed one: the
    current one, or one this node has read since it started. Either,
    on its own or with folders after it, lists the files there. The node
    also lists them the way an S3 bucket does, so patterns work:
    s3://latest/sales/*.parquet, s3://v/<number>/... (endpoint
    127.0.0.1:7979, path style, no TLS, any or no credentials).

    Keeps up to M megabytes of blocks (default 1024), in DIR if given
    (they are there again after a restart), else in memory. Serves the
    blocks it holds to other nodes on --listen (default: any free port).
    In a swarm whose files stay at a web address (below), --source URL
    makes this node read them from another address that holds the same
    files, and --sign-in lets it read a private bucket with this
    machine's own key.

    If the machine at --join goes out, nodes go on: they read /v/<number>/
    and what was handed over (below) from each other, and with --cache they
    can even be started again meanwhile. /latest/ then says that it cannot
    be told which version is the newest. With --keep-reading it goes on
    answering instead, with the newest version this node knows, and marks
    those answers with the header Chorusdb-Unconfirmed.

  chorusdb publish <folder> --join HOST:PORT --key KEY [--dry-run]

    Make <folder> the next version of a running swarm. Sends only the
    blocks the origin does not hold yet. Like add, replace and rm, it is
    signed with the writer's key (see below).

  chorusdb add <file>... [--as PATH] --join HOST:PORT --key KEY [--dry-run]
  chorusdb replace <file>... [--as PATH] --join HOST:PORT --key KEY [--dry-run]
  chorusdb rm <path>... --join HOST:PORT --key KEY [--dry-run]
  chorusdb ls --join HOST:PORT --key KEY

    Change single files of a running swarm, without having the others:
    add a file, put a file in place of one that is there, take files out,
    or list what the current version holds. Every file not named stays as
    it is. A file goes in under its own name, or where --as says
    (--as sales/ puts it in that folder, --as sales/june.parquet names
    it). The files of one command become one new version, or none.

    If someone else publishes at the same moment, the change is made
    again on top of their version. If they touched a file this change
    names, it is refused instead and nothing has changed.

  --dry-run sends nothing and changes nothing: it says what would change
  and how much would be sent.

  If a node of the same swarm runs on this machine, publish, add and
  replace give it the new blocks as well, so that nodes nearby can read
  the new version from it instead of from the origin. They look for it at
  127.0.0.1:7979; --node HOST:PORT names another address, --no-node
  leaves it out.

Handing a file to other nodes without publishing it:

  chorusdb hand <file>... [--as NAME] [--node HOST:PORT]

    Give a file to the node on this machine (default 127.0.0.1:7979) and
    print an address for it, /file/<hash>/<name>. Pass that on. On any
    machine with a node of the same swarm, it is read from that node:

      SELECT * FROM 'http://127.0.0.1:7979/file/<hash>/<name>';

    The bytes come straight from this machine's node (or from one that has
    read them since) and are checked: the address names exactly this file.
    Nothing is sent to the origin and no version is made, so no writer's
    key is needed, and nobody has signed the file: trust the address as far
    as you trust who gave it to you. The file is there while a node keeps
    it. To keep it for good, publish it with `chorusdb add`.
    Works without this program too:
      curl -T <file> http://127.0.0.1:7979/hand/<name>

Files that stay where they already are (a bucket or a web server):

  chorusdb serve --store DIR --source https://HOST[:PORT]/FOLDER/ [--source-mbit R]
                [--sign-in [--region R]] [--listen ...]

    A swarm that copies nothing: the files stay at the web address, and
    DIR keeps only the lists that describe them. Every node that joins is
    told the address and reads the blocks from there, or from another
    node that already has them. It starts with no files; `chorusdb index`
    takes them in. DIR remembers the address: later starts need no --source.

    --source-mbit R says the address can send about R megabits a second
    in all. A web server cannot tell a node that it is busy with others;
    with R known, this program keeps count and tells it, so that a block
    another node is already fetching is taken from that node and does not
    cross a slow link twice. Leave it out for an address that is not the
    slow part (0 forgets a number given before).

  chorusdb index <path>... --join HOST:PORT --key KEY [--dry-run] [--sign-in]
  chorusdb index --all [--bucket URL] --join HOST:PORT --key KEY [--dry-run]
                [--sign-in]

    Read files at the swarm's web address once and make them (as they
    are now) part of the next version. Only their lists are sent. With
    paths: those files are added, or take the place of the ones at their
    paths. With --all: every file the address lists, and no other, is the
    next version; the address is asked the way an S3 bucket is, and
    --bucket says where the bucket starts if the address is a folder
    inside one. --source URL reads the same files from another address
    (one nearer to this machine, say). Signed like any other change.

    A file that changes at the address must be indexed again: until then
    nodes refuse its changed bytes and readers of that file get an error.
    rm and ls work as in any swarm. The address starts with http:// or
    https://. An https:// server must show a certificate this machine
    trusts (SSL_CERT_FILE names a certificate authority of your own).

  Private buckets (S3 and stores that sign requests the same way):

    Start `chorusdb serve` with --sign-in, and also each `chorusdb node`
    and `chorusdb index`. Each machine then signs its requests with its own
    key, from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (with
    AWS_SESSION_TOKEN for a key that runs out), else from
    ~/.aws/credentials. No key is ever sent to the swarm. The region is
    read from the address or AWS_REGION, or named with --region.
    A key that may only read is enough, and is what to use.

    What a node has read, it hands to anyone who can reach it: the
    bucket's own rules no longer apply to those blocks. Run such a swarm
    where everyone who can reach it may see the files.

    DIR remembers --sign-in for the address; --no-sign-in forgets it.

Who may change a swarm:

  chorusdb keygen [--out FILE]

    For each person or program that publishes, once: make a writer's key
    and keep it in FILE (default ~/.chorusdb/writer.key; never replaced if
    it is there). Prints the public key, which is not secret: send it to
    whoever runs `chorusdb serve`.

  chorusdb allow KEY [--name NAME] --store DIR
  chorusdb deny KEY|NAME --store DIR
  chorusdb writers --store DIR

    For whoever runs `chorusdb serve`, on that machine: let the writer with
    the public key KEY change the swarm kept in DIR, stop letting it, or
    list who may. A running `chorusdb serve` follows within a second.

  publish, add, replace and rm sign what they send with the key in
  --writer-key FILE (default ~/.chorusdb/writer.key). ls and --dry-run
  need no key.

On one machine, to try it out:

  chorusdb local <folder> [--nodes N] [--port P] [--cache-mb M]
                         [--origin-mbit R] [--origin-delay-ms D] [--no-sharing]

    Publish every file in <folder> and run a whole swarm in this one
    program, in memory: one origin, one coordinator and N nodes (default
    2). Node 1 answers on http://127.0.0.1:P (default 7979), node 2 on
    P+1, and so on.

--origin-mbit and --origin-delay-ms slow the origin down (at most R megabits
a second in total, every answer D milliseconds late), to see on one machine
what a far origin does. --no-sharing makes nodes fetch from the origin
only, for comparison.

Reading is open: anyone who can reach `chorusdb serve` or a node can read
every file and can join as a node. Only changing needs a key. See
SECURITY.md.
";

const JOIN_NEEDED: &str = "--join HOST:PORT is needed: `chorusdb serve` prints it";

/// The arguments after the command, taken apart as they are asked for.
struct Args {
    rest: Vec<String>,
}

impl Args {
    /// Remove `--name` if present.
    fn flag(&mut self, name: &str) -> bool {
        match self.rest.iter().position(|a| a == name) {
            Some(i) => {
                self.rest.remove(i);
                true
            }
            None => false,
        }
    }

    /// Remove `--name VALUE` if present and return the value.
    fn value(&mut self, name: &str) -> Result<Option<String>, String> {
        let Some(i) = self.rest.iter().position(|a| a == name) else { return Ok(None) };
        if i + 1 >= self.rest.len() {
            return Err(format!("{name} needs a value"));
        }
        self.rest.remove(i);
        Ok(Some(self.rest.remove(i)))
    }

    fn number(&mut self, name: &str, default: u64) -> Result<u64, String> {
        match self.value(name)? {
            Some(v) => v.parse().map_err(|_| format!("{name} needs a number")),
            None => Ok(default),
        }
    }

    fn address(&mut self, name: &str, default: &str) -> Result<SocketAddr, String> {
        let text = self.value(name)?.unwrap_or_else(|| default.to_string());
        text.to_socket_addrs()
            .ok()
            .and_then(|mut found| found.next())
            .ok_or(format!("{name}: {text:?} is not an address (HOST:PORT)"))
    }

    fn key(&mut self) -> Result<PublicKey, String> {
        let text = self.value("--key")?.ok_or("--key is needed: `chorusdb serve` prints it")?;
        parse_hex32(&text).map(PublicKey).ok_or("--key must be 64 hex digits".to_string())
    }

    /// The swarm to talk to: where its coordinator listens, and its key.
    fn swarm(&mut self) -> Result<(SocketAddr, PublicKey), String> {
        let join = match self.value("--join")? {
            Some(text) => args_address("--join", &text)?,
            None => return Err(JOIN_NEEDED.into()),
        };
        Ok((join, self.key()?))
    }

    /// The writer's key to sign with: the file `--writer-key` names, else
    /// the one in the usual place if there is one, else none.
    fn writer(&mut self) -> Result<Option<Signer>, String> {
        let (path, named) = match self.value("--writer-key")? {
            Some(path) => (PathBuf::from(path), true),
            None => match writers::default_key_path() {
                Some(path) => (path, false),
                None => return Ok(None),
            },
        };
        match writers::load_key(&path) {
            Ok(signer) => Ok(Some(signer)),
            Err(e) if !named && e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("cannot read the writer's key in {}: {e}", path.display())),
        }
    }

    /// The swarm to change, and the key to sign the change with.
    fn target(&mut self) -> Result<Target, String> {
        let (join, key) = self.swarm()?;
        Ok(Target { join, key, writer: self.writer()?, near: None })
    }

    /// The node on this machine that new blocks are given to as well: the
    /// one `--node` names, else the one at the usual address if there is
    /// one of the swarm `key` there. None with `--no-node`.
    fn near(&mut self, key: PublicKey) -> Result<Option<Near>, String> {
        let named = self.value("--node")?;
        if self.flag("--no-node") {
            return if named.is_some() { Err("--node or --no-node: not both".into()) } else { Ok(None) };
        }
        let Some(text) = named else {
            // Nobody asked for it: whatever answers there may be something else.
            let usual = USUAL_NODE.parse().map_err(|_| "no usual address")?;
            return Ok(Near::at(usual).ok().filter(|near| near.swarm == key));
        };
        let near = node_at("--node", &text)?;
        if near.swarm != key {
            return Err(format!(
                "the node at {} is in another swarm (its key is {})",
                near.addr(),
                hex32(&near.swarm.0)
            ));
        }
        Ok(Some(near))
    }

    /// The folder `chorusdb serve` keeps its things in.
    fn store(&mut self) -> Result<PathBuf, String> {
        Ok(PathBuf::from(
            self.value("--store")?.ok_or("--store DIR is needed: the folder `chorusdb serve` keeps its things in")?,
        ))
    }

    /// What is left must be plain arguments: no unknown option.
    fn plain(self) -> Result<Vec<String>, String> {
        if let Some(option) = self.rest.iter().find(|a| a.starts_with("--")) {
            return Err(format!("unknown option {option}"));
        }
        Ok(self.rest)
    }

    /// What is left must be at most one folder and no unknown option.
    fn folder(self) -> Result<Option<PathBuf>, String> {
        let mut rest = self.plain()?;
        match rest.len() {
            0 => Ok(None),
            1 => Ok(Some(PathBuf::from(rest.remove(0)))),
            _ => Err(format!("unexpected argument {:?}", rest[1])),
        }
    }

    /// Whether to sign in to a private bucket, and for which region.
    fn sign_in(&mut self) -> Result<(bool, Option<String>), String> {
        Ok((self.flag("--sign-in"), self.value("--region")?))
    }

    fn origin_link(&mut self) -> Result<Option<Link>, String> {
        let (mbit, delay_ms) = (self.number("--origin-mbit", 0)?, self.number("--origin-delay-ms", 0)?);
        Ok((mbit > 0 || delay_ms > 0).then(|| Link { delay: Duration::from_millis(delay_ms), rate: mbit * 125_000 }))
    }
}

fn wait_forever() -> ! {
    loop {
        std::thread::park();
    }
}

fn run_serve(mut args: Args) -> Result<(), String> {
    let store =
        args.value("--store")?.ok_or("--store DIR is needed: where the key, the head and the blocks are kept")?;
    let listen = args.address("--listen", "0.0.0.0:7400")?;
    let origin_link = args.origin_link()?;
    let open = args.flag("--open");
    let source = args.value("--source")?;
    let source_mbit = match args.value("--source-mbit")? {
        Some(text) => Some(text.parse::<u64>().map_err(|_| "--source-mbit needs a number".to_string())?),
        None => None,
    };
    let (sign_in, region) = args.sign_in()?;
    let sign_in = match (sign_in, args.flag("--no-sign-in")) {
        (true, true) => return Err("--sign-in or --no-sign-in: not both".into()),
        (true, false) => Some(true),
        (false, true) => Some(false),
        (false, false) => None,
    };
    let folder = args.folder()?;
    let options = ServeOptions {
        store: PathBuf::from(&store),
        folder,
        listen,
        origin_link,
        block_size: BLOCK_SIZE,
        open,
        source,
        source_mbit,
        sign_in,
        region,
    };
    let serving = serve::start(&options).map_err(|e| format!("cannot serve: {e}"))?;
    let key = hex32(&serving.key.0);
    println!("version: {}", serving.head.version);
    if let Some(address) = &serving.source {
        println!("files are read from: {address} (they stay there; this store keeps only their lists)");
        if serving.source_mbit > 0 {
            println!(
                "that address is taken to send {} megabits a second: nodes ask here before they fetch there",
                serving.source_mbit
            );
        }
    }
    if serving.sign_in {
        println!("that address is a private bucket: each node signs in there with a key of its own");
        println!("whoever can reach a node can read what it has fetched, with or without a key to the bucket");
    }
    if let Some(scan) = serving.scan {
        println!(
            "folder: {} files, {} bytes; {} new blocks ({} bytes) added to the store",
            scan.files, scan.file_bytes, scan.new_blobs, scan.new_bytes
        );
    }
    println!("coordinator: {}", serving.coordinator);
    println!("origin: {}", serving.origin);
    println!("key: {key}");
    println!("join: {}", serving.join_here());
    let allowed = match &*serving.writers.lock().unwrap() {
        Writers::Anyone => None,
        Writers::Listed(keys) => Some(keys.len()),
    };
    match allowed {
        None => println!("writers: anyone who can reach this address (--open)"),
        Some(0) => println!("writers: nobody yet"),
        Some(n) => println!("writers: {n} allowed"),
    }
    println!();
    println!("To add a node on this machine:");
    let sign_in = if serving.sign_in { " --sign-in" } else { "" };
    println!("  chorusdb node --join {} --key {key}{sign_in}", serving.join_here());
    println!("On another machine, put this machine's address in place of the host.");
    if let Some(address) = &serving.source {
        println!();
        println!("To take in the files at {address} (all of them, or name some):");
        println!("  chorusdb index --all --join {} --key {key}{sign_in}", serving.join_here());
    }
    if allowed.is_some() {
        println!();
        println!("To let someone change the files: they run `chorusdb keygen` and send you the key it prints; you run");
        println!("  chorusdb allow <their key> --store {store}");
    }
    println!("ready");
    wait_forever()
}

fn run_node(mut args: Args) -> Result<(), String> {
    let join = args.value("--join")?.ok_or(JOIN_NEEDED)?;
    let key = args.key()?;
    let cache = args.value("--cache")?.map(PathBuf::from);
    // Where names are looked up may be as far away as the main system: then
    // the address it had last time will do.
    let last = || cache.as_ref().and_then(|dir| Kept::load(dir, &key)?.join);
    let join = args_address("--join", &join).or_else(|e| last().ok_or(e))?;
    let mut options = NodeOptions::new(join, key);
    options.http = args.address("--http", "127.0.0.1:7979")?;
    options.listen = args.address("--listen", "0.0.0.0:0")?;
    options.cache = cache;
    options.keep_reading = args.flag("--keep-reading");
    options.cache_bytes = args.number("--cache-mb", 1024)? << 20;
    options.sharing = !args.flag("--no-sharing");
    options.source = args.value("--source")?;
    (options.sign_in, options.region) = args.sign_in()?;
    if let Some(extra) = args.folder()? {
        return Err(format!("unexpected argument {extra:?}"));
    }
    let node = node::start(&options).map_err(|e| format!("cannot start: {e}"))?;
    println!("node: {}", node.id);
    if let Some(alone) = &node.alone {
        println!("main system: {alone}");
    }
    if let Some(address) = &node.source {
        println!("files are read from: {address}");
    }
    if let Some(kept) = &node.key_from {
        println!("signing in with the key from: {kept}");
    }
    println!("listening for other nodes on: {}", node.listen);
    if let Some(dir) = &options.cache {
        println!("cache: {} blocks found in {}", node.found_in_cache, dir.display());
    }
    println!("http: {}", node.http);
    println!("ready");
    wait_forever()
}

fn args_address(name: &str, text: &str) -> Result<SocketAddr, String> {
    text.to_socket_addrs()
        .ok()
        .and_then(|mut found| found.next())
        .ok_or(format!("{name}: {text:?} is not an address (HOST:PORT)"))
}

/// The node that answers at the address in `text`.
fn node_at(name: &str, text: &str) -> Result<Near, String> {
    let address = args_address(name, text)?;
    Near::at(address).map_err(|e| {
        format!("no node takes files at {address}: {e}. Is `chorusdb node` running on this machine? {name} says where")
    })
}

/// Most files named one by one in a report; the rest are counted.
const LISTED: usize = 20;

/// Say how a publish or a change went. `what` names what was given, for
/// the case that the current version already holds it. `made` is the word
/// for what was done, and `sent` says what was sent.
fn report_as(outcome: &Outcome, what: &str, made: &str, sent: &str) {
    let would = if outcome.dry_run { "would be " } else { "" };
    let files = || {
        for (path, kind) in outcome.files.iter().take(LISTED) {
            let kind = match kind {
                Kind::Added => "added",
                Kind::Replaced => "replaced",
                Kind::Removed => "removed",
            };
            println!("  {would}{kind}: {path}");
        }
        if outcome.files.len() > LISTED {
            println!("  and {} more files", outcome.files.len() - LISTED);
        }
    };
    if outcome.files.is_empty() && outcome.uploaded_blobs > 0 {
        let action = if outcome.dry_run { "would restore" } else { "restored" };
        println!("version {} unchanged, {action} {sent}", outcome.version);
    } else if outcome.files.is_empty() {
        println!("version {} is already {what}; nothing sent", outcome.version);
    } else if outcome.dry_run {
        println!(
            "dry run: nothing sent, nothing changed. Version {} would follow version {}:",
            outcome.version + 1,
            outcome.version
        );
        files();
        println!("  would send {sent}");
    } else {
        println!("{made} version {}: sent {sent}", outcome.version);
        files();
        match outcome.retries {
            0 => {}
            1 => println!("  someone else published at the same moment; this change was made again on top of theirs"),
            n => println!(
                "  others published at the same moment; this change was made again on top of theirs, {n} times"
            ),
        }
    }
}

fn report(outcome: &Outcome, what: &str) {
    let sent = format!(
        "{} of {} blocks ({} bytes of {})",
        outcome.uploaded_blobs, outcome.total_blobs, outcome.uploaded_bytes, outcome.total_bytes
    );
    report_as(outcome, what, "published", &sent);
    let Some(handed) = &outcome.handed else { return };
    if handed.blobs > 0 {
        println!(
            "  also handed {} blocks ({} bytes) to the node on this machine ({}): other nodes can read them there",
            handed.blobs, handed.bytes, handed.node
        );
    }
    if handed.left_out > 0 {
        println!("  {} blocks were too much for that node: other nodes get them from the origin", handed.left_out);
    }
    if let Some(why) = &handed.problem {
        println!("  the node at {} took no more: {why}. The version is complete without it", handed.node);
    }
}

/// Refuse to send file data to a swarm that reads its files from a web
/// address: nodes would look for the blocks there and not find them.
fn files_go_to_the_swarm(join: SocketAddr, verb: &str) -> Result<(), String> {
    match registry::note(join).ok().flatten().as_deref().and_then(Note::read) {
        Some(Note { address, .. }) => Err(format!(
            "this swarm reads its files from {address} and keeps no file data itself, so `{verb}` has nowhere \
             to put one. Put the file at that address, then run `chorusdb index <its path>`"
        )),
        // No such address; or the swarm cannot be reached, which the
        // command itself then says.
        _ => Ok(()),
    }
}

fn run_index(mut args: Args) -> Result<(), String> {
    let target = args.target()?;
    let dry_run = args.flag("--dry-run");
    let all = args.flag("--all");
    let bucket = args.value("--bucket")?;
    let other = args.value("--source")?;
    let (sign_in, region) = args.sign_in()?;
    let named = args.plain()?;

    let note = registry::note(target.join)
        .map_err(|e| format!("cannot reach the swarm at {}: {e}", target.join))?
        .as_deref()
        .and_then(Note::read)
        .ok_or(
            "this swarm keeps its files' data itself: there is no web address to index. \
             Use publish, add or replace (or start it with `chorusdb serve --source URL`)",
        )?;
    let address = Address::parse(other.as_deref().unwrap_or(&note.address))?;
    let sign_in = node::sign_in_at(&address, sign_in, region.as_deref(), &note, other.is_some())?;
    let site = Site { address: address.clone(), sign_in };

    let (files, which) = match (all, named.is_empty()) {
        (true, false) => return Err("name the files, or say --all for every file there: not both".into()),
        (false, true) => {
            return Err(format!(
                "which files? Name their paths below {address}, or say --all for every file the address lists"
            ))
        }
        (false, false) if bucket.is_some() => return Err("--bucket goes with --all".into()),
        (false, false) => (named.into_iter().map(|path| (path, None)).collect::<Vec<_>>(), Indexed::Named),
        (true, true) => {
            let bucket = match &bucket {
                Some(text) => Address::parse(text)?,
                None => address.clone(),
            };
            let listed = Fetcher::new(site.clone()).list(&bucket).map_err(|e| {
                let hint = match e {
                    // Naming the files would not help.
                    WebError::SignIn(_) | WebError::Status { reason: Some(_), .. } => "",
                    _ => ". Name the files to index instead of --all",
                };
                format!("cannot list the files at {address}: {e}{hint}")
            })?;
            let mut files = Vec::with_capacity(listed.len());
            for (path, size) in listed {
                if valid_path(&path) {
                    files.push((path, Some(size)));
                } else {
                    println!("left out (a path like this cannot be in a version): {path:?}");
                }
            }
            (files, Indexed::Everything)
        }
    };

    println!("reading {} files at {address}", files.len());
    let count = std::sync::atomic::AtomicUsize::new(0);
    let scanned = source::scan_index(site, files, BLOCK_SIZE, &|path, len| {
        if count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < LISTED {
            println!("  read {path} ({len} bytes)");
        }
    })?;
    let (files, bytes, blocks) = (scanned.files.files().len(), scanned.file_bytes, scanned.block_count);
    println!("read {files} files, {bytes} bytes, {blocks} blocks of up to {BLOCK_SIZE} bytes");

    let outcome = publisher::index(scanned, which, target, dry_run).map_err(|e| format!("nothing changed: {e}"))?;
    let sent = format!(
        "{} lists ({} bytes); no file data: the files stay at {}",
        outcome.uploaded_blobs, outcome.uploaded_bytes, note.address
    );
    report_as(&outcome, "an index of these files as they are", "indexed as", &sent);
    Ok(())
}

fn run_hand(mut args: Args) -> Result<(), String> {
    let mut near = node_at("--node", &args.value("--node")?.unwrap_or_else(|| USUAL_NODE.to_string()))?;
    let place = args.value("--as")?;
    let named = args.plain()?;
    if named.is_empty() {
        return Err("which file?".into());
    }
    let only = named.len() == 1;
    let files = named.into_iter().map(PathBuf::from).map(|file| {
        let name = path_in_version(&file, place.as_deref(), only)?;
        Ok((file, name))
    });
    let files = files.collect::<Result<Vec<_>, String>>()?;
    // Each file could fit and still drive out the one before it, whose
    // address was printed already.
    let together: u64 = files.iter().filter_map(|(file, _)| std::fs::metadata(file).ok()).map(|meta| meta.len()).sum();
    if files.len() > 1 && together > near.takes {
        return Err(format!(
            "nothing is handed over: the files have {together} bytes together, and this node takes at most {} at a \
             time (half of what it may keep: --cache-mb on `chorusdb node`)",
            near.takes
        ));
    }
    for (file, name) in files {
        let address = near.file(&file, &name).map_err(|e| format!("{} is not handed over: {e}", file.display()))?;
        println!("{address}");
    }
    Ok(())
}

fn run_publish(mut args: Args) -> Result<(), String> {
    let mut target = args.target()?;
    target.near = args.near(target.key)?;
    let dry_run = args.flag("--dry-run");
    let folder = args.folder()?.ok_or("which folder?")?;
    files_go_to_the_swarm(target.join, "publish")?;
    let outcome =
        publisher::publish(&folder, target, BLOCK_SIZE, dry_run).map_err(|e| format!("not published: {e}"))?;
    report(&outcome, "this folder");
    Ok(())
}

/// The commands that change files one by one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Verb {
    Add,
    Replace,
    Remove,
}

/// Where the file on disk at `file` goes in the version: under its own
/// name, in the folder `--as` names (it ends in `/`), or at the path
/// `--as` names (then it must be the only file).
fn path_in_version(file: &std::path::Path, place: Option<&str>, only: bool) -> Result<String, String> {
    let name = || {
        file.file_name()
            .and_then(|name| name.to_str())
            .map(str::to_string)
            .ok_or(format!("{} has no file name to go by: say where it goes with --as", file.display()))
    };
    match place {
        None => name(),
        Some(folder) if folder.ends_with('/') => Ok(format!("{folder}{}", name()?)),
        Some(path) if only => Ok(path.to_string()),
        Some(path) => Err(format!("--as {path} names one file, and several were given: end it in / to mean a folder")),
    }
}

fn run_change(verb: Verb, mut args: Args) -> Result<(), String> {
    let mut target = args.target()?;
    if verb != Verb::Remove {
        target.near = args.near(target.key)?;
    }
    let dry_run = args.flag("--dry-run");
    let place = args.value("--as")?;
    let named = args.plain()?;
    if named.is_empty() {
        return Err(if verb == Verb::Remove { "which path? `chorusdb ls` lists them" } else { "which file?" }.into());
    }
    match verb {
        Verb::Add => files_go_to_the_swarm(target.join, "add")?,
        Verb::Replace => files_go_to_the_swarm(target.join, "replace")?,
        Verb::Remove => {}
    }
    let only = named.len() == 1;
    let mut edits = Vec::new();
    for name in named {
        edits.push(match verb {
            Verb::Remove if place.is_some() => return Err("--as goes with add and replace".into()),
            Verb::Remove => Edit::Remove { path: name },
            Verb::Add | Verb::Replace => {
                let file = PathBuf::from(name);
                let path = path_in_version(&file, place.as_deref(), only)?;
                if verb == Verb::Add {
                    Edit::Add { file, path }
                } else {
                    Edit::Replace { file, path }
                }
            }
        });
    }
    let outcome =
        publisher::change(&edits, target, BLOCK_SIZE, dry_run).map_err(|e| format!("nothing changed: {e}"))?;
    report(&outcome, "like that");
    Ok(())
}

fn run_ls(mut args: Args) -> Result<(), String> {
    let (join, key) = args.swarm()?;
    // Looking needs no writer's key; one that is named is not read.
    args.value("--writer-key")?;
    if let Some(extra) = args.plain()?.first() {
        return Err(format!("unexpected argument {extra:?}"));
    }
    // No change at all: the outcome holds the current version's files.
    let target = Target { join, key, writer: None, near: None };
    let outcome = publisher::change(&[], target, BLOCK_SIZE, true).map_err(|e| format!("cannot list: {e}"))?;
    let files = outcome.catalog.files();
    let bytes: u64 = files.iter().map(|file| file.len).sum();
    println!("version {}: {} files, {} bytes", outcome.version, files.len(), bytes);
    for file in files {
        println!("{:>15}  {}", file.len, file.path);
    }
    Ok(())
}

fn run_keygen(mut args: Args) -> Result<(), String> {
    let path = match args.value("--out")? {
        Some(path) => PathBuf::from(path),
        None => writers::default_key_path()
            .ok_or("there is no home folder to keep the key in: say where with --out FILE")?,
    };
    if let Some(extra) = args.plain()?.first() {
        return Err(format!("unexpected argument {extra:?}"));
    }
    let (signer, made) =
        writers::make_key(&path).map_err(|e| format!("cannot keep a key in {}: {e}", path.display()))?;
    let key = hex32(&signer.public_key().0);
    println!("writer key: {key}");
    println!("kept in: {}{}", path.display(), if made { "" } else { " (it was there already; nothing was changed)" });
    println!();
    println!("The file is the secret half: keep it to yourself. The key printed above is the public half.");
    println!("Send it to whoever runs `chorusdb serve`; they let you publish with:");
    println!("  chorusdb allow {key} --store <their store folder>");
    Ok(())
}

/// Say how many writers the list in `store` now holds.
fn say_allowed(store: &std::path::Path) -> Result<(), String> {
    let n = writers::read_list(store).map_err(|e| e.to_string())?.len();
    let who = match n {
        0 => "nobody".to_string(),
        1 => "1 writer".to_string(),
        n => format!("{n} writers"),
    };
    if writers::in_use(store) {
        println!("{who} may change this swarm now; a running `chorusdb serve` follows within a second");
    } else {
        // A mistyped path would otherwise go unnoticed.
        println!("{who} may change the swarm that is started with `chorusdb serve --store {}`", store.display());
        println!("(no swarm has been kept in that folder yet: check the path if one should have been)");
    }
    Ok(())
}

fn run_allow(mut args: Args) -> Result<(), String> {
    let store = args.store()?;
    let name = args.value("--name")?.unwrap_or_default();
    let mut rest = args.plain()?;
    if rest.len() != 1 {
        return Err("which key? `chorusdb keygen` prints it on the writer's machine".into());
    }
    let key = writers::parse_key(&rest.remove(0))?;
    let added = writers::allow(&store, key, &name).map_err(|e| format!("not allowed: {e}"))?;
    println!("{}: {}", if added { "allowed" } else { "was allowed already" }, hex32(&key.0));
    say_allowed(&store)
}

fn run_deny(mut args: Args) -> Result<(), String> {
    let store = args.store()?;
    let mut rest = args.plain()?;
    if rest.len() != 1 {
        return Err("whom? give a key or a name; `chorusdb writers` lists them".into());
    }
    let who = rest.remove(0);
    let gone = writers::deny(&store, &who).map_err(|e| format!("nothing changed: {e}"))?;
    if gone.is_empty() {
        return Err(format!("nothing changed: no writer with the key or the name {who:?} is on the list"));
    }
    for listed in &gone {
        println!("no longer allowed: {}  {}", hex32(&listed.key.0), listed.name);
    }
    say_allowed(&store)
}

fn run_writers(mut args: Args) -> Result<(), String> {
    let store = args.store()?;
    if let Some(extra) = args.plain()?.first() {
        return Err(format!("unexpected argument {extra:?}"));
    }
    let list = writers::read_list(&store).map_err(|e| format!("cannot read the list: {e}"))?;
    if list.is_empty() {
        println!("nobody may change this swarm over the network (unless it is served with --open)");
    }
    for listed in &list {
        println!("{}  {}", hex32(&listed.key.0), listed.name);
    }
    Ok(())
}

fn run_local(mut args: Args) -> Result<(), String> {
    let nodes = args.number("--nodes", 2)? as usize;
    let port = u16::try_from(args.number("--port", 7979)?).map_err(|_| "--port is too large")?;
    let cache_mb = args.number("--cache-mb", 1024)?;
    let origin_link = args.origin_link()?;
    let sharing = !args.flag("--no-sharing");
    // For comparison with the first measurement: nodes do not wait for a
    // block that is already on its way to a neighbour.
    let share_fetches = !args.flag("--no-shared-fetches");
    let folder = args.folder()?.ok_or("which folder?")?;
    if nodes == 0 || nodes > 64 {
        return Err("--nodes must be between 1 and 64".into());
    }

    let published =
        publish_dir(&folder, BLOCK_SIZE).map_err(|e| format!("cannot publish {}: {e}", folder.display()))?;
    println!(
        "published {} files, {} bytes, {} blocks of up to {} bytes",
        published.files.files().len(),
        published.file_bytes,
        published.blocks,
        BLOCK_SIZE
    );
    let options = Options {
        first_port: port,
        timeout: Duration::from_secs(600),
        sharing,
        share_fetches,
        origin_link,
        ..Options::new(nodes, cache_mb << 20)
    };
    let swarm = local::start(&published, &options).map_err(|e| format!("cannot start: {e}"))?;
    for (i, node) in swarm.nodes.iter().enumerate() {
        println!("node {} answers on http://{}", i + 1, node.http);
    }
    for file in published.files.files() {
        println!("  /latest/{}  ({} bytes)", file.path, file.len);
    }
    println!("ready");
    wait_forever()
}

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next();
    let rest = Args { rest: args.collect() };
    let result = match command.as_deref() {
        Some("serve") => run_serve(rest),
        Some("node") => run_node(rest),
        Some("publish") => run_publish(rest),
        Some("add") => run_change(Verb::Add, rest),
        Some("replace") => run_change(Verb::Replace, rest),
        Some("rm") => run_change(Verb::Remove, rest),
        Some("ls") => run_ls(rest),
        Some("index") => run_index(rest),
        Some("hand") => run_hand(rest),
        Some("keygen") => run_keygen(rest),
        Some("allow") => run_allow(rest),
        Some("deny") => run_deny(rest),
        Some("writers") => run_writers(rest),
        Some("local") => run_local(rest),
        Some("help" | "--help" | "-h") | None => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Some(other) => {
            eprintln!("chorusdb: unknown command {other:?}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("chorusdb: {why}");
            ExitCode::FAILURE
        }
    }
}
