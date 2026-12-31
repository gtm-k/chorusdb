//! Exercise the same store across independent server lifetimes.
mod common;

use std::fs;
use std::path::Path;

use chorusdb::publish::BLOCK_SIZE;
use chorusdb::serve::{start, ServeOptions};
use common::Folder;

fn serve_options(root: &Path) -> ServeOptions {
    ServeOptions {
        store: root.join("store"),
        folder: Some(root.join("data")),
        listen: "127.0.0.1:0".parse().unwrap(),
        origin_link: None,
        block_size: BLOCK_SIZE,
        open: false,
        source: None,
        source_mbit: None,
        sign_in: None,
        region: None,
    }
}

#[test]
fn one_server_owns_the_store_until_it_stops() {
    let root = Folder::new("store-owner", &[("data/a", vec![1])]);
    let options = serve_options(&root.0);
    let first = start(&options).unwrap();
    let head = first.head;
    // A second listener on different ports must not get as far as a folder scan.
    fs::write(root.0.join("data/b"), [2]).unwrap();
    assert!(matches!(start(&options), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock));
    drop(first);
    let resumed = start(&ServeOptions { folder: None, ..serve_options(&root.0) }).unwrap();
    assert_eq!(resumed.head, head);
    resumed.shutdown();
    assert_eq!(start(&options).unwrap().head.version, head.version + 1);
}

#[test]
fn reject_overlap_before_creating_signing_material() {
    let root = Folder::new("store-overlap", &[("data/a", vec![1])]);
    for dir in ["data", "data/state", "."] {
        let mut options = serve_options(&root.0);
        options.store = root.0.join(dir);
        assert!(start(&options).is_err());
        assert!(!options.store.join("key").exists());
    }
    #[cfg(unix)]
    {
        let options = serve_options(&root.0);
        std::os::unix::fs::symlink(root.0.join("data"), &options.store).unwrap();
        assert!(start(&options).is_err());
        assert!(!options.store.join("key").exists());
    }
}

#[test]
fn rejected_source_changes_leave_the_previous_configuration_intact() {
    let root = Folder::new("store-source", &[("data/a", vec![1])]);
    let mut options = serve_options(&root.0);
    let config = options.store.join("source");
    options.source = Some("https://example.org/files/".into());
    assert!(start(&options).is_err());
    assert!(!config.exists());
    options.folder = None;
    start(&options).unwrap().shutdown();
    let saved = fs::read(&config).unwrap();

    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    options.listen = occupied.local_addr().unwrap();
    options.source = Some("https://example.org/other/".into());
    options.source_mbit = Some(42);
    assert!(start(&options).is_err());
    assert_eq!(fs::read(config).unwrap(), saved);
}

#[test]
fn signing_in_is_remembered_for_the_address_it_was_said_for() {
    let root = Folder::new("store-sign-in", &[]);
    let mut plain = serve_options(&root.0);
    plain.folder = None;
    let config = plain.store.join("source");
    let bucket = "https://bucket.example/lake/";
    let start_with = |source: Option<&str>, sign_in: Option<bool>, region: Option<&str>| {
        let options = ServeOptions {
            store: plain.store.clone(),
            source: source.map(str::to_string),
            sign_in,
            region: region.map(str::to_string),
            folder: None,
            ..serve_options(&root.0)
        };
        let serving = start(&options).map_err(|e| e.to_string())?;
        let sign_in = serving.sign_in;
        serving.shutdown();
        Ok::<_, String>((sign_in, fs::read_to_string(&config).unwrap()))
    };
    let private = format!("{bucket}\nsign in\nregion eu-west-1\n");
    assert_eq!(start_with(Some(bucket), Some(true), Some("eu-west-1")).unwrap(), (true, private.clone()));
    // Said once is enough, with the address named again or not.
    assert_eq!(start_with(None, None, None).unwrap(), (true, private.clone()));
    assert_eq!(start_with(Some(bucket), None, None).unwrap(), (true, private.clone()));
    // What cannot be right is refused and changes nothing.
    assert!(start_with(None, None, Some("eu west 1")).unwrap_err().contains("region"));
    assert!(start_with(None, Some(false), Some("eu-west-1")).unwrap_err().contains("goes with --sign-in"));
    assert_eq!(fs::read_to_string(&config).unwrap(), private);
    // It does not carry over to another address, and can be taken back.
    let other = "https://other.example/";
    assert_eq!(start_with(Some(other), None, None).unwrap(), (false, format!("{other}\n")));
    assert_eq!(start_with(None, Some(true), None).unwrap(), (true, format!("{other}\nsign in\n")));
    assert_eq!(start_with(None, Some(false), None).unwrap(), (false, format!("{other}\n")));

    // A store that holds its files itself has no address to sign in at.
    let own = Folder::new("store-sign-in-own", &[("data/a", vec![1])]);
    let options = ServeOptions { sign_in: Some(true), ..serve_options(&own.0) };
    assert!(start(&options).err().unwrap().to_string().contains("this store has none"));
}

#[test]
fn an_incomplete_store_requires_repair_before_restart() {
    let root = Folder::new("store-repair", &[("data/a", b"hello".to_vec())]);
    let options = serve_options(&root.0);
    let server = start(&options).unwrap();
    let head = server.head;
    server.shutdown();
    let name = chorusdb_core::Hash::of(b"hello").to_string();
    let block = options.store.join("blocks").join(&name[..2]).join(name);
    let resume = ServeOptions { folder: None, ..serve_options(&root.0) };

    fs::write(&block, b"he").unwrap();
    assert!(start(&resume).is_err());
    // An explicit scan can restore missing, truncated and same-length corrupt files.
    for damage in [Some(&b"he"[..]), None, Some(&b"wrong"[..])] {
        match damage {
            Some(bytes) => fs::write(&block, bytes).unwrap(),
            None => fs::remove_file(&block).unwrap(),
        }
        let repaired = start(&options).unwrap();
        assert_eq!(repaired.head, head);
        assert_eq!(repaired.scan.unwrap().new_blobs, 1);
        assert_eq!(fs::read(&block).unwrap(), b"hello");
        repaired.shutdown();
    }
    assert_eq!(start(&resume).unwrap().head, head);
}
