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
