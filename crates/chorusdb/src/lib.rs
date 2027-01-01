//! # ChorusDB
//!
//! Serve files to the query engines people already use.
//!
//! ChorusDB does not answer questions. It brings the bytes: a folder of
//! files (Parquet, typically) is cut into blocks named by their hash
//! ([`publish`]); a node on the reader's machine fetches the blocks a
//! reader asks for from other nodes or the origin, checks each against its
//! name and keeps it ([`reader`]); and DuckDB, Polars or any other program
//! reads the files from that node over plain HTTP with byte ranges
//! ([`http`]).
//!
//! Three ways to run it:
//!
//! * [`serve`] and [`node`]: the pieces as separate programs, on one
//!   machine or several. The origin and coordinator keep their blocks, the
//!   signing key and the head in a folder; a node may keep its cache in
//!   one. [`publisher`] sends a changed folder, or single files, to a
//!   running swarm; who may do that is the serving side's list of writers
//!   ([`writers`]).
//! * [`local`]: a whole swarm inside one program, in memory, for trying
//!   things out and for tests.
//!
//! The files can also stay where they already are, at a web address the
//! nodes can reach: the swarm then keeps only the lists that describe
//! them, and nodes read the blocks from that address ([`source`], [`web`]),
//! signing in if it is a private bucket ([`sign_in`]).
//!
//! A program that has just made a file can hand it to the node on its own
//! machine, and other nodes read it there: [`hand`].
#![forbid(unsafe_code)]

pub mod disk;
pub mod hand;
pub mod http;
pub mod kept;
pub mod listing;
pub mod local;
pub mod node;
pub mod publish;
pub mod publisher;
pub mod reader;
pub mod serve;
pub mod sign_in;
pub mod source;
pub mod web;
pub mod writers;

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;

/// The server locks this file. Its presence also keeps the store out of folder scans.
pub(crate) const STORE_MARKER: &str = ".chorusdb-store";

/// Listen on `address`. A failure names the address and `option`, the
/// way to choose another: this program opens several addresses, and
/// "address already in use" alone does not say which one was taken.
pub(crate) fn listen_on(address: SocketAddr, option: &str) -> io::Result<TcpListener> {
    TcpListener::bind(address)
        .map_err(|e| io::Error::new(e.kind(), format!("cannot listen on {address}: {e}. {option} chooses another")))
}

/// 32 bytes from the operating system's random source.
pub fn random_seed() -> std::io::Result<[u8; 32]> {
    let mut seed = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut seed)?;
    Ok(seed)
}

/// Replace the file at `path` with `bytes`, so that after a power cut it
/// holds either the old bytes or the new, never a mix.
pub(crate) fn write_whole(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let folder = path.parent().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "a file needs a folder"))?;
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    std::fs::File::open(folder)?.sync_all()
}

/// 32 bytes as 64 hex digits.
pub fn hex32(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// 64 lower-case hex digits as 32 bytes.
pub fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    let bytes = text.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let digit = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 32];
    for (i, pair) in bytes.chunks(2).enumerate() {
        out[i] = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_taken_address_is_named_with_the_way_to_choose_another() {
        let first = listen_on("127.0.0.1:0".parse().unwrap(), "--http HOST:PORT").unwrap();
        let address = first.local_addr().unwrap();
        let error = listen_on(address, "--http HOST:PORT").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        let said = error.to_string();
        assert!(said.contains(&address.to_string()) && said.contains("--http HOST:PORT"), "{said}");
    }
}
