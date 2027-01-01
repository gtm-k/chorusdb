//! Helpers shared by the end-to-end tests.
#![allow(dead_code)]

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

/// Bytes that differ from block to block and from file to file.
pub fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 32) as u8
        })
        .collect()
}

pub struct Folder(pub PathBuf);

impl Folder {
    pub fn new(name: &str, files: &[(&str, Vec<u8>)]) -> Folder {
        let root = std::env::temp_dir().join(format!("chorusdb-test-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        for (path, bytes) in files {
            let full = root.join(path);
            fs::create_dir_all(full.parent().unwrap()).unwrap();
            fs::write(full, bytes).unwrap();
        }
        fs::create_dir_all(&root).unwrap();
        Folder(root)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub struct Answer {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Answer {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }
}

/// One request on its own connection.
pub fn http(addr: SocketAddr, method: &str, target: &str, headers: &[(&str, &str)]) -> Answer {
    let mut all = vec![("Host", "test")];
    all.extend(headers);
    send(addr, method, target, &all, &[])
}

/// A `PUT` of `body`, as a program on this machine sends it.
pub fn put(addr: SocketAddr, target: &str, body: &[u8]) -> Answer {
    send(addr, "PUT", target, &[("Host", &addr.to_string()), ("Content-Length", &body.len().to_string())], body)
}

/// One request with exactly these headers and this body.
pub fn send(addr: SocketAddr, method: &str, target: &str, headers: &[(&str, &str)], body: &[u8]) -> Answer {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut req = format!("{method} {target} HTTP/1.1\r\nConnection: close\r\n");
    for (n, v) in headers {
        req.push_str(&format!("{n}: {v}\r\n"));
    }
    req.push_str("\r\n");
    // In one piece. A request that is refused for its headers may be answered,
    // and the connection closed, before a second piece is sent.
    stream.write_all(&[req.as_bytes(), body].concat()).unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    let mut input = BufReader::new(stream);
    let mut line = String::new();
    input.read_line(&mut line).unwrap_or_else(|e| panic!("no answer to {method} {target}: {e}"));
    let status: u16 = line.split(' ').nth(1).unwrap().parse().unwrap();
    let mut headers = Vec::new();
    loop {
        line.clear();
        input.read_line(&mut line).unwrap();
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        let (n, v) = l.split_once(':').unwrap();
        headers.push((n.to_ascii_lowercase(), v.trim().to_string()));
    }
    let mut body = Vec::new();
    input.read_to_end(&mut body).unwrap();
    Answer { status, headers, body }
}
