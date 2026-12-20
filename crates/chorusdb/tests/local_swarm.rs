//! End to end on real sockets: publish a folder, start a local swarm, read
//! the files back through the nodes' HTTP doors and compare every byte.

mod common;

use std::time::Duration;

use chorusdb::http::tag_text;
use chorusdb::local::{self, LocalSwarm, Options};
use chorusdb::publish::publish_dir;
use common::{content, http, Folder};

const BLOCK: u32 = 4096;

fn start(folder: &Folder, nodes: usize, cache_bytes: u64) -> LocalSwarm {
    let published = publish_dir(&folder.0, BLOCK).unwrap();
    let options = Options::new(nodes, cache_bytes);
    local::start(&published, &options).unwrap()
}

#[test]
fn files_come_back_byte_for_byte_through_every_door() {
    let big = content(1, 10 * BLOCK as usize + 123);
    let files = [
        ("empty.bin", Vec::new()),
        ("one.bin", vec![7u8]),
        ("exact.bin", content(2, BLOCK as usize)),
        ("sales/2026/big.parquet", big.clone()),
    ];
    let folder = Folder::new("bytes", &files);
    let swarm = start(&folder, 3, 1 << 30);
    for node in &swarm.nodes {
        for (path, bytes) in &files {
            for form in ["/latest/", "/v/1/"] {
                let target = format!("{form}{path}");
                let head = http(node.http, "HEAD", &target, &[]);
                assert_eq!(head.status, 200, "{target}");
                assert_eq!(head.header("content-length"), Some(bytes.len().to_string().as_str()));
                assert_eq!(head.header("accept-ranges"), Some("bytes"));
                assert!(head.body.is_empty());
                let whole = http(node.http, "GET", &target, &[]);
                assert_eq!(whole.status, 200);
                assert_eq!(&whole.body, bytes, "{target}");
                assert_eq!(whole.header("etag"), head.header("etag"));
            }
        }
    }
    // Ranges of every shape, across block edges.
    let addr = swarm.nodes[1].http;
    let target = "/latest/sales/2026/big.parquet";
    let n = big.len();
    let b = BLOCK as usize;
    let cases: Vec<(String, usize, usize)> = vec![
        ("bytes=0-0".into(), 0, 0),
        (format!("bytes={}-{}", b - 1, b), b - 1, b),
        (format!("bytes={}-{}", b, 3 * b - 1), b, 3 * b - 1),
        (format!("bytes=5-{}", 7 * b + 9), 5, 7 * b + 9),
        (format!("bytes={}-", n - 10), n - 10, n - 1),
        ("bytes=-300".into(), n - 300, n - 1),
        (format!("bytes=100-{}", 10 * n), 100, n - 1),
    ];
    for (range, first, last) in cases {
        let a = http(addr, "GET", target, &[("Range", &range)]);
        assert_eq!(a.status, 206, "{range}");
        assert_eq!(a.body, big[first..=last], "{range}");
        assert_eq!(a.header("content-range"), Some(format!("bytes {first}-{last}/{n}").as_str()));
    }
    let past = http(addr, "GET", target, &[("Range", &format!("bytes={n}-"))]);
    assert_eq!(past.status, 416);
    assert_eq!(past.header("content-range"), Some(format!("bytes */{n}").as_str()));

    assert_eq!(http(addr, "GET", "/latest/nothing.bin", &[]).status, 404);
    assert_eq!(http(addr, "GET", "/v/9/one.bin", &[]).status, 404);
    assert_eq!(http(addr, "GET", "/latest/../secret", &[]).status, 404);
    assert_eq!(http(addr, "GET", "/elsewhere", &[]).status, 404);
    assert_eq!(http(addr, "POST", "/latest/one.bin", &[]).status, 405);
    let status = http(addr, "GET", "/", &[]);
    assert_eq!(status.status, 200);
    assert!(String::from_utf8(status.body).unwrap().contains("current version: 1"));

    for node in &swarm.nodes {
        assert_eq!(node.report.lock().unwrap().stats.verify_failures, 0);
        assert!(node.report.lock().unwrap().errors.is_empty());
    }
    swarm.shutdown();
}

#[test]
fn a_reader_can_ask_which_files_there_are() {
    let files = [
        ("a.parquet", content(1, 10)),
        ("sales/2023/q1.parquet", content(2, 20)),
        ("sales/2023/q2.parquet", content(3, 30)),
        ("sales/2024.parquet", content(4, 5000)),
    ];
    let folder = Folder::new("listing", &files);
    let swarm = start(&folder, 2, 1 << 30);
    let addr = swarm.nodes[1].http;
    let text = |target: &str| {
        let a = http(addr, "GET", target, &[]);
        assert_eq!(a.status, 200, "{target}");
        String::from_utf8(a.body).unwrap()
    };

    // The plain list: sizes and paths, for the whole version or a folder.
    let all =
        "bytes\tpath\n10\ta.parquet\n20\tsales/2023/q1.parquet\n30\tsales/2023/q2.parquet\n5000\tsales/2024.parquet\n";
    for target in ["/latest/", "/latest", "/v/1/"] {
        assert_eq!(text(target), all, "{target}");
    }
    assert_eq!(text("/latest/sales/2023/"), "bytes\tpath\n20\tsales/2023/q1.parquet\n30\tsales/2023/q2.parquet\n");
    assert_eq!(text("/v/1/sales/2023/"), text("/latest/sales/2023/"));
    assert_eq!(text("/latest/nothing/"), "bytes\tpath\n");
    assert_eq!(http(addr, "GET", "/v/9/", &[]).status, 404);
    let listed = http(addr, "GET", "/latest/", &[]);
    assert!(listed.header("content-type").unwrap().starts_with("text/tab-separated-values"));
    let head = http(addr, "HEAD", "/latest/", &[]);
    assert_eq!((head.status, head.body.len()), (200, 0));

    // The list as an S3 bucket words it, which is what `s3://latest/*.parquet` asks for.
    let keys = |target: &str| -> Vec<String> {
        text(target).split("<Key>").skip(1).map(|s| s.split("</Key>").next().unwrap().to_string()).collect()
    };
    let xml = http(addr, "GET", "/latest/?list-type=2", &[]);
    assert_eq!(xml.header("content-type"), Some("application/xml"));
    assert_eq!(
        keys("/latest/?list-type=2&encoding-type=url"),
        ["a.parquet", "sales/2023/q1.parquet", "sales/2023/q2.parquet", "sales/2024.parquet"]
    );
    assert_eq!(keys("/latest?list-type=2&prefix=sales%2F2023%2F"), ["sales/2023/q1.parquet", "sales/2023/q2.parquet"]);
    let top = text("/latest/?list-type=2&delimiter=%2F");
    assert!(top.contains("<Key>a.parquet</Key>") && top.contains("<CommonPrefixes><Prefix>sales/</Prefix>"));
    assert!(top.contains("<Size>10</Size>"));
    // Each name in the list is the address of the file, with the tag it will be served under.
    let tag = http(addr, "HEAD", "/latest/a.parquet", &[]).header("etag").unwrap().replace('"', "&quot;");
    assert!(top.contains(&format!("<ETag>{tag}</ETag>")));

    // Every version in one bucket, under its number.
    assert_eq!(keys("/v/?list-type=2&prefix=1%2Fsales%2F2024"), ["1/sales/2024.parquet"]);
    assert_eq!(http(addr, "GET", "/v/1/sales/2024.parquet", &[]).body, files[3].1);
    assert!(text("/v/?list-type=2&delimiter=%2F").contains("<CommonPrefixes><Prefix>1/</Prefix>"));
    assert!(keys("/v/?list-type=2&prefix=9%2F").is_empty(), "a version this node does not know holds nothing");
    let unknown = http(addr, "GET", "/v/9/sales/2024.parquet", &[]);
    assert_eq!(unknown.status, 404);
    assert!(String::from_utf8_lossy(&unknown.body).contains("does not know that version"), "the reason is given");

    assert_eq!(http(addr, "GET", "/latest/?list-type=2&prefix=%zz", &[]).status, 400);
    assert_eq!(http(addr, "POST", "/latest/?list-type=2", &[]).status, 405);
}

#[test]
fn a_reader_that_names_a_tag_gets_that_file() {
    let bytes = content(3, 3 * BLOCK as usize);
    let folder = Folder::new("tags", &[("a.bin", bytes.clone()), ("b.bin", content(4, 100))]);
    let swarm = start(&folder, 1, 1 << 30);
    let addr = swarm.nodes[0].http;
    let tag = http(addr, "HEAD", "/latest/a.bin", &[]).header("etag").unwrap().to_string();
    assert_eq!(tag.len(), 66);

    // The right tag: served. The same, on the address pinned to version 1.
    for target in ["/latest/a.bin", "/v/1/a.bin"] {
        let a = http(addr, "GET", target, &[("Range", "bytes=10-19"), ("If-Match", &tag)]);
        assert_eq!((a.status, a.body.as_slice()), (206, &bytes[10..20]), "{target}");
    }
    // A tag nothing was published under.
    let other = tag_text(&chorusdb_core::Hash::of(b"no such file list"));
    assert_eq!(http(addr, "GET", "/latest/a.bin", &[("If-Match", &other)]).status, 412);
    // Tags must match the path as well as naming a real file.
    let b_tag = http(addr, "HEAD", "/v/1/b.bin", &[]).header("etag").unwrap().to_string();
    for target in ["/v/1/a.bin", "/latest/a.bin", "/latest/absent"] {
        assert_eq!(http(addr, "GET", target, &[("If-Match", &b_tag)]).status, 412, "{target}");
    }
    let either = format!("{b_tag}, {tag}");
    assert_eq!(http(addr, "GET", "/latest/a.bin", &[("If-Match", &either)]).body, bytes);
    // "Only if it has changed": it has not.
    assert_eq!(http(addr, "GET", "/latest/a.bin", &[("If-None-Match", &tag)]).status, 304);
    assert_eq!(http(addr, "GET", "/latest/a.bin", &[("If-None-Match", &b_tag)]).status, 200);
    swarm.shutdown();
}

#[test]
fn the_version_number_is_available_even_with_no_files() {
    let folder = Folder::new("empty-version", &[]);
    let swarm = start(&folder, 1, 1 << 20);
    let response = http(swarm.nodes[0].http, "GET", "/version", &[]);
    assert_eq!(response.status, 200);
    assert_eq!(response.body, b"1\n");
    assert_eq!(response.header("cache-control"), Some("no-store"));
    swarm.shutdown();
}

#[test]
fn a_range_uses_the_verified_first_blocks_only_once() {
    let b = BLOCK as usize;
    let bytes = content(11, 12 * b);
    let folder = Folder::new("range-once", &[("data", bytes.clone())]);
    // No cache space to hide a second fetch. HEAD primes just the metadata.
    let swarm = start(&folder, 1, 0);
    let addr = swarm.nodes[0].http;
    assert_eq!(http(addr, "HEAD", "/latest/data", &[]).status, 200);
    let before = swarm.origin.lock().unwrap().bytes_served;
    let answer = http(addr, "GET", "/latest/data", &[("Range", "bytes=123-")]);
    assert_eq!(answer.status, 206);
    assert_eq!(answer.body, bytes[123..]);
    let after = swarm.origin.lock().unwrap().bytes_served;
    assert_eq!(after - before, bytes.len() as u64);
    swarm.shutdown();
}

#[test]
fn the_second_node_gets_blocks_from_the_first() {
    let bytes = content(5, 200 * BLOCK as usize);
    let folder = Folder::new("peers", &[("t.parquet", bytes.clone())]);
    let swarm = start(&folder, 2, 1 << 30);
    assert_eq!(http(swarm.nodes[0].http, "GET", "/latest/t.parquet", &[]).body, bytes);
    // Give the first node's batched report (100 ms) time to reach the directory.
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(http(swarm.nodes[1].http, "GET", "/latest/t.parquet", &[]).body, bytes);

    let first = swarm.nodes[0].report.lock().unwrap().stats;
    let second = swarm.nodes[1].report.lock().unwrap().stats;
    assert_eq!(first.bytes_from_peers, 0);
    assert!(first.bytes_from_origin >= bytes.len() as u64);
    assert!(second.bytes_from_peers > 0, "the second node used its neighbour: {second:?}");
    assert_eq!(first.bytes_served, second.bytes_from_peers);
    assert_eq!(first.verify_failures + second.verify_failures, 0);
    // Reading again costs nothing: the node kept the blocks.
    let before = swarm.origin.lock().unwrap().bytes_served;
    assert_eq!(http(swarm.nodes[1].http, "GET", "/latest/t.parquet", &[]).body, bytes);
    assert_eq!(swarm.origin.lock().unwrap().bytes_served, before);
    assert_eq!(swarm.nodes[1].report.lock().unwrap().stats.bytes_from_peers, second.bytes_from_peers);
    swarm.shutdown();
}

#[test]
fn a_small_cache_still_serves_a_large_file() {
    // The cache holds 16 blocks; the file has 300.
    let bytes = content(6, 300 * BLOCK as usize + 1);
    let folder = Folder::new("small-cache", &[("t.bin", bytes.clone())]);
    let swarm = start(&folder, 1, 16 * BLOCK as u64);
    assert_eq!(http(swarm.nodes[0].http, "GET", "/latest/t.bin", &[]).body, bytes);
    let a = http(swarm.nodes[0].http, "GET", "/latest/t.bin", &[("Range", "bytes=4000-9000")]);
    assert_eq!(a.body, bytes[4000..=9000]);
    let stats = swarm.nodes[0].report.lock().unwrap().stats;
    assert!(stats.evictions > 0);
    assert!(stats.peak_cache_bytes <= (16 + 8 + 1) * BLOCK as u64, "{stats:?}");
    swarm.shutdown();
}

#[test]
fn without_sharing_every_node_reads_from_the_origin() {
    let bytes = content(7, 50 * BLOCK as usize);
    let folder = Folder::new("baseline", &[("t.bin", bytes.clone())]);
    let published = publish_dir(&folder.0, BLOCK).unwrap();
    let swarm = local::start(&published, &Options { sharing: false, ..Options::new(2, 1 << 30) }).unwrap();
    for node in &swarm.nodes {
        // The address fixed to a version works before anything else was asked.
        assert_eq!(http(node.http, "GET", "/v/1/t.bin", &[]).body, bytes);
        let stats = node.report.lock().unwrap().stats;
        assert_eq!(stats.bytes_from_peers, 0);
        assert!(stats.bytes_from_origin >= bytes.len() as u64);
    }
    assert_eq!(swarm.coordinator.lock().unwrap().directory_pairs, 0);
    swarm.shutdown();
}

#[test]
fn a_far_origin_is_slow_and_a_neighbour_is_not() {
    use chorusdb_net::tcp::Link;
    // 64 blocks of 4 KB through a link of 1 MB a second, 40 ms late.
    let bytes = content(8, 64 * BLOCK as usize);
    let folder = Folder::new("far", &[("t.bin", bytes.clone())]);
    let published = publish_dir(&folder.0, BLOCK).unwrap();
    let link = Link { delay: Duration::from_millis(40), rate: 1_000_000 };
    let swarm = local::start(&published, &Options { origin_link: Some(link), ..Options::new(2, 1 << 30) }).unwrap();
    let t = std::time::Instant::now();
    assert_eq!(http(swarm.nodes[0].http, "GET", "/latest/t.bin", &[]).body, bytes);
    let first = t.elapsed();
    assert!(first >= Duration::from_millis(250), "the far origin was too fast: {first:?}");
    std::thread::sleep(Duration::from_millis(400));
    let t = std::time::Instant::now();
    assert_eq!(http(swarm.nodes[1].http, "GET", "/latest/t.bin", &[]).body, bytes);
    let second = t.elapsed();
    let stats = swarm.nodes[1].report.lock().unwrap().stats;
    assert!(stats.bytes_from_peers > stats.bytes_from_origin, "{stats:?}");
    assert!(second < first, "the neighbour was no faster: {second:?} against {first:?}");
    swarm.shutdown();
}
