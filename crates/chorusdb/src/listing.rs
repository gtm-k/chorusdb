//! Which files a version holds, for readers that ask.
//!
//! A reader can ask the door for a list in two forms:
//!
//! * **Plain.** `GET /latest/` or `/v/<version>/`, or either with folders
//!   after it (`/latest/sales/`): one line per file, its size in bytes and
//!   its path, separated by a tab, under a heading line. Easy to read by
//!   eye, by a script, or by `read_csv`.
//! * **As an S3 bucket lists its objects** (`?list-type=2`). This is the
//!   form DuckDB, Polars and most other tools speak when given an
//!   `s3://` address, and it is what makes patterns such as
//!   `s3://latest/sales/*.parquet` work: the tool asks for the names
//!   under a prefix and picks the ones that fit.
//!
//!   There are two buckets. `latest` holds the files of the current
//!   version. `v` holds every version the node knows, each under its
//!   number: `s3://v/12/sales/june.parquet`.
//!
//! Only reading is offered. Nothing here checks a signature on the
//! request: the door is as open to an `s3://` reader as to any other.
//!
//! This module is the wording of the answers. It does no input or output.

use chorusdb_core::FileEntry;

/// Most names in one S3 answer, as S3 itself has it.
pub const MAX_KEYS: usize = 1000;

/// The parts of a request's query (`?a=b&c=d`), percent-escapes undone.
/// `None` if an escape is malformed.
pub fn query_pairs(query: &str) -> Option<Vec<(String, String)>> {
    let mut out = Vec::new();
    for part in query.split('&').filter(|p| !p.is_empty()) {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        out.push((unescape(name)?, unescape(value)?));
    }
    Some(out)
}

fn unescape(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            out.push(u8::from_str_radix(s.get(i + 1..i + 3)?, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// What an S3 list request asks for.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct S3Ask {
    /// Only names that start with this.
    pub prefix: String,
    /// Names with this in them after the prefix are rolled up into one
    /// "folder" entry. Empty: no rolling up.
    pub delimiter: String,
    /// Most entries in the answer.
    pub max_keys: usize,
    /// Only names after this one (`start-after`).
    pub start_after: String,
    /// Where an earlier, cut-off answer stopped (`continuation-token`).
    pub token: String,
    /// Whether names in the answer are to be percent-escaped.
    pub escape: bool,
}

impl S3Ask {
    /// Read the request's query. `None` if it is not an S3 list request
    /// (no `list-type`).
    pub fn from_query(pairs: &[(String, String)]) -> Option<S3Ask> {
        let get = |name: &str| pairs.iter().find(|(n, _)| n == name).map(|(_, v)| v.clone());
        get("list-type")?;
        let max_keys = get("max-keys").and_then(|v| v.parse::<usize>().ok()).unwrap_or(MAX_KEYS).min(MAX_KEYS);
        Some(S3Ask {
            prefix: get("prefix").unwrap_or_default(),
            delimiter: get("delimiter").unwrap_or_default(),
            max_keys,
            start_after: get("start-after").unwrap_or_default(),
            token: get("continuation-token").unwrap_or_default(),
            escape: get("encoding-type").as_deref() == Some("url"),
        })
    }
}

/// One line of an S3 answer before it is worded.
#[derive(Debug, PartialEq, Eq)]
enum Item<'a> {
    File(String, &'a FileEntry),
    Folder(String),
}

fn xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c if (c as u32) < 0x20 => out.push_str(&format!("&#{};", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// A name as it stands in the answer: percent-escaped if asked for (all
/// but letters, digits and `-_.~/`), then made safe for XML.
fn name(s: &str, escape: bool) -> String {
    if !escape {
        return xml(s);
    }
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The answer to an S3 list request, as XML.
///
/// `files` are a version's files in ascending path order. `lead` is put in
/// front of every path to make its S3 name ("" in the bucket `latest`,
/// "12/" for version 12 in the bucket `v`).
pub fn s3_answer(bucket: &str, lead: &str, files: &[FileEntry], ask: &S3Ask) -> String {
    let mut items: Vec<Item> = Vec::new();
    let mut cut = false;
    for f in files {
        let key = format!("{lead}{}", f.path);
        if !key.starts_with(&ask.prefix) || (!ask.start_after.is_empty() && key <= ask.start_after) {
            continue;
        }
        let rest = &key[ask.prefix.len()..];
        let item = match (ask.delimiter.is_empty(), rest.find(&ask.delimiter)) {
            (false, Some(i)) => Item::Folder(key[..ask.prefix.len() + i + ask.delimiter.len()].to_string()),
            _ => Item::File(key, f),
        };
        let mark = match &item {
            Item::File(k, _) | Item::Folder(k) => k.as_str(),
        };
        if (!ask.token.is_empty() && mark <= ask.token.as_str()) || items.last() == Some(&item) {
            continue;
        }
        if items.len() == ask.max_keys {
            cut = true;
            break;
        }
        items.push(item);
    }
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    out.push_str(&format!("<Name>{}</Name>", xml(bucket)));
    out.push_str(&format!("<Prefix>{}</Prefix>", name(&ask.prefix, ask.escape)));
    if !ask.delimiter.is_empty() {
        out.push_str(&format!("<Delimiter>{}</Delimiter>", name(&ask.delimiter, ask.escape)));
    }
    if !ask.start_after.is_empty() {
        out.push_str(&format!("<StartAfter>{}</StartAfter>", name(&ask.start_after, ask.escape)));
    }
    if !ask.token.is_empty() {
        out.push_str(&format!("<ContinuationToken>{}</ContinuationToken>", xml(&ask.token)));
    }
    if ask.escape {
        out.push_str("<EncodingType>url</EncodingType>");
    }
    out.push_str(&format!("<MaxKeys>{}</MaxKeys><KeyCount>{}</KeyCount>", ask.max_keys, items.len()));
    out.push_str(&format!("<IsTruncated>{cut}</IsTruncated>"));
    if cut {
        if let Some(Item::File(k, _) | Item::Folder(k)) = items.last() {
            out.push_str(&format!("<NextContinuationToken>{}</NextContinuationToken>", xml(k)));
        }
    }
    for item in &items {
        match item {
            // A version's files have no date of their own. S3 readers expect
            // one, so every file carries the same fixed one.
            Item::File(k, f) => out.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>1970-01-01T00:00:00.000Z</LastModified>\
                 <ETag>&quot;{}&quot;</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                name(k, ask.escape),
                hex(f.list.as_bytes()),
                f.len
            )),
            Item::Folder(k) => {
                out.push_str(&format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", name(k, ask.escape)))
            }
        }
    }
    out.push_str("</ListBucketResult>\n");
    out
}

/// The plain list: a heading, then one line per file under `folder` (""
/// for all), its size in bytes and its full path, separated by a tab.
pub fn plain_answer(files: &[FileEntry], folder: &str) -> String {
    let mut out = String::from("bytes\tpath\n");
    for f in files.iter().filter(|f| f.path.starts_with(folder)) {
        out.push_str(&format!("{}\t{}\n", f.len, f.path));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_core::Hash;

    fn files(paths: &[&str]) -> Vec<FileEntry> {
        paths
            .iter()
            .enumerate()
            .map(|(i, p)| FileEntry { path: p.to_string(), len: 100 + i as u64, list: Hash::of(p.as_bytes()) })
            .collect()
    }

    fn ask(query: &str) -> S3Ask {
        S3Ask::from_query(&query_pairs(query).unwrap()).unwrap()
    }

    fn keys(answer: &str) -> Vec<String> {
        answer.split("<Key>").skip(1).map(|s| s.split("</Key>").next().unwrap().to_string()).collect()
    }

    fn folders(answer: &str) -> Vec<String> {
        answer
            .split("<CommonPrefixes><Prefix>")
            .skip(1)
            .map(|s| s.split("</Prefix>").next().unwrap().to_string())
            .collect()
    }

    #[test]
    fn a_query_is_taken_apart_and_unescaped() {
        let q = query_pairs("list-type=2&prefix=sales%2F2024%2F&encoding-type=url&flag").unwrap();
        assert_eq!(q[1], ("prefix".to_string(), "sales/2024/".to_string()));
        assert_eq!(q[3], ("flag".to_string(), String::new()));
        assert!(query_pairs("prefix=%zz").is_none());
        assert!(S3Ask::from_query(&query_pairs("prefix=a").unwrap()).is_none(), "no list-type: not a list request");
        let a = ask("list-type=2&max-keys=99999");
        assert_eq!((a.max_keys, a.escape), (MAX_KEYS, false));
    }

    #[test]
    fn a_prefix_picks_the_files_under_it() {
        let f = files(&["a.parquet", "sales/2023.parquet", "sales/2024.parquet", "zoo/x.csv"]);
        let all = s3_answer("latest", "", &f, &ask("list-type=2"));
        assert_eq!(keys(&all), ["a.parquet", "sales/2023.parquet", "sales/2024.parquet", "zoo/x.csv"]);
        assert!(all.contains("<KeyCount>4</KeyCount><IsTruncated>false</IsTruncated>"));
        assert!(all.contains("<Size>101</Size>"));
        let some = s3_answer("latest", "", &f, &ask("list-type=2&prefix=sales%2F"));
        assert_eq!(keys(&some), ["sales/2023.parquet", "sales/2024.parquet"]);
        assert!(keys(&s3_answer("latest", "", &f, &ask("list-type=2&prefix=nothing"))).is_empty());
    }

    #[test]
    fn a_version_number_leads_every_name_in_the_bucket_of_versions() {
        let f = files(&["a.parquet", "sales/2023.parquet"]);
        let got = s3_answer("v", "12/", &f, &ask("list-type=2&prefix=12%2Fsales%2F"));
        assert_eq!(keys(&got), ["12/sales/2023.parquet"]);
        assert!(keys(&s3_answer("v", "12/", &f, &ask("list-type=2&prefix=13%2F"))).is_empty());
    }

    #[test]
    fn a_delimiter_rolls_folders_up() {
        let f = files(&["a.parquet", "sales/2023/q1.parquet", "sales/2023/q2.parquet", "sales/2024.parquet", "zoo/x"]);
        let top = s3_answer("latest", "", &f, &ask("list-type=2&delimiter=%2F"));
        assert_eq!(keys(&top), ["a.parquet"]);
        assert_eq!(folders(&top), ["sales/", "zoo/"]);
        assert!(top.contains("<KeyCount>3</KeyCount>"));
        let sales = s3_answer("latest", "", &f, &ask("list-type=2&delimiter=%2F&prefix=sales%2F"));
        assert_eq!(keys(&sales), ["sales/2024.parquet"]);
        assert_eq!(folders(&sales), ["sales/2023/"]);
    }

    #[test]
    fn a_long_list_comes_in_parts_that_together_are_the_whole() {
        let paths: Vec<String> = (0..25).map(|i| format!("part/{i:03}.parquet")).collect();
        let f = files(&paths.iter().map(String::as_str).collect::<Vec<_>>());
        let mut seen = Vec::new();
        let mut token = String::new();
        for round in 0.. {
            let mut a = ask("list-type=2&max-keys=10");
            a.token = token.clone();
            let got = s3_answer("latest", "", &f, &a);
            seen.extend(keys(&got));
            if !got.contains("<IsTruncated>true</IsTruncated>") {
                assert_eq!(round, 2);
                break;
            }
            token = got.split("<NextContinuationToken>").nth(1).unwrap().split('<').next().unwrap().to_string();
        }
        assert_eq!(seen, paths);
        // Folders are counted once across parts, too.
        let f = files(&["a/1", "a/2", "b/1", "b/2", "c"]);
        let mut a = ask("list-type=2&max-keys=1&delimiter=%2F");
        let first = s3_answer("latest", "", &f, &a);
        assert_eq!(folders(&first), ["a/"]);
        a.token = "a/".to_string();
        assert_eq!(folders(&s3_answer("latest", "", &f, &a)), ["b/"]);
        let after = ask("list-type=2&start-after=a%2F1");
        assert_eq!(keys(&s3_answer("latest", "", &f, &after)), ["a/2", "b/1", "b/2", "c"]);
    }

    #[test]
    fn odd_names_are_escaped_for_the_reader() {
        let f = files(&["a b&c<d>.parquet", "é.csv"]);
        let plain = s3_answer("latest", "", &f, &ask("list-type=2"));
        assert_eq!(keys(&plain), ["a b&amp;c&lt;d&gt;.parquet", "é.csv"]);
        let escaped = s3_answer("latest", "", &f, &ask("list-type=2&encoding-type=url"));
        assert_eq!(keys(&escaped), ["a%20b%26c%3Cd%3E.parquet", "%C3%A9.csv"]);
        assert!(escaped.contains("<EncodingType>url</EncodingType>"));
    }

    #[test]
    fn the_plain_list_is_a_table_of_sizes_and_paths() {
        let f = files(&["a.parquet", "sales/2023.parquet", "sales/2024.parquet"]);
        assert_eq!(
            plain_answer(&f, ""),
            "bytes\tpath\n100\ta.parquet\n101\tsales/2023.parquet\n102\tsales/2024.parquet\n"
        );
        assert_eq!(plain_answer(&f, "sales/"), "bytes\tpath\n101\tsales/2023.parquet\n102\tsales/2024.parquet\n");
        assert_eq!(plain_answer(&f, "none/"), "bytes\tpath\n");
    }
}
