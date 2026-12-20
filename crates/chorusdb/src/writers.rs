//! Writers as files: a writer's own key, and the serving side's list.
//!
//! Two files, on two different machines:
//!
//! ```text
//! the writer's machine : ~/.chorusdb/writer.key   the seed of the writer's key, in hex (secret)
//! the serving machine  : <store>/writers         one allowed writer per line: public key, then a name
//! ```
//!
//! A writer makes its key once (`chorusdb keygen`) and gives the *public*
//! key to whoever runs `chorusdb serve`, who adds it to the list (`chorusdb
//! allow`). From then on that writer's `publish`, `add`, `replace` and `rm`
//! are accepted. The rule itself is in `chorusdb_core::writer`; this module
//! only reads and writes the two files.
//!
//! The list is plain text so that it can be read, copied and kept under
//! version control:
//!
//! ```text
//! # who may change this swarm
//! 3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29  maria's laptop
//! fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025  nightly load
//! ```

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use chorusdb_core::{PublicKey, Signer, Writers};

use crate::{hex32, parse_hex32, random_seed, write_whole};

/// The name of the list in a store folder.
pub const LIST_FILE: &str = "writers";

/// One line of the list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    /// The writer's public key.
    pub key: PublicKey,
    /// What the operator calls this writer. May be empty.
    pub name: String,
}

fn invalid(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Where a writer's key is kept unless another place is named:
/// `~/.chorusdb/writer.key`. `None` if there is no home folder.
pub fn default_key_path() -> Option<PathBuf> {
    let home = std::env::var_os("HOME").filter(|home| !home.is_empty())?;
    Some(PathBuf::from(home).join(".chorusdb").join("writer.key"))
}

/// The key kept at `path`.
pub fn load_key(path: &Path) -> io::Result<Signer> {
    let text = fs::read_to_string(path)?;
    let seed = parse_hex32(text.trim()).ok_or_else(|| invalid(format!("{} is not a key file", path.display())))?;
    Ok(Signer::from_seed(seed))
}

/// The key kept at `path`, made now if there is none. Returns the key and
/// whether it was made by this call. A key that exists is never replaced.
///
/// Ensures: the file can be read by its owner only (on Unix), and holds a
/// seed from the operating system's random source.
pub fn make_key(path: &Path) -> io::Result<(Signer, bool)> {
    match load_key(path) {
        Ok(signer) => return Ok((signer, false)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if let Some(folder) = path.parent().filter(|folder| !folder.as_os_str().is_empty()) {
        fs::create_dir_all(folder)?;
    }
    let seed = random_seed()?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600); // the owner only
    }
    let mut file = options.open(path)?;
    file.write_all(format!("{}\n", hex32(&seed)).as_bytes())?;
    file.sync_all()?;
    Ok((Signer::from_seed(seed), true))
}

/// A public key as a person types it: 64 hex digits that are a key.
pub fn parse_key(text: &str) -> Result<PublicKey, String> {
    let key = parse_hex32(text).map(PublicKey).ok_or(format!("{text:?} is not a key: 64 hex digits are needed"))?;
    if !key.is_well_formed() {
        return Err(format!("{text} is 64 hex digits but not a key: check that it was copied whole"));
    }
    Ok(key)
}

/// Read a list. Empty lines and lines that start with `#` are skipped; a
/// line that is not a key is an error, naming the line, so that a typing
/// mistake never silently shuts a writer out or lets one in.
///
/// Ensures: no key appears twice in the result (the first line wins).
pub fn parse_list(text: &str) -> Result<Vec<Listed>, String> {
    let mut out: Vec<Listed> = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, name) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
        let key = parse_key(key).map_err(|why| format!("line {}: {why}", i + 1))?;
        if !out.iter().any(|listed| listed.key == key) {
            out.push(Listed { key, name: name.trim().to_string() });
        }
    }
    Ok(out)
}

/// A list as the text of its file.
pub fn format_list(list: &[Listed]) -> String {
    let mut out = String::from("# Who may change this swarm: one public key per line, then a name.\n# Change it with `chorusdb allow` and `chorusdb deny`; a running `chorusdb serve` follows within seconds.\n");
    for listed in list {
        out.push_str(&hex32(&listed.key.0));
        if !listed.name.is_empty() {
            out.push_str("  ");
            out.push_str(&listed.name);
        }
        out.push('\n');
    }
    out
}

/// The list kept in the store folder `store`. No file means nobody.
pub fn read_list(store: &Path) -> io::Result<Vec<Listed>> {
    let path = store.join(LIST_FILE);
    match fs::read_to_string(&path) {
        Ok(text) => parse_list(&text).map_err(|why| invalid(format!("{}, {why}", path.display()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// Has `chorusdb serve` kept a swarm in `store` yet? (It makes the key file
/// on its first start.)
pub fn in_use(store: &Path) -> bool {
    store.join("key").is_file()
}

/// Put `key` on the list in `store`, under `name`. Returns false if it was
/// there already (its name is then changed to `name`, unless that is empty).
///
/// `store` need not hold a swarm yet: the list may be set up before
/// `chorusdb serve` is first started there, and the folder is made if it is
/// missing. Callers should say so when `in_use(store)` is false, because a
/// mistyped path then makes a list nobody reads.
pub fn allow(store: &Path, key: PublicKey, name: &str) -> io::Result<bool> {
    if name.contains(['\n', '\r']) {
        return Err(invalid("a name is one line".into()));
    }
    fs::create_dir_all(store)?;
    let mut list = read_list(store)?;
    let added = match list.iter_mut().find(|listed| listed.key == key) {
        Some(listed) => {
            if !name.trim().is_empty() {
                listed.name = name.trim().to_string();
            }
            false
        }
        None => {
            list.push(Listed { key, name: name.trim().to_string() });
            true
        }
    };
    write_whole(&store.join(LIST_FILE), format_list(&list).as_bytes())?;
    Ok(added)
}

/// Take a writer off the list in `store`. `who` is a public key in hex, or
/// a name (then every writer listed under exactly that name goes). Returns
/// who was taken off; empty if nobody matched.
pub fn deny(store: &Path, who: &str) -> io::Result<Vec<Listed>> {
    let list = read_list(store)?;
    let key = parse_hex32(who).map(PublicKey);
    let goes = |listed: &Listed| Some(listed.key) == key || (key.is_none() && !who.is_empty() && listed.name == who);
    let (gone, kept): (Vec<Listed>, Vec<Listed>) = list.into_iter().partition(goes);
    if !gone.is_empty() {
        write_whole(&store.join(LIST_FILE), format_list(&kept).as_bytes())?;
    }
    Ok(gone)
}

/// The rule a list stands for.
pub fn as_rule(list: &[Listed]) -> Writers {
    Writers::listed(list.iter().map(|listed| listed.key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::tests::scratch;

    fn key(n: u8) -> PublicKey {
        Signer::from_seed([n; 32]).public_key()
    }

    /// A folder that looks like a store.
    fn store(name: &str) -> PathBuf {
        let dir = scratch(name);
        fs::write(dir.join("key"), "x").unwrap();
        dir
    }

    #[test]
    fn a_key_is_made_once_and_read_back_the_same() {
        let dir = scratch("writers-keygen");
        let path = dir.join("deeper").join("writer.key");
        let (first, made) = make_key(&path).unwrap();
        assert!(made);
        let (second, made_again) = make_key(&path).unwrap();
        assert!(!made_again, "a key that exists is kept");
        assert_eq!(first.public_key(), second.public_key());
        assert_eq!(load_key(&path).unwrap().public_key(), first.public_key());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        }
        // Two keys made separately differ.
        let (other, _) = make_key(&dir.join("other.key")).unwrap();
        assert_ne!(other.public_key(), first.public_key());
        // Something that is not a key file is not read as one, and not replaced.
        fs::write(dir.join("junk.key"), "hello").unwrap();
        assert!(load_key(&dir.join("junk.key")).is_err());
        assert!(make_key(&dir.join("junk.key")).is_err());
        assert_eq!(fs::read_to_string(dir.join("junk.key")).unwrap(), "hello");
    }

    #[test]
    fn a_list_is_read_as_written_and_a_bad_line_is_an_error() {
        let list =
            vec![Listed { key: key(1), name: "maria's laptop".into() }, Listed { key: key(2), name: String::new() }];
        assert_eq!(parse_list(&format_list(&list)).unwrap(), list);
        assert_eq!(parse_list("").unwrap(), vec![]);
        assert_eq!(parse_list("\n# only a comment\n\n").unwrap(), vec![]);

        // Tabs, extra spaces, and the same key twice.
        let text = format!("  {}\t nightly  load \n{} again\n", hex32(&key(1).0), hex32(&key(1).0));
        assert_eq!(parse_list(&text).unwrap(), vec![Listed { key: key(1), name: "nightly  load".into() }]);

        // A cut-off key, with the number of its line.
        let cut = format!("{}\n{}\n", hex32(&key(1).0), &hex32(&key(2).0)[..60]);
        let why = parse_list(&cut).unwrap_err();
        assert!(why.starts_with("line 2:"), "{why}");
        assert!(parse_key("zz").is_err());
        assert!(parse_key(&hex32(&key(3).0)).is_ok());
    }

    #[test]
    fn allow_and_deny_change_the_file() {
        let dir = store("writers-allow");
        assert_eq!(read_list(&dir).unwrap(), vec![], "no file: nobody");
        assert_eq!(as_rule(&read_list(&dir).unwrap()), Writers::listed([]));

        assert!(allow(&dir, key(1), "maria").unwrap());
        assert!(allow(&dir, key(2), "nightly load").unwrap());
        assert!(!allow(&dir, key(1), "").unwrap(), "already there; the name stays");
        assert!(!allow(&dir, key(2), "nightly").unwrap(), "already there; the name changes");
        let list = read_list(&dir).unwrap();
        assert_eq!(
            list,
            vec![Listed { key: key(1), name: "maria".into() }, Listed { key: key(2), name: "nightly".into() }]
        );
        assert_eq!(as_rule(&list), Writers::listed([key(1), key(2)]));

        assert_eq!(deny(&dir, "nobody").unwrap(), vec![]);
        assert_eq!(deny(&dir, &hex32(&key(3).0)).unwrap(), vec![]);
        assert_eq!(deny(&dir, "maria").unwrap().len(), 1);
        assert_eq!(deny(&dir, &hex32(&key(2).0)).unwrap().len(), 1);
        assert_eq!(read_list(&dir).unwrap(), vec![]);
        assert!(deny(&dir, "").unwrap().is_empty());
    }

    #[test]
    fn the_list_can_be_set_up_before_the_swarm_is_first_started() {
        let dir = scratch("writers-early").join("not-there-yet");
        assert!(!in_use(&dir));
        assert_eq!(deny(&dir, "maria").unwrap(), vec![], "nothing to take off, and nothing is made");
        assert!(!dir.exists());
        assert!(allow(&dir, key(1), "maria").unwrap());
        assert!(!in_use(&dir), "a list alone is not a swarm");
        assert_eq!(read_list(&dir).unwrap(), vec![Listed { key: key(1), name: "maria".into() }]);
        assert!(in_use(&store("writers-early-used")));
    }
}
