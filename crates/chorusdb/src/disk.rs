//! Blocks in a folder on disk.
//!
//! One file per blob, named by the blob's name in hex, in a sub-folder
//! named by the first two hex digits:
//!
//! ```text
//! <dir>/ab/ab12…ef     the bytes of blob ab12…ef
//! <dir>/tmp/…          files being written; emptied when the store opens
//! ```
//!
//! A blob is written to `tmp` and then renamed into place, so a file under
//! its name is either whole or absent, whatever happens to the program.
//! Nothing read from disk is trusted: [`Disk::get`] checks the bytes
//! against the name and deletes a file that fails.
//!
//! One program per folder. The serving side locks its store before
//! opening the blocks directory. Give each node its own cache folder.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use chorusdb_core::{Hash, VerifiedBlob};
use chorusdb_node::store::Store;

/// A store of blobs in a folder.
pub struct Disk {
    dir: PathBuf,
    /// Size and modification time at discovery or write. A changed file
    /// cannot be counted on when deciding what a publisher may omit.
    held: BTreeMap<Hash, (u64, Option<SystemTime>)>,
    /// Make each write survive a power cut before saying it is kept.
    durable: bool,
    written: u64,
}

fn hex_name(name: &str) -> Option<Hash> {
    crate::parse_hex32(name).map(Hash)
}

impl Disk {
    /// Open the store in `dir`, creating the folder if it is not there.
    ///
    /// With `durable`, a blob is flushed to the disk before
    /// [`Store::put`] returns true (the origin wants this; a cache, which
    /// can fetch a lost block again, does not).
    ///
    /// Ensures: every file already there under a valid name is listed with
    /// its size. Their bytes are not read until asked for.
    pub fn open(dir: &Path, durable: bool) -> io::Result<Disk> {
        fs::create_dir_all(dir.join("tmp"))?;
        for entry in fs::read_dir(dir.join("tmp"))? {
            let _ = fs::remove_file(entry?.path());
        }
        let mut held = BTreeMap::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let prefix = entry.file_name();
            let Some(prefix) = prefix.to_str().filter(|p| p.len() == 2) else { continue };
            if !entry.file_type()?.is_dir() {
                continue;
            }
            for file in fs::read_dir(entry.path())? {
                let file = file?;
                let name = file.file_name();
                let Some(hash) = name.to_str().filter(|n| n.starts_with(prefix)).and_then(hex_name) else { continue };
                let meta = file.metadata()?;
                if meta.is_file() {
                    held.insert(hash, (meta.len(), meta.modified().ok()));
                }
            }
        }
        Ok(Disk { dir: dir.to_path_buf(), held, durable, written: 0 })
    }

    fn path(&self, name: &Hash) -> PathBuf {
        let hex = name.to_string();
        self.dir.join(&hex[..2]).join(hex)
    }

    /// How many blobs are held.
    pub fn len(&self) -> usize {
        self.held.len()
    }

    /// True if nothing is held.
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// Bytes of all blobs held.
    pub fn bytes(&self) -> u64 {
        self.held.values().map(|(len, _)| len).sum()
    }

    fn write(&mut self, blob: &VerifiedBlob) -> io::Result<Option<SystemTime>> {
        let path = self.path(&blob.name());
        let folder = path.parent().expect("a blob's file is inside a folder");
        fs::create_dir_all(folder)?;
        self.written += 1;
        let tmp = self.dir.join("tmp").join(format!("{}.{}.{}", blob.name(), std::process::id(), self.written));
        let mut file = fs::File::create(&tmp)?;
        file.write_all(blob.bytes())?;
        if self.durable {
            file.sync_all()?;
        }
        let modified = if self.durable { file.metadata()?.modified().ok() } else { None };
        drop(file);
        fs::rename(&tmp, &path)?;
        if self.durable {
            fs::File::open(folder)?.sync_all()?;
        }
        Ok(modified)
    }
}

impl Store for Disk {
    fn get(&mut self, name: &Hash) -> Option<VerifiedBlob> {
        self.held.get(name)?;
        let path = self.path(name);
        // If the file is gone or unreadable just now, it is only forgotten:
        // if it is still there it is found again when the store next opens.
        if let Ok(bytes) = fs::read(&path) {
            match VerifiedBlob::verify(*name, Arc::from(bytes)) {
                Ok(blob) => return Some(blob),
                // Not what its name says: it is of no use to anyone.
                Err(_) => drop(fs::remove_file(&path)),
            }
        }
        self.held.remove(name);
        None
    }

    fn put(&mut self, blob: &VerifiedBlob) -> bool {
        if self.size(&blob.name()) == Some(blob.len() as u64) && self.available(&blob.name()) {
            return true;
        }
        match self.write(blob) {
            Ok(modified) => {
                self.held.insert(blob.name(), (blob.len() as u64, modified));
                true
            }
            Err(_) => false,
        }
    }

    fn remove(&mut self, name: &Hash) {
        if self.held.remove(name).is_some() {
            let _ = fs::remove_file(self.path(name));
        }
    }

    fn size(&self, name: &Hash) -> Option<u64> {
        self.held.get(name).map(|&(len, _)| len)
    }

    fn available(&self, name: &Hash) -> bool {
        let Some(&(len, modified)) = self.held.get(name) else { return false };
        // Check the live file before declining an upload. This costs a
        // stat per existing name on publish, without re-reading the dataset.
        !self.durable
            || fs::metadata(self.path(name))
                .is_ok_and(|meta| meta.is_file() && meta.len() == len && meta.modified().ok() == modified)
    }

    fn list(&self) -> Vec<(Hash, u64)> {
        self.held.iter().map(|(&name, &(len, _))| (name, len)).collect()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A fresh, empty folder for one test.
    pub(crate) fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("chorusdb-test-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn blob(fill: u8, len: usize) -> VerifiedBlob {
        VerifiedBlob::seal(Arc::from(vec![fill; len]))
    }

    #[test]
    fn what_is_put_is_there_after_reopening() {
        let dir = scratch("disk-reopen");
        let (a, b) = (blob(1, 10), blob(2, 70_000));
        {
            let mut d = Disk::open(&dir, true).unwrap();
            assert!(d.is_empty());
            assert!(d.put(&a) && d.put(&b) && d.put(&a));
            assert_eq!((d.len(), d.bytes()), (2, 70_010));
            assert_eq!(d.get(&a.name()).unwrap().bytes(), a.bytes());
        }
        let mut d = Disk::open(&dir, false).unwrap();
        let mut listed = d.list();
        listed.sort_by_key(|(_, len)| *len);
        assert_eq!(listed, vec![(a.name(), 10), (b.name(), 70_000)]);
        assert_eq!(d.size(&b.name()), Some(70_000));
        assert_eq!(d.get(&b.name()).unwrap().bytes(), b.bytes());
        d.remove(&a.name());
        assert!(d.get(&a.name()).is_none() && d.size(&a.name()).is_none());
        assert_eq!(Disk::open(&dir, false).unwrap().len(), 1);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_damaged_or_missing_file_is_not_handed_out_and_is_forgotten() {
        let dir = scratch("disk-damage");
        let (a, b, c) = (blob(1, 1000), blob(2, 1000), blob(3, 1000));
        let mut d = Disk::open(&dir, false).unwrap();
        assert!(d.put(&a) && d.put(&b) && d.put(&c));
        // One byte of a changes; b is cut short; c is deleted.
        let mut bytes = fs::read(d.path(&a.name())).unwrap();
        bytes[500] ^= 1;
        fs::write(d.path(&a.name()), &bytes).unwrap();
        fs::write(d.path(&b.name()), &b.bytes()[..10]).unwrap();
        fs::remove_file(d.path(&c.name())).unwrap();
        for lost in [&a, &b, &c] {
            assert!(d.get(&lost.name()).is_none());
            assert!(d.size(&lost.name()).is_none());
            assert!(!d.path(&lost.name()).exists());
        }
        // It can be put again.
        assert!(d.put(&a));
        assert_eq!(d.get(&a.name()).unwrap().bytes(), a.bytes());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn stray_files_are_ignored_and_half_written_ones_removed() {
        let dir = scratch("disk-stray");
        let a = blob(9, 100);
        {
            let mut d = Disk::open(&dir, false).unwrap();
            assert!(d.put(&a));
        }
        let hex = a.name().to_string();
        fs::write(dir.join("tmp").join("left-over"), b"half").unwrap();
        fs::write(dir.join(&hex[..2]).join("notes.txt"), b"x").unwrap();
        fs::write(dir.join("README"), b"x").unwrap();
        // A valid name in the wrong folder is not listed.
        let other = if &hex[..2] == "00" { "01" } else { "00" };
        fs::create_dir_all(dir.join(other)).unwrap();
        fs::write(dir.join(other).join(&hex), a.bytes()).unwrap();
        let d = Disk::open(&dir, false).unwrap();
        assert_eq!(d.list(), vec![(a.name(), 100)]);
        assert!(!dir.join("tmp").join("left-over").exists());
        assert!(hex_name("zz").is_none() && hex_name(&hex.to_uppercase()).is_none());
        assert_eq!(hex_name(&hex), Some(a.name()));
        fs::remove_dir_all(&dir).unwrap();
    }
}
