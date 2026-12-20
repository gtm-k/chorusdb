//! Files served as blocks: the file list and the catalog.
//!
//! A file is opaque bytes. It is cut into blocks of one fixed size (the last
//! block may be shorter) and each block is named by the hash of its bytes.
//!
//! * A [`FileList`] says which blocks, in order, make up one file.
//! * A [`Catalog`] says which files make up one version: for each path, the
//!   file's length and the name of its file list.
//! * The head (see [`crate::head`]) names the catalog of the current version.
//!
//! So the chain of trust for a byte of a served file is:
//!
//! ```text
//! coordinator public key -> head signature -> catalog name -> catalog bytes
//!     -> file list name -> file list bytes -> block name -> block bytes
//! ```
//!
//! Nothing here looks inside a file. Row counts and minimum and maximum
//! values, which the table manifest ([`crate::manifest`]) carries, are left
//! to the file's own format and to the engine that reads it.
//!
//! A writer that changes a few files of a version, and not the whole of it,
//! says so as a list of [`Change`]s. [`Catalog::apply`] makes the next
//! catalog from them, and [`first_conflict`] says whether changes worked out
//! against one version may be made to a later one without being looked at
//! again.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use alloc::vec::Vec;
use core::ops::Range;

use crate::blob::VerifiedBlob;
use crate::hash::Hash;
use crate::wire::{put_hash, put_u16, put_u32, put_u64, Reader, WireError};

/// First bytes of an encoded file list.
pub const FILE_LIST_MAGIC: [u8; 4] = *b"SWF1";
/// First bytes of an encoded catalog.
pub const CATALOG_MAGIC: [u8; 4] = *b"SWD1";
/// The largest block size a file list may use.
pub const MAX_BLOCK_SIZE: u32 = 16 << 20;
/// The longest path a catalog may hold, in bytes.
pub const MAX_PATH_LEN: usize = 1024;

/// Why a file list or catalog is not valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilesError {
    /// The block size is zero or larger than [`MAX_BLOCK_SIZE`].
    BadBlockSize,
    /// The number of blocks is not what the length and block size require.
    WrongBlockCount,
    /// A path is empty, too long, starts or ends with `/`, or has an empty,
    /// `.` or `..` segment, a backslash or a control character.
    BadPath,
    /// Paths are not in strictly ascending byte order (which also rules out
    /// duplicates).
    PathOrder,
    /// The bytes do not start with the expected magic.
    BadMagic,
    /// The bytes end too early.
    Truncated,
    /// Bytes are left over after the last entry.
    Trailing,
    /// A path is not valid UTF-8.
    BadUtf8,
    /// A block index or byte offset is past the end.
    OutOfRange,
    /// A block's name or length disagrees with the file list.
    BlockMismatch,
}

impl From<WireError> for FilesError {
    fn from(e: WireError) -> FilesError {
        match e {
            WireError::Truncated => FilesError::Truncated,
            WireError::Trailing => FilesError::Trailing,
            WireError::Invalid => FilesError::Truncated,
        }
    }
}

/// The number of blocks a file of `len` bytes has at `block_size`.
///
/// * **Requires:** `block_size > 0`.
/// * **Ensures:** the result is the smallest `n` with `n * block_size >= len`.
fn block_count(len: u64, block_size: u32) -> u64 {
    len.div_ceil(block_size as u64)
}

/// Which blocks, in order, make up one file.
///
/// **Invariants:** `0 < block_size <= MAX_BLOCK_SIZE` and
/// `blocks.len() == ceil(len / block_size)`. Every block is `block_size`
/// bytes long except the last, which holds the remainder. An empty file has
/// no blocks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileList {
    len: u64,
    block_size: u32,
    blocks: Vec<Hash>,
}

impl FileList {
    /// Build a file list.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(f)` implies the invariants hold for `f`. `Err`
    ///   names the first one that does not.
    pub fn new(len: u64, block_size: u32, blocks: Vec<Hash>) -> Result<FileList, FilesError> {
        if block_size == 0 || block_size > MAX_BLOCK_SIZE {
            return Err(FilesError::BadBlockSize);
        }
        if block_count(len, block_size) != blocks.len() as u64 {
            return Err(FilesError::WrongBlockCount);
        }
        Ok(FileList { len, block_size, blocks })
    }

    /// The file's length in bytes.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// True if the file has no bytes.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The size of every block but the last.
    pub fn block_size(&self) -> u32 {
        self.block_size
    }

    /// The block names, in file order.
    pub fn blocks(&self) -> &[Hash] {
        &self.blocks
    }

    /// The length of block `index`, or `None` if there is no such block.
    ///
    /// * **Ensures:** `Some(n)` implies `0 < n <= block_size`, and the
    ///   lengths of all blocks sum to `len`.
    pub fn block_len(&self, index: usize) -> Option<u32> {
        if index >= self.blocks.len() {
            return None;
        }
        let start = index as u64 * self.block_size as u64;
        Some((self.len - start).min(self.block_size as u64) as u32)
    }

    /// The blocks that hold bytes `first..=last` of the file.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(r)` implies `first <= last < len`, `r` is not
    ///   empty, block `r.start` holds byte `first` and block `r.end - 1`
    ///   holds byte `last`. `Err(OutOfRange)` otherwise.
    pub fn blocks_for(&self, first: u64, last: u64) -> Result<Range<usize>, FilesError> {
        if first > last || last >= self.len {
            return Err(FilesError::OutOfRange);
        }
        let size = self.block_size as u64;
        Ok((first / size) as usize..(last / size) as usize + 1)
    }

    /// Check a block against this list.
    ///
    /// * **Requires:** `blob` is verified (its name is the hash of its
    ///   bytes), which its type guarantees.
    /// * **Ensures:** `Ok(())` implies `blob` is block `index` of this file:
    ///   its name is `blocks()[index]` and its length is
    ///   `block_len(index)`.
    pub fn check_block(&self, index: usize, blob: &VerifiedBlob) -> Result<(), FilesError> {
        let name = self.blocks.get(index).ok_or(FilesError::OutOfRange)?;
        let len = self.block_len(index).ok_or(FilesError::OutOfRange)?;
        if blob.name() != *name || blob.len() != len as usize {
            return Err(FilesError::BlockMismatch);
        }
        Ok(())
    }

    /// Encode: magic, length, block size, then the block names.
    ///
    /// * **Ensures:** `FileList::decode` of the sealed result gives back an
    ///   equal list.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16 + self.blocks.len() * Hash::LEN);
        out.extend_from_slice(&FILE_LIST_MAGIC);
        put_u64(&mut out, self.len);
        put_u32(&mut out, self.block_size);
        for b in &self.blocks {
            put_hash(&mut out, b);
        }
        out
    }

    /// Decode a file list from verified bytes.
    ///
    /// * **Requires:** `blob` is verified, which its type guarantees.
    /// * **Ensures:** `Ok(f)` implies the invariants hold for `f` and
    ///   `f.encode() == blob.bytes()`. Never panics, whatever the bytes.
    pub fn decode(blob: &VerifiedBlob) -> Result<FileList, FilesError> {
        let mut r = Reader::new(blob.bytes());
        if r.take(4)? != FILE_LIST_MAGIC {
            return Err(FilesError::BadMagic);
        }
        let len = r.u64()?;
        let block_size = r.u32()?;
        if block_size == 0 || block_size > MAX_BLOCK_SIZE {
            return Err(FilesError::BadBlockSize);
        }
        let count = block_count(len, block_size);
        // Check against what is really there before reserving memory.
        if count > (r.remaining() / Hash::LEN) as u64 {
            return Err(FilesError::Truncated);
        }
        let mut blocks = Vec::with_capacity(count as usize);
        for _ in 0..count {
            blocks.push(r.hash()?);
        }
        r.finish()?;
        FileList::new(len, block_size, blocks)
    }
}

/// One file of a version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileEntry {
    /// Where the file sits, with `/` between folders, e.g. `sales/2026.parquet`.
    pub path: String,
    /// The file's length in bytes.
    pub len: u64,
    /// The name of the file's [`FileList`].
    pub list: Hash,
}

/// What a writer wants done to one path of a version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// Put this file at its path, which must hold no file.
    Add(FileEntry),
    /// Put this file at its path, which must hold a file already.
    Replace(FileEntry),
    /// Take away the file at this path, which must hold one.
    Remove(String),
}

impl Change {
    /// The path the change is about.
    pub fn path(&self) -> &str {
        match self {
            Change::Add(entry) | Change::Replace(entry) => &entry.path,
            Change::Remove(path) => path,
        }
    }
}

/// Why a list of changes cannot be made to a catalog. Each names the
/// change at fault by its place in the list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeError {
    /// The change's path may not appear in a catalog (see [`valid_path`]).
    BadPath(usize),
    /// The change adds a file where the catalog already has one.
    Exists(usize),
    /// The change replaces or removes a file the catalog does not have.
    Missing(usize),
    /// The change names the same path as an earlier change in the list.
    Twice(usize),
}

/// The first of `changes` that cannot be carried over from `base` to
/// `current` unseen, or `None` if all of them can.
///
/// A writer reads version `base`, works out `changes`, and finds that the
/// version is `current` by the time it commits. If nobody touched the paths
/// its changes name, it may make the same changes to `current`.
///
/// * **Requires:** nothing.
/// * **Ensures:** `None` implies that for every change `c`,
///   `base.find(c.path()) == current.find(c.path())`. So
///   `current.apply(changes)` succeeds exactly when `base.apply(changes)`
///   does, with the same error if it fails. `Some(i)` implies `changes[i]`
///   is the first for which the two catalogs differ at its path.
pub fn first_conflict(base: &Catalog, current: &Catalog, changes: &[Change]) -> Option<usize> {
    changes.iter().position(|c| base.find(c.path()) != current.find(c.path()))
}

/// True if `path` may appear in a catalog.
///
/// * **Ensures:** `true` implies the path is not empty, at most
///   [`MAX_PATH_LEN`] bytes, and every `/`-separated segment is non-empty,
///   is neither `.` nor `..`, and holds no backslash or control character.
pub fn valid_path(path: &str) -> bool {
    if path.is_empty() || path.len() > MAX_PATH_LEN {
        return false;
    }
    path.split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != ".." && !seg.chars().any(|c| c == '\\' || c.is_control()))
}

/// Which files make up one version.
///
/// **Invariants:** every path satisfies [`valid_path`]; paths are in
/// strictly ascending byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Catalog {
    files: Vec<FileEntry>,
}

impl Catalog {
    /// Build a catalog.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(c)` implies the invariants hold for `c`.
    pub fn new(files: Vec<FileEntry>) -> Result<Catalog, FilesError> {
        for (i, f) in files.iter().enumerate() {
            if !valid_path(&f.path) {
                return Err(FilesError::BadPath);
            }
            if i > 0 && files[i - 1].path.as_bytes() >= f.path.as_bytes() {
                return Err(FilesError::PathOrder);
            }
        }
        Ok(Catalog { files })
    }

    /// The files, in ascending path order.
    pub fn files(&self) -> &[FileEntry] {
        &self.files
    }

    /// The entry for `path`, if the version has that file.
    ///
    /// * **Ensures:** `Some(e)` implies `e.path == path`.
    pub fn find(&self, path: &str) -> Option<&FileEntry> {
        self.files.binary_search_by(|f| f.path.as_bytes().cmp(path.as_bytes())).ok().map(|i| &self.files[i])
    }

    /// Total bytes of all files.
    pub fn total_bytes(&self) -> u64 {
        self.files.iter().fold(0u64, |a, f| a.saturating_add(f.len))
    }

    /// The catalog after `changes` have been made to this one.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(c)` implies the invariants hold for `c`, and for
    ///   every path `p`:
    ///   * if a change `Add(e)` or `Replace(e)` names `p`, `c.find(p)` is `e`;
    ///   * if a change `Remove` names `p`, `c.find(p)` is `None`;
    ///   * otherwise `c.find(p) == self.find(p)`: no other file is touched.
    ///
    ///   `Err` names the first change that cannot be made: a path that is not
    ///   valid, a path named twice, an `Add` where this catalog has a file,
    ///   or a `Replace` or `Remove` where it has none. `self` is never
    ///   changed.
    pub fn apply(&self, changes: &[Change]) -> Result<Catalog, ChangeError> {
        // `str` orders by bytes, which is the order a catalog is kept in.
        let mut files: BTreeMap<&str, &FileEntry> = self.files.iter().map(|f| (f.path.as_str(), f)).collect();
        let mut named = BTreeSet::new();
        for (i, change) in changes.iter().enumerate() {
            let path = change.path();
            if !valid_path(path) {
                return Err(ChangeError::BadPath(i));
            }
            if !named.insert(path) {
                return Err(ChangeError::Twice(i));
            }
            let held = files.contains_key(path);
            match change {
                Change::Add(_) if held => return Err(ChangeError::Exists(i)),
                Change::Replace(_) | Change::Remove(_) if !held => return Err(ChangeError::Missing(i)),
                Change::Add(entry) | Change::Replace(entry) => {
                    files.insert(path, entry);
                }
                Change::Remove(_) => {
                    files.remove(path);
                }
            }
        }
        Ok(Catalog { files: files.into_values().cloned().collect() })
    }

    /// Encode: magic, file count, then per file the path length, path,
    /// file length and file list name.
    ///
    /// * **Ensures:** `Catalog::decode` of the sealed result gives back an
    ///   equal catalog.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&CATALOG_MAGIC);
        put_u32(&mut out, self.files.len() as u32);
        for f in &self.files {
            put_u16(&mut out, f.path.len() as u16);
            out.extend_from_slice(f.path.as_bytes());
            put_u64(&mut out, f.len);
            put_hash(&mut out, &f.list);
        }
        out
    }

    /// Decode a catalog from verified bytes.
    ///
    /// * **Requires:** `blob` is verified, which its type guarantees.
    /// * **Ensures:** `Ok(c)` implies the invariants hold for `c` and
    ///   `c.encode() == blob.bytes()`. Never panics, whatever the bytes.
    pub fn decode(blob: &VerifiedBlob) -> Result<Catalog, FilesError> {
        let mut r = Reader::new(blob.bytes());
        if r.take(4)? != CATALOG_MAGIC {
            return Err(FilesError::BadMagic);
        }
        let count = r.u32()? as usize;
        // The shortest entry is 2 + 1 + 8 + 32 bytes.
        if count > r.remaining() / 43 {
            return Err(FilesError::Truncated);
        }
        let mut files = Vec::with_capacity(count);
        for _ in 0..count {
            let n = r.u16()? as usize;
            let path = core::str::from_utf8(r.take(n)?).map_err(|_| FilesError::BadUtf8)?;
            let len = r.u64()?;
            let list = r.hash()?;
            files.push(FileEntry { path: String::from(path), len, list });
        }
        r.finish()?;
        Catalog::new(files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::sync::Arc;
    use std::format;
    use std::vec;

    fn h(n: u64) -> Hash {
        Hash::of(&n.to_le_bytes())
    }

    fn seal(bytes: Vec<u8>) -> VerifiedBlob {
        VerifiedBlob::seal(Arc::from(bytes))
    }

    #[test]
    fn block_count_must_match_length() {
        assert!(FileList::new(0, 4, vec![]).is_ok());
        assert!(FileList::new(1, 4, vec![h(0)]).is_ok());
        assert!(FileList::new(4, 4, vec![h(0)]).is_ok());
        assert!(FileList::new(5, 4, vec![h(0), h(1)]).is_ok());
        assert_eq!(FileList::new(5, 4, vec![h(0)]), Err(FilesError::WrongBlockCount));
        assert_eq!(FileList::new(4, 4, vec![h(0), h(1)]), Err(FilesError::WrongBlockCount));
        assert_eq!(FileList::new(0, 4, vec![h(0)]), Err(FilesError::WrongBlockCount));
        assert_eq!(FileList::new(4, 0, vec![]), Err(FilesError::BadBlockSize));
        assert_eq!(FileList::new(4, MAX_BLOCK_SIZE + 1, vec![h(0)]), Err(FilesError::BadBlockSize));
    }

    #[test]
    fn block_lengths_sum_to_the_file_length() {
        for len in 0..40u64 {
            for size in 1..9u32 {
                let n = len.div_ceil(size as u64) as usize;
                let f = FileList::new(len, size, (0..n as u64).map(h).collect()).unwrap();
                let total: u64 = (0..n).map(|i| f.block_len(i).unwrap() as u64).sum();
                assert_eq!(total, len);
                assert!((0..n).all(|i| (1..=size).contains(&f.block_len(i).unwrap())));
                assert_eq!(f.block_len(n), None);
            }
        }
    }

    #[test]
    fn blocks_for_covers_exactly_the_bytes_asked_for() {
        for len in 1..30u64 {
            for size in 1..7u32 {
                let n = len.div_ceil(size as u64);
                let f = FileList::new(len, size, (0..n).map(h).collect()).unwrap();
                for first in 0..len {
                    for last in first..len {
                        let r = f.blocks_for(first, last).unwrap();
                        assert!(!r.is_empty());
                        // The first block holds `first`, the last holds `last`.
                        assert!(r.start as u64 * size as u64 <= first);
                        assert!(first < (r.start as u64 + 1) * size as u64);
                        assert!((r.end as u64 - 1) * size as u64 <= last);
                        assert!(last < r.end as u64 * size as u64);
                    }
                }
                assert_eq!(f.blocks_for(0, len), Err(FilesError::OutOfRange));
                assert_eq!(f.blocks_for(len, len), Err(FilesError::OutOfRange));
            }
        }
        let f = FileList::new(10, 4, vec![h(0), h(1), h(2)]).unwrap();
        assert_eq!(f.blocks_for(3, 2), Err(FilesError::OutOfRange));
        let empty = FileList::new(0, 4, vec![]).unwrap();
        assert_eq!(empty.blocks_for(0, 0), Err(FilesError::OutOfRange));
    }

    #[test]
    fn check_block_wants_the_right_name_and_length() {
        let a = seal(vec![1, 2, 3, 4]);
        let b = seal(vec![5, 6]);
        let f = FileList::new(6, 4, vec![a.name(), b.name()]).unwrap();
        assert_eq!(f.check_block(0, &a), Ok(()));
        assert_eq!(f.check_block(1, &b), Ok(()));
        assert_eq!(f.check_block(0, &b), Err(FilesError::BlockMismatch));
        assert_eq!(f.check_block(2, &b), Err(FilesError::OutOfRange));
        // Right name, wrong place: a short block listed where a full one belongs.
        let g = FileList::new(6, 4, vec![b.name(), a.name()]).unwrap();
        assert_eq!(g.check_block(0, &b), Err(FilesError::BlockMismatch));
    }

    #[test]
    fn file_list_round_trips_and_rejects_damage() {
        let f = FileList::new(9, 4, vec![h(1), h(2), h(3)]).unwrap();
        let bytes = f.encode();
        assert_eq!(FileList::decode(&seal(bytes.clone())), Ok(f));
        for cut in 0..bytes.len() {
            assert!(FileList::decode(&seal(bytes[..cut].to_vec())).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(FileList::decode(&seal(longer)).is_err());
        let mut magic = bytes.clone();
        magic[0] ^= 1;
        assert_eq!(FileList::decode(&seal(magic)), Err(FilesError::BadMagic));
        // A length that needs more blocks than are present.
        let mut big = bytes;
        big[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(FileList::decode(&seal(big)).is_err());
    }

    #[test]
    fn paths_are_checked() {
        for good in ["a", "a/b.parquet", "sales/2026/01.parquet", "ünïcode/ok"] {
            assert!(valid_path(good), "{good}");
        }
        for bad in ["", "/a", "a/", "a//b", ".", "..", "a/../b", "a/./b", "a\\b", "a\nb"] {
            assert!(!valid_path(bad), "{bad:?}");
        }
        assert!(!valid_path(&"x".repeat(MAX_PATH_LEN + 1)));
    }

    fn entry(path: &str, n: u64) -> FileEntry {
        FileEntry { path: String::from(path), len: n, list: h(n) }
    }

    #[test]
    fn catalog_wants_valid_paths_in_order() {
        assert!(Catalog::new(vec![]).is_ok());
        assert!(Catalog::new(vec![entry("a", 1), entry("b", 2)]).is_ok());
        assert_eq!(Catalog::new(vec![entry("b", 1), entry("a", 2)]), Err(FilesError::PathOrder));
        assert_eq!(Catalog::new(vec![entry("a", 1), entry("a", 2)]), Err(FilesError::PathOrder));
        assert_eq!(Catalog::new(vec![entry("../a", 1)]), Err(FilesError::BadPath));
    }

    #[test]
    fn catalog_finds_files_and_round_trips() {
        let c = Catalog::new(vec![entry("a/x", 1), entry("a/y", 2), entry("b", 3)]).unwrap();
        assert_eq!(c.find("a/y").map(|e| e.len), Some(2));
        assert_eq!(c.find("a"), None);
        assert_eq!(c.find("c"), None);
        assert_eq!(c.total_bytes(), 6);
        let bytes = c.encode();
        assert_eq!(Catalog::decode(&seal(bytes.clone())), Ok(c));
        for cut in 0..bytes.len() {
            assert!(Catalog::decode(&seal(bytes[..cut].to_vec())).is_err(), "cut at {cut}");
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(Catalog::decode(&seal(longer)).is_err());
        // A file count far larger than the bytes present must not allocate.
        let mut huge = bytes;
        huge[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(Catalog::decode(&seal(huge)), Err(FilesError::Truncated));
    }

    #[test]
    fn a_catalog_is_not_a_file_list_and_the_reverse() {
        let c = Catalog::new(vec![entry("a", 1)]).unwrap();
        let f = FileList::new(1, 4, vec![h(0)]).unwrap();
        assert_eq!(FileList::decode(&seal(c.encode())), Err(FilesError::BadMagic));
        assert_eq!(Catalog::decode(&seal(f.encode())), Err(FilesError::BadMagic));
        let _ = format!("{c:?}{f:?}");
    }

    fn catalog(paths: &[(&str, u64)]) -> Catalog {
        Catalog::new(paths.iter().map(|(p, n)| entry(p, *n)).collect()).unwrap()
    }

    #[test]
    fn changes_touch_the_paths_they_name_and_no_other() {
        let base = catalog(&[("a", 1), ("b/x", 2), ("c", 3)]);
        let changes = [Change::Add(entry("b/a", 9)), Change::Replace(entry("c", 8)), Change::Remove("a".into())];
        let next = base.apply(&changes).unwrap();
        assert_eq!(next, catalog(&[("b/a", 9), ("b/x", 2), ("c", 8)]));
        assert_eq!(next.find("b/x"), base.find("b/x"));
        // The result is a valid catalog in its own right, and the old one is as it was.
        assert_eq!(Catalog::decode(&seal(next.encode())).unwrap(), next);
        assert_eq!(base, catalog(&[("a", 1), ("b/x", 2), ("c", 3)]));
        // No changes: the same catalog.
        assert_eq!(base.apply(&[]).unwrap(), base);
        // A file can be added to a version that has none.
        assert_eq!(catalog(&[]).apply(&[Change::Add(entry("z", 1))]).unwrap(), catalog(&[("z", 1)]));
    }

    #[test]
    fn a_change_that_cannot_be_made_is_named_and_nothing_is_changed() {
        let base = catalog(&[("a", 1), ("b", 2)]);
        let ok = Change::Remove("b".into());
        for (change, why) in [
            (Change::Add(entry("a", 5)), ChangeError::Exists(1)),
            (Change::Replace(entry("z", 5)), ChangeError::Missing(1)),
            (Change::Remove("z".into()), ChangeError::Missing(1)),
            (Change::Add(entry("x/../y", 5)), ChangeError::BadPath(1)),
            (Change::Remove("".into()), ChangeError::BadPath(1)),
            (Change::Add(entry("b", 5)), ChangeError::Twice(1)),
        ] {
            assert_eq!(base.apply(&[ok.clone(), change.clone()]), Err(why), "{change:?}");
        }
        // Removing a file and adding one at the same path in one list is
        // refused: say `Replace`.
        assert_eq!(base.apply(&[Change::Remove("a".into()), Change::Add(entry("a", 7))]), Err(ChangeError::Twice(1)));
    }

    #[test]
    fn changes_carry_over_to_a_later_version_only_if_their_paths_were_left_alone() {
        let base = catalog(&[("a", 1), ("b", 2), ("c", 3)]);
        let mine = [Change::Replace(entry("a", 10)), Change::Add(entry("d", 4)), Change::Remove("b".into())];
        // Someone else replaced `c` and added `e`: none of my paths.
        let current = catalog(&[("a", 1), ("b", 2), ("c", 30), ("e", 5)]);
        assert_eq!(first_conflict(&base, &current, &mine), None);
        assert_eq!(current.apply(&mine).unwrap(), catalog(&[("a", 10), ("c", 30), ("d", 4), ("e", 5)]));
        // Someone else replaced `a`, added `d`, or removed `b`: each is a path of mine.
        for (other, at) in [
            (catalog(&[("a", 99), ("b", 2), ("c", 3)]), 0),
            (catalog(&[("a", 1), ("b", 2), ("c", 3), ("d", 44)]), 1),
            (catalog(&[("a", 1), ("c", 3)]), 2),
        ] {
            assert_eq!(first_conflict(&base, &other, &mine), Some(at));
        }
        // Nothing changed at all: nothing conflicts.
        assert_eq!(first_conflict(&base, &base, &mine), None);
        assert_eq!(first_conflict(&base, &current, &[]), None);
    }

    #[test]
    fn without_a_conflict_the_changes_end_the_same_way_on_both_versions() {
        // Every pair of small catalogs over three paths, every single change.
        let paths = ["a", "b", "c"];
        let mut catalogs = Vec::new();
        for mask in 0u32..27 {
            // Each path is absent, holds file 1, or holds file 2.
            let files: Vec<(&str, u64)> = paths
                .iter()
                .enumerate()
                .filter_map(|(i, p)| match mask / 3u32.pow(i as u32) % 3 {
                    0 => None,
                    n => Some((*p, n as u64)),
                })
                .collect();
            catalogs.push(catalog(&files));
        }
        let mut carried = 0;
        for base in &catalogs {
            for current in &catalogs {
                for path in paths {
                    for change in
                        [Change::Add(entry(path, 7)), Change::Replace(entry(path, 7)), Change::Remove(path.into())]
                    {
                        let changes = [change];
                        if first_conflict(base, current, &changes).is_some() {
                            continue;
                        }
                        carried += 1;
                        let (on_base, on_current) = (base.apply(&changes), current.apply(&changes));
                        assert_eq!(on_base.is_ok(), on_current.is_ok());
                        if let (Ok(b), Ok(c)) = (on_base, on_current) {
                            assert_eq!(b.find(path), c.find(path));
                            for other in paths.iter().filter(|p| **p != path) {
                                assert_eq!(c.find(other), current.find(other), "another writer's file was touched");
                            }
                        } else {
                            assert_eq!(base.apply(&changes).err(), current.apply(&changes).err());
                        }
                    }
                }
            }
        }
        assert!(carried > 1000);
    }
}
