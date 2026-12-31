//! Cut a folder of files into blocks.
//!
//! Each file is read as plain bytes and cut into blocks of one size. Each
//! block is named by the hash of its bytes. A file list per file and one
//! catalog for the folder say how the blocks fit together
//! (`chorusdb_core::files`). Nothing here looks inside a file.
//!
//! A folder is read one block at a time ([`scan_dir`]): what is kept in
//! memory is each block's name and where it lies, never the files. A
//! caller that wants the bytes takes each block as it goes by, or reads it
//! again later ([`Scanned::read`]).

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chorusdb_core::files::{valid_path, MAX_BLOCK_SIZE};
use chorusdb_core::{Catalog, FileEntry, FileList, Hash, VerifiedBlob};
use chorusdb_net::protocol::MAX_BLOB;

/// The block size used unless another is asked for: 1 MiB, about the size
/// of the reads DuckDB and Polars make.
pub const BLOCK_SIZE: u32 = 1 << 20;

/// Where a block lies in the folder it was scanned from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    /// Index into [`Scanned::paths`].
    pub file: u32,
    /// Offset of the block's first byte in that file.
    pub offset: u64,
    /// Length of the block in bytes.
    pub len: u32,
}

/// What scanning a folder found.
pub struct Scanned {
    /// The catalog: its name is what the head of the version points at.
    pub catalog: VerifiedBlob,
    /// The catalog, decoded.
    pub files: Catalog,
    /// The small blobs that are not part of any file: one list per file,
    /// in the catalog's order, and the catalog last.
    pub lists: Vec<VerifiedBlob>,
    /// One index per distinct file list, excluding the catalog.
    list_index: BTreeMap<Hash, usize>,
    /// Every distinct block and one place where it lies.
    pub blocks: BTreeMap<Hash, Place>,
    /// The files, as found on disk.
    pub paths: Vec<PathBuf>,
    /// Bytes of all files together.
    pub file_bytes: u64,
    /// Number of blocks before identical ones were merged.
    pub block_count: u64,
}

/// Why a block could not be read again after the scan.
#[derive(Debug)]
pub enum RereadError {
    /// The scan found no such blob.
    Unknown,
    /// Reading the file failed.
    Io(PathBuf, io::Error),
    /// The file's bytes are no longer the ones that were scanned.
    Changed(PathBuf),
}

impl std::fmt::Display for RereadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RereadError::Unknown => write!(f, "no such block in the folder"),
            RereadError::Io(path, e) => write!(f, "cannot read {}: {e}", path.display()),
            RereadError::Changed(path) => write!(f, "{} changed while it was being published", path.display()),
        }
    }
}

impl Scanned {
    /// Each name and size once, even when files have identical contents,
    /// or a data block itself contains the bytes of a list or catalog.
    /// A partial publish replaces the scan's catalog with the merged one.
    pub(crate) fn blobs_for(&self, catalog: &VerifiedBlob) -> impl Iterator<Item = (Hash, u64)> + '_ {
        let blocks = self.blocks.iter().map(|(&name, place)| (name, u64::from(place.len)));
        let lists = self
            .list_index
            .iter()
            .filter(|(name, _)| !self.blocks.contains_key(*name))
            .map(|(&name, &i)| (name, self.lists[i].len() as u64));
        let name = catalog.name();
        blocks.chain(lists).filter(move |(n, _)| *n != name).chain([(name, catalog.len() as u64)])
    }

    /// The name of every distinct blob of the version: blocks, lists, catalog.
    pub fn names(&self) -> Vec<Hash> {
        self.blobs_for(&self.catalog).map(|(name, _)| name).collect()
    }

    pub(crate) fn file_list(&self, name: &Hash) -> Option<&VerifiedBlob> {
        self.list_index.get(name).map(|&i| &self.lists[i])
    }

    /// The blob named `name`: a list or the catalog from memory, a block
    /// read again from its file.
    ///
    /// Ensures: on `Ok`, the blob's name is `name` (a file that changed
    /// since the scan gives [`RereadError::Changed`], never other bytes).
    pub fn read(&self, name: &Hash) -> Result<VerifiedBlob, RereadError> {
        if self.catalog.name() == *name {
            return Ok(self.catalog.clone());
        }
        if let Some(list) = self.file_list(name) {
            return Ok(list.clone());
        }
        let place = self.blocks.get(name).ok_or(RereadError::Unknown)?;
        let path = &self.paths[place.file as usize];
        let read = || -> io::Result<Vec<u8>> {
            let mut file = fs::File::open(path)?;
            file.seek(SeekFrom::Start(place.offset))?;
            let mut bytes = vec![0u8; place.len as usize];
            file.read_exact(&mut bytes)?;
            Ok(bytes)
        };
        let bytes = read().map_err(|e| match e.kind() {
            io::ErrorKind::UnexpectedEof => RereadError::Changed(path.clone()),
            _ => RereadError::Io(path.clone(), e),
        })?;
        VerifiedBlob::verify(*name, Arc::from(bytes)).map_err(|_| RereadError::Changed(path.clone()))
    }
}

/// A folder, cut into blocks and held in memory.
pub struct Published {
    /// The catalog: its name is what the head of the version points at.
    pub catalog: VerifiedBlob,
    /// The catalog, decoded.
    pub files: Catalog,
    /// Every blob of the version: blocks, file lists and the catalog.
    pub blobs: BTreeMap<Hash, VerifiedBlob>,
    /// Bytes of all files together.
    pub file_bytes: u64,
    /// Number of blocks before identical ones were merged.
    pub blocks: u64,
}

fn invalid(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, what)
}

// A file list and a catalog must each fit in one Put or Blob. These
// lengths follow FileList::encode and Catalog::encode in chorusdb_core.
const MAX_BLOCKS: usize = (MAX_BLOB - 16) / Hash::LEN;

pub(crate) fn check_file_size(len: u64, block_size: u32) -> io::Result<()> {
    if !(1..=MAX_BLOCK_SIZE).contains(&block_size) {
        return Err(invalid(format!("block size must be between 1 and {MAX_BLOCK_SIZE}")));
    }
    if len.div_ceil(u64::from(block_size)) > MAX_BLOCKS as u64 {
        return Err(invalid(format!("file list exceeds the {MAX_BLOB}-byte message limit at block size {block_size}")));
    }
    Ok(())
}

pub(crate) fn check_catalog_size<'a>(paths: impl IntoIterator<Item = &'a str>) -> io::Result<()> {
    let mut remaining = MAX_BLOB - 8;
    for path in paths {
        remaining = remaining
            .checked_sub(2 + path.len() + 8 + Hash::LEN)
            .ok_or_else(|| invalid(format!("catalog exceeds the {MAX_BLOB}-byte message limit")))?;
    }
    Ok(())
}

/// A store contains the private signing key and the blobs of previous
/// versions. Refuse the entire scan before handing any bytes to the sink.
fn reject_store(dir: &Path) -> io::Result<()> {
    if dir.join(crate::STORE_MARKER).try_exists()?
        || (dir.join("key").is_file() && dir.join("head").is_file() && dir.join("blocks").is_dir())
    {
        return Err(invalid(format!("cannot publish a ChorusDB store or its contents: {}", dir.display())));
    }
    Ok(())
}

/// Check the resolved ancestors too: a link may point directly to one
/// file or subfolder inside a store.
pub(crate) fn outside_store(path: &Path) -> io::Result<()> {
    let resolved = path.canonicalize()?;
    for dir in resolved.ancestors().skip(usize::from(!resolved.is_dir())) {
        reject_store(dir)?;
    }
    Ok(())
}

/// Every regular file under `dir`, as (path relative to `root` with `/`
/// between folders, path on disk). Names starting with a dot are skipped.
fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, std::path::PathBuf)>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(invalid(format!("file name is not UTF-8: {:?}", entry.path())));
        };
        if name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let kind = entry.file_type()?;
        let kind = if kind.is_symlink() {
            outside_store(&path)?;
            fs::metadata(&path)?.file_type()
        } else {
            kind
        };
        if kind.is_dir() {
            reject_store(&path)?;
            walk(root, &path, out)?;
        } else if kind.is_file() {
            let rel = path.strip_prefix(root).map_err(|_| invalid(format!("{path:?} is outside the folder")))?;
            let parts: Option<Vec<&str>> = rel.iter().map(|p| p.to_str()).collect();
            let rel = parts.ok_or_else(|| invalid(format!("path is not UTF-8: {path:?}")))?.join("/");
            if !valid_path(&rel) {
                return Err(invalid(format!("path cannot be published: {rel:?}")));
            }
            out.push((rel, path));
        }
    }
    Ok(())
}

/// What one blob going by during a scan is given to.
pub type Sink<'a> = &'a mut dyn FnMut(&VerifiedBlob) -> io::Result<()>;

/// Cut the bytes `input` gives, up to its end, into blocks of `block_size`
/// bytes. `each` is given every block with the offset of its first byte.
///
/// Requires: `block_size` is between 1 and
/// `chorusdb_core::files::MAX_BLOCK_SIZE`.
/// Ensures: on `Ok`, the list names the blocks in order, every block but
/// the last holds `block_size` bytes, and the list's length is the number
/// of bytes read.
pub fn cut_stream(
    input: &mut dyn Read,
    block_size: u32,
    each: &mut dyn FnMut(&VerifiedBlob, u64) -> io::Result<()>,
) -> io::Result<FileList> {
    check_file_size(0, block_size)?;
    let mut names = Vec::new();
    let mut len = 0u64;
    loop {
        let mut block = vec![0u8; block_size as usize];
        let mut filled = 0;
        while filled < block.len() {
            match input.read(&mut block[filled..]) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        if filled == 0 {
            break;
        }
        // A stream might have no advertised length or grow during the scan.
        if names.len() == MAX_BLOCKS {
            check_file_size(len + filled as u64, block_size)?;
        }
        block.truncate(filled);
        let blob = VerifiedBlob::seal(Arc::from(block));
        names.push(blob.name());
        each(&blob, len)?;
        len += filled as u64;
        if filled < block_size as usize {
            break;
        }
    }
    FileList::new(len, block_size, names).map_err(|e| invalid(format!("{e:?}")))
}

/// Cut one file into blocks, handing each to `sink`.
fn cut(
    path: &Path,
    index: u32,
    block_size: u32,
    blocks: &mut BTreeMap<Hash, Place>,
    sink: Sink<'_>,
) -> io::Result<FileList> {
    let mut file = fs::File::open(path)?;
    cut_stream(&mut file, block_size, &mut |blob, offset| {
        blocks.entry(blob.name()).or_insert(Place { file: index, offset, len: blob.len() as u32 });
        sink(blob)
    })
    .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))
}

/// Read every file under `root` once, in blocks of `block_size` bytes.
///
/// `sink` is given every blob of the version as it is made: each block of
/// each file (a block that occurs twice is given twice), each file's list
/// after its blocks, and the catalog last.
///
/// Requires: `root` is a folder; `block_size` is between 1 and
/// `chorusdb_core::files::MAX_BLOCK_SIZE`.
/// Ensures: on success the catalog lists every file found, and every name
/// it leads to is in `blocks` or `lists`.
pub fn scan_dir(root: &Path, block_size: u32, sink: Sink<'_>) -> io::Result<Scanned> {
    outside_store(root)?;
    let mut found = Vec::new();
    walk(root, root, &mut found)?;
    scan_checked_files(found, block_size, sink)
}

/// Read the given files once, in blocks of `block_size` bytes. Each is
/// (the path it is to have in a version, where it is on disk).
///
/// `sink` is given every blob as [`scan_dir`] gives them. The catalog of
/// the result lists exactly these files; a caller that adds them to a
/// version that has other files too makes its own catalog from the entries.
///
/// Requires: `block_size` as for [`scan_dir`].
/// Ensures: as [`scan_dir`]. A path that cannot be in a version, two files
/// for one path, or something that is not a file, is an error.
pub fn scan_files(found: Vec<(String, PathBuf)>, block_size: u32, sink: Sink<'_>) -> io::Result<Scanned> {
    for (_, path) in &found {
        outside_store(path)?;
    }
    scan_checked_files(found, block_size, sink)
}

fn scan_checked_files(mut found: Vec<(String, PathBuf)>, block_size: u32, sink: Sink<'_>) -> io::Result<Scanned> {
    check_catalog_size(found.iter().map(|(path, _)| path.as_str()))?;
    found.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    for (i, (rel, path)) in found.iter().enumerate() {
        if !valid_path(rel) {
            return Err(invalid(format!("path cannot be published: {rel:?}")));
        }
        if i > 0 && found[i - 1].0 == *rel {
            return Err(invalid(format!("two files for the same path: {rel:?}")));
        }
        match fs::metadata(path) {
            Ok(kind) if kind.is_file() => {
                check_file_size(kind.len(), block_size).map_err(|e| invalid(format!("{}: {e}", path.display())))?
            }
            Ok(_) => return Err(invalid(format!("{} is not a file", path.display()))),
            Err(e) => return Err(io::Error::new(e.kind(), format!("{}: {e}", path.display()))),
        }
    }

    let mut blocks = BTreeMap::new();
    let mut lists = Vec::with_capacity(found.len() + 1);
    let mut entries = Vec::with_capacity(found.len());
    let mut paths = Vec::with_capacity(found.len());
    let (mut file_bytes, mut block_count) = (0u64, 0u64);
    for (index, (rel, path)) in found.into_iter().enumerate() {
        let list = cut(&path, index as u32, block_size, &mut blocks, sink)?;
        file_bytes += list.len();
        block_count += list.blocks().len() as u64;
        let list_blob = VerifiedBlob::seal(Arc::from(list.encode()));
        sink(&list_blob)?;
        entries.push(FileEntry { path: rel, len: list.len(), list: list_blob.name() });
        lists.push(list_blob);
        paths.push(path);
    }
    let files = Catalog::new(entries).map_err(|e| invalid(format!("catalog: {e:?}")))?;
    let catalog = VerifiedBlob::seal(Arc::from(files.encode()));
    sink(&catalog)?;
    let list_index = index_lists(&mut lists, &catalog);
    Ok(Scanned { catalog, files, lists, list_index, blocks, paths, file_bytes, block_count })
}

fn index_lists(lists: &mut Vec<VerifiedBlob>, catalog: &VerifiedBlob) -> BTreeMap<Hash, usize> {
    let index = lists.iter().enumerate().map(|(i, blob)| (blob.name(), i)).collect();
    lists.push(catalog.clone());
    index
}

/// The lists and the catalog of files whose bytes are kept elsewhere (a
/// web address the nodes read from): each is (the path it is to have in a
/// version, its list of blocks).
///
/// The result holds no blocks and no places: only the small blobs that
/// say how the files are made up. A publisher given it sends those and
/// nothing else.
///
/// Ensures: as [`scan_files`], except that `blocks` and `paths` are empty.
/// A path that cannot be in a version, or two files for one path, is an
/// error.
pub fn listed(mut found: Vec<(String, FileList)>) -> io::Result<Scanned> {
    check_catalog_size(found.iter().map(|(path, _)| path.as_str()))?;
    found.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    let mut lists = Vec::with_capacity(found.len() + 1);
    let mut entries = Vec::with_capacity(found.len());
    let (mut file_bytes, mut block_count) = (0u64, 0u64);
    for (i, (path, list)) in found.iter().enumerate() {
        if !valid_path(path) {
            return Err(invalid(format!("path cannot be published: {path:?}")));
        }
        if i > 0 && found[i - 1].0 == *path {
            return Err(invalid(format!("two files for the same path: {path:?}")));
        }
        check_file_size(list.len(), list.block_size())?;
        file_bytes += list.len();
        block_count += list.blocks().len() as u64;
        let list_blob = VerifiedBlob::seal(Arc::from(list.encode()));
        entries.push(FileEntry { path: path.clone(), len: list.len(), list: list_blob.name() });
        lists.push(list_blob);
    }
    let files = Catalog::new(entries).map_err(|e| invalid(format!("catalog: {e:?}")))?;
    let catalog = VerifiedBlob::seal(Arc::from(files.encode()));
    let list_index = index_lists(&mut lists, &catalog);
    Ok(Scanned {
        catalog,
        files,
        lists,
        list_index,
        blocks: BTreeMap::new(),
        paths: Vec::new(),
        file_bytes,
        block_count,
    })
}

/// Cut every file under `root` into blocks of `block_size` bytes and keep
/// them all in memory (for a whole swarm inside one program).
///
/// Requires and ensures: as [`scan_dir`]; every blob is in `blobs`.
pub fn publish_dir(root: &Path, block_size: u32) -> io::Result<Published> {
    let mut blobs = BTreeMap::new();
    let scanned = scan_dir(root, block_size, &mut |blob| {
        blobs.entry(blob.name()).or_insert_with(|| blob.clone());
        Ok(())
    })?;
    Ok(Published {
        catalog: scanned.catalog,
        files: scanned.files,
        blobs,
        file_bytes: scanned.file_bytes,
        blocks: scanned.block_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::tests::scratch;

    #[test]
    fn metadata_must_fit_in_one_blob_before_the_scan_starts() {
        let largest = BLOCK_SIZE as u64 * MAX_BLOCKS as u64;
        check_file_size(largest, BLOCK_SIZE).unwrap();
        assert!(check_file_size(largest + 1, BLOCK_SIZE).is_err());
        assert!(check_file_size(0, 0).is_err());
        assert!(check_file_size(1, MAX_BLOCK_SIZE + 1).is_err());

        // Fill the wire limit exactly with 1 KiB entries and one shorter
        // entry that makes room for the catalog header.
        let path = "x".repeat(1024 - 2 - 8 - Hash::LEN);
        let paths = std::iter::repeat_n(path.as_str(), MAX_BLOB / 1024 - 1);
        check_catalog_size(paths.clone().chain([&path[8..]])).unwrap();
        assert!(check_catalog_size(paths.chain([&path[7..]])).is_err());

        let dir = scratch("scan-limit");
        fs::File::create(dir.join("large")).unwrap().set_len(MAX_BLOCKS as u64 + 1).unwrap();
        let failed = scan_dir(&dir, 1, &mut |_| panic!("the oversized list should prevent all writes"));
        assert!(failed.err().unwrap().to_string().contains("file list exceeds"));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_store_in_the_input_prevents_any_files_from_being_published() {
        let dir = scratch("scan-store");
        let store = dir.join("store");
        fs::create_dir(&store).unwrap();
        fs::write(dir.join("ordinary.data"), "data").unwrap();
        fs::write(store.join(crate::STORE_MARKER), "").unwrap();
        assert!(scan_dir(&dir, 1024, &mut |_| panic!("store was not detected")).is_err());

        // A store made by an older release has no marker.
        fs::remove_file(store.join(crate::STORE_MARKER)).unwrap();
        fs::write(store.join("key"), "dummy").unwrap();
        fs::write(store.join("head"), "dummy").unwrap();
        fs::create_dir(store.join("blocks")).unwrap();
        assert!(scan_dir(&dir, 1024, &mut |_| panic!("old store was not detected")).is_err());
        assert!(scan_dir(&store.join("blocks"), 1024, &mut |_| Ok(())).is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn links_to_files_and_directories_inside_a_store_are_refused() {
        use std::os::unix::fs::symlink;

        let dir = scratch("scan-link-store");
        let store = dir.join("store");
        let data = dir.join("data");
        fs::create_dir_all(store.join("blocks")).unwrap();
        fs::create_dir(&data).unwrap();
        fs::write(store.join(crate::STORE_MARKER), "").unwrap();
        fs::write(store.join("test"), "dummy").unwrap();
        for target in ["test", "blocks"] {
            let link = data.join("link");
            symlink(store.join(target), &link).unwrap();
            assert!(scan_dir(&data, 1024, &mut |_| panic!("link into store")).is_err());
            assert!(scan_files(vec![("one".into(), link.clone())], 1024, &mut |_| Ok(())).is_err());
            fs::remove_file(link).unwrap();
        }
        fs::write(dir.join("ordinary"), "data").unwrap();
        symlink(dir.join("ordinary"), data.join("link")).unwrap();
        assert_eq!(scan_dir(&data, 1024, &mut |_| Ok(())).unwrap().file_bytes, 4);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_scan_keeps_places_not_bytes_and_reads_blocks_back() {
        let dir = scratch("scan");
        fs::create_dir_all(dir.join("sub")).unwrap();
        let a: Vec<u8> = (0..2500u32).map(|i| (i % 251) as u8).collect();
        fs::write(dir.join("a.bin"), &a).unwrap();
        fs::write(dir.join("sub").join("same.bin"), &a[..1000]).unwrap(); // its one block equals a's first
        fs::write(dir.join("empty"), b"").unwrap();
        fs::write(dir.join(".hidden"), b"skip me").unwrap();

        let mut seen = Vec::new();
        let scanned = scan_dir(&dir, 1000, &mut |blob| {
            seen.push((blob.name(), blob.len()));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            scanned.files.files().iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
            ["a.bin", "empty", "sub/same.bin"]
        );
        assert_eq!((scanned.file_bytes, scanned.block_count), (3500, 4));
        assert_eq!(scanned.blocks.len(), 3, "the shared block is kept once");
        assert_eq!(scanned.lists.len(), 4, "three lists and the catalog");
        // Blocks, then each file's list, and the catalog last.
        assert_eq!(
            seen.iter().map(|(_, len)| *len).filter(|len| *len >= 500).collect::<Vec<_>>(),
            [1000, 1000, 500, 1000]
        );
        assert_eq!(seen.last().unwrap().0, scanned.catalog.name());
        assert_eq!(seen.len(), 4 + 4);

        // Every name can be read back and is what it says.
        let names = scanned.names();
        assert_eq!(names.len(), 3 + 4);
        for name in &names {
            assert_eq!(scanned.read(name).unwrap().name(), *name);
        }
        let first = scanned.blocks.iter().find(|(_, p)| p.offset == 0).unwrap();
        assert_eq!(scanned.read(first.0).unwrap().bytes(), &a[..1000]);
        assert!(matches!(scanned.read(&Hash::of(b"nothing")), Err(RereadError::Unknown)));

        // The same folder held in memory has the same catalog.
        let published = publish_dir(&dir, 1000).unwrap();
        assert_eq!(published.catalog.name(), scanned.catalog.name());
        assert_eq!(published.blobs.len(), names.len());

        // A file that changes after the scan is noticed, not passed on.
        let mut changed = a.clone();
        changed[2400] ^= 1;
        fs::write(dir.join("a.bin"), &changed).unwrap();
        let last = scanned.blocks.iter().find(|(_, p)| p.offset == 2000).unwrap();
        assert!(matches!(scanned.read(last.0), Err(RereadError::Changed(_))));
        fs::write(dir.join("a.bin"), &a[..2100]).unwrap();
        assert!(matches!(scanned.read(last.0), Err(RereadError::Changed(_))));
        fs::remove_file(dir.join("a.bin")).unwrap();
        assert!(matches!(scanned.read(last.0), Err(RereadError::Io(..))));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn files_kept_elsewhere_get_the_same_lists_and_catalog_and_no_blocks() {
        let dir = scratch("listed");
        let a: Vec<u8> = (0..2500u32).map(|i| (i % 251) as u8).collect();
        fs::write(dir.join("a.bin"), &a).unwrap();
        fs::write(dir.join("empty"), b"").unwrap();
        let scanned = scan_dir(&dir, 1000, &mut |_| Ok(())).unwrap();

        // The same bytes, read as streams: the reader hands out odd amounts.
        struct Dribble<'a>(&'a [u8]);
        impl Read for Dribble<'_> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let n = self.0.len().min(buf.len()).min(333);
                buf[..n].copy_from_slice(&self.0[..n]);
                self.0 = &self.0[n..];
                Ok(n)
            }
        }
        let mut offsets = Vec::new();
        let list = cut_stream(&mut Dribble(&a), 1000, &mut |blob, offset| {
            offsets.push((offset, blob.len()));
            Ok(())
        })
        .unwrap();
        assert_eq!(offsets, [(0, 1000), (1000, 1000), (2000, 500)]);
        let none = cut_stream(&mut Dribble(b""), 1000, &mut |_, _| panic!("no block in an empty file")).unwrap();
        assert_eq!((none.len(), none.blocks().len()), (0, 0));

        let elsewhere = listed(vec![("empty".into(), none), ("a.bin".into(), list.clone())]).unwrap();
        assert_eq!(elsewhere.catalog.name(), scanned.catalog.name(), "the same version, whoever read the bytes");
        assert!(elsewhere.blocks.is_empty() && elsewhere.paths.is_empty());
        assert_eq!((elsewhere.file_bytes, elsewhere.block_count), (2500, 3));
        // Only the small blobs: two lists and the catalog.
        assert_eq!(elsewhere.names().len(), 3);
        for name in elsewhere.names() {
            assert_eq!(elsewhere.read(&name).unwrap().name(), name);
        }
        assert!(matches!(elsewhere.read(&list.blocks()[0]), Err(RereadError::Unknown)));

        assert!(listed(vec![("../a".into(), list.clone())]).is_err());
        assert!(listed(vec![("a".into(), list.clone()), ("a".into(), list)]).is_err());
        fs::remove_dir_all(&dir).unwrap();
    }
}
