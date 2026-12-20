//! Manifests: the list of chunks that make up the table at one version.
//!
//! ```text
//! "SWM1" | column_count:u16 | columns x (name_len:u16 | name | type:u8)
//!        | group_count:u32
//!        | groups x ( rows:u32 | columns x ( chunk name:32 | bytes:u32 | min | max ) )
//! min, max: i64 -> 8 bytes; f64 -> 8 bytes; str -> len:u32 | utf-8
//! ```
//!
//! A manifest is immutable and named by the hash of its bytes, exactly like a
//! chunk. A change to the table produces a new manifest that reuses every
//! unchanged chunk entry.

use alloc::string::String;
use alloc::vec::Vec;
use core::cmp::Ordering;

use crate::blob::VerifiedBlob;
use crate::chunk::{self, Column};
use crate::hash::Hash;
use crate::scalar::{ColumnType, Scalar};
use crate::wire::{put_f64, put_hash, put_i64, put_u16, put_u32, put_u8, Reader, WireError};

/// First four bytes of every manifest.
pub const MANIFEST_MAGIC: [u8; 4] = *b"SWM1";

/// Largest number of columns in a table.
pub const MAX_COLUMNS: usize = 1024;

/// Longest column name, in bytes.
pub const MAX_NAME_LEN: usize = 255;

/// Why a manifest is not valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestError {
    /// A table needs at least one column.
    NoColumns,
    /// More than [`MAX_COLUMNS`] columns.
    TooManyColumns,
    /// A column name is empty or longer than [`MAX_NAME_LEN`].
    BadColumnName,
    /// Two columns share a name.
    DuplicateColumn,
    /// A row group has zero rows, too many rows, or a zero-byte chunk.
    BadGroup,
    /// A row group does not have exactly one chunk per column.
    WrongChunkCount,
    /// A min or max has a different type from its column, or is NaN.
    StatType,
    /// A min is greater than its max.
    StatOrder,
    /// The bytes do not start with [`MANIFEST_MAGIC`].
    BadMagic,
    /// Unknown column type tag.
    BadType,
    /// The bytes end too early.
    Truncated,
    /// Bytes are left over after the last group.
    Trailing,
    /// A name or string statistic is not valid UTF-8.
    BadUtf8,
    /// A group or column index is past the end.
    OutOfRange,
    /// A chunk's type, row count, size, name or min/max disagrees with its entry.
    ChunkMismatch,
}

impl From<WireError> for ManifestError {
    fn from(e: WireError) -> ManifestError {
        match e {
            WireError::Truncated => ManifestError::Truncated,
            WireError::Trailing => ManifestError::Trailing,
            WireError::Invalid => ManifestError::BadType,
        }
    }
}

/// A column's name and type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnSpec {
    /// Column name, unique within the table.
    pub name: String,
    /// Column type.
    pub ty: ColumnType,
}

/// What the manifest records about one chunk.
#[derive(Clone, Debug, PartialEq)]
pub struct ChunkEntry {
    /// The chunk's name (hash of its bytes).
    pub name: Hash,
    /// The chunk's size in bytes.
    pub bytes: u32,
    /// Smallest value in the chunk.
    pub min: Scalar,
    /// Largest value in the chunk.
    pub max: Scalar,
}

/// A horizontal slice of the table: the same rows of every column.
#[derive(Clone, Debug, PartialEq)]
pub struct RowGroup {
    /// Number of rows in this group (the same for every column's chunk).
    pub rows: u32,
    /// One entry per column, in schema order.
    pub chunks: Vec<ChunkEntry>,
}

/// The table at one version.
///
/// **Invariant** (established by [`Manifest::new`] and [`Manifest::decode`],
/// preserved by [`Manifest::with_replaced_chunk`]):
/// * between 1 and [`MAX_COLUMNS`] columns, with distinct non-empty names of at
///   most [`MAX_NAME_LEN`] bytes;
/// * every group has `1 <= rows <= chunk::MAX_ROWS` and exactly one entry per
///   column;
/// * every entry has `bytes >= 1`, and a `min` and `max` of the column's type,
///   neither NaN, with `min <= max`.
#[derive(Clone, Debug, PartialEq)]
pub struct Manifest {
    columns: Vec<ColumnSpec>,
    groups: Vec<RowGroup>,
}

fn check_entry(ty: ColumnType, entry: &ChunkEntry) -> Result<(), ManifestError> {
    if entry.bytes == 0 {
        return Err(ManifestError::BadGroup);
    }
    if entry.min.ty() != ty || entry.max.ty() != ty {
        return Err(ManifestError::StatType);
    }
    match entry.min.compare(&entry.max) {
        None => Err(ManifestError::StatType), // NaN
        Some(Ordering::Greater) => Err(ManifestError::StatOrder),
        Some(_) => Ok(()),
    }
}

fn put_scalar(out: &mut Vec<u8>, s: &Scalar) {
    match s {
        Scalar::I64(v) => put_i64(out, *v),
        Scalar::F64(v) => put_f64(out, *v),
        Scalar::Str(v) => {
            put_u32(out, v.len() as u32);
            out.extend_from_slice(v.as_bytes());
        }
    }
}

fn read_scalar(r: &mut Reader<'_>, ty: ColumnType) -> Result<Scalar, ManifestError> {
    Ok(match ty {
        ColumnType::I64 => Scalar::I64(r.i64()?),
        ColumnType::F64 => Scalar::F64(r.f64()?),
        ColumnType::Str => {
            let len = r.u32()? as usize;
            let raw = r.take(len)?;
            let s = core::str::from_utf8(raw).map_err(|_| ManifestError::BadUtf8)?;
            Scalar::Str(String::from(s))
        }
    })
}

impl Manifest {
    /// Build a manifest from its parts.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(m)` iff the arguments satisfy the type's invariant;
    ///   then `m.columns()` and `m.groups()` are exactly the arguments.
    pub fn new(columns: Vec<ColumnSpec>, groups: Vec<RowGroup>) -> Result<Manifest, ManifestError> {
        if columns.is_empty() {
            return Err(ManifestError::NoColumns);
        }
        if columns.len() > MAX_COLUMNS {
            return Err(ManifestError::TooManyColumns);
        }
        for (i, c) in columns.iter().enumerate() {
            if c.name.is_empty() || c.name.len() > MAX_NAME_LEN {
                return Err(ManifestError::BadColumnName);
            }
            for earlier in &columns[..i] {
                if earlier.name == c.name {
                    return Err(ManifestError::DuplicateColumn);
                }
            }
        }
        for g in &groups {
            if g.rows == 0 || g.rows > chunk::MAX_ROWS {
                return Err(ManifestError::BadGroup);
            }
            if g.chunks.len() != columns.len() {
                return Err(ManifestError::WrongChunkCount);
            }
            for (c, entry) in columns.iter().zip(&g.chunks) {
                check_entry(c.ty, entry)?;
            }
        }
        Ok(Manifest { columns, groups })
    }

    /// The schema, in column order.
    pub fn columns(&self) -> &[ColumnSpec] {
        &self.columns
    }

    /// The row groups, in table order.
    pub fn groups(&self) -> &[RowGroup] {
        &self.groups
    }

    /// Index of the column called `name`.
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// The entry for one chunk.
    pub fn entry(&self, group: usize, column: usize) -> Option<&ChunkEntry> {
        self.groups.get(group)?.chunks.get(column)
    }

    /// Total number of rows in the table.
    ///
    /// * **Ensures:** equals the sum of `rows` over all groups (cannot
    ///   overflow: at most 2^32 groups of at most 2^22 rows).
    pub fn total_rows(&self) -> u64 {
        self.groups.iter().map(|g| g.rows as u64).sum()
    }

    /// Total size of all chunk entries, in bytes.
    pub fn total_bytes(&self) -> u64 {
        self.groups.iter().flat_map(|g| g.chunks.iter()).map(|e| e.bytes as u64).sum()
    }

    /// Every chunk name, in table order. A name appears once per entry, so it
    /// can repeat if two chunks happen to have identical bytes.
    pub fn chunk_names(&self) -> Vec<Hash> {
        self.groups.iter().flat_map(|g| g.chunks.iter()).map(|e| e.name).collect()
    }

    /// Find the group holding table row `row` (counting from 0).
    ///
    /// * **Ensures:** `Some((g, off))` iff `row < total_rows()`; then
    ///   `off < groups()[g].rows` and `row` equals `off` plus the rows of all
    ///   groups before `g`.
    pub fn locate_row(&self, row: u64) -> Option<(usize, u32)> {
        let mut before = 0u64;
        for (g, group) in self.groups.iter().enumerate() {
            let rows = group.rows as u64;
            if row < before + rows {
                return Some((g, (row - before) as u32));
            }
            before += rows;
        }
        None
    }

    /// The manifest for the next version after replacing one chunk.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(m)` implies `m` satisfies the invariant,
    ///   `m.entry(group, column) == Some(&entry)`, the schema and every group's
    ///   row count are unchanged, and every other entry of `m` equals the
    ///   corresponding entry of `self` (unchanged chunks are reused).
    ///   `Err(OutOfRange)` for a bad index; other errors if `entry` breaks the
    ///   invariant. `self` is never modified.
    pub fn with_replaced_chunk(
        &self,
        group: usize,
        column: usize,
        entry: ChunkEntry,
    ) -> Result<Manifest, ManifestError> {
        let spec = self.columns.get(column).ok_or(ManifestError::OutOfRange)?;
        if group >= self.groups.len() {
            return Err(ManifestError::OutOfRange);
        }
        check_entry(spec.ty, &entry)?;
        let mut next = self.clone();
        next.groups[group].chunks[column] = entry;
        Ok(next)
    }

    /// Check a received blob against the entry it was fetched for.
    ///
    /// * **Ensures:** `Ok` iff the entry exists and the blob's name and length
    ///   equal the entry's `name` and `bytes`.
    pub fn check_blob(&self, group: usize, column: usize, blob: &VerifiedBlob) -> Result<(), ManifestError> {
        let entry = self.entry(group, column).ok_or(ManifestError::OutOfRange)?;
        if blob.name() == entry.name && blob.len() as u64 == entry.bytes as u64 {
            Ok(())
        } else {
            Err(ManifestError::ChunkMismatch)
        }
    }

    /// Check that a decoded chunk has the type and row count the manifest
    /// promises. This is the cheap check a reader does on every chunk.
    ///
    /// * **Ensures:** `Ok` iff the entry exists, `col.ty()` is the column's
    ///   type and `col.rows()` is the group's row count.
    pub fn check_shape(&self, group: usize, column: usize, col: &Column) -> Result<(), ManifestError> {
        let spec = self.columns.get(column).ok_or(ManifestError::OutOfRange)?;
        let g = self.groups.get(group).ok_or(ManifestError::OutOfRange)?;
        if col.ty() == spec.ty && col.rows() as u64 == g.rows as u64 {
            Ok(())
        } else {
            Err(ManifestError::ChunkMismatch)
        }
    }

    /// Check that a decoded chunk matches its entry in full: type, row count
    /// and the recorded min and max. This is what the origin does to new
    /// chunks before a write is accepted, so that the statistics readers use
    /// to skip chunks are true.
    ///
    /// * **Ensures:** `Ok` iff [`Manifest::check_shape`] passes and
    ///   `chunk::stats(col)` gives a min and max that compare equal to the
    ///   entry's.
    pub fn check_stats(&self, group: usize, column: usize, col: &Column) -> Result<(), ManifestError> {
        self.check_shape(group, column, col)?;
        let entry = self.entry(group, column).ok_or(ManifestError::OutOfRange)?;
        let stats = chunk::stats(col).map_err(|_| ManifestError::ChunkMismatch)?;
        let same = |a: &Scalar, b: &Scalar| a.compare(b) == Some(Ordering::Equal);
        if same(&stats.min, &entry.min) && same(&stats.max, &entry.max) {
            Ok(())
        } else {
            Err(ManifestError::ChunkMismatch)
        }
    }

    /// Encode as bytes.
    ///
    /// * **Ensures:** the result is the unique encoding of `self`:
    ///   `Manifest::decode(&VerifiedBlob::seal(m.encode()))` returns a manifest
    ///   with the same schema, groups, names, sizes and bit-identical
    ///   statistics.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MANIFEST_MAGIC);
        put_u16(&mut out, self.columns.len() as u16);
        for c in &self.columns {
            put_u16(&mut out, c.name.len() as u16);
            out.extend_from_slice(c.name.as_bytes());
            put_u8(&mut out, c.ty.tag());
        }
        put_u32(&mut out, self.groups.len() as u32);
        for g in &self.groups {
            put_u32(&mut out, g.rows);
            for e in &g.chunks {
                put_hash(&mut out, &e.name);
                put_u32(&mut out, e.bytes);
                put_scalar(&mut out, &e.min);
                put_scalar(&mut out, &e.max);
            }
        }
        out
    }

    /// Decode a verified manifest.
    ///
    /// * **Requires:** nothing beyond the type: the bytes may be arbitrary.
    /// * **Ensures:** `Ok(m)` implies `m` satisfies the invariant and
    ///   `m.encode() == blob.bytes()`. Never panics.
    pub fn decode(blob: &VerifiedBlob) -> Result<Manifest, ManifestError> {
        let mut r = Reader::new(blob.bytes());
        if r.take(4)? != MANIFEST_MAGIC {
            return Err(ManifestError::BadMagic);
        }
        let column_count = r.u16()? as usize;
        // Each column needs at least 4 bytes; check before allocating.
        if column_count > r.remaining() / 4 + 1 {
            return Err(ManifestError::Truncated);
        }
        let mut columns = Vec::with_capacity(column_count.min(MAX_COLUMNS));
        for _ in 0..column_count {
            let len = r.u16()? as usize;
            let raw = r.take(len)?;
            let name = core::str::from_utf8(raw).map_err(|_| ManifestError::BadUtf8)?;
            let ty = ColumnType::from_tag(r.u8()?).ok_or(ManifestError::BadType)?;
            columns.push(ColumnSpec { name: String::from(name), ty });
        }
        let group_count = r.u32()? as usize;
        // Each group needs at least 4 bytes.
        if group_count > r.remaining() / 4 + 1 {
            return Err(ManifestError::Truncated);
        }
        let mut groups = Vec::with_capacity(group_count);
        for _ in 0..group_count {
            let rows = r.u32()?;
            let mut chunks = Vec::with_capacity(columns.len());
            for c in &columns {
                let name = r.hash()?;
                let bytes = r.u32()?;
                let min = read_scalar(&mut r, c.ty)?;
                let max = read_scalar(&mut r, c.ty)?;
                chunks.push(ChunkEntry { name, bytes, min, max });
            }
            groups.push(RowGroup { rows, chunks });
        }
        r.finish()?;
        Manifest::new(columns, groups)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::StrColumn;
    use alloc::string::ToString;
    use alloc::sync::Arc;
    use alloc::vec;

    fn seal(bytes: Vec<u8>) -> VerifiedBlob {
        VerifiedBlob::seal(Arc::from(bytes))
    }

    /// Build a real two-column, three-group table and its manifest.
    fn sample() -> (Manifest, Vec<Vec<VerifiedBlob>>) {
        let columns = vec![
            ColumnSpec { name: "qty".to_string(), ty: ColumnType::I64 },
            ColumnSpec { name: "city".to_string(), ty: ColumnType::Str },
        ];
        let data: Vec<(Vec<i64>, Vec<&str>)> = vec![
            (vec![10, 20, 30], vec!["oslo", "bern", "oslo"]),
            (vec![5, 7], vec!["rome", "rome"]),
            (vec![100, 1, 50, 2], vec!["cork", "lyon", "kiev", "bonn"]),
        ];
        let mut groups = Vec::new();
        let mut blobs = Vec::new();
        for (ints, strs) in data {
            let cols = [Column::I64(ints), Column::Str(StrColumn::from_values(&strs))];
            let mut chunks = Vec::new();
            let mut row_blobs = Vec::new();
            for col in &cols {
                let blob = seal(chunk::encode(col).unwrap());
                let st = chunk::stats(col).unwrap();
                chunks.push(ChunkEntry { name: blob.name(), bytes: blob.len() as u32, min: st.min, max: st.max });
                row_blobs.push(blob);
            }
            groups.push(RowGroup { rows: cols[0].rows() as u32, chunks });
            blobs.push(row_blobs);
        }
        (Manifest::new(columns, groups).unwrap(), blobs)
    }

    #[test]
    fn encode_decode_round_trip() {
        let (m, _) = sample();
        let bytes = m.encode();
        let back = Manifest::decode(&seal(bytes.clone())).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.encode(), bytes);
    }

    #[test]
    fn accessors() {
        let (m, blobs) = sample();
        assert_eq!(m.columns().len(), 2);
        assert_eq!(m.groups().len(), 3);
        assert_eq!(m.column_index("city"), Some(1));
        assert_eq!(m.column_index("nope"), None);
        assert_eq!(m.total_rows(), 9);
        assert_eq!(m.chunk_names().len(), 6);
        let expected: u64 = blobs.iter().flatten().map(|b| b.len() as u64).sum();
        assert_eq!(m.total_bytes(), expected);
        assert_eq!(m.entry(0, 0).unwrap().min, Scalar::I64(10));
        assert_eq!(m.entry(2, 1).unwrap().max, Scalar::Str("lyon".to_string()));
        assert!(m.entry(3, 0).is_none());
        assert!(m.entry(0, 2).is_none());
    }

    #[test]
    fn locate_row_covers_every_row_exactly_once() {
        let (m, _) = sample();
        let expected = [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (2, 0), (2, 1), (2, 2), (2, 3)];
        for (row, want) in expected.iter().enumerate() {
            assert_eq!(m.locate_row(row as u64), Some(*want));
        }
        assert_eq!(m.locate_row(9), None);
        assert_eq!(m.locate_row(u64::MAX), None);
    }

    #[test]
    fn replacing_one_chunk_reuses_all_others() {
        let (m, _) = sample();
        // "10 becomes 11" in group 0, column 0.
        let new_col = Column::I64(vec![11, 20, 30]);
        let blob = seal(chunk::encode(&new_col).unwrap());
        let st = chunk::stats(&new_col).unwrap();
        let entry = ChunkEntry { name: blob.name(), bytes: blob.len() as u32, min: st.min, max: st.max };
        let next = m.with_replaced_chunk(0, 0, entry.clone()).unwrap();

        assert_eq!(next.columns(), m.columns());
        assert_eq!(next.entry(0, 0), Some(&entry));
        let mut differing = 0;
        for g in 0..m.groups().len() {
            assert_eq!(next.groups()[g].rows, m.groups()[g].rows);
            for c in 0..m.columns().len() {
                if next.entry(g, c) != m.entry(g, c) {
                    differing += 1;
                }
            }
        }
        assert_eq!(differing, 1);
        // The old manifest is untouched and the two have different names.
        assert_eq!(m.entry(0, 0).unwrap().min, Scalar::I64(10));
        assert_ne!(Hash::of(&m.encode()), Hash::of(&next.encode()));
        next.check_stats(0, 0, &new_col).unwrap();
    }

    #[test]
    fn replace_rejects_bad_index_and_bad_entry() {
        let (m, _) = sample();
        let good = m.entry(0, 0).unwrap().clone();
        assert_eq!(m.with_replaced_chunk(3, 0, good.clone()), Err(ManifestError::OutOfRange));
        assert_eq!(m.with_replaced_chunk(0, 2, good.clone()), Err(ManifestError::OutOfRange));
        // An i64 entry cannot go into the string column.
        assert_eq!(m.with_replaced_chunk(0, 1, good.clone()), Err(ManifestError::StatType));
        let mut inverted = good;
        inverted.min = Scalar::I64(99);
        assert_eq!(m.with_replaced_chunk(0, 0, inverted), Err(ManifestError::StatOrder));
    }

    #[test]
    fn chunk_checks() {
        let (m, blobs) = sample();
        for (g, row) in blobs.iter().enumerate() {
            for (c, blob) in row.iter().enumerate() {
                m.check_blob(g, c, blob).unwrap();
                let col = chunk::decode(blob).unwrap();
                m.check_shape(g, c, &col).unwrap();
                m.check_stats(g, c, &col).unwrap();
            }
        }
        // A blob in the wrong slot is rejected.
        assert_eq!(m.check_blob(0, 0, &blobs[1][0]), Err(ManifestError::ChunkMismatch));
        // Wrong row count, wrong type, wrong stats.
        let short = Column::I64(vec![10, 30]);
        assert_eq!(m.check_shape(0, 0, &short), Err(ManifestError::ChunkMismatch));
        let wrong_type = Column::F64(vec![10.0, 20.0, 30.0]);
        assert_eq!(m.check_shape(0, 0, &wrong_type), Err(ManifestError::ChunkMismatch));
        let wrong_stats = Column::I64(vec![10, 20, 31]);
        m.check_shape(0, 0, &wrong_stats).unwrap();
        assert_eq!(m.check_stats(0, 0, &wrong_stats), Err(ManifestError::ChunkMismatch));
    }

    #[test]
    fn new_enforces_the_invariant() {
        let (m, _) = sample();
        let cols = m.columns().to_vec();
        let groups = m.groups().to_vec();

        assert_eq!(Manifest::new(vec![], vec![]), Err(ManifestError::NoColumns));

        let mut dup = cols.clone();
        dup[1].name = "qty".to_string();
        assert_eq!(Manifest::new(dup, vec![]), Err(ManifestError::DuplicateColumn));

        let mut unnamed = cols.clone();
        unnamed[0].name = String::new();
        assert_eq!(Manifest::new(unnamed, vec![]), Err(ManifestError::BadColumnName));

        let mut g = groups.clone();
        g[1].rows = 0;
        assert_eq!(Manifest::new(cols.clone(), g), Err(ManifestError::BadGroup));

        let mut g = groups.clone();
        g[1].chunks.pop();
        assert_eq!(Manifest::new(cols.clone(), g), Err(ManifestError::WrongChunkCount));

        let mut g = groups.clone();
        g[0].chunks[0].max = Scalar::I64(-1);
        assert_eq!(Manifest::new(cols.clone(), g), Err(ManifestError::StatOrder));

        let mut g = groups.clone();
        g[0].chunks[0].min = Scalar::F64(1.0);
        assert_eq!(Manifest::new(cols.clone(), g), Err(ManifestError::StatType));

        let mut g = groups.clone();
        g[0].chunks[0].bytes = 0;
        assert_eq!(Manifest::new(cols.clone(), g), Err(ManifestError::BadGroup));

        // NaN statistics are rejected.
        let fcols = vec![ColumnSpec { name: "x".to_string(), ty: ColumnType::F64 }];
        let fgroup = RowGroup {
            rows: 1,
            chunks: vec![ChunkEntry {
                name: Hash::of(b"x"),
                bytes: 17,
                min: Scalar::F64(f64::NAN),
                max: Scalar::F64(1.0),
            }],
        };
        assert_eq!(Manifest::new(fcols, vec![fgroup]), Err(ManifestError::StatType));

        // An empty table is allowed.
        assert!(Manifest::new(cols, vec![]).is_ok());
    }

    #[test]
    fn decode_rejects_malformed_bytes() {
        let (m, _) = sample();
        let good = m.encode();

        let mut bad = good.clone();
        bad[0] = b'X';
        assert_eq!(Manifest::decode(&seal(bad)), Err(ManifestError::BadMagic));

        let mut bad = good.clone();
        bad.push(0);
        assert_eq!(Manifest::decode(&seal(bad)), Err(ManifestError::Trailing));

        let mut bad = good.clone();
        bad.pop();
        assert_eq!(Manifest::decode(&seal(bad)), Err(ManifestError::Truncated));

        // Column count claims far more than the bytes hold.
        let mut bad = good;
        bad[4..6].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(Manifest::decode(&seal(bad)).is_err());
    }

    /// Decoding must never panic, and anything it accepts must re-encode to
    /// the very same bytes (one manifest, one byte string, one name).
    #[test]
    fn decode_never_panics_and_is_canonical() {
        let (m, _) = sample();
        let good = m.encode();
        for cut in 0..good.len() {
            assert!(Manifest::decode(&seal(good[..cut].to_vec())).is_err());
        }
        for i in 0..good.len() {
            for delta in [1u8, 0x80, 0xFF] {
                let mut bad = good.clone();
                bad[i] = bad[i].wrapping_add(delta);
                if let Ok(accepted) = Manifest::decode(&seal(bad.clone())) {
                    assert_eq!(accepted.encode(), bad);
                }
            }
        }
    }
}
