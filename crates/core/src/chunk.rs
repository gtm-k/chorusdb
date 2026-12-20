//! Chunks: one column of one row group, as immutable bytes.
//!
//! ```text
//! "SWC1" | type:u8 (0=i64 1=f64 2=str) | rows:u32 | payload
//!   i64 : rows x 8 bytes, little-endian
//!   f64 : rows x 8 bytes, little-endian IEEE-754 bit patterns, NaN forbidden
//!   str : dict_count:u32 | dict_count x (len:u32 | utf-8 bytes), strictly ascending
//!         rows x code, each code 1, 2 or 4 bytes wide and < dict_count
//! ```
//!
//! A chunk is never edited. Changing a value means encoding a new chunk, which
//! has a new name.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;

use crate::blob::VerifiedBlob;
use crate::scalar::{ColumnType, Scalar};
use crate::wire::{put_u32, put_u8, Reader, WireError};

/// First four bytes of every chunk.
pub const CHUNK_MAGIC: [u8; 4] = *b"SWC1";

/// Largest number of rows one chunk may hold.
pub const MAX_ROWS: u32 = 1 << 22;

/// Fixed header length: magic, type tag, row count.
pub const HEADER_LEN: usize = 9;

/// Why a column could not be encoded or a chunk could not be decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkError {
    /// A chunk must hold at least one row.
    Empty,
    /// More than [`MAX_ROWS`] rows.
    TooManyRows,
    /// A float column contains NaN.
    NaN,
    /// The bytes do not start with [`CHUNK_MAGIC`].
    BadMagic,
    /// Unknown column type tag.
    BadType,
    /// The bytes end too early.
    Truncated,
    /// Bytes are left over after the last value.
    Trailing,
    /// A dictionary entry is not valid UTF-8.
    BadUtf8,
    /// Dictionary entries are not strictly ascending.
    DictNotSorted,
    /// The dictionary has more entries than there are rows.
    DictTooLarge,
    /// A code does not refer to a dictionary entry.
    CodeOutOfRange,
}

impl From<WireError> for ChunkError {
    fn from(e: WireError) -> ChunkError {
        match e {
            WireError::Truncated => ChunkError::Truncated,
            WireError::Trailing => ChunkError::Trailing,
            WireError::Invalid => ChunkError::BadType,
        }
    }
}

/// A dictionary-encoded string column.
///
/// **Invariant:** `dict` is strictly ascending in bytewise order (hence has no
/// duplicates), `dict.len() <= codes.len()`, and every code is `< dict.len()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StrColumn {
    dict: Vec<String>,
    codes: Vec<u32>,
}

impl StrColumn {
    /// Build from a dictionary and one code per row.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok` iff the invariant above holds for the arguments.
    pub fn new(dict: Vec<String>, codes: Vec<u32>) -> Result<StrColumn, ChunkError> {
        if dict.len() > codes.len() {
            return Err(ChunkError::DictTooLarge);
        }
        let mut i = 1;
        while i < dict.len() {
            if dict[i - 1].as_bytes() >= dict[i].as_bytes() {
                return Err(ChunkError::DictNotSorted);
            }
            i += 1;
        }
        let n = dict.len() as u64;
        for &c in &codes {
            if (c as u64) >= n {
                return Err(ChunkError::CodeOutOfRange);
            }
        }
        Ok(StrColumn { dict, codes })
    }

    /// Build from one string per row.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `result.get(i) == values[i]` for every row, and every
    ///   dictionary entry is used by at least one row.
    pub fn from_values(values: &[&str]) -> StrColumn {
        let mut index: BTreeMap<&str, u32> = BTreeMap::new();
        for v in values {
            index.insert(v, 0);
        }
        let mut dict = Vec::with_capacity(index.len());
        for (i, (k, slot)) in index.iter_mut().enumerate() {
            *slot = i as u32;
            dict.push(String::from(*k));
        }
        let mut codes = Vec::with_capacity(values.len());
        for v in values {
            codes.push(index[v]);
        }
        StrColumn { dict, codes }
    }

    /// The distinct strings, ascending.
    pub fn dict(&self) -> &[String] {
        &self.dict
    }

    /// One dictionary index per row.
    pub fn codes(&self) -> &[u32] {
        &self.codes
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        self.codes.len()
    }

    /// True if there are no rows.
    pub fn is_empty(&self) -> bool {
        self.codes.is_empty()
    }

    /// The string at row `i`, or `None` past the end.
    pub fn get(&self, i: usize) -> Option<&str> {
        let code = *self.codes.get(i)?;
        self.dict.get(code as usize).map(|s| s.as_str())
    }
}

/// The decoded values of one chunk.
#[derive(Clone, Debug, PartialEq)]
pub enum Column {
    /// Integers.
    I64(Vec<i64>),
    /// Floats (no NaN once encoded).
    F64(Vec<f64>),
    /// Strings.
    Str(StrColumn),
}

impl Column {
    /// The column's type.
    pub fn ty(&self) -> ColumnType {
        match self {
            Column::I64(_) => ColumnType::I64,
            Column::F64(_) => ColumnType::F64,
            Column::Str(_) => ColumnType::Str,
        }
    }

    /// Number of rows.
    pub fn rows(&self) -> usize {
        match self {
            Column::I64(v) => v.len(),
            Column::F64(v) => v.len(),
            Column::Str(s) => s.len(),
        }
    }

    /// The value at row `i`, or `None` past the end.
    pub fn get(&self, i: usize) -> Option<Scalar> {
        match self {
            Column::I64(v) => v.get(i).map(|x| Scalar::I64(*x)),
            Column::F64(v) => v.get(i).map(|x| Scalar::F64(*x)),
            Column::Str(s) => s.get(i).map(|x| Scalar::Str(String::from(x))),
        }
    }
}

/// Row count, smallest and largest value of a column. This is what a manifest
/// records about a chunk.
#[derive(Clone, Debug, PartialEq)]
pub struct ChunkStats {
    /// Number of rows.
    pub rows: u32,
    /// Smallest value present.
    pub min: Scalar,
    /// Largest value present.
    pub max: Scalar,
}

/// Number of bytes used per string code for a dictionary of `dict_count` entries.
fn code_width(dict_count: usize) -> usize {
    if dict_count <= 1 << 8 {
        1
    } else if dict_count <= 1 << 16 {
        2
    } else {
        4
    }
}

/// Compute a column's statistics.
///
/// * **Requires:** nothing.
/// * **Ensures:** `Ok(s)` implies `s.rows == col.rows()`, `s.min <= v <= s.max`
///   for every value `v`, and both bounds are values that occur in the column.
///   `Err(Empty)` for no rows, `Err(TooManyRows)` beyond [`MAX_ROWS`],
///   `Err(NaN)` if a float is NaN.
pub fn stats(col: &Column) -> Result<ChunkStats, ChunkError> {
    let n = col.rows();
    if n == 0 {
        return Err(ChunkError::Empty);
    }
    if n > MAX_ROWS as usize {
        return Err(ChunkError::TooManyRows);
    }
    let rows = n as u32;
    match col {
        Column::I64(v) => {
            let mut lo = v[0];
            let mut hi = v[0];
            for &x in v {
                if x < lo {
                    lo = x;
                }
                if x > hi {
                    hi = x;
                }
            }
            Ok(ChunkStats { rows, min: Scalar::I64(lo), max: Scalar::I64(hi) })
        }
        Column::F64(v) => {
            let mut lo = v[0];
            let mut hi = v[0];
            for &x in v {
                if x.is_nan() {
                    return Err(ChunkError::NaN);
                }
                if x < lo {
                    lo = x;
                }
                if x > hi {
                    hi = x;
                }
            }
            Ok(ChunkStats { rows, min: Scalar::F64(lo), max: Scalar::F64(hi) })
        }
        Column::Str(s) => {
            // The dictionary is ascending, so the smallest and largest codes
            // in use name the smallest and largest strings.
            let mut lo = s.codes[0];
            let mut hi = s.codes[0];
            for &c in &s.codes {
                if c < lo {
                    lo = c;
                }
                if c > hi {
                    hi = c;
                }
            }
            Ok(ChunkStats {
                rows,
                min: Scalar::Str(s.dict[lo as usize].clone()),
                max: Scalar::Str(s.dict[hi as usize].clone()),
            })
        }
    }
}

/// Encode a column as chunk bytes.
///
/// * **Requires:** nothing.
/// * **Ensures:** `Ok(bytes)` implies `decode(&VerifiedBlob::seal(bytes))`
///   returns a column equal to `col`. `Err` for an empty column, more than
///   [`MAX_ROWS`] rows, or a NaN.
pub fn encode(col: &Column) -> Result<Vec<u8>, ChunkError> {
    let n = col.rows();
    if n == 0 {
        return Err(ChunkError::Empty);
    }
    if n > MAX_ROWS as usize {
        return Err(ChunkError::TooManyRows);
    }
    let mut out = Vec::new();
    out.extend_from_slice(&CHUNK_MAGIC);
    put_u8(&mut out, col.ty().tag());
    put_u32(&mut out, n as u32);
    match col {
        Column::I64(v) => {
            out.reserve(n * 8);
            for x in v {
                out.extend_from_slice(&x.to_le_bytes());
            }
        }
        Column::F64(v) => {
            out.reserve(n * 8);
            for x in v {
                if x.is_nan() {
                    return Err(ChunkError::NaN);
                }
                out.extend_from_slice(&x.to_bits().to_le_bytes());
            }
        }
        Column::Str(s) => {
            put_u32(&mut out, s.dict.len() as u32);
            for entry in &s.dict {
                put_u32(&mut out, entry.len() as u32);
                out.extend_from_slice(entry.as_bytes());
            }
            let width = code_width(s.dict.len());
            out.reserve(n * width);
            for &c in &s.codes {
                match width {
                    1 => out.push(c as u8),
                    2 => out.extend_from_slice(&(c as u16).to_le_bytes()),
                    _ => out.extend_from_slice(&c.to_le_bytes()),
                }
            }
        }
    }
    Ok(out)
}

/// Decode a verified chunk.
///
/// Taking a [`VerifiedBlob`] is what guarantees that a chunk has been checked
/// against its name before any value in it is used.
///
/// * **Requires:** nothing beyond the type: the bytes may be arbitrary.
/// * **Ensures:** `Ok(col)` implies the bytes are a well-formed chunk,
///   `1 <= col.rows() <= MAX_ROWS`, a float column holds no NaN, a string
///   column satisfies the [`StrColumn`] invariant, and
///   `encode(&col) == blob.bytes()` (the encoding is canonical). Never panics.
pub fn decode(blob: &VerifiedBlob) -> Result<Column, ChunkError> {
    let mut r = Reader::new(blob.bytes());
    if r.take(4)? != CHUNK_MAGIC {
        return Err(ChunkError::BadMagic);
    }
    let ty = ColumnType::from_tag(r.u8()?).ok_or(ChunkError::BadType)?;
    let rows = r.u32()?;
    if rows == 0 {
        return Err(ChunkError::Empty);
    }
    if rows > MAX_ROWS {
        return Err(ChunkError::TooManyRows);
    }
    let n = rows as usize;
    let col = match ty {
        ColumnType::I64 => {
            // Length is checked before allocating, so a short hostile blob
            // cannot make us reserve a large buffer.
            let raw = r.take(n * 8)?;
            let mut v = Vec::with_capacity(n);
            for b in raw.as_chunks::<8>().0 {
                v.push(i64::from_le_bytes(*b));
            }
            Column::I64(v)
        }
        ColumnType::F64 => {
            let raw = r.take(n * 8)?;
            let mut v = Vec::with_capacity(n);
            for b in raw.as_chunks::<8>().0 {
                let x = f64::from_bits(u64::from_le_bytes(*b));
                if x.is_nan() {
                    return Err(ChunkError::NaN);
                }
                v.push(x);
            }
            Column::F64(v)
        }
        ColumnType::Str => {
            let dict_count = r.u32()? as usize;
            if dict_count > n {
                return Err(ChunkError::DictTooLarge);
            }
            // Each entry needs at least its 4-byte length.
            if dict_count > r.remaining() / 4 {
                return Err(ChunkError::Truncated);
            }
            let mut dict: Vec<String> = Vec::with_capacity(dict_count);
            for _ in 0..dict_count {
                let len = r.u32()? as usize;
                let raw = r.take(len)?;
                let s = core::str::from_utf8(raw).map_err(|_| ChunkError::BadUtf8)?;
                if let Some(prev) = dict.last() {
                    if prev.as_bytes() >= raw {
                        return Err(ChunkError::DictNotSorted);
                    }
                }
                dict.push(String::from(s));
            }
            let width = code_width(dict_count);
            let raw = r.take(n * width)?;
            let mut codes = Vec::with_capacity(n);
            for b in raw.chunks_exact(width) {
                let c = match width {
                    1 => b[0] as u32,
                    2 => u16::from_le_bytes([b[0], b[1]]) as u32,
                    _ => u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
                };
                if (c as usize) >= dict_count {
                    return Err(ChunkError::CodeOutOfRange);
                }
                codes.push(c);
            }
            Column::Str(StrColumn { dict, codes })
        }
    };
    r.finish()?;
    Ok(col)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::format;
    use alloc::string::ToString;
    use alloc::sync::Arc;
    use alloc::vec;

    fn seal(bytes: Vec<u8>) -> VerifiedBlob {
        VerifiedBlob::seal(Arc::from(bytes))
    }

    fn round_trip(col: &Column) -> Column {
        decode(&seal(encode(col).unwrap())).unwrap()
    }

    #[test]
    fn i64_round_trip() {
        let col = Column::I64(vec![0, -1, 1, i64::MIN, i64::MAX, 42]);
        assert_eq!(round_trip(&col), col);
        assert_eq!(encode(&col).unwrap().len(), HEADER_LEN + 6 * 8);
    }

    #[test]
    fn f64_round_trip_is_bit_exact() {
        let col = Column::F64(vec![0.0, -0.0, 1.5, f64::MIN, f64::MAX, f64::INFINITY, 1e-300]);
        let back = round_trip(&col);
        match (&col, &back) {
            (Column::F64(a), Column::F64(b)) => {
                assert_eq!(a.len(), b.len());
                for (x, y) in a.iter().zip(b) {
                    assert_eq!(x.to_bits(), y.to_bits());
                }
            }
            _ => panic!("wrong type"),
        }
    }

    #[test]
    fn str_round_trip_and_dictionary() {
        let values = ["pear", "apple", "pear", "fig", "apple", "apple"];
        let col = Column::Str(StrColumn::from_values(&values));
        let back = round_trip(&col);
        assert_eq!(back, col);
        if let Column::Str(s) = &back {
            assert_eq!(s.dict(), &["apple".to_string(), "fig".to_string(), "pear".to_string()]);
            for (i, v) in values.iter().enumerate() {
                assert_eq!(s.get(i), Some(*v));
            }
            assert_eq!(s.get(values.len()), None);
        }
    }

    #[test]
    fn code_width_grows_with_dictionary() {
        for (distinct, width) in [(1usize, 1usize), (256, 1), (257, 2), (65_536, 2), (65_537, 4)] {
            let owned: Vec<String> = (0..distinct).map(|i| format!("{:08}", i)).collect();
            let refs: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
            let col = Column::Str(StrColumn::from_values(&refs));
            let bytes = encode(&col).unwrap();
            let dict_bytes = 4 + distinct * (4 + 8);
            assert_eq!(bytes.len(), HEADER_LEN + dict_bytes + distinct * width);
            assert_eq!(decode(&seal(bytes)).unwrap(), col);
        }
    }

    #[test]
    fn encode_rejects_empty_and_nan() {
        assert_eq!(encode(&Column::I64(vec![])), Err(ChunkError::Empty));
        assert_eq!(encode(&Column::F64(vec![1.0, f64::NAN])), Err(ChunkError::NaN));
        assert_eq!(stats(&Column::F64(vec![f64::NAN])), Err(ChunkError::NaN));
        assert_eq!(stats(&Column::I64(vec![])), Err(ChunkError::Empty));
    }

    #[test]
    fn str_column_invariant_is_checked() {
        let d = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(StrColumn::new(d(&["a", "b"]), vec![0, 1, 1]).is_ok());
        assert_eq!(StrColumn::new(d(&["b", "a"]), vec![0, 1]), Err(ChunkError::DictNotSorted));
        assert_eq!(StrColumn::new(d(&["a", "a"]), vec![0, 1]), Err(ChunkError::DictNotSorted));
        assert_eq!(StrColumn::new(d(&["a", "b"]), vec![0, 2]), Err(ChunkError::CodeOutOfRange));
        assert_eq!(StrColumn::new(d(&["a", "b"]), vec![0]), Err(ChunkError::DictTooLarge));
    }

    #[test]
    fn stats_are_attained_bounds() {
        let s = stats(&Column::I64(vec![5, -3, 9, 0])).unwrap();
        assert_eq!((s.rows, s.min, s.max), (4, Scalar::I64(-3), Scalar::I64(9)));

        let s = stats(&Column::F64(vec![2.5, -1.0, 7.25])).unwrap();
        assert_eq!((s.rows, s.min, s.max), (3, Scalar::F64(-1.0), Scalar::F64(7.25)));

        // "zebra" is in the dictionary but unused: it must not become the max.
        let dict = vec!["ant".to_string(), "bee".to_string(), "zebra".to_string()];
        let col = Column::Str(StrColumn::new(dict, vec![1, 0, 1]).unwrap());
        let s = stats(&col).unwrap();
        assert_eq!(s.min, Scalar::Str("ant".to_string()));
        assert_eq!(s.max, Scalar::Str("bee".to_string()));
    }

    #[test]
    fn decode_rejects_malformed_bytes() {
        let good = encode(&Column::I64(vec![1, 2, 3])).unwrap();

        let mut bad = good.clone();
        bad[0] = b'X';
        assert_eq!(decode(&seal(bad)), Err(ChunkError::BadMagic));

        let mut bad = good.clone();
        bad[4] = 9;
        assert_eq!(decode(&seal(bad)), Err(ChunkError::BadType));

        let mut bad = good.clone();
        bad.push(0);
        assert_eq!(decode(&seal(bad)), Err(ChunkError::Trailing));

        let mut bad = good.clone();
        bad.pop();
        assert_eq!(decode(&seal(bad)), Err(ChunkError::Truncated));

        // rows = 0
        let mut bad = good.clone();
        bad[5..9].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(decode(&seal(bad)), Err(ChunkError::Empty));

        // rows claims far more than the bytes hold: must fail, not allocate.
        let mut bad = good.clone();
        bad[5..9].copy_from_slice(&MAX_ROWS.to_le_bytes());
        assert_eq!(decode(&seal(bad)), Err(ChunkError::Truncated));

        let mut bad = good;
        bad[5..9].copy_from_slice(&(MAX_ROWS + 1).to_le_bytes());
        assert_eq!(decode(&seal(bad)), Err(ChunkError::TooManyRows));
    }

    #[test]
    fn decode_rejects_nan_and_bad_strings() {
        let mut bytes = encode(&Column::F64(vec![1.0, 2.0])).unwrap();
        bytes[HEADER_LEN..HEADER_LEN + 8].copy_from_slice(&f64::NAN.to_bits().to_le_bytes());
        assert_eq!(decode(&seal(bytes)), Err(ChunkError::NaN));

        let good = encode(&Column::Str(StrColumn::from_values(&["a", "b", "a"]))).unwrap();
        // layout: header(9) | dict_count(4) | len(4) 'a' | len(4) 'b' | codes(3)
        let first_entry = HEADER_LEN + 4 + 4;
        let second_entry = first_entry + 1 + 4;
        let codes = second_entry + 1;

        let mut bad = good.clone();
        bad[first_entry] = 0xFF;
        assert_eq!(decode(&seal(bad)), Err(ChunkError::BadUtf8));

        let mut bad = good.clone();
        bad[second_entry] = b'a'; // duplicate entry
        assert_eq!(decode(&seal(bad)), Err(ChunkError::DictNotSorted));

        let mut bad = good.clone();
        bad[codes] = 2;
        assert_eq!(decode(&seal(bad)), Err(ChunkError::CodeOutOfRange));

        let mut bad = good;
        bad[HEADER_LEN..HEADER_LEN + 4].copy_from_slice(&4u32.to_le_bytes());
        assert_eq!(decode(&seal(bad)), Err(ChunkError::DictTooLarge));
    }

    /// Decoding must never panic, whatever the bytes. Try every prefix and
    /// every single-byte corruption of valid chunks of each type.
    #[test]
    fn decode_never_panics_on_corrupted_input() {
        let samples = [
            encode(&Column::I64(vec![7, 8, 9])).unwrap(),
            encode(&Column::F64(vec![0.5, 1.5])).unwrap(),
            encode(&Column::Str(StrColumn::from_values(&["x", "yy", "x", "zzz"]))).unwrap(),
        ];
        for good in &samples {
            for cut in 0..good.len() {
                let _ = decode(&seal(good[..cut].to_vec()));
            }
            for i in 0..good.len() {
                for delta in [1u8, 0x7F, 0xFF] {
                    let mut bad = good.clone();
                    bad[i] = bad[i].wrapping_add(delta);
                    if let Ok(col) = decode(&seal(bad.clone())) {
                        // Anything accepted must re-encode to the same bytes.
                        assert_eq!(encode(&col).unwrap(), bad);
                    }
                }
            }
        }
    }

    #[test]
    fn changing_one_value_changes_the_name() {
        let a = seal(encode(&Column::I64(vec![1, 10, 3])).unwrap());
        let b = seal(encode(&Column::I64(vec![1, 11, 3])).unwrap());
        assert_ne!(a.name(), b.name());
    }
}
