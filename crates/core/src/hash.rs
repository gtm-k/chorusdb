//! Content names. A blob's name is the BLAKE3 hash of its bytes.

use core::fmt;

/// A 32-byte BLAKE3 digest, used as the name of a chunk or a manifest.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    /// Length of a name in bytes.
    pub const LEN: usize = 32;

    /// Hash `bytes`.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** the result depends only on `bytes`; equal inputs give
    ///   equal names, and (by the collision resistance of BLAKE3) different
    ///   inputs give different names.
    pub fn of(bytes: &[u8]) -> Hash {
        Hash(*blake3::hash(bytes).as_bytes())
    }

    /// The raw 32 bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for Hash {
    /// Prints the first six bytes in hex, enough to tell names apart in logs.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in &self.0[..6] {
            write!(f, "{:02x}", b)?;
        }
        Ok(())
    }
}

impl fmt::Display for Hash {
    /// Prints all 32 bytes in hex.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in &self.0 {
            write!(f, "{:02x}", b)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::format;

    #[test]
    fn same_bytes_same_name() {
        assert_eq!(Hash::of(b"abc"), Hash::of(b"abc"));
        assert_ne!(Hash::of(b"abc"), Hash::of(b"abd"));
        assert_ne!(Hash::of(b""), Hash::of(b"\0"));
    }

    #[test]
    fn known_vector() {
        // BLAKE3 of the empty input, from the reference test vectors.
        let h = Hash::of(b"");
        assert_eq!(format!("{}", h), "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262");
        assert_eq!(format!("{:?}", h), "af1349b9f5f9");
    }
}
