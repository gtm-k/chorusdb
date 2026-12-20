//! Verified blobs: bytes that have been checked against their name.
//!
//! `VerifiedBlob` has private fields and only two constructors, both of which
//! establish the invariant `name == Hash::of(bytes)`. Every decoder in this
//! crate takes a `&VerifiedBlob`, so "a client verifies every chunk against
//! its name before using it" is enforced by the type checker.

use alloc::sync::Arc;

use crate::hash::Hash;

/// The bytes did not hash to the expected name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NameMismatch {
    /// The name the caller asked for.
    pub expected: Hash,
    /// What the bytes actually hash to.
    pub actual: Hash,
}

/// Immutable bytes together with their verified name.
///
/// **Invariant:** `self.name() == Hash::of(self.bytes())`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedBlob {
    name: Hash,
    bytes: Arc<[u8]>,
}

impl VerifiedBlob {
    /// Check received bytes against the name they were requested under.
    ///
    /// * **Requires:** nothing. `bytes` may come from an untrusted sender.
    /// * **Ensures:** `Ok(b)` implies `b.name() == expected` and
    ///   `Hash::of(b.bytes()) == expected`. `Err` implies the bytes are not
    ///   the blob named `expected` and nothing was accepted.
    pub fn verify(expected: Hash, bytes: Arc<[u8]>) -> Result<VerifiedBlob, NameMismatch> {
        let actual = Hash::of(&bytes);
        if actual == expected {
            Ok(VerifiedBlob { name: expected, bytes })
        } else {
            Err(NameMismatch { expected, actual })
        }
    }

    /// Name bytes that this node produced itself.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `result.name() == Hash::of(result.bytes())`.
    pub fn seal(bytes: Arc<[u8]>) -> VerifiedBlob {
        VerifiedBlob { name: Hash::of(&bytes), bytes }
    }

    /// The blob's name.
    pub fn name(&self) -> Hash {
        self.name
    }

    /// The blob's bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Number of bytes.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// True if the blob has no bytes.
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// A shared handle to the bytes, for sending without copying.
    pub fn share(&self) -> Arc<[u8]> {
        self.bytes.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::vec::Vec;

    #[test]
    fn verify_accepts_right_name_only() {
        let bytes: Arc<[u8]> = Arc::from(&b"hello swarm"[..]);
        let name = Hash::of(&bytes);
        let ok = VerifiedBlob::verify(name, bytes.clone()).unwrap();
        assert_eq!(ok.name(), name);
        assert_eq!(ok.bytes(), &bytes[..]);

        let wrong = Hash::of(b"something else");
        let err = VerifiedBlob::verify(wrong, bytes).unwrap_err();
        assert_eq!(err.expected, wrong);
        assert_eq!(err.actual, name);
    }

    #[test]
    fn every_single_bit_flip_is_rejected() {
        let original: Vec<u8> = (0u8..64).collect();
        let name = Hash::of(&original);
        for byte in 0..original.len() {
            for bit in 0..8 {
                let mut tampered = original.clone();
                tampered[byte] ^= 1 << bit;
                assert!(VerifiedBlob::verify(name, Arc::from(tampered)).is_err());
            }
        }
    }

    #[test]
    fn seal_names_by_content() {
        let b = VerifiedBlob::seal(Arc::from(&b"xyz"[..]));
        assert_eq!(b.name(), Hash::of(b"xyz"));
        assert_eq!(b.len(), 3);
        assert!(!b.is_empty());
    }
}
