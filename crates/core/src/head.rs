//! The head: the one mutable thing.
//!
//! A head says "version `v` of the table is the manifest named `m`". It is
//! signed by the coordinator with Ed25519.
//!
//! ```text
//! signed bytes: "SWH1" | version:u64 | manifest name:32          (44 bytes)
//! on the wire : version:u64 | manifest name:32 | signature:64    (104 bytes)
//! ```
//!
//! Two rules live here:
//!
//! * [`adopt`] — when a reader may move to a head it was shown;
//! * [`commit`] — when the coordinator may accept a write.

use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};

use crate::hash::Hash;
use crate::wire::{Reader, WireError};

/// Domain separator: a head signature can never be mistaken for a signature
/// over anything else.
pub const HEAD_DOMAIN: [u8; 4] = *b"SWH1";

/// The version number of the first head.
pub const GENESIS_VERSION: u64 = 1;

/// Length of the signed byte string.
pub const SIGNING_LEN: usize = 44;

/// A version number and the manifest it points to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    /// Version number. Starts at [`GENESIS_VERSION`], rises by one per write.
    pub version: u64,
    /// Name of the manifest for this version.
    pub manifest: Hash,
}

impl Head {
    /// The first head of a table.
    pub fn genesis(manifest: Hash) -> Head {
        Head { version: GENESIS_VERSION, manifest }
    }

    /// The exact bytes that are signed.
    ///
    /// * **Ensures:** injective — two different heads give different byte
    ///   strings (fixed-width fields in a fixed order).
    pub fn signing_bytes(&self) -> [u8; SIGNING_LEN] {
        let mut out = [0u8; SIGNING_LEN];
        out[..4].copy_from_slice(&HEAD_DOMAIN);
        out[4..12].copy_from_slice(&self.version.to_le_bytes());
        out[12..].copy_from_slice(&self.manifest.0);
        out
    }
}

/// A public key: the coordinator's, which every client is configured with
/// and which names the swarm, or a writer's (see [`crate::writer`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublicKey(pub [u8; 32]);

impl PublicKey {
    /// Whether these bytes are an Ed25519 public key at all. A key that is
    /// not can never have signed anything.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `false` implies every check of a signature under this
    ///   key fails.
    pub fn is_well_formed(&self) -> bool {
        VerifyingKey::from_bytes(&self.0).is_ok()
    }
}

/// Check that the holder of the secret key matching `key` signed exactly
/// `bytes`. Strict: malleable and small-order forms are refused.
pub(crate) fn verify_bytes(key: &PublicKey, bytes: &[u8], signature: &[u8; 64]) -> Result<(), HeadError> {
    let vk = VerifyingKey::from_bytes(&key.0).map_err(|_| HeadError::BadKey)?;
    let sig = Signature::from_bytes(signature);
    vk.verify_strict(bytes, &sig).map_err(|_| HeadError::BadSignature)
}

/// Why a signed head was not accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadError {
    /// The public key bytes are not a valid Ed25519 key.
    BadKey,
    /// The signature does not verify under the key.
    BadSignature,
    /// The wire bytes are the wrong length.
    BadLength,
}

impl From<WireError> for HeadError {
    fn from(_: WireError) -> HeadError {
        HeadError::BadLength
    }
}

/// A head plus a signature, as received from the network. Holding one proves
/// nothing until [`SignedHead::verify`] succeeds.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SignedHead {
    head: Head,
    signature: [u8; 64],
}

impl core::fmt::Debug for SignedHead {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "SignedHead(v{} -> {:?})", self.head.version, self.head.manifest)
    }
}

impl SignedHead {
    /// Size on the wire.
    pub const WIRE_LEN: usize = 8 + 32 + 64;

    /// What this record claims. **Not verified** — use it only to decide
    /// whether verifying is worthwhile (for example, to drop an old version
    /// cheaply).
    pub fn claimed(&self) -> Head {
        self.head
    }

    /// Check the signature.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `Ok(h)` implies `h == self.claimed()` and the holder of
    ///   the secret key matching `key` signed exactly `h.signing_bytes()`.
    ///   Verification is strict (rejects malleable and small-order forms).
    pub fn verify(&self, key: &PublicKey) -> Result<Head, HeadError> {
        verify_bytes(key, &self.head.signing_bytes(), &self.signature)?;
        Ok(self.head)
    }

    /// Encode for the wire.
    pub fn encode(&self) -> [u8; Self::WIRE_LEN] {
        let mut out = [0u8; Self::WIRE_LEN];
        out[..8].copy_from_slice(&self.head.version.to_le_bytes());
        out[8..40].copy_from_slice(&self.head.manifest.0);
        out[40..].copy_from_slice(&self.signature);
        out
    }

    /// Decode from the wire. The result is unverified.
    ///
    /// * **Ensures:** `Ok(s)` iff `bytes.len() == WIRE_LEN`; then
    ///   `s.encode() == bytes`.
    pub fn decode(bytes: &[u8]) -> Result<SignedHead, HeadError> {
        if bytes.len() != Self::WIRE_LEN {
            return Err(HeadError::BadLength);
        }
        let mut r = Reader::new(bytes);
        let version = r.u64()?;
        let manifest = r.hash()?;
        let mut signature = [0u8; 64];
        signature.copy_from_slice(r.take(64)?);
        Ok(SignedHead { head: Head { version, manifest }, signature })
    }
}

/// A signing key: the coordinator's, which signs heads, or a writer's,
/// which signs its own requests (see [`crate::writer`]).
pub struct Signer {
    key: SigningKey,
}

impl Signer {
    /// Derive a signing key from a 32-byte seed.
    ///
    /// * **Requires:** in production the seed must come from a secure random
    ///   source and stay secret. (The prototype derives it from the experiment
    ///   seed so that runs are reproducible.)
    pub fn from_seed(seed: [u8; 32]) -> Signer {
        Signer { key: SigningKey::from_bytes(&seed) }
    }

    /// The matching public key.
    pub fn public_key(&self) -> PublicKey {
        PublicKey(self.key.verifying_key().to_bytes())
    }

    /// Sign a head.
    ///
    /// * **Ensures:** `result.verify(&self.public_key()) == Ok(head)`.
    pub fn sign(&self, head: Head) -> SignedHead {
        SignedHead { head, signature: self.sign_bytes(&head.signing_bytes()) }
    }

    /// Sign `bytes` as they are. Callers put a domain separator first.
    pub(crate) fn sign_bytes(&self, bytes: &[u8]) -> [u8; 64] {
        self.key.sign(bytes).to_bytes()
    }
}

/// The outcome of showing a client a signed head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Adopt {
    /// Valid and strictly newer: the client moves to this head.
    Newer(Head),
    /// Not newer than what the client already has (older, or the very same
    /// head). Ignored. Its signature was not needed and not checked.
    NotNewer,
    /// A valid signature on the *same* version with a *different* manifest:
    /// proof that the coordinator signed two things. The client keeps what it
    /// has.
    Conflict,
    /// The signature or key is bad. Ignored.
    Invalid,
}

/// The reader's rule for moving between versions.
///
/// * **Requires:** `current`, if present, was itself obtained from a
///   successful `verify` under the same `key`.
/// * **Ensures:**
///   * `Newer(h)` implies `candidate` verifies under `key`, `h` is its head,
///     and `h.version > current.version` (or `current` is `None`). So a
///     client's version never decreases, and it only ever holds heads the
///     coordinator signed.
///   * `NotNewer` implies `candidate.claimed().version < current.version`, or
///     it claims exactly `current`.
///   * `Conflict` implies both `current` and a different head with the same
///     version carry valid signatures.
///   * The result never depends on anything but the three arguments.
pub fn adopt(current: Option<&Head>, candidate: &SignedHead, key: &PublicKey) -> Adopt {
    let claimed = candidate.claimed();
    if let Some(cur) = current {
        if claimed.version < cur.version || claimed == *cur {
            return Adopt::NotNewer;
        }
    }
    match candidate.verify(key) {
        Err(_) => Adopt::Invalid,
        Ok(head) => match current {
            Some(cur) if head.version == cur.version => Adopt::Conflict,
            _ => Adopt::Newer(head),
        },
    }
}

/// Why the coordinator refused a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitError {
    /// The write was based on a version that is no longer current.
    Stale {
        /// The version that is current now.
        current: u64,
    },
    /// The version counter is exhausted.
    VersionOverflow,
}

/// The coordinator's rule for ordering writes (optimistic concurrency).
///
/// * **Requires:** nothing.
/// * **Ensures:** `Ok(h)` iff `base_version == current.version` and the
///   counter can advance; then `h.version == current.version + 1` and
///   `h.manifest == new_manifest`. Hence, of any number of writes based on the
///   same version, at most one can be accepted, and accepted versions are
///   consecutive.
pub fn commit(current: &Head, base_version: u64, new_manifest: Hash) -> Result<Head, CommitError> {
    if base_version != current.version {
        return Err(CommitError::Stale { current: current.version });
    }
    let version = current.version.checked_add(1).ok_or(CommitError::VersionOverflow)?;
    Ok(Head { version, manifest: new_manifest })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signer(n: u8) -> Signer {
        Signer::from_seed([n; 32])
    }

    fn m(n: u8) -> Hash {
        Hash::of(&[n])
    }

    #[test]
    fn sign_then_verify() {
        let s = signer(1);
        let head = Head::genesis(m(1));
        let signed = s.sign(head);
        assert_eq!(signed.claimed(), head);
        assert_eq!(signed.verify(&s.public_key()), Ok(head));
    }

    #[test]
    fn wrong_key_and_tampering_are_rejected() {
        let s = signer(1);
        let other = signer(2);
        let signed = s.sign(Head { version: 7, manifest: m(7) });
        assert_eq!(signed.verify(&other.public_key()), Err(HeadError::BadSignature));

        // Flip every bit of the wire form in turn: nothing verifies.
        let wire = signed.encode();
        for byte in 0..wire.len() {
            for bit in 0..8 {
                let mut bad = wire;
                bad[byte] ^= 1 << bit;
                let decoded = SignedHead::decode(&bad).unwrap();
                assert!(decoded.verify(&s.public_key()).is_err(), "byte {byte} bit {bit}");
            }
        }
    }

    #[test]
    fn wire_round_trip() {
        let signed = signer(3).sign(Head { version: u64::MAX, manifest: m(9) });
        let wire = signed.encode();
        assert_eq!(wire.len(), SignedHead::WIRE_LEN);
        assert_eq!(SignedHead::decode(&wire), Ok(signed));
        assert_eq!(SignedHead::decode(&wire[..103]), Err(HeadError::BadLength));
        assert_eq!(SignedHead::decode(&[0u8; 105]), Err(HeadError::BadLength));
    }

    #[test]
    fn signing_bytes_separate_version_and_manifest() {
        let a = Head { version: 1, manifest: m(1) };
        let b = Head { version: 2, manifest: m(1) };
        let c = Head { version: 1, manifest: m(2) };
        assert_ne!(a.signing_bytes(), b.signing_bytes());
        assert_ne!(a.signing_bytes(), c.signing_bytes());
        assert_eq!(&a.signing_bytes()[..4], b"SWH1");
    }

    #[test]
    fn adopt_first_head() {
        let s = signer(1);
        let key = s.public_key();
        let h1 = Head::genesis(m(1));
        assert_eq!(adopt(None, &s.sign(h1), &key), Adopt::Newer(h1));
        assert_eq!(adopt(None, &signer(2).sign(h1), &key), Adopt::Invalid);
    }

    #[test]
    fn adopt_only_moves_forward() {
        let s = signer(1);
        let key = s.public_key();
        let h5 = Head { version: 5, manifest: m(5) };
        let h6 = Head { version: 6, manifest: m(6) };
        let h9 = Head { version: 9, manifest: m(9) };
        let h4 = Head { version: 4, manifest: m(4) };

        assert_eq!(adopt(Some(&h5), &s.sign(h6), &key), Adopt::Newer(h6));
        assert_eq!(adopt(Some(&h5), &s.sign(h9), &key), Adopt::Newer(h9)); // gaps are fine
        assert_eq!(adopt(Some(&h5), &s.sign(h5), &key), Adopt::NotNewer);
        assert_eq!(adopt(Some(&h5), &s.sign(h4), &key), Adopt::NotNewer);
    }

    #[test]
    fn adopt_rejects_forgeries() {
        let s = signer(1);
        let key = s.public_key();
        let forger = signer(66);
        let h5 = Head { version: 5, manifest: m(5) };
        let h6 = Head { version: 6, manifest: m(6) };
        assert_eq!(adopt(Some(&h5), &forger.sign(h6), &key), Adopt::Invalid);
        assert_eq!(adopt(Some(&h5), &s.sign(h6), &PublicKey([0xFF; 32])), Adopt::Invalid);
    }

    #[test]
    fn adopt_reports_equivocation() {
        let s = signer(1);
        let key = s.public_key();
        let h5 = Head { version: 5, manifest: m(5) };
        let h5_other = Head { version: 5, manifest: m(55) };
        assert_eq!(adopt(Some(&h5), &s.sign(h5_other), &key), Adopt::Conflict);
        // A forged "conflict" is just invalid.
        assert_eq!(adopt(Some(&h5), &signer(9).sign(h5_other), &key), Adopt::Invalid);
    }

    #[test]
    fn commit_accepts_only_writes_based_on_current() {
        let cur = Head { version: 10, manifest: m(10) };
        assert_eq!(commit(&cur, 10, m(11)), Ok(Head { version: 11, manifest: m(11) }));
        assert_eq!(commit(&cur, 9, m(11)), Err(CommitError::Stale { current: 10 }));
        assert_eq!(commit(&cur, 11, m(11)), Err(CommitError::Stale { current: 10 }));

        let last = Head { version: u64::MAX, manifest: m(0) };
        assert_eq!(commit(&last, u64::MAX, m(1)), Err(CommitError::VersionOverflow));
    }

    #[test]
    fn two_writers_on_the_same_base_cannot_both_win() {
        let v1 = Head::genesis(m(1));
        let first = commit(&v1, 1, m(2)).unwrap();
        // The second writer also based its work on version 1.
        assert_eq!(commit(&first, 1, m(3)), Err(CommitError::Stale { current: 2 }));
        // After rebasing on version 2 it succeeds.
        assert_eq!(commit(&first, 2, m(3)).unwrap().version, 3);
    }
}
