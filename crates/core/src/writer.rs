//! Who may change a swarm.
//!
//! Reading needs no permission: a reader checks every byte against the head,
//! so it does not matter who it got the bytes from. Changing is different.
//! Whoever can make the coordinator sign a new head decides what every
//! reader sees next, so the coordinator must know who is asking.
//!
//! A *writer* holds an Ed25519 key of its own. The operator of the serving
//! side keeps a list of the writers' public keys ([`Writers`]). A writer
//! proves each request by signing it, and sends the signature along with
//! its public key (a [`Proof`]):
//!
//! ```text
//! signed, to upload : "SWU1" | swarm key:32 | blob name:32                        (68 bytes)
//! signed, to commit : "SWC1" | swarm key:32 | base version:u64 | manifest name:32 (76 bytes)
//! a proof, on the wire: writer key:32 | signature:64                              (96 bytes)
//! ```
//!
//! What the signed bytes are made of, and why:
//!
//! * **A tag first** ("SWU1", "SWC1"; heads use "SWH1"), and a different
//!   length for each. A signature made for one purpose can never pass for
//!   another, even if one key is used for all three.
//! * **The swarm's key.** The same writer may be allowed in two swarms. A
//!   request signed for one is not a request to the other.
//! * **Exactly what is asked.** An upload names the blob by its hash, so the
//!   proof covers every byte of it. A commit names the version it builds on
//!   and the manifest it wants next.
//!
//! A proof can be sent again by anyone who saw it. That does no harm:
//! storing the same blob twice stores it once, and a commit names its base
//! version, which is the current one at most once (see
//! [`crate::head::commit`]). If a commit was refused for another reason
//! and its base is still current, sending it again asks for exactly what
//! the writer asked for.
//!
//! Two rules live here: [`may_upload`], for the origin, and [`may_commit`],
//! for the coordinator.

use alloc::collections::BTreeSet;

use crate::hash::Hash;
use crate::head::{verify_bytes, PublicKey, Signer};
use crate::wire::{Reader, WireError};

/// Domain separator of a signed upload.
pub const UPLOAD_DOMAIN: [u8; 4] = *b"SWU1";
/// Domain separator of a signed commit.
pub const COMMIT_DOMAIN: [u8; 4] = *b"SWC1";
/// Length of the bytes signed for an upload.
pub const UPLOAD_SIGNING_LEN: usize = 4 + 32 + 32;
/// Length of the bytes signed for a commit.
pub const COMMIT_SIGNING_LEN: usize = 4 + 32 + 8 + 32;

/// The exact bytes a writer signs to upload the blob called `name` to the
/// swarm whose coordinator signs with `swarm`.
///
/// * **Ensures:** injective — different (swarm, name) pairs give different
///   byte strings (fixed-width fields in a fixed order).
pub fn upload_bytes(swarm: &PublicKey, name: &Hash) -> [u8; UPLOAD_SIGNING_LEN] {
    let mut out = [0u8; UPLOAD_SIGNING_LEN];
    out[..4].copy_from_slice(&UPLOAD_DOMAIN);
    out[4..36].copy_from_slice(&swarm.0);
    out[36..].copy_from_slice(&name.0);
    out
}

/// The exact bytes a writer signs to ask that `manifest` become the version
/// after `base_version` in the swarm whose coordinator signs with `swarm`.
///
/// * **Ensures:** injective — different (swarm, base version, manifest)
///   triples give different byte strings.
pub fn commit_bytes(swarm: &PublicKey, base_version: u64, manifest: &Hash) -> [u8; COMMIT_SIGNING_LEN] {
    let mut out = [0u8; COMMIT_SIGNING_LEN];
    out[..4].copy_from_slice(&COMMIT_DOMAIN);
    out[4..36].copy_from_slice(&swarm.0);
    out[36..44].copy_from_slice(&base_version.to_le_bytes());
    out[44..].copy_from_slice(&manifest.0);
    out
}

/// A writer's public key and its signature over one request, as received
/// from the network. Holding one proves nothing until [`may_upload`] or
/// [`may_commit`] has accepted it for a particular request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Proof {
    /// Who claims to ask.
    pub writer: PublicKey,
    /// Their signature over the request.
    pub signature: [u8; 64],
}

impl core::fmt::Debug for Proof {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "Proof(by {:02x}{:02x}{:02x}{:02x}..)",
            self.writer.0[0], self.writer.0[1], self.writer.0[2], self.writer.0[3]
        )
    }
}

impl Proof {
    /// Size on the wire.
    pub const WIRE_LEN: usize = 32 + 64;

    /// Encode for the wire.
    pub fn encode(&self) -> [u8; Proof::WIRE_LEN] {
        let mut out = [0u8; Proof::WIRE_LEN];
        out[..32].copy_from_slice(&self.writer.0);
        out[32..].copy_from_slice(&self.signature);
        out
    }

    /// Decode from the wire. Checks the length only; nothing is proven yet.
    ///
    /// * **Ensures:** `Ok(p)` implies `p.encode() == bytes`.
    pub fn decode(bytes: &[u8]) -> Result<Proof, WireError> {
        let mut r = Reader::new(bytes);
        let mut writer = [0u8; 32];
        writer.copy_from_slice(r.take(32)?);
        let mut signature = [0u8; 64];
        signature.copy_from_slice(r.take(64)?);
        r.finish()?;
        Ok(Proof { writer: PublicKey(writer), signature })
    }

    /// Did the holder of `self.writer`'s secret key sign exactly `bytes`?
    fn signs(&self, bytes: &[u8]) -> bool {
        verify_bytes(&self.writer, bytes, &self.signature).is_ok()
    }
}

impl Signer {
    /// Sign a request to upload the blob called `name` to the swarm `swarm`.
    ///
    /// * **Ensures:** `may_upload(&Writers::listed([self.public_key()]),
    ///   swarm, name, Some(&result)) == Ok(Some(self.public_key()))`.
    pub fn sign_upload(&self, swarm: &PublicKey, name: &Hash) -> Proof {
        Proof { writer: self.public_key(), signature: self.sign_bytes(&upload_bytes(swarm, name)) }
    }

    /// Sign a request that `manifest` become the version after
    /// `base_version` in the swarm `swarm`.
    ///
    /// * **Ensures:** `may_commit(&Writers::listed([self.public_key()]),
    ///   swarm, base_version, manifest, Some(&result)) ==
    ///   Ok(Some(self.public_key()))`.
    pub fn sign_commit(&self, swarm: &PublicKey, base_version: u64, manifest: &Hash) -> Proof {
        Proof { writer: self.public_key(), signature: self.sign_bytes(&commit_bytes(swarm, base_version, manifest)) }
    }
}

/// Who may change a swarm.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Writers {
    /// Anyone who can reach the serving side. For a network where every
    /// machine is trusted, and for experiments.
    Anyone,
    /// Only holders of these keys. An empty list means nobody.
    Listed(BTreeSet<PublicKey>),
}

impl Writers {
    /// Only the holders of `keys`.
    pub fn listed(keys: impl IntoIterator<Item = PublicKey>) -> Writers {
        Writers::Listed(keys.into_iter().collect())
    }

    /// May a request go ahead that was accepted earlier, when it was made
    /// by `writer` (`None`: by nobody in particular)? Used when time has
    /// passed between accepting a request and acting on it, during which
    /// the list may have changed.
    ///
    /// * **Requires:** nothing.
    /// * **Ensures:** `true` iff `self` is `Anyone`, or `writer` is `Some`
    ///   and on the list.
    pub fn admits(&self, writer: Option<&PublicKey>) -> bool {
        match (self, writer) {
            (Writers::Anyone, _) => true,
            (Writers::Listed(keys), Some(writer)) => keys.contains(writer),
            (Writers::Listed(_), None) => false,
        }
    }
}

/// Why a request to change a swarm was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The request carried no proof, and this swarm asks for one.
    Unsigned,
    /// The key in the proof is not on the list of writers.
    NotListed,
    /// The key is on the list, but the signature is not that key's
    /// signature over this request.
    BadSignature,
}

impl Refused {
    /// The reason as one byte, for the wire.
    pub fn code(self) -> u8 {
        match self {
            Refused::Unsigned => 1,
            Refused::NotListed => 2,
            Refused::BadSignature => 3,
        }
    }

    /// The reason a byte stands for.
    ///
    /// * **Ensures:** `Refused::from_code(r.code()) == Some(r)` for every `r`.
    pub fn from_code(code: u8) -> Option<Refused> {
        match code {
            1 => Some(Refused::Unsigned),
            2 => Some(Refused::NotListed),
            3 => Some(Refused::BadSignature),
            _ => None,
        }
    }
}

/// The rule both checks share: is `proof` a listed writer's signature over
/// exactly `signed`?
fn allowed(writers: &Writers, signed: &[u8], proof: Option<&Proof>) -> Result<Option<PublicKey>, Refused> {
    match (writers, proof) {
        (Writers::Anyone, None) => Ok(None),
        // Allowed either way; named only if the signature is good.
        (Writers::Anyone, Some(proof)) => Ok(proof.signs(signed).then_some(proof.writer)),
        (Writers::Listed(_), None) => Err(Refused::Unsigned),
        (Writers::Listed(keys), Some(proof)) => {
            // The list first: a stranger is turned away without the cost
            // of checking a signature.
            if !keys.contains(&proof.writer) {
                return Err(Refused::NotListed);
            }
            if !proof.signs(signed) {
                return Err(Refused::BadSignature);
            }
            Ok(Some(proof.writer))
        }
    }
}

/// The origin's rule: may it keep the blob called `name`?
///
/// * **Requires:** `name` is the hash of the blob's bytes, computed by the
///   caller from the bytes it received (not taken from the sender), and
///   `swarm` is this swarm's own key.
/// * **Ensures:**
///   * `Ok(Some(w))` implies the holder of `w`'s secret key signed exactly
///     [`upload_bytes`]`(swarm, name)`, and `writers` is `Anyone` or lists
///     `w`.
///   * `Ok(None)` implies `writers` is `Anyone`.
///   * So when `writers` is `Listed(keys)`, the result is `Ok` only for a
///     blob that a holder of one of `keys` asked this very swarm to keep.
///   * The result depends on nothing but the four arguments.
pub fn may_upload(
    writers: &Writers,
    swarm: &PublicKey,
    name: &Hash,
    proof: Option<&Proof>,
) -> Result<Option<PublicKey>, Refused> {
    allowed(writers, &upload_bytes(swarm, name), proof)
}

/// The coordinator's rule: may it consider making `manifest` the version
/// after `base_version`? (Whether it then does is [`crate::head::commit`]'s
/// rule.)
///
/// * **Requires:** `swarm` is this swarm's own key.
/// * **Ensures:**
///   * `Ok(Some(w))` implies the holder of `w`'s secret key signed exactly
///     [`commit_bytes`]`(swarm, base_version, manifest)`, and `writers` is
///     `Anyone` or lists `w`.
///   * `Ok(None)` implies `writers` is `Anyone`.
///   * So when `writers` is `Listed(keys)`, every head the coordinator
///     signs after the first was asked for, on that exact base and with
///     that exact manifest, by a holder of one of `keys`.
///   * The result depends on nothing but the five arguments.
pub fn may_commit(
    writers: &Writers,
    swarm: &PublicKey,
    base_version: u64,
    manifest: &Hash,
    proof: Option<&Proof>,
) -> Result<Option<PublicKey>, Refused> {
    allowed(writers, &commit_bytes(swarm, base_version, manifest), proof)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::head::{Head, HEAD_DOMAIN, SIGNING_LEN};

    fn signer(n: u8) -> Signer {
        Signer::from_seed([n; 32])
    }

    fn h(n: u8) -> Hash {
        Hash::of(&[n])
    }

    /// A swarm, a writer on its list, and a stranger.
    fn cast() -> (PublicKey, Signer, Signer, Writers) {
        let (swarm, writer, stranger) = (signer(1).public_key(), signer(2), signer(3));
        let writers = Writers::listed([writer.public_key()]);
        (swarm, writer, stranger, writers)
    }

    #[test]
    fn a_listed_writer_may_upload_and_commit() {
        let (swarm, writer, _, writers) = cast();
        let who = Some(writer.public_key());
        let up = writer.sign_upload(&swarm, &h(7));
        assert_eq!(may_upload(&writers, &swarm, &h(7), Some(&up)), Ok(who));
        let commit = writer.sign_commit(&swarm, 4, &h(9));
        assert_eq!(may_commit(&writers, &swarm, 4, &h(9), Some(&commit)), Ok(who));
    }

    #[test]
    fn without_a_proof_only_a_swarm_open_to_anyone_agrees() {
        let (swarm, writer, stranger, writers) = cast();
        assert_eq!(may_upload(&writers, &swarm, &h(7), None), Err(Refused::Unsigned));
        assert_eq!(may_commit(&writers, &swarm, 4, &h(9), None), Err(Refused::Unsigned));
        assert_eq!(may_upload(&Writers::listed([]), &swarm, &h(7), None), Err(Refused::Unsigned));

        assert_eq!(may_upload(&Writers::Anyone, &swarm, &h(7), None), Ok(None));
        assert_eq!(may_commit(&Writers::Anyone, &swarm, 4, &h(9), None), Ok(None));
        // Open to anyone, a good signature still says who it was...
        let good = stranger.sign_commit(&swarm, 4, &h(9));
        assert_eq!(may_commit(&Writers::Anyone, &swarm, 4, &h(9), Some(&good)), Ok(Some(stranger.public_key())));
        // ...and a bad one names nobody.
        let bad = Proof { writer: writer.public_key(), signature: good.signature };
        assert_eq!(may_commit(&Writers::Anyone, &swarm, 4, &h(9), Some(&bad)), Ok(None));
    }

    #[test]
    fn a_writer_not_on_the_list_is_refused_whatever_it_signs() {
        let (swarm, _, stranger, writers) = cast();
        let up = stranger.sign_upload(&swarm, &h(7));
        assert_eq!(may_upload(&writers, &swarm, &h(7), Some(&up)), Err(Refused::NotListed));
        let commit = stranger.sign_commit(&swarm, 4, &h(9));
        assert_eq!(may_commit(&writers, &swarm, 4, &h(9), Some(&commit)), Err(Refused::NotListed));
        // An empty list admits nobody.
        assert_eq!(may_commit(&Writers::listed([]), &swarm, 4, &h(9), Some(&commit)), Err(Refused::NotListed));
    }

    #[test]
    fn a_proof_is_good_for_one_request_in_one_swarm_only() {
        let (swarm, writer, stranger, writers) = cast();
        let other_swarm = signer(9).public_key();
        let bad = Err(Refused::BadSignature);

        let up = writer.sign_upload(&swarm, &h(7));
        assert_eq!(may_upload(&writers, &swarm, &h(8), Some(&up)), bad, "another blob");
        assert_eq!(may_upload(&writers, &other_swarm, &h(7), Some(&up)), bad, "another swarm");

        let commit = writer.sign_commit(&swarm, 4, &h(9));
        assert_eq!(may_commit(&writers, &swarm, 5, &h(9), Some(&commit)), bad, "another base version");
        assert_eq!(may_commit(&writers, &swarm, 4, &h(8), Some(&commit)), bad, "another manifest");
        assert_eq!(may_commit(&writers, &other_swarm, 4, &h(9), Some(&commit)), bad, "another swarm");

        // An upload proof is not a commit proof, nor the other way round,
        // even for the same hash.
        let up9 = writer.sign_upload(&swarm, &h(9));
        assert_eq!(may_commit(&writers, &swarm, 4, &h(9), Some(&up9)), bad);
        assert_eq!(may_upload(&writers, &swarm, &h(9), Some(&commit)), bad);

        // Someone else's signature under a listed writer's name.
        let forged = Proof { writer: writer.public_key(), signature: stranger.sign_commit(&swarm, 4, &h(9)).signature };
        assert_eq!(may_commit(&writers, &swarm, 4, &h(9), Some(&forged)), bad);

        // One flipped bit anywhere in the signature.
        for bit in [0usize, 255, 256, 511] {
            let mut flipped = commit;
            flipped.signature[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(may_commit(&writers, &swarm, 4, &h(9), Some(&flipped)), bad, "bit {bit}");
        }
    }

    #[test]
    fn a_head_signature_is_not_a_proof_even_when_one_key_does_both() {
        // The operator uses the coordinator's key as a writer's key too.
        let both = signer(1);
        let swarm = both.public_key();
        let writers = Writers::listed([swarm]);
        let head = Head { version: 5, manifest: h(9) };
        let signed = both.sign(head);
        let as_proof = Proof { writer: swarm, signature: signed.encode()[40..].try_into().unwrap() };
        assert_eq!(signed.verify(&swarm), Ok(head));
        for base in [4u64, 5] {
            assert_eq!(may_commit(&writers, &swarm, base, &h(9), Some(&as_proof)), Err(Refused::BadSignature));
        }
        assert_eq!(may_upload(&writers, &swarm, &h(9), Some(&as_proof)), Err(Refused::BadSignature));
    }

    #[test]
    fn the_three_kinds_of_signed_bytes_can_never_be_equal() {
        // Different tags and different lengths.
        let (swarm, name) = (signer(1).public_key(), h(3));
        let up = upload_bytes(&swarm, &name);
        let commit = commit_bytes(&swarm, 0, &name);
        let head = Head { version: 0, manifest: name }.signing_bytes();
        assert_eq!((up.len(), commit.len(), head.len()), (UPLOAD_SIGNING_LEN, COMMIT_SIGNING_LEN, SIGNING_LEN));
        const {
            assert!(
                UPLOAD_SIGNING_LEN != COMMIT_SIGNING_LEN
                    && COMMIT_SIGNING_LEN != SIGNING_LEN
                    && UPLOAD_SIGNING_LEN != SIGNING_LEN
            )
        };
        assert!(up[..4] != commit[..4] && commit[..4] != head[..4] && up[..4] != head[..4]);
        assert_eq!(
            (up[..4].to_vec(), commit[..4].to_vec(), head[..4].to_vec()),
            (UPLOAD_DOMAIN.to_vec(), COMMIT_DOMAIN.to_vec(), HEAD_DOMAIN.to_vec())
        );
        // Every field is in the bytes: changing one changes them.
        assert_ne!(up, upload_bytes(&signer(2).public_key(), &name));
        assert_ne!(up, upload_bytes(&swarm, &h(4)));
        assert_ne!(commit, commit_bytes(&signer(2).public_key(), 0, &name));
        assert_ne!(commit, commit_bytes(&swarm, 1, &name));
        assert_ne!(commit, commit_bytes(&swarm, 0, &h(4)));
    }

    #[test]
    fn a_key_that_is_no_key_proves_nothing() {
        let (swarm, writer, _, _) = cast();
        // Find 32 bytes that are not a point on the curve.
        let not_a_key = (0u8..=255)
            .map(|n| PublicKey([n; 32]))
            .find(|k| !k.is_well_formed())
            .expect("some byte pattern is not a key");
        assert!(writer.public_key().is_well_formed());
        let proof = Proof { writer: not_a_key, signature: writer.sign_upload(&swarm, &h(7)).signature };
        // Even on the list, it cannot have signed anything.
        assert_eq!(may_upload(&Writers::listed([not_a_key]), &swarm, &h(7), Some(&proof)), Err(Refused::BadSignature));
        assert_eq!(may_upload(&Writers::Anyone, &swarm, &h(7), Some(&proof)), Ok(None));
    }

    #[test]
    fn admits_follows_the_list() {
        let (_, writer, stranger, writers) = cast();
        assert!(writers.admits(Some(&writer.public_key())));
        assert!(!writers.admits(Some(&stranger.public_key())));
        assert!(!writers.admits(None));
        assert!(Writers::Anyone.admits(None) && Writers::Anyone.admits(Some(&stranger.public_key())));
        assert!(!Writers::listed([]).admits(Some(&writer.public_key())));
    }

    #[test]
    fn proofs_and_reasons_round_trip() {
        let (swarm, writer, _, _) = cast();
        let proof = writer.sign_commit(&swarm, 4, &h(9));
        let bytes = proof.encode();
        assert_eq!(bytes.len(), Proof::WIRE_LEN);
        assert_eq!(Proof::decode(&bytes), Ok(proof));
        assert_eq!(Proof::decode(&bytes[..95]), Err(WireError::Truncated));
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert_eq!(Proof::decode(&longer), Err(WireError::Trailing));

        for reason in [Refused::Unsigned, Refused::NotListed, Refused::BadSignature] {
            assert_eq!(Refused::from_code(reason.code()), Some(reason));
        }
        assert_eq!(Refused::from_code(0), None);
        assert_eq!(Refused::from_code(4), None);
    }
}
