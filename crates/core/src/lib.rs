//! # chorusdb-core — the trusted core
//!
//! Chunk verification, manifest logic and head logic for the swarm database.
//! This crate is the part intended to be formally verified later, so it
//! follows strict rules:
//!
//! * **No I/O, no async, no threads, no clocks, no randomness.** The crate is
//!   `#![no_std]`, so it cannot open a file or a socket even by accident.
//! * **No `unsafe`.**
//! * **Two dependencies:** `blake3` (hashing) and `ed25519-dalek` (signatures).
//! * **Total functions.** Bad input is reported as an `Err`, never a panic.
//! * **Contracts.** Every public function states what it *Requires* of the
//!   caller and what it *Ensures* on return.
//!
//! The chain of trust, from the one key a client must know to every byte it
//! reads:
//!
//! ```text
//! coordinator public key -> head signature -> manifest name -> manifest bytes
//!                                                           -> chunk names -> chunk bytes
//! ```
//!
//! For files served as opaque blocks ([`files`]) the head names a catalog
//! instead of a table manifest, and the chain runs catalog -> file list ->
//! block.
//!
//! That chain is what a reader checks. What the coordinator checks before
//! it signs a head for someone else's change is in [`writer`].
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;
#[cfg(test)]
extern crate std;

pub mod blob;
pub mod chunk;
pub mod files;
pub mod hash;
pub mod head;
pub mod manifest;
pub mod scalar;
pub mod wire;
pub mod writer;

pub use blob::{NameMismatch, VerifiedBlob};
pub use chunk::{ChunkError, ChunkStats, Column, StrColumn};
pub use files::{first_conflict, Catalog, Change, ChangeError, FileEntry, FileList, FilesError};
pub use hash::Hash;
pub use head::{Adopt, CommitError, Head, HeadError, PublicKey, SignedHead, Signer};
pub use manifest::{ChunkEntry, ColumnSpec, Manifest, ManifestError, RowGroup};
pub use scalar::{range_may_match, CmpOp, ColumnType, Scalar};
pub use writer::{may_commit, may_upload, Proof, Refused, Writers};
