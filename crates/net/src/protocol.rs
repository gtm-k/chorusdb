//! The protocol: every message a node can send, and its byte encoding.
//!
//! Three conversations carry the read path:
//!
//! * client -> directory: [`Message::WhoHas`] / [`Message::Holders`] (tiny)
//! * client <-> client (or origin): [`Message::Get`] / [`Message::Blob`] (bulk)
//! * client <-> client: [`Message::HeadAnnounce`] (tiny)
//!
//! The second has one variation: a client that could also ask other clients
//! asks the origin with [`Message::GetIfIdle`], and the origin may answer
//! [`Message::Busy`] instead of sending the blob.
//!
//! The rest support them: joining, the pull check of the head, advertising
//! cache contents, and the write path.
//!
//! The two messages that change a swarm, [`Message::Put`] and
//! [`Message::Commit`], may carry a writer's proof (`chorusdb_core::writer`).
//! Without one they are encoded exactly as before proofs existed; with one
//! they use a tag of their own.
//!
//! Encoding is one tag byte followed by fixed-order fields; lists are a `u32`
//! count followed by the items.

use std::sync::Arc;

use chorusdb_core::wire::{put_hash, put_u32, put_u64, put_u8, Reader, WireError};
use chorusdb_core::{Hash, Proof, Refused, SignedHead};

use crate::NodeId;

/// Most names allowed in one list.
pub const MAX_NAMES: usize = 1 << 16;
/// Largest blob accepted in one message.
pub const MAX_BLOB: usize = 64 << 20;
/// Most holders listed per chunk in a directory answer.
pub const MAX_HOLDERS: usize = 64;

/// One line of a directory answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HolderEntry {
    /// The chunk asked about.
    pub name: Hash,
    /// How many clients (other than the asker) currently advertise it.
    pub replicas: u32,
    /// Some of those clients (a random sample if there are many).
    pub holders: Vec<NodeId>,
}

/// One line of a directory answer that also names clients still fetching
/// the chunk ([`Message::Sources`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceEntry {
    /// The chunk asked about.
    pub name: Hash,
    /// How many clients (other than the asker) currently advertise it.
    pub replicas: u32,
    /// Some of those clients (a random sample if there are many).
    pub holders: Vec<NodeId>,
    /// Clients that asked the directory about this chunk a short while ago
    /// and have not reported holding it yet, oldest first, each with how
    /// many milliseconds ago it asked. They are expected to hold it soon.
    pub fetching: Vec<(NodeId, u32)>,
}

/// Every message in the system.
#[derive(Clone, Debug, PartialEq)]
pub enum Message {
    /// client -> coordinator: register as a member.
    Join,
    /// coordinator -> client: the current head and some other members. If
    /// the client itself is among them, it had been counted as gone though it
    /// was there, and what it holds has been forgotten.
    Welcome { head: SignedHead, peers: Vec<NodeId> },
    /// client -> coordinator: what is the head? (pull check)
    GetHead,
    /// coordinator -> client: the head.
    HeadIs { head: SignedHead },
    /// client -> coordinator: pull after a prior request was interrupted.
    GetHeadFor { epoch: u64 },
    /// coordinator -> client: the head, with the client's connection epoch.
    HeadFor { epoch: u64, head: SignedHead },
    /// client -> directory: who has these chunks?
    WhoHas { names: Vec<Hash> },
    /// directory -> client: holders per chunk.
    Holders { entries: Vec<HolderEntry> },
    /// client -> directory: I now hold these.
    Have { names: Vec<Hash> },
    /// client -> directory: I no longer hold these.
    Dropped { names: Vec<Hash> },
    /// anyone -> client or origin: send me this blob.
    Get { name: Hash },
    /// The blob asked for. The receiver must verify it against `name`.
    Blob { name: Hash, bytes: Arc<[u8]> },
    /// I do not have that blob.
    Missing { name: Hash },
    /// client -> client: gossip, "the head is this".
    HeadAnnounce { head: SignedHead },
    /// writer -> origin: keep this blob. `by` proves which writer asks; an
    /// origin that takes blobs from anyone does not need it.
    Put { bytes: Arc<[u8]>, by: Option<Proof> },
    /// origin -> writer: stored under this name.
    Stored { name: Hash },
    /// writer -> coordinator: make `manifest` the next version after
    /// `base_version`. `by` proves which writer asks; a coordinator that
    /// takes changes from anyone does not need it.
    Commit { base_version: u64, manifest: Hash, by: Option<Proof> },
    /// coordinator -> writer: accepted; here is the new head.
    Committed { head: SignedHead },
    /// coordinator -> writer: your base is old; here is the current head.
    Stale { head: SignedHead },
    /// coordinator -> writer: the origin does not hold that manifest's data.
    Rejected { manifest: Hash },
    /// coordinator -> origin: do you hold this manifest and all its chunks?
    Confirm { manifest: Hash },
    /// origin -> coordinator: answer to `Confirm`.
    Confirmed { manifest: Hash, ok: bool },
    /// client -> origin: send me this blob, unless you are busy. The answer
    /// is `Blob`, `Missing` or `Busy`. (A plain `Get` is never refused.)
    GetIfIdle { name: Hash },
    /// origin -> client: not now; my upload queue is long. Do not ask me
    /// with `GetIfIdle` again for `retry_after_ms` milliseconds.
    Busy { name: Hash, retry_after_ms: u32 },
    /// directory -> client: the answer to `WhoHas` from a directory that
    /// also keeps track of who is fetching what. Sent in place of `Holders`.
    Sources { entries: Vec<SourceEntry> },
    /// writer -> origin: which of these blobs do you not hold?
    Check { names: Vec<Hash> },
    /// origin -> writer: of the names in your `Check`, I do not hold these.
    Lacking { names: Vec<Hash> },
    /// origin or coordinator -> writer: your `Put` or `Commit` was refused,
    /// because this swarm takes changes only from writers on its list.
    /// Nothing was kept and nothing has changed.
    NotAllowed { why: Refused },
}

fn put_names(out: &mut Vec<u8>, names: &[Hash]) {
    put_u32(out, names.len() as u32);
    for n in names {
        put_hash(out, n);
    }
}

fn read_names(r: &mut Reader<'_>) -> Result<Vec<Hash>, WireError> {
    let n = r.u32()? as usize;
    if n > MAX_NAMES || n > r.remaining() / Hash::LEN {
        return Err(WireError::Invalid);
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(r.hash()?);
    }
    Ok(out)
}

fn put_ids(out: &mut Vec<u8>, ids: &[NodeId]) {
    put_u32(out, ids.len() as u32);
    for id in ids {
        put_u32(out, *id);
    }
}

fn read_ids(r: &mut Reader<'_>, max: usize) -> Result<Vec<NodeId>, WireError> {
    let n = r.u32()? as usize;
    if n > max || n > r.remaining() / 4 {
        return Err(WireError::Invalid);
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(r.u32()?);
    }
    Ok(out)
}

fn read_head(r: &mut Reader<'_>) -> Result<SignedHead, WireError> {
    SignedHead::decode(r.take(SignedHead::WIRE_LEN)?).map_err(|_| WireError::Invalid)
}

fn read_proof(r: &mut Reader<'_>) -> Result<Proof, WireError> {
    Proof::decode(r.take(Proof::WIRE_LEN)?)
}

fn put_blob(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn read_blob(r: &mut Reader<'_>) -> Result<Arc<[u8]>, WireError> {
    let n = r.u32()? as usize;
    if n > MAX_BLOB {
        return Err(WireError::Invalid);
    }
    Ok(Arc::from(r.take(n)?))
}

impl Message {
    /// A short name for logs and counters.
    pub fn kind(&self) -> &'static str {
        match self {
            Message::Join => "Join",
            Message::Welcome { .. } => "Welcome",
            Message::GetHead => "GetHead",
            Message::HeadIs { .. } => "HeadIs",
            Message::GetHeadFor { .. } => "GetHeadFor",
            Message::HeadFor { .. } => "HeadFor",
            Message::WhoHas { .. } => "WhoHas",
            Message::Holders { .. } => "Holders",
            Message::Have { .. } => "Have",
            Message::Dropped { .. } => "Dropped",
            Message::Get { .. } => "Get",
            Message::Blob { .. } => "Blob",
            Message::Missing { .. } => "Missing",
            Message::HeadAnnounce { .. } => "HeadAnnounce",
            Message::Put { .. } => "Put",
            Message::Stored { .. } => "Stored",
            Message::Commit { .. } => "Commit",
            Message::Committed { .. } => "Committed",
            Message::Stale { .. } => "Stale",
            Message::Rejected { .. } => "Rejected",
            Message::Confirm { .. } => "Confirm",
            Message::Confirmed { .. } => "Confirmed",
            Message::GetIfIdle { .. } => "GetIfIdle",
            Message::Busy { .. } => "Busy",
            Message::Sources { .. } => "Sources",
            Message::Check { .. } => "Check",
            Message::Lacking { .. } => "Lacking",
            Message::NotAllowed { .. } => "NotAllowed",
        }
    }

    /// Exact length of [`Message::encode`]'s output, computed without
    /// encoding. The simulator uses this to charge bandwidth.
    pub fn wire_len(&self) -> usize {
        const H: usize = Hash::LEN;
        const HEAD: usize = SignedHead::WIRE_LEN;
        let proof = |by: &Option<Proof>| by.map_or(0, |_| Proof::WIRE_LEN);
        1 + match self {
            Message::Join | Message::GetHead => 0,
            Message::GetHeadFor { .. } => 8,
            Message::HeadFor { .. } => 8 + HEAD,
            Message::Welcome { peers, .. } => HEAD + 4 + 4 * peers.len(),
            Message::HeadIs { .. }
            | Message::HeadAnnounce { .. }
            | Message::Committed { .. }
            | Message::Stale { .. } => HEAD,
            Message::WhoHas { names }
            | Message::Have { names }
            | Message::Dropped { names }
            | Message::Check { names }
            | Message::Lacking { names } => 4 + H * names.len(),
            Message::Sources { entries } => {
                4 + entries.iter().map(|e| H + 4 + 4 + 4 * e.holders.len() + 4 + 8 * e.fetching.len()).sum::<usize>()
            }
            Message::Holders { entries } => 4 + entries.iter().map(|e| H + 4 + 4 + 4 * e.holders.len()).sum::<usize>(),
            Message::Get { .. }
            | Message::Missing { .. }
            | Message::Stored { .. }
            | Message::Rejected { .. }
            | Message::Confirm { .. }
            | Message::GetIfIdle { .. } => H,
            Message::Busy { .. } => H + 4,
            Message::Blob { bytes, .. } => H + 4 + bytes.len(),
            Message::Put { bytes, by } => 4 + bytes.len() + proof(by),
            Message::Commit { by, .. } => 8 + H + proof(by),
            Message::Confirmed { .. } => H + 1,
            Message::NotAllowed { .. } => 1,
        }
    }

    /// Encode for the wire.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.wire_len());
        match self {
            Message::Join => put_u8(&mut out, 1),
            Message::Welcome { head, peers } => {
                put_u8(&mut out, 2);
                out.extend_from_slice(&head.encode());
                put_ids(&mut out, peers);
            }
            Message::GetHead => put_u8(&mut out, 3),
            Message::HeadIs { head } => {
                put_u8(&mut out, 4);
                out.extend_from_slice(&head.encode());
            }
            Message::GetHeadFor { epoch } => {
                put_u8(&mut out, 29);
                put_u64(&mut out, *epoch);
            }
            Message::HeadFor { epoch, head } => {
                put_u8(&mut out, 30);
                put_u64(&mut out, *epoch);
                out.extend_from_slice(&head.encode());
            }
            Message::WhoHas { names } => {
                put_u8(&mut out, 5);
                put_names(&mut out, names);
            }
            Message::Holders { entries } => {
                put_u8(&mut out, 6);
                put_u32(&mut out, entries.len() as u32);
                for e in entries {
                    put_hash(&mut out, &e.name);
                    put_u32(&mut out, e.replicas);
                    put_ids(&mut out, &e.holders);
                }
            }
            Message::Have { names } => {
                put_u8(&mut out, 7);
                put_names(&mut out, names);
            }
            Message::Dropped { names } => {
                put_u8(&mut out, 8);
                put_names(&mut out, names);
            }
            Message::Get { name } => {
                put_u8(&mut out, 9);
                put_hash(&mut out, name);
            }
            Message::Blob { name, bytes } => {
                put_u8(&mut out, 10);
                put_hash(&mut out, name);
                put_blob(&mut out, bytes);
            }
            Message::Missing { name } => {
                put_u8(&mut out, 11);
                put_hash(&mut out, name);
            }
            Message::HeadAnnounce { head } => {
                put_u8(&mut out, 12);
                out.extend_from_slice(&head.encode());
            }
            Message::Put { bytes, by: None } => {
                put_u8(&mut out, 13);
                put_blob(&mut out, bytes);
            }
            Message::Put { bytes, by: Some(proof) } => {
                put_u8(&mut out, 26);
                out.extend_from_slice(&proof.encode());
                put_blob(&mut out, bytes);
            }
            Message::Stored { name } => {
                put_u8(&mut out, 14);
                put_hash(&mut out, name);
            }
            Message::Commit { base_version, manifest, by } => {
                put_u8(&mut out, if by.is_some() { 27 } else { 15 });
                put_u64(&mut out, *base_version);
                put_hash(&mut out, manifest);
                if let Some(proof) = by {
                    out.extend_from_slice(&proof.encode());
                }
            }
            Message::Committed { head } => {
                put_u8(&mut out, 16);
                out.extend_from_slice(&head.encode());
            }
            Message::Stale { head } => {
                put_u8(&mut out, 17);
                out.extend_from_slice(&head.encode());
            }
            Message::Rejected { manifest } => {
                put_u8(&mut out, 18);
                put_hash(&mut out, manifest);
            }
            Message::Confirm { manifest } => {
                put_u8(&mut out, 19);
                put_hash(&mut out, manifest);
            }
            Message::Confirmed { manifest, ok } => {
                put_u8(&mut out, 20);
                put_hash(&mut out, manifest);
                put_u8(&mut out, *ok as u8);
            }
            Message::GetIfIdle { name } => {
                put_u8(&mut out, 21);
                put_hash(&mut out, name);
            }
            Message::Busy { name, retry_after_ms } => {
                put_u8(&mut out, 22);
                put_hash(&mut out, name);
                put_u32(&mut out, *retry_after_ms);
            }
            Message::Sources { entries } => {
                put_u8(&mut out, 23);
                put_u32(&mut out, entries.len() as u32);
                for e in entries {
                    put_hash(&mut out, &e.name);
                    put_u32(&mut out, e.replicas);
                    put_ids(&mut out, &e.holders);
                    put_u32(&mut out, e.fetching.len() as u32);
                    for (id, age_ms) in &e.fetching {
                        put_u32(&mut out, *id);
                        put_u32(&mut out, *age_ms);
                    }
                }
            }
            Message::Check { names } => {
                put_u8(&mut out, 24);
                put_names(&mut out, names);
            }
            Message::Lacking { names } => {
                put_u8(&mut out, 25);
                put_names(&mut out, names);
            }
            Message::NotAllowed { why } => {
                put_u8(&mut out, 28);
                put_u8(&mut out, why.code());
            }
        }
        out
    }

    /// Decode from the wire. Strict: unknown tags, oversized lists, short
    /// input and trailing bytes are all errors.
    pub fn decode(bytes: &[u8]) -> Result<Message, WireError> {
        let mut r = Reader::new(bytes);
        let msg = match r.u8()? {
            1 => Message::Join,
            2 => {
                let head = read_head(&mut r)?;
                Message::Welcome { head, peers: read_ids(&mut r, MAX_NAMES)? }
            }
            3 => Message::GetHead,
            4 => Message::HeadIs { head: read_head(&mut r)? },
            29 => Message::GetHeadFor { epoch: r.u64()? },
            30 => Message::HeadFor { epoch: r.u64()?, head: read_head(&mut r)? },
            5 => Message::WhoHas { names: read_names(&mut r)? },
            6 => {
                let n = r.u32()? as usize;
                if n > MAX_NAMES || n > r.remaining() / (Hash::LEN + 8) {
                    return Err(WireError::Invalid);
                }
                let mut entries = Vec::with_capacity(n);
                for _ in 0..n {
                    let name = r.hash()?;
                    let replicas = r.u32()?;
                    let holders = read_ids(&mut r, MAX_HOLDERS)?;
                    entries.push(HolderEntry { name, replicas, holders });
                }
                Message::Holders { entries }
            }
            7 => Message::Have { names: read_names(&mut r)? },
            8 => Message::Dropped { names: read_names(&mut r)? },
            9 => Message::Get { name: r.hash()? },
            10 => {
                let name = r.hash()?;
                Message::Blob { name, bytes: read_blob(&mut r)? }
            }
            11 => Message::Missing { name: r.hash()? },
            12 => Message::HeadAnnounce { head: read_head(&mut r)? },
            13 => Message::Put { bytes: read_blob(&mut r)?, by: None },
            14 => Message::Stored { name: r.hash()? },
            15 => {
                let base_version = r.u64()?;
                Message::Commit { base_version, manifest: r.hash()?, by: None }
            }
            16 => Message::Committed { head: read_head(&mut r)? },
            17 => Message::Stale { head: read_head(&mut r)? },
            18 => Message::Rejected { manifest: r.hash()? },
            19 => Message::Confirm { manifest: r.hash()? },
            20 => {
                let manifest = r.hash()?;
                let ok = match r.u8()? {
                    0 => false,
                    1 => true,
                    _ => return Err(WireError::Invalid),
                };
                Message::Confirmed { manifest, ok }
            }
            21 => Message::GetIfIdle { name: r.hash()? },
            22 => {
                let name = r.hash()?;
                Message::Busy { name, retry_after_ms: r.u32()? }
            }
            23 => {
                let n = r.u32()? as usize;
                if n > MAX_NAMES || n > r.remaining() / (Hash::LEN + 12) {
                    return Err(WireError::Invalid);
                }
                let mut entries = Vec::with_capacity(n);
                for _ in 0..n {
                    let name = r.hash()?;
                    let replicas = r.u32()?;
                    let holders = read_ids(&mut r, MAX_HOLDERS)?;
                    let f = r.u32()? as usize;
                    if f > MAX_HOLDERS || f > r.remaining() / 8 {
                        return Err(WireError::Invalid);
                    }
                    let mut fetching = Vec::with_capacity(f);
                    for _ in 0..f {
                        let id = r.u32()?;
                        fetching.push((id, r.u32()?));
                    }
                    entries.push(SourceEntry { name, replicas, holders, fetching });
                }
                Message::Sources { entries }
            }
            24 => Message::Check { names: read_names(&mut r)? },
            25 => Message::Lacking { names: read_names(&mut r)? },
            26 => {
                let by = Some(read_proof(&mut r)?);
                Message::Put { bytes: read_blob(&mut r)?, by }
            }
            27 => {
                let base_version = r.u64()?;
                let manifest = r.hash()?;
                Message::Commit { base_version, manifest, by: Some(read_proof(&mut r)?) }
            }
            28 => Message::NotAllowed { why: Refused::from_code(r.u8()?).ok_or(WireError::Invalid)? },
            _ => return Err(WireError::Invalid),
        };
        r.finish()?;
        Ok(msg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorusdb_core::{Head, Signer};

    fn samples() -> Vec<Message> {
        let head = Signer::from_seed([7; 32]).sign(Head { version: 3, manifest: Hash::of(b"m") });
        let h = |s: &str| Hash::of(s.as_bytes());
        let blob: Arc<[u8]> = Arc::from(vec![9u8; 1000]);
        let writer = Signer::from_seed([8; 32]);
        let swarm = Signer::from_seed([7; 32]).public_key();
        vec![
            Message::Join,
            Message::Welcome { head, peers: vec![2, 3, 5] },
            Message::Welcome { head, peers: vec![] },
            Message::GetHead,
            Message::HeadIs { head },
            Message::GetHeadFor { epoch: 5 },
            Message::HeadFor { epoch: 5, head },
            Message::WhoHas { names: vec![h("a"), h("b")] },
            Message::WhoHas { names: vec![] },
            Message::Holders {
                entries: vec![
                    HolderEntry { name: h("a"), replicas: 12, holders: vec![4, 5, 6] },
                    HolderEntry { name: h("b"), replicas: 0, holders: vec![] },
                ],
            },
            Message::Have { names: vec![h("c")] },
            Message::Dropped { names: vec![h("c"), h("d"), h("e")] },
            Message::Get { name: h("x") },
            Message::Blob { name: h("x"), bytes: blob.clone() },
            Message::Missing { name: h("x") },
            Message::HeadAnnounce { head },
            Message::Put { bytes: blob.clone(), by: None },
            Message::Put { bytes: blob, by: Some(writer.sign_upload(&swarm, &h("blob"))) },
            Message::Stored { name: h("y") },
            Message::Commit { base_version: 41, manifest: h("m2"), by: None },
            Message::Commit { base_version: 41, manifest: h("m2"), by: Some(writer.sign_commit(&swarm, 41, &h("m2"))) },
            Message::Committed { head },
            Message::Stale { head },
            Message::Rejected { manifest: h("m2") },
            Message::Confirm { manifest: h("m2") },
            Message::Confirmed { manifest: h("m2"), ok: true },
            Message::Confirmed { manifest: h("m2"), ok: false },
            Message::GetIfIdle { name: h("x") },
            Message::Busy { name: h("x"), retry_after_ms: 125 },
            Message::Sources {
                entries: vec![
                    SourceEntry { name: h("a"), replicas: 2, holders: vec![4, 5], fetching: vec![(7, 30), (8, 1)] },
                    SourceEntry { name: h("b"), replicas: 0, holders: vec![], fetching: vec![] },
                ],
            },
            Message::Check { names: vec![h("p"), h("q")] },
            Message::Lacking { names: vec![h("q")] },
            Message::Lacking { names: vec![] },
            Message::NotAllowed { why: Refused::Unsigned },
            Message::NotAllowed { why: Refused::NotListed },
            Message::NotAllowed { why: Refused::BadSignature },
        ]
    }

    #[test]
    fn every_message_round_trips_and_wire_len_is_exact() {
        for msg in samples() {
            let bytes = msg.encode();
            assert_eq!(bytes.len(), msg.wire_len(), "{}", msg.kind());
            assert_eq!(Message::decode(&bytes).unwrap(), msg, "{}", msg.kind());
        }
    }

    #[test]
    fn decode_is_strict() {
        assert_eq!(Message::decode(&[]), Err(WireError::Truncated));
        assert_eq!(Message::decode(&[0]), Err(WireError::Invalid));
        assert_eq!(Message::decode(&[99]), Err(WireError::Invalid));
        for msg in samples() {
            let bytes = msg.encode();
            // every strict prefix fails
            for cut in 0..bytes.len() {
                assert!(Message::decode(&bytes[..cut]).is_err(), "{} cut {}", msg.kind(), cut);
            }
            // trailing bytes fail
            let mut longer = bytes.clone();
            longer.push(0);
            assert!(Message::decode(&longer).is_err(), "{}", msg.kind());
        }
    }

    #[test]
    fn a_change_without_a_proof_is_encoded_as_it_always_was() {
        // Results measured before proofs existed stay reproducible byte
        // for byte: the simulator charges bandwidth by these lengths.
        let put = Message::Put { bytes: Arc::from(vec![9u8; 10]), by: None }.encode();
        assert_eq!((put[0], put.len()), (13, 1 + 4 + 10));
        let commit = Message::Commit { base_version: 41, manifest: Hash::of(b"m"), by: None }.encode();
        assert_eq!((commit[0], commit.len()), (15, 1 + 8 + Hash::LEN));
        // With a proof: another tag, and 96 bytes more.
        let writer = Signer::from_seed([8; 32]);
        let swarm = Signer::from_seed([7; 32]).public_key();
        let by = Some(writer.sign_commit(&swarm, 41, &Hash::of(b"m")));
        let signed = Message::Commit { base_version: 41, manifest: Hash::of(b"m"), by }.encode();
        assert_eq!((signed[0], signed.len()), (27, commit.len() + Proof::WIRE_LEN));
        assert_eq!(signed[1..commit.len()], commit[1..]);
    }

    #[test]
    fn an_unknown_reason_for_a_refusal_is_not_decoded() {
        assert_eq!(Message::decode(&[28, 2]), Ok(Message::NotAllowed { why: Refused::NotListed }));
        assert_eq!(Message::decode(&[28, 0]), Err(WireError::Invalid));
        assert_eq!(Message::decode(&[28, 9]), Err(WireError::Invalid));
    }

    #[test]
    fn oversized_counts_are_rejected_without_allocating() {
        // WhoHas claiming four billion names in a five-byte message.
        let mut bytes = vec![5u8];
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(Message::decode(&bytes), Err(WireError::Invalid));
    }
}
