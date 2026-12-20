//! Where a node keeps the bytes of its blobs.
//!
//! The nodes in this crate never touch a disk themselves. They keep blobs in
//! a [`Store`]: [`Memory`] here (the simulator and the tests use it), or a
//! folder on disk supplied by the program a node runs in.
//!
//! Whatever a store hands back is a [`VerifiedBlob`]: a store that reads
//! bytes from somewhere it does not control (a disk) checks them against
//! their name first, and says "not held" when they fail.

use std::collections::BTreeMap;

use chorusdb_core::{Hash, VerifiedBlob};

/// A place to keep blobs, by name.
pub trait Store: Send {
    /// The blob, or `None` if it is not held or what is held no longer
    /// matches its name (a store may then forget it).
    fn get(&mut self, name: &Hash) -> Option<VerifiedBlob>;
    /// Keep a blob. Returns false if it could not be kept.
    fn put(&mut self, blob: &VerifiedBlob) -> bool;
    /// Forget a blob. Nothing happens if it is not held.
    fn remove(&mut self, name: &Hash);
    /// The size of a blob that is held, without reading it.
    fn size(&self, name: &Hash) -> Option<u64>;
    /// Can a publisher omit this blob? A disk store can recheck that
    /// the file it indexed is still there before declining an upload.
    fn available(&self, name: &Hash) -> bool {
        self.size(name).is_some()
    }
    /// Name and size of everything held.
    fn list(&self) -> Vec<(Hash, u64)>;
}

/// A store in memory.
#[derive(Default)]
pub struct Memory {
    blobs: BTreeMap<Hash, VerifiedBlob>,
}

impl Memory {
    /// An empty store.
    pub fn new() -> Memory {
        Memory::default()
    }
}

impl Store for Memory {
    fn get(&mut self, name: &Hash) -> Option<VerifiedBlob> {
        self.blobs.get(name).cloned()
    }

    fn put(&mut self, blob: &VerifiedBlob) -> bool {
        self.blobs.entry(blob.name()).or_insert_with(|| blob.clone());
        true
    }

    fn remove(&mut self, name: &Hash) {
        self.blobs.remove(name);
    }

    fn size(&self, name: &Hash) -> Option<u64> {
        self.blobs.get(name).map(|b| b.len() as u64)
    }

    fn list(&self) -> Vec<(Hash, u64)> {
        self.blobs.iter().map(|(n, b)| (*n, b.len() as u64)).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn memory_keeps_lists_and_forgets() {
        let mut m = Memory::new();
        let a = VerifiedBlob::seal(Arc::from(vec![1u8; 10]));
        let b = VerifiedBlob::seal(Arc::from(vec![2u8; 20]));
        assert!(m.put(&a) && m.put(&b) && m.put(&a));
        assert_eq!(m.size(&a.name()), Some(10));
        assert_eq!(m.get(&b.name()).unwrap().bytes(), b.bytes());
        let mut listed = m.list();
        listed.sort_by_key(|(_, len)| *len);
        assert_eq!(listed, vec![(a.name(), 10), (b.name(), 20)]);
        m.remove(&a.name());
        assert!(m.get(&a.name()).is_none());
        assert_eq!(m.size(&a.name()), None);
        assert_eq!(m.list().len(), 1);
    }
}
