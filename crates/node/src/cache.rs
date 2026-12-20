//! A client's chunk cache: a byte budget, pins for running queries, and the
//! eviction policy.
//!
//! Everything in the cache is a [`VerifiedBlob`], so nothing unverified can be
//! stored, served to a peer, or read by a query.
//!
//! The bytes are kept in memory, or in a [`Store`] the cache is given (a
//! folder on disk). With a store the cache itself holds only names, sizes
//! and what it needs to decide evictions; the bytes are read back, and
//! checked against their name again, each time they are used.

use std::collections::{BTreeMap, BTreeSet};

use chorusdb_core::{Hash, VerifiedBlob};
use chorusdb_engine::ChunkSource;
use chorusdb_net::NodeId;

use crate::store::Store;

/// Which chunks to drop first when over budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// As briefed: unreferenced chunks, then well-replicated chunks (least
    /// recently used first), then everything else (least recently used first).
    ReplicationFirst,
    /// Unreferenced chunks, then least recently used.
    Lru,
}

struct Entry {
    /// The bytes, when they are kept in memory: always without a store, and
    /// with one only if the store could not take them.
    blob: Option<VerifiedBlob>,
    len: u64,
    last_used: u64,
    /// Other holders the directory reported when the chunk was fetched.
    replicas: u32,
    /// Distinct peers this client has served the chunk to since.
    served_to: BTreeSet<NodeId>,
    pins: u32,
}

impl Entry {
    /// Best local estimate of how many other clients hold the chunk.
    fn known_replicas(&self) -> u32 {
        self.replicas.saturating_add(self.served_to.len() as u32)
    }
}

/// The cache.
pub struct Cache {
    entries: BTreeMap<Hash, Entry>,
    used: u64,
    budget: u64,
    clock: u64,
    /// Where the bytes are kept, if not in memory.
    store: Option<Box<dyn Store>>,
}

impl Cache {
    /// An empty cache that tries to stay within `budget` bytes and keeps
    /// its chunks in memory.
    pub fn new(budget: u64) -> Cache {
        Cache { entries: BTreeMap::new(), used: 0, budget, clock: 0, store: None }
    }

    /// A cache that keeps its chunks in `store`. Whatever the store already
    /// holds is in the cache from the start (a node that was restarted finds
    /// what it had), counted as never used and held by nobody else.
    pub fn with_store(budget: u64, store: Box<dyn Store>) -> Cache {
        let mut cache = Cache::new(budget);
        for (name, len) in store.list() {
            cache.used += len;
            cache.entries.insert(
                name,
                Entry { blob: None, len, last_used: 0, replicas: 0, served_to: BTreeSet::new(), pins: 0 },
            );
        }
        cache.store = Some(store);
        cache
    }

    /// Bytes currently held.
    pub fn used(&self) -> u64 {
        self.used
    }

    /// The byte budget.
    pub fn budget(&self) -> u64 {
        self.budget
    }

    /// Number of chunks held.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if no chunks are held.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Is this chunk held?
    pub fn contains(&self, name: &Hash) -> bool {
        self.entries.contains_key(name)
    }

    /// The chunk, if held in memory. Does not count as a use. A cache with
    /// a store answers `None` for what the store holds: use [`Cache::load`].
    pub fn get(&self, name: &Hash) -> Option<&VerifiedBlob> {
        self.entries.get(name).and_then(|e| e.blob.as_ref())
    }

    /// The chunk, if held, read back from the store if that is where it is.
    /// Does not count as a use. If the store no longer has it, or what it
    /// has no longer matches the name, the chunk is dropped from the cache
    /// and the answer is `None`.
    pub fn load(&mut self, name: &Hash) -> Option<VerifiedBlob> {
        let entry = self.entries.get(name)?;
        if let Some(blob) = &entry.blob {
            return Some(blob.clone());
        }
        let found = self.store.as_mut().and_then(|s| s.get(name));
        if found.is_none() {
            if let Some(e) = self.entries.remove(name) {
                self.used -= e.len;
            }
        }
        found
    }

    /// Names of all chunks held.
    pub fn names(&self) -> Vec<Hash> {
        self.entries.keys().copied().collect()
    }

    /// Add a chunk. `replicas` is how many other clients are known to hold it.
    /// Returns false if it was already present.
    pub fn insert(&mut self, blob: VerifiedBlob, replicas: u32) -> bool {
        if self.entries.contains_key(&blob.name()) {
            return false;
        }
        self.clock += 1;
        let (name, len) = (blob.name(), blob.len() as u64);
        self.used += len;
        // In the store if there is one and it takes the chunk; else in memory.
        let stored = self.store.as_mut().is_some_and(|s| s.put(&blob));
        let blob = (!stored).then_some(blob);
        self.entries
            .insert(name, Entry { blob, len, last_used: self.clock, replicas, served_to: BTreeSet::new(), pins: 0 });
        true
    }

    /// Pin a chunk for a running query and mark it used. A pinned chunk is
    /// never evicted. Returns false if the chunk is not held.
    pub fn pin(&mut self, name: &Hash) -> bool {
        self.clock += 1;
        match self.entries.get_mut(name) {
            Some(e) => {
                e.pins += 1;
                e.last_used = self.clock;
                true
            }
            None => false,
        }
    }

    /// Release one pin.
    pub fn unpin(&mut self, name: &Hash) {
        if let Some(e) = self.entries.get_mut(name) {
            e.pins = e.pins.saturating_sub(1);
        }
    }

    /// Record that `peer` now holds this chunk (we just served it to them).
    /// Serving the same peer twice counts once.
    pub fn note_served(&mut self, name: &Hash, peer: NodeId) {
        if let Some(e) = self.entries.get_mut(name) {
            e.served_to.insert(peer);
        }
    }

    /// Evict until within budget. Pinned chunks are never evicted, so the
    /// cache can stay over budget while a query needs more than the budget.
    ///
    /// * `referenced` — chunk names in the client's current version, or
    ///   `None` if it has no version yet (then nothing counts as
    ///   unreferenced).
    /// * `well_replicated` — replica count at which a chunk counts as
    ///   well-replicated (only used by `ReplicationFirst`).
    ///
    /// Returns the names evicted.
    pub fn evict(
        &mut self,
        policy: EvictionPolicy,
        well_replicated: u32,
        referenced: Option<&BTreeSet<Hash>>,
    ) -> Vec<Hash> {
        if self.used <= self.budget {
            return Vec::new();
        }
        // (class, last used, name): lower sorts first and is evicted first.
        let mut order: Vec<(u8, u64, Hash)> = self
            .entries
            .iter()
            .filter(|(_, e)| e.pins == 0)
            .map(|(name, e)| {
                let class = if referenced.is_some_and(|r| !r.contains(name)) {
                    0
                } else if policy == EvictionPolicy::ReplicationFirst && e.known_replicas() >= well_replicated {
                    1
                } else {
                    2
                };
                (class, e.last_used, *name)
            })
            .collect();
        order.sort_unstable();
        let mut evicted = Vec::new();
        for (_, _, name) in order {
            if self.used <= self.budget {
                break;
            }
            if let Some(e) = self.entries.remove(&name) {
                self.used -= e.len;
                if e.blob.is_none() {
                    if let Some(store) = self.store.as_mut() {
                        store.remove(&name);
                    }
                }
                evicted.push(name);
            }
        }
        evicted
    }
}

impl ChunkSource for Cache {
    fn chunk(&self, name: &Hash) -> Option<&VerifiedBlob> {
        self.get(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn blob(tag: u8, len: usize) -> VerifiedBlob {
        VerifiedBlob::seal(Arc::from(vec![tag; len]))
    }

    #[test]
    fn stays_within_budget_by_evicting_least_recently_used() {
        let mut c = Cache::new(250);
        let (a, b, d) = (blob(1, 100), blob(2, 100), blob(3, 100));
        assert!(c.insert(a.clone(), 0));
        assert!(c.insert(b.clone(), 0));
        assert!(!c.insert(b.clone(), 0));
        assert!(c.evict(EvictionPolicy::Lru, 3, None).is_empty());
        // use `a`, so `b` is now the least recently used
        assert!(c.pin(&a.name()));
        c.unpin(&a.name());
        c.insert(d.clone(), 0);
        assert_eq!(c.used(), 300);
        assert_eq!(c.evict(EvictionPolicy::Lru, 3, None), vec![b.name()]);
        assert_eq!(c.used(), 200);
        assert!(c.contains(&a.name()) && c.contains(&d.name()) && !c.contains(&b.name()));
    }

    #[test]
    fn pinned_chunks_are_never_evicted() {
        let mut c = Cache::new(100);
        let (a, b) = (blob(1, 100), blob(2, 100));
        c.insert(a.clone(), 0);
        c.insert(b.clone(), 0);
        c.pin(&a.name());
        c.pin(&b.name());
        assert!(c.evict(EvictionPolicy::Lru, 3, None).is_empty());
        assert_eq!(c.used(), 200); // over budget, but both are in use
        c.unpin(&a.name());
        assert_eq!(c.evict(EvictionPolicy::Lru, 3, None), vec![a.name()]);
        c.unpin(&b.name());
        assert!(c.evict(EvictionPolicy::Lru, 3, None).is_empty());
    }

    #[test]
    fn unreferenced_chunks_go_first_under_both_policies() {
        for policy in [EvictionPolicy::Lru, EvictionPolicy::ReplicationFirst] {
            let mut c = Cache::new(200);
            let (old, hot, cold) = (blob(1, 100), blob(2, 100), blob(3, 100));
            c.insert(hot.clone(), 9);
            c.insert(cold.clone(), 0);
            c.insert(old.clone(), 0); // most recently used, but not in the version
            let referenced: BTreeSet<Hash> = [hot.name(), cold.name()].into_iter().collect();
            assert_eq!(c.evict(policy, 3, Some(&referenced)), vec![old.name()]);
        }
    }

    #[test]
    fn replication_first_prefers_well_replicated_over_recency() {
        let (rare, popular) = (blob(1, 100), blob(2, 100));
        let referenced: BTreeSet<Hash> = [rare.name(), popular.name()].into_iter().collect();

        // `rare` is older; `popular` was used more recently but 5 others hold it.
        let fill = |c: &mut Cache| {
            c.insert(rare.clone(), 0);
            c.insert(popular.clone(), 5);
        };
        let mut c = Cache::new(100);
        fill(&mut c);
        assert_eq!(c.evict(EvictionPolicy::ReplicationFirst, 3, Some(&referenced)), vec![popular.name()]);

        let mut c = Cache::new(100);
        fill(&mut c);
        assert_eq!(c.evict(EvictionPolicy::Lru, 3, Some(&referenced)), vec![rare.name()]);
    }

    #[test]
    fn serving_a_chunk_counts_each_peer_once() {
        let (a, b) = (blob(1, 100), blob(2, 100));
        let fill = || {
            let mut c = Cache::new(100);
            c.insert(a.clone(), 2);
            c.insert(b.clone(), 0);
            c.pin(&a.name()); // make `a` the most recently used
            c.unpin(&a.name());
            c
        };
        // Served to the same peer three times: still 2 + 1 = 3 known holders.
        let mut c = fill();
        for _ in 0..3 {
            c.note_served(&a.name(), 7);
        }
        assert_eq!(c.evict(EvictionPolicy::ReplicationFirst, 4, None), vec![b.name()]);
        // Served to two different peers: 4 known holders, now well replicated.
        let mut c = fill();
        c.note_served(&a.name(), 7);
        c.note_served(&a.name(), 8);
        assert_eq!(c.evict(EvictionPolicy::ReplicationFirst, 4, None), vec![a.name()]);
    }

    /// A store the test can look into and take things out of while the
    /// cache owns it.
    #[derive(Clone, Default)]
    struct Shared(Arc<std::sync::Mutex<crate::store::Memory>>);

    impl Store for Shared {
        fn get(&mut self, name: &Hash) -> Option<VerifiedBlob> {
            self.0.lock().unwrap().get(name)
        }
        fn put(&mut self, blob: &VerifiedBlob) -> bool {
            self.0.lock().unwrap().put(blob)
        }
        fn remove(&mut self, name: &Hash) {
            self.0.lock().unwrap().remove(name)
        }
        fn size(&self, name: &Hash) -> Option<u64> {
            self.0.lock().unwrap().size(name)
        }
        fn list(&self) -> Vec<(Hash, u64)> {
            self.0.lock().unwrap().list()
        }
    }

    #[test]
    fn a_cache_on_a_store_starts_with_what_the_store_holds() {
        let (a, b) = (blob(1, 100), blob(2, 50));
        let mut store = Shared::default();
        assert!(store.put(&a) && store.put(&b));
        let mut c = Cache::with_store(1000, Box::new(store.clone()));
        assert_eq!((c.len(), c.used()), (2, 150));
        assert!(c.contains(&a.name()) && c.contains(&b.name()));
        // The bytes are in the store, not in memory, and come back checked.
        assert!(c.get(&a.name()).is_none());
        assert_eq!(c.load(&a.name()).unwrap().bytes(), a.bytes());
        // A chunk that arrives later goes to the store as well.
        let d = blob(3, 10);
        assert!(c.insert(d.clone(), 0));
        assert_eq!(store.size(&d.name()), Some(10));
        assert!(c.get(&d.name()).is_none());
        assert_eq!(c.load(&d.name()).unwrap().bytes(), d.bytes());
    }

    #[test]
    fn a_chunk_the_store_no_longer_has_is_dropped_when_it_is_asked_for() {
        let (a, b) = (blob(1, 100), blob(2, 50));
        let mut store = Shared::default();
        assert!(store.put(&a) && store.put(&b));
        let mut c = Cache::with_store(1000, Box::new(store.clone()));
        store.remove(&a.name());
        assert!(c.contains(&a.name()), "the cache has not looked yet");
        assert!(c.load(&a.name()).is_none());
        assert!(!c.contains(&a.name()));
        assert_eq!((c.len(), c.used()), (1, 50));
        assert!(c.load(&b.name()).is_some());
    }

    #[test]
    fn what_a_cache_on_a_store_evicts_leaves_the_store_too() {
        let (a, b) = (blob(1, 100), blob(2, 100));
        let mut store = Shared::default();
        assert!(store.put(&a));
        // `a` was found in the store, so it counts as never used and goes first.
        let mut c = Cache::with_store(150, Box::new(store.clone()));
        assert!(c.insert(b.clone(), 0));
        assert_eq!(c.evict(EvictionPolicy::Lru, 3, None), vec![a.name()]);
        assert_eq!(store.size(&a.name()), None);
        assert_eq!(store.size(&b.name()), Some(100));
        assert_eq!(c.used(), 100);
    }
}
