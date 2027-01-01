// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Keyed entry table shared by `OnceMap` and `singleflight::Group`.

use std::borrow::Borrow;
use std::hash::BuildHasher;
use std::hash::Hash;
use std::panic::RefUnwindSafe;
use std::panic::UnwindSafe;
use std::sync::Arc;
use std::sync::MutexGuard;
use std::sync::atomic::Ordering;
use std::sync::atomic::fence;

use hashbrown::HashTable;

use crate::internal::mutex::Mutex;
use crate::internal::once_cell::OnceCell;

pub struct Entry<K, V> {
    hash: u64,
    key: K,
    pub cell: OnceCell<V>,
}

impl<K, V: Clone> Entry<K, V> {
    /// Moves the value out of a detached entry unless another caller still shares it.
    pub fn into_value(mut self: Arc<Self>) -> Option<V> {
        match Arc::get_mut(&mut self) {
            Some(unique) => unique.cell.take(),
            None => self.cell.get().cloned(),
        }
    }
}

/// Keyed table of coalesced `OnceCell` entries.
///
/// The mutex protects only table lookup, insertion, and detachment; caller computations and user
/// key/value destructors always run outside the lock.
pub struct EntryTable<K, V, S> {
    entries: Mutex<HashTable<Arc<Entry<K, V>>>>,
    hasher: S,
}

// Poisoning makes std::sync::Mutex unconditionally unwind-safe, but internal::mutex::Mutex
// ignores poisoning. EntryTable inserts, compares, shares, and drops K and V through &self.
impl<K: UnwindSafe, V: UnwindSafe, S: UnwindSafe> UnwindSafe for EntryTable<K, V, S> {}
impl<K: RefUnwindSafe + UnwindSafe, V: RefUnwindSafe + UnwindSafe, S: RefUnwindSafe> RefUnwindSafe
    for EntryTable<K, V, S>
{
}

impl<K, V, S> EntryTable<K, V, S> {
    pub const fn with_hasher(hasher: S) -> Self {
        Self {
            entries: Mutex::new(HashTable::new()),
            hasher,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.lock().len()
    }

    pub fn len_and_pending(&self) -> (usize, usize) {
        let entries = self.entries.lock();
        let pending = entries
            .iter()
            .filter(|entry| !entry.cell.initialized())
            .count();
        (entries.len(), pending)
    }
}

impl<K, V, S> EntryTable<K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher,
{
    pub fn from_populated_iter<I>(iter: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        S: Default,
    {
        let iter = iter.into_iter();
        let hasher = S::default();
        let mut entries = HashTable::<Arc<Entry<K, V>>>::with_capacity(iter.size_hint().0);
        for (key, value) in iter {
            let hash = hasher.hash_one(&key);
            if let Some(stored) = entries.find_mut(hash, |stored| stored.key.eq(&key)) {
                let stored = Arc::get_mut(stored).expect("building entry must be unique");
                stored.hash = hash;
                stored.key = key;
                stored.cell = OnceCell::from_value(value);
            } else {
                entries.insert_unique(
                    hash,
                    Arc::new(Entry {
                        hash,
                        key,
                        cell: OnceCell::from_value(value),
                    }),
                    |stored| stored.hash,
                );
            }
        }
        Self {
            entries: Mutex::new(entries),
            hasher,
        }
    }

    pub fn get_or_insert(&self, key: K) -> EntryGuard<'_, K, V, S> {
        let hash = self.hasher.hash_one(&key);
        let entries = self.entries.lock();
        if let Some(entry) = entries.find(hash, |entry| entry.key.eq(&key)) {
            let entry = Arc::clone(entry);
            drop(entries);
            let guard = EntryGuard {
                table: self,
                entry: Some(entry),
            };
            // Establish cleanup before a duplicate key can unwind or reenter the table.
            drop(key);
            return guard;
        }

        self.insert_fresh(hash, key, entries)
    }

    pub fn get_or_insert_cached(&self, key: K) -> Result<V, EntryGuard<'_, K, V, S>>
    where
        V: Clone,
    {
        let hash = self.hasher.hash_one(&key);
        let entries = self.entries.lock();
        if let Some(entry) = entries.find(hash, |entry| entry.key.eq(&key)) {
            let entry = Arc::clone(entry);
            drop(entries);
            if let Some(value) = entry.cell.get().cloned() {
                // Own the cloned value and release the entry before dropping the duplicate key.
                drop(entry);
                drop(key);
                return Ok(value);
            }
            let guard = EntryGuard {
                table: self,
                entry: Some(entry),
            };
            drop(key);
            return Err(guard);
        }

        Err(self.insert_fresh(hash, key, entries))
    }

    fn insert_fresh(
        &self,
        hash: u64,
        key: K,
        mut entries: MutexGuard<'_, HashTable<Arc<Entry<K, V>>>>,
    ) -> EntryGuard<'_, K, V, S> {
        let entry = Arc::new(Entry {
            hash,
            key,
            cell: OnceCell::new(),
        });
        entries.insert_unique(hash, Arc::clone(&entry), |entry| entry.hash);
        drop(entries);
        EntryGuard {
            table: self,
            entry: Some(entry),
        }
    }

    pub fn find_ready<Q>(&self, key: &Q) -> Option<Arc<Entry<K, V>>>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let hash = self.hasher.hash_one(key);
        // A reader holding a pending entry would stop an abandoned computation from reclaiming it.
        self.entries
            .lock()
            .find(hash, |entry| entry.key.borrow() == key)
            .filter(|entry| entry.cell.initialized())
            .cloned()
    }

    pub fn remove_ready<Q>(&self, key: &Q) -> Option<Arc<Entry<K, V>>>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let hash = self.hasher.hash_one(key);
        let mut entries = self.entries.lock();
        let occupied = entries
            .find_entry(hash, |entry| entry.key.borrow() == key)
            .ok()?;
        let (entry, _) = occupied.remove();
        let ready = entry.cell.initialized();
        drop(entries);
        if ready { Some(entry) } else { None }
    }

    pub fn remove<Q>(&self, key: &Q) -> Option<Arc<Entry<K, V>>>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let hash = self.hasher.hash_one(key);
        let mut entries = self.entries.lock();
        let occupied = entries
            .find_entry(hash, |entry| entry.key.borrow() == key)
            .ok()?;
        Some(occupied.remove().0)
    }

    pub fn remove_if_current(&self, entry: &Arc<Entry<K, V>>) {
        let removed = {
            let mut entries = self.entries.lock();
            let Ok(occupied) = entries.find_entry(entry.hash, |stored| Arc::ptr_eq(stored, entry))
            else {
                return;
            };
            occupied.remove().0
        };
        drop(removed);
    }

    fn cleanup_abandoned_entry(&self, entry: Arc<Entry<K, V>>) {
        let mut entries = self.entries.lock();
        let Ok(occupied) = entries.find_entry(entry.hash, |stored| Arc::ptr_eq(stored, &entry))
        else {
            // Detached by `remove`, `discard`, or `forget`; release outside the lock in case this
            // guard held the final reference.
            drop(entries);
            drop(entry);
            return;
        };

        // With table ownership confirmed and new callers excluded, two owners means the table and
        // this guard are the only remaining references. `Arc::strong_count` uses `Relaxed`, while
        // callers that observe publication drop their `EntryGuard` outside this mutex (releasing
        // their `Arc` with `Release`), so fence `Acquire` before re-checking `initialized()`.
        if Arc::strong_count(&entry) == 2 {
            fence(Ordering::Acquire);
            if !entry.cell.initialized() {
                let (stored, _) = occupied.remove();
                drop(entries);
                drop(entry);
                drop(stored);
                return;
            }
        }

        // A concurrent cleanup must observe this reference being released while no new caller
        // can clone the table's reference.
        drop(entry);
    }
}

/// Holds one caller's reference to an [`Entry`] and evicts uninitialized orphans on drop.
pub struct EntryGuard<'a, K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher,
{
    table: &'a EntryTable<K, V, S>,
    entry: Option<Arc<Entry<K, V>>>,
}

impl<K, V, S> EntryGuard<'_, K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher,
{
    pub fn entry(&self) -> &Arc<Entry<K, V>> {
        self.entry.as_ref().expect("entry guard must hold an entry")
    }

    pub fn into_entry(mut self) -> Arc<Entry<K, V>> {
        self.entry.take().expect("entry guard must hold an entry")
    }
}

impl<K, V, S> Drop for EntryGuard<'_, K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher,
{
    fn drop(&mut self) {
        let Some(entry) = self.entry.take() else {
            return;
        };
        // Shared entries are never reset, so an initialized cell never needs orphan cleanup.
        if !entry.cell.initialized() {
            self.table.cleanup_abandoned_entry(entry);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::pending;
    use std::hash::BuildHasherDefault;
    use std::hash::Hasher;
    use std::hash::RandomState;
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;
    use std::rc::Rc;

    use super::*;
    use crate::test_support::poll_once;

    struct KeyWithDrop {
        key: &'static str,
        on_drop: Option<Box<dyn FnOnce()>>,
    }

    impl PartialEq for KeyWithDrop {
        fn eq(&self, other: &Self) -> bool {
            self.key == other.key
        }
    }

    impl Eq for KeyWithDrop {}

    impl Hash for KeyWithDrop {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.key.hash(state);
        }
    }

    impl Borrow<str> for KeyWithDrop {
        fn borrow(&self) -> &str {
            self.key
        }
    }

    impl Drop for KeyWithDrop {
        fn drop(&mut self) {
            if let Some(on_drop) = self.on_drop.take() {
                on_drop();
            }
        }
    }

    #[derive(Default)]
    struct ConstantHasher;

    impl Hasher for ConstantHasher {
        fn finish(&self) -> u64 {
            0
        }

        fn write(&mut self, _bytes: &[u8]) {}
    }

    #[test]
    fn abandoned_entry_is_reclaimed_when_last_guard_drops() {
        let table = EntryTable::<_, (), _>::with_hasher(RandomState::new());
        drop(table.get_or_insert(1));
        assert_eq!(table.len(), 0);

        let first = table.get_or_insert(1);
        let second = table.get_or_insert(1);
        drop(first);
        assert_eq!(table.len(), 1);
        drop(second);
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn find_ready_ignores_pending_entry_so_abandonment_reclaims_it() {
        let table = EntryTable::<_, (), _>::with_hasher(RandomState::new());
        let guard = table.get_or_insert(1);
        let lookup = table.find_ready(&1);
        assert!(lookup.is_none());
        drop(guard);
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn remove_ready_drops_pending_key_outside_lock_and_returns_completed_entry() {
        let table = Rc::new(EntryTable::<_, _, RandomState>::from_populated_iter([(
            KeyWithDrop {
                key: "ready",
                on_drop: None,
            },
            42,
        )]));
        let dropped = Rc::new(Cell::new(false));
        let on_drop = {
            let table = Rc::clone(&table);
            let dropped = Rc::clone(&dropped);
            move || {
                assert_eq!(table.len(), 1);
                dropped.set(true);
            }
        };
        let guard = table.get_or_insert(KeyWithDrop {
            key: "pending",
            on_drop: Some(Box::new(on_drop)),
        });
        // Leave the table as the sole owner without triggering guard cleanup.
        drop(guard.into_entry());
        assert!(table.remove_ready("pending").is_none());
        assert!(dropped.get());

        let entry = table.remove_ready("ready").unwrap();
        assert_eq!(entry.cell.get(), Some(&42));
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn colliding_pending_entries_are_tracked_independently() {
        let table =
            EntryTable::<_, (), _>::with_hasher(BuildHasherDefault::<ConstantHasher>::default());
        let first = table.get_or_insert(1);
        let waiter = table.get_or_insert(1);
        let second = table.get_or_insert(2);

        assert!(Arc::ptr_eq(first.entry(), waiter.entry()));
        assert!(!Arc::ptr_eq(first.entry(), second.entry()));
        drop(waiter);
        drop(first);
        drop(second);
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn duplicate_key_drop_panic_cleans_up_pending_entry() {
        let key = || KeyWithDrop {
            key: "key",
            on_drop: None,
        };
        for cached in [false, true] {
            for cancel_during_drop in [false, true] {
                let table = Rc::new(EntryTable::<_, (), _>::with_hasher(RandomState::new()));
                let first_table = Rc::clone(&table);
                let mut first = Box::pin(async move {
                    let _guard = first_table.get_or_insert(key());
                    pending::<()>().await;
                });
                assert!(poll_once(first.as_mut()).is_pending());
                let mut first = Some(first);
                let cancel = if cancel_during_drop {
                    first.take()
                } else {
                    None
                };
                let dropping_table = Rc::clone(&table);
                let duplicate = KeyWithDrop {
                    key: "key",
                    on_drop: Some(Box::new(move || {
                        assert_eq!(dropping_table.len(), 1);
                        drop(cancel);
                        panic!("duplicate key destructor");
                    })),
                };
                let result = catch_unwind(AssertUnwindSafe(|| {
                    if cached {
                        drop(table.get_or_insert_cached(duplicate));
                    } else {
                        drop(table.get_or_insert(duplicate));
                    }
                }));
                assert_eq!(
                    result.unwrap_err().downcast_ref::<&str>(),
                    Some(&"duplicate key destructor")
                );
                drop(first);
                assert_eq!(table.len(), 0);
            }
        }

        let value = Arc::new(());
        let table = Rc::new(EntryTable::<_, _, RandomState>::from_populated_iter([(
            key(),
            Arc::clone(&value),
        )]));
        let dropping_table = Rc::clone(&table);
        let duplicate = KeyWithDrop {
            key: "key",
            on_drop: Some(Box::new(move || {
                drop(dropping_table.remove("key"));
                panic!("duplicate key destructor");
            })),
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            drop(table.get_or_insert_cached(duplicate));
        }));
        assert_eq!(
            result.unwrap_err().downcast_ref::<&str>(),
            Some(&"duplicate key destructor")
        );
        assert_eq!(Arc::strong_count(&value), 1);
    }
}
