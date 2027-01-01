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

use std::borrow::Borrow;
use std::convert::Infallible;
use std::fmt;
use std::hash::BuildHasher;
use std::hash::Hash;
use std::hash::RandomState;

use crate::internal::coalesce::EntryTable;

/// A map that coalesces concurrent computations by key and caches successful values.
///
/// Each entry runs at most one computation at a time. Another caller can retry if the active
/// computation panics or is cancelled, or if [`try_compute`](Self::try_compute) returns an error.
/// [`remove`](Self::remove) and [`discard`](Self::discard) let new callers start fresh work for
/// the same key while earlier callers finish independently.
///
/// Writes made by the winning computation before it returns happen-before any caller observes
/// its value through [`compute`](Self::compute), [`try_compute`](Self::try_compute),
/// [`get`](Self::get), or [`remove`](Self::remove).
///
/// Only the caller that ran the computation receives the error from `try_compute`.
/// To cache both `Ok` and `Err`, use [`compute`](Self::compute) on a `OnceMap<K, Result<T, E>>`.
///
/// [`get`](Self::get), [`compute`](Self::compute), and [`try_compute`](Self::try_compute) return
/// owned clones of `V`. Choose a cheaply cloned value type, such as `Arc<T>`, when entries are
/// large or frequently shared.
///
/// # Deadlocks
///
/// Key comparisons and [`Borrow::borrow`] run while the map is locked. They must not reenter
/// the same map, even for a different key. The computation itself runs outside the lock.
pub struct OnceMap<K, V, S = RandomState> {
    table: EntryTable<K, V, S>,
}

impl<K, V, S> fmt::Debug for OnceMap<K, V, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (len, pending) = self.table.len_and_pending();
        f.debug_struct("OnceMap")
            .field("len", &len)
            .field("pending", &pending)
            .finish()
    }
}

impl<K, V, S> FromIterator<(K, V)> for OnceMap<K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher + Default,
{
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        Self {
            table: EntryTable::from_populated_iter(iter),
        }
    }
}

impl<K, V, S: Default> Default for OnceMap<K, V, S> {
    fn default() -> Self {
        Self::with_hasher(S::default())
    }
}

impl<K, V> OnceMap<K, V, RandomState> {
    /// Creates a new [`OnceMap`] with the default hasher.
    pub fn new() -> Self {
        Self::with_hasher(RandomState::new())
    }
}

impl<K, V, S> OnceMap<K, V, S> {
    /// Creates a new [`OnceMap`] with the given hasher.
    pub const fn with_hasher(hasher: S) -> Self {
        Self {
            table: EntryTable::with_hasher(hasher),
        }
    }
}

impl<K, V, S> OnceMap<K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher,
{
    /// Evicts `key` from the map without returning or cloning any stored value.
    ///
    /// Detaching an in-flight entry leaves callers that already joined that attempt unaffected,
    /// while preventing its result from being stored in the map and allowing later calls to start
    /// fresh work. Use [`remove`](Self::remove) to retrieve a completed value when evicting it.
    pub fn discard<Q>(&self, key: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        drop(self.table.remove(key));
    }
}

impl<K, V, S> OnceMap<K, V, S>
where
    K: Eq + Hash,
    V: Clone,
    S: BuildHasher,
{
    /// Returns a clone of the stored or newly computed value for `key`.
    ///
    /// A stored value is returned without invoking `func`. Otherwise, callers for an equivalent
    /// key share an active computation and receive clones of its successful result. Values are
    /// cached until removed. Removing an in-flight entry detaches it: existing callers still
    /// receive its result, but that result is not cached in the map.
    ///
    /// Writes made by the winning computation before it returns happen-before this call
    /// observes its value.
    ///
    /// # Cancellation
    ///
    /// Joining an in-flight entry drops the duplicate `key` before waiting. Dropping a waiting call
    /// does not interrupt the active computation. Dropping the call running `func` cancels that
    /// attempt without undoing its effects. Another caller on the entry may run its own `func`.
    /// If all callers drop while the computation is in flight, the map removes the abandoned
    /// entry and drops its stored `key`.
    ///
    /// # Panics
    ///
    /// A panic in `func` propagates to its caller without publishing a value. Another caller may
    /// retry the computation. If `V::clone` panics, the value has already been published and the
    /// panic does not evict it.
    ///
    /// # Deadlocks
    ///
    /// The computation must not await `compute` or `try_compute` for an equivalent key on
    /// the same current entry, because it would wait for its own result. Other keys are
    /// independent.
    pub async fn compute<F>(&self, key: K, func: F) -> V
    where
        F: AsyncFnOnce() -> V,
    {
        match self
            .try_compute(key, async || Ok::<V, Infallible>(func().await))
            .await
        {
            Ok(value) => value,
        }
    }

    /// Returns a clone of the stored or newly computed value for `key`.
    ///
    /// A stored value is returned without invoking `func`. Otherwise, callers for an equivalent
    /// key share an active computation and receive clones of its successful result. Values are
    /// cached until removed. Removing an in-flight entry detaches it: existing callers still
    /// receive its result, but that result is not cached in the map.
    ///
    /// Writes made by the winning computation before it returns happen-before this call
    /// observes its value.
    ///
    /// # Errors
    ///
    /// Only the caller whose `func` returns an error receives it. The error is never cached.
    /// Another caller waiting on the entry may run its own `func`.
    ///
    /// # Cancellation
    ///
    /// Joining an in-flight entry drops the duplicate `key` before waiting. Dropping a waiting call
    /// does not interrupt the active computation. Dropping the call running `func` cancels that
    /// attempt without undoing its effects. Another caller on the entry may run its own `func`.
    /// If all callers drop while the computation is in flight, the map removes the abandoned
    /// entry and drops its stored `key`.
    ///
    /// # Panics
    ///
    /// A panic in `func` propagates to its caller without publishing a value. Another caller may
    /// retry the computation. If `V::clone` panics, the value has already been published and the
    /// panic does not evict it.
    ///
    /// # Deadlocks
    ///
    /// The computation must not await `compute` or `try_compute` for an equivalent key on
    /// the same current entry, because it would wait for its own result. Other keys are
    /// independent.
    pub async fn try_compute<E, F>(&self, key: K, func: F) -> Result<V, E>
    where
        F: AsyncFnOnce() -> Result<V, E>,
    {
        let guard = match self.table.get_or_insert_cached(key) {
            Ok(value) => return Ok(value),
            Err(guard) => guard,
        };
        Ok(guard.entry().cell.get_or_try_init(func).await?.clone())
    }

    /// Returns a clone of the value for the given key without waiting.
    ///
    /// Returns [`None`] when the key is absent or its computation is still in flight.
    pub fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let entry = self.table.find_ready(key)?;
        entry.cell.get().cloned()
    }

    /// Evicts `key` and returns the stored value if the computation completed before eviction.
    ///
    /// The value may be returned without cloning if no other caller still holds the entry.
    ///
    /// Returns [`None`] if `key` is absent or still in flight at eviction. Detaching an
    /// in-flight entry leaves callers that already joined that attempt unaffected while preventing
    /// its result from being stored in the map. Use [`discard`](Self::discard) to evict an entry
    /// without returning or cloning its value.
    ///
    /// # Panics
    ///
    /// If `V::clone` panics, the entry has already been removed.
    pub fn remove<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.table.remove_ready(key)?.into_value()
    }
}
