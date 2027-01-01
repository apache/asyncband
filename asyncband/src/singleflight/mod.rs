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

//! Coalesce concurrent work that uses the same key.
//!
//! Calls that join the same entry share a successful result. If the active call is cancelled
//! or panics, a waiting caller may run its own function. Success removes the entry so later
//! calls can start new work.
//!
//! # Sharing errors
//!
//! - [`Group::try_work`] returns an error only to the caller whose function produced it. A waiting
//!   caller may then run its own function.
//! - [`Group::work`] on a `Group<K, Result<T, E>>` shares either `Ok` or `Err` with callers on the
//!   same entry. Both `T` and `E` must implement `Clone`.
//! - To keep either outcome for later calls, use
//!   [`OnceMap::compute`](crate::once::OnceMap::compute) on a `OnceMap<K, Result<T, E>>`.

use std::borrow::Borrow;
use std::convert::Infallible;
use std::fmt;
use std::hash::BuildHasher;
use std::hash::Hash;
use std::hash::RandomState;

use crate::internal::coalesce::EntryTable;

/// A namespace that coalesces concurrent work by key.
///
/// Different keys run independently. A group neither caches completed results nor limits overall
/// concurrency.
///
/// Writes made by the winning computation before it returns happen-before any caller on
/// the same flight observes its result. Update external caches inside `func` before returning
/// so later flights can see the updates.
///
/// # Deadlocks
///
/// Key comparisons and [`Borrow::borrow`] run while the group is locked. They must not reenter
/// the same group, even for a different key. The computation itself runs outside the lock.
pub struct Group<K, V, S = RandomState> {
    table: EntryTable<K, V, S>,
}

impl<K, V, S> fmt::Debug for Group<K, V, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Group")
            .field("in_flight", &self.table.len())
            .finish()
    }
}

impl<K, V, S: Default> Default for Group<K, V, S> {
    fn default() -> Self {
        Self::with_hasher(S::default())
    }
}

impl<K, V> Group<K, V, RandomState> {
    /// Creates a new [`Group`] with the default hasher.
    pub fn new() -> Self {
        Self::with_hasher(RandomState::new())
    }
}

impl<K, V, S> Group<K, V, S> {
    /// Creates a new [`Group`] with the given hasher.
    pub const fn with_hasher(hasher: S) -> Self {
        Self {
            table: EntryTable::with_hasher(hasher),
        }
    }
}

impl<K, V, S> Group<K, V, S>
where
    K: Eq + Hash,
    S: BuildHasher,
{
    /// Detaches any in-flight entry for `key` from the group.
    ///
    /// Callers that already joined the detached entry continue waiting for its outcome, while later
    /// calls to [`work`](Self::work) or [`try_work`](Self::try_work) for an equivalent key start a
    /// separate entry immediately. Has no effect if `key` has no active entry.
    pub fn forget<Q>(&self, key: &Q)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        drop(self.table.remove(key));
    }
}

impl<K, V, S> Group<K, V, S>
where
    K: Eq + Hash,
    V: Clone,
    S: BuildHasher,
{
    /// Returns the shared computation's value for `key`.
    ///
    /// The value may be returned without cloning if no other caller still holds the entry.
    /// Writes made by the winning computation before it returns happen-before this call
    /// observes its result.
    ///
    /// Callers that join the same in-flight entry share its successful result. Once `func`
    /// completes successfully, the entry is removed so later calls can start new work.
    /// [`forget`](Self::forget) lets new calls start independently of an existing entry.
    ///
    /// # Cancellation
    ///
    /// Joining an existing entry immediately drops the duplicate `key`. Dropping a waiting call
    /// does not interrupt the active computation. Dropping the call running `func` cancels that
    /// attempt without undoing its effects. Another caller on the entry may run its own `func`.
    /// If all callers drop while the computation is in flight, the group removes the abandoned
    /// entry and drops its stored `key`.
    ///
    /// # Panics
    ///
    /// A panic in `func` propagates to its caller without publishing a value. Another caller may
    /// retry the computation. If `V::clone` panics, the entry has already completed and other
    /// callers on that entry can still receive the value.
    ///
    /// # Deadlocks
    ///
    /// The computation must not await `work` or `try_work` for an equivalent key on
    /// the same current entry, because it would wait for its own result. Other keys are
    /// independent.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::singleflight::Group;
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let group = Group::new();
    /// let (publish, value) = oneshot::channel();
    ///
    /// // Poll both calls before publishing so the second joins the first.
    /// let (first, second, ()) = tokio::join!(
    ///     biased;
    ///     group.work("manifest", async || value.await.unwrap()),
    ///     group.work("manifest", async || Ok("unused")),
    ///     async { publish.send(Err("transient")).unwrap() },
    /// );
    /// assert_eq!(first, Err("transient"));
    /// assert_eq!(second, Err("transient"));
    ///
    /// assert_eq!(group.work("manifest", async || Ok("v2")).await, Ok("v2"));
    /// # }
    /// ```
    pub async fn work<F>(&self, key: K, func: F) -> V
    where
        F: AsyncFnOnce() -> V,
    {
        match self
            .try_work(key, async || Ok::<V, Infallible>(func().await))
            .await
        {
            Ok(value) => value,
        }
    }

    /// Returns the shared computation's value for `key`.
    ///
    /// The value may be returned without cloning if no other caller still holds the entry.
    /// Writes made by the winning computation before it returns happen-before this call
    /// observes its result.
    ///
    /// Callers that join the same in-flight entry share its successful result. Once `func`
    /// completes successfully, the entry is removed so later calls can start new work.
    /// [`forget`](Self::forget) lets new calls start independently of an existing entry.
    ///
    /// # Errors
    ///
    /// Only the caller whose `func` returns an error receives it. Another caller waiting on the
    /// entry may run its own `func`. To share errors as well, use [`work`](Self::work) with
    /// `Result<T, E>` as the value.
    ///
    /// # Cancellation
    ///
    /// Joining an existing entry immediately drops the duplicate `key`. Dropping a waiting call
    /// does not interrupt the active computation. Dropping the call running `func` cancels that
    /// attempt without undoing its effects. Another caller on the entry may run its own `func`.
    /// If all callers drop while the computation is in flight, the group removes the abandoned
    /// entry and drops its stored `key`.
    ///
    /// # Panics
    ///
    /// A panic in `func` propagates to its caller without publishing a value. Another caller may
    /// retry the computation. If `V::clone` panics, the entry has already completed and other
    /// callers on that entry can still receive the value.
    ///
    /// # Deadlocks
    ///
    /// The computation must not await `work` or `try_work` for an equivalent key on
    /// the same current entry, because it would wait for its own result. Other keys are
    /// independent.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::singleflight::Group;
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let group = Group::new();
    /// let (finish, result) = oneshot::channel();
    ///
    /// // Let the second call join before the first returns an error.
    /// let (first, second, ()) = tokio::join!(
    ///     biased;
    ///     group.try_work("manifest", async || result.await.unwrap()),
    ///     group.try_work("manifest", async || Ok::<_, &str>("recovered")),
    ///     async { finish.send(Err("transient")).unwrap() },
    /// );
    /// assert_eq!(first, Err("transient"));
    /// assert_eq!(second, Ok("recovered"));
    /// # }
    /// ```
    pub async fn try_work<E, F>(&self, key: K, func: F) -> Result<V, E>
    where
        F: AsyncFnOnce() -> Result<V, E>,
    {
        let guard = self.table.get_or_insert(key);
        guard
            .entry()
            .cell
            .get_or_try_init(async || {
                let result = func().await?;
                self.table.remove_if_current(guard.entry());
                Ok(result)
            })
            .await?;

        Ok(guard
            .into_entry()
            .into_value()
            .expect("completed singleflight entry must contain a value"))
    }
}
