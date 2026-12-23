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

// Portions of this file originated from Tokio 1.42.0's Semaphore and permit APIs.
// Copyright (c) Tokio Contributors
// The Tokio-derived portions remain licensed under the MIT License.
// Asyncband substantially changed the contract: it has no closed state or close errors, accepts
// usize permit counts without reserved flag bits, and adds direct drain and exact-reduction
// operations backed by Asyncband's own waiter queue.
// Upstream source:
// https://github.com/tokio-rs/tokio/blob/bb9d57017e100985f86d8ca41ac105ee9140423e/tokio/src/sync/semaphore.rs

//! Limit concurrent access with a set of permits.
//!
//! [`Semaphore::acquire`] waits for the requested permits, while [`Semaphore::try_acquire`]
//! returns immediately. Both return a guard on success. Dropping the guard releases its
//! permits automatically. Use [`Semaphore::release`] to add permits explicitly.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use asyncband::semaphore::Semaphore;
//!
//! let limits = Semaphore::new(4);
//! let batch = limits.acquire(3).await;
//! assert_eq!(limits.available_permits(), 1);
//!
//! assert!(limits.try_acquire(2).is_none());
//!
//! drop(batch);
//! assert_eq!(limits.available_permits(), 4);
//! # }
//! ```

use std::fmt;
use std::ptr;
use std::sync::Arc;

use crate::internal::semaphore;

/// Asynchronous counting semaphore that bounds concurrent access with permits.
///
/// See the [module level documentation](self) for more.
pub struct Semaphore {
    s: semaphore::Semaphore,
}

impl fmt::Debug for Semaphore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Semaphore")
            .field("available_permits", &self.available_permits())
            .finish_non_exhaustive()
    }
}

impl Semaphore {
    /// Creates a semaphore initialized with `permits` available permits.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let sem = Semaphore::new(5);
    /// assert_eq!(sem.available_permits(), 5);
    /// ```
    pub const fn new(permits: usize) -> Self {
        Self {
            s: semaphore::Semaphore::new(permits),
        }
    }

    /// Returns the number of permits available for immediate acquisition.
    ///
    /// This snapshot excludes permits held by guards or assigned to pending requests.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let sem = Semaphore::new(2);
    /// assert_eq!(sem.available_permits(), 2);
    ///
    /// let permit = sem.try_acquire(1).unwrap();
    /// assert_eq!(sem.available_permits(), 1);
    /// ```
    pub fn available_permits(&self) -> usize {
        self.s.available_permits()
    }

    /// Atomically removes at most `up_to` available permits and returns the number removed.
    ///
    /// Draining leaves any deficit from [`reduce_permits`](Self::reduce_permits) unchanged
    /// and never consumes future releases.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let sem = Semaphore::new(4);
    /// let held = sem.try_acquire(2).unwrap();
    ///
    /// assert_eq!(sem.drain_permits(1), 1);
    /// assert_eq!(sem.available_permits(), 1);
    /// assert_eq!(sem.drain_permits(3), 1);
    /// assert_eq!(sem.available_permits(), 0);
    ///
    /// drop(held);
    /// assert_eq!(sem.available_permits(), 2);
    /// ```
    #[must_use = "`drain_permits` may drain fewer permits than requested"]
    pub fn drain_permits(&self, up_to: usize) -> usize {
        self.s.drain_permits(up_to)
    }

    /// Removes exactly `n` permits without waiting.
    ///
    /// If fewer than `n` permits are available, future releases repay the deficit before
    /// queued requests receive more permits. Guards and pending requests keep any permits
    /// already assigned to them.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let sem = Semaphore::new(1);
    /// sem.reduce_permits(3); // Consumes 1 available permit and records a deficit of 2.
    /// assert_eq!(sem.available_permits(), 0);
    ///
    /// sem.release(2); // Repays the deficit, so neither permit becomes available.
    /// assert_eq!(sem.available_permits(), 0);
    ///
    /// sem.release(1); // With the deficit repaid, this permit becomes available.
    /// assert_eq!(sem.available_permits(), 1);
    /// ```
    pub fn reduce_permits(&self, n: usize) {
        self.s.reduce_permits(n);
    }

    /// Adds `permits` to the semaphore.
    ///
    /// Released permits first repay any deficit from [`reduce_permits`](Self::reduce_permits).
    /// The semaphore then assigns permits to queued requests in order. Only the remainder
    /// increases [`available_permits`](Self::available_permits).
    ///
    /// # Panics
    ///
    /// Panics if this release would make more than `usize::MAX` permits available.
    ///
    /// Dropping a guard or cancelling an acquisition can also panic if returning
    /// its permits would exceed this limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let sem = Semaphore::new(0);
    /// sem.release(2);
    /// assert_eq!(sem.available_permits(), 2);
    /// ```
    pub fn release(&self, permits: usize) {
        self.s.release(permits);
    }

    /// Tries to acquire `permits` without waiting, returning a borrowed guard on success.
    ///
    /// If too few permits are available, returns [`None`] without taking any.
    /// The [`SemaphorePermit`] borrows this semaphore and returns its permits on drop unless
    /// [`SemaphorePermit::forget`] consumes it first.
    ///
    /// Requesting `0` permits succeeds immediately, even with queued requests or outstanding debt
    /// from [`reduce_permits`](Self::reduce_permits).
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Semaphore::new(3);
    ///
    /// let first = quota.try_acquire(2).unwrap();
    /// assert_eq!(quota.available_permits(), 1);
    /// assert!(quota.try_acquire(2).is_none());
    ///
    /// drop(first);
    /// assert_eq!(quota.available_permits(), 3);
    /// ```
    pub fn try_acquire(&self, permits: usize) -> Option<SemaphorePermit<'_>> {
        if self.s.try_acquire(permits) {
            Some(SemaphorePermit { sem: self, permits })
        } else {
            None
        }
    }

    /// Waits for `permits` and returns a borrowed [`SemaphorePermit`].
    ///
    /// The semaphore assigns permits in queue order. A request can hold some permits while
    /// waiting for the rest, delaying smaller requests behind it.
    /// Dropping the guard returns its permits unless you call [`SemaphorePermit::forget`].
    ///
    /// Requesting `0` permits succeeds immediately, even with queued requests or outstanding debt
    /// from [`reduce_permits`](Self::reduce_permits).
    ///
    /// # Cancellation
    ///
    /// Queuing begins on the first poll. Dropping an unpolled future has no effect on the
    /// semaphore.
    /// Dropping a pending future removes the request and returns any permits already assigned to
    /// it. Retrying joins the back of the queue.
    ///
    /// # Panics
    ///
    /// Cancellation can panic if it would make more than `usize::MAX` permits available.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(2));
    /// let worker_quota = quota.clone();
    ///
    /// let task = tokio::spawn(async move {
    ///     let _lease = worker_quota.acquire(1).await;
    ///     42
    /// });
    ///
    /// let lease = quota.acquire(1).await;
    /// assert_eq!(lease.permits(), 1);
    /// drop(lease);
    ///
    /// assert_eq!(task.await.unwrap(), 42);
    /// # }
    /// ```
    pub async fn acquire(&self, permits: usize) -> SemaphorePermit<'_> {
        self.s.acquire(permits).await;
        SemaphorePermit { sem: self, permits }
    }

    /// Tries to acquire `permits` without waiting, returning an owned guard on success.
    ///
    /// If too few permits are available, returns [`None`] without taking any or cloning this
    /// [`Arc`]. On success, the [`OwnedSemaphorePermit`] holds a clone of the `Arc` and returns
    /// its permits on drop unless [`OwnedSemaphorePermit::forget`] consumes it first.
    ///
    /// Requesting `0` permits succeeds immediately, even with queued requests or outstanding debt
    /// from [`reduce_permits`](Self::reduce_permits).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(4));
    ///
    /// let lease = quota.try_acquire_owned(3).unwrap();
    /// assert_eq!(quota.available_permits(), 1);
    /// assert!(quota.try_acquire_owned(2).is_none());
    ///
    /// drop(lease);
    /// assert_eq!(quota.available_permits(), 4);
    /// ```
    pub fn try_acquire_owned(self: &Arc<Self>, permits: usize) -> Option<OwnedSemaphorePermit> {
        if self.s.try_acquire(permits) {
            Some(OwnedSemaphorePermit {
                sem: Arc::clone(self),
                permits,
            })
        } else {
            None
        }
    }

    /// Waits for `permits` and returns an [`OwnedSemaphorePermit`] that owns this [`Arc`].
    ///
    /// This method shares a queue with [`acquire`](Self::acquire). Dropping the guard returns
    /// its permits unless you call [`OwnedSemaphorePermit::forget`].
    ///
    /// Requesting `0` permits succeeds immediately, even with queued requests or outstanding debt
    /// from [`reduce_permits`](Self::reduce_permits).
    ///
    /// # Cancellation
    ///
    /// Queuing begins on the first poll. Dropping an unpolled future has no effect on the
    /// semaphore. It still releases its owned [`Arc`].
    /// Dropping a pending future removes the request, returns any permits already assigned to
    /// it, and drops the future's `Arc`. Retrying joins the back of the queue.
    ///
    /// # Panics
    ///
    /// Cancellation can panic if it would make more than `usize::MAX` permits available.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(2));
    /// let mut workers = Vec::new();
    ///
    /// for job_id in 0..4usize {
    ///     let lease = quota.clone().acquire_owned(1).await;
    ///     workers.push(tokio::spawn(async move {
    ///         let _lease = lease;
    ///         job_id * 2
    ///     }));
    /// }
    ///
    /// let mut results = Vec::new();
    /// for worker in workers {
    ///     results.push(worker.await.unwrap());
    /// }
    /// assert_eq!(results, [0, 2, 4, 6]);
    /// # }
    /// ```
    pub async fn acquire_owned(self: Arc<Self>, permits: usize) -> OwnedSemaphorePermit {
        self.s.acquire(permits).await;
        OwnedSemaphorePermit { sem: self, permits }
    }
}

/// A guard that borrows a [`Semaphore`] and holds permits acquired from it.
///
/// Created by [`Semaphore::acquire`] and [`Semaphore::try_acquire`]. Dropping this guard returns
/// its permits to the semaphore unless you call [`forget`](Self::forget).
///
/// # Panics
///
/// Dropping this guard can panic if it would make more than `usize::MAX` permits available.
#[must_use = "permits are released immediately when dropped"]
pub struct SemaphorePermit<'a> {
    sem: &'a Semaphore,
    permits: usize,
}

impl fmt::Debug for SemaphorePermit<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SemaphorePermit")
            .field("permits", &self.permits)
            .finish_non_exhaustive()
    }
}

impl SemaphorePermit<'_> {
    /// Consumes this guard without returning its permits to the semaphore.
    ///
    /// Forgotten permits do not repay a deficit from [`Semaphore::reduce_permits`].
    /// Use [`Semaphore::release`] to add permits back later.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Semaphore::new(6);
    /// let held = quota.try_acquire(4).unwrap();
    /// held.forget();
    ///
    /// assert_eq!(quota.available_permits(), 2);
    /// quota.release(4);
    /// assert_eq!(quota.available_permits(), 6);
    /// ```
    pub fn forget(mut self) {
        self.permits = 0;
    }

    /// Moves all permits from `other` into this guard without returning them to the semaphore.
    ///
    /// # Panics
    ///
    /// Panics if the guards belong to different semaphores or their combined permit count
    /// exceeds `usize::MAX`. `self` keeps its permits and `other` is dropped during unwinding.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Semaphore::new(8);
    /// let mut combined = quota.try_acquire(2).unwrap();
    /// combined.merge(quota.try_acquire(3).unwrap());
    ///
    /// assert_eq!(combined.permits(), 5);
    /// assert_eq!(quota.available_permits(), 3);
    ///
    /// drop(combined);
    /// assert_eq!(quota.available_permits(), 8);
    /// ```
    #[track_caller]
    pub fn merge(&mut self, mut other: Self) {
        assert!(
            ptr::eq(self.sem, other.sem),
            "cannot merge permits from different semaphores"
        );
        self.permits = self
            .permits
            .checked_add(other.permits)
            .expect("merged permit count would overflow usize::MAX");
        other.permits = 0;
    }

    /// Moves `n` permits from this guard into a new borrowed guard.
    ///
    /// Returns [`None`] without changing this guard if it holds fewer than `n` permits.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Semaphore::new(5);
    /// let mut whole = quota.try_acquire(5).unwrap();
    /// let part = whole.split(2).unwrap();
    ///
    /// assert_eq!(whole.permits(), 3);
    /// assert_eq!(part.permits(), 2);
    /// assert!(whole.split(4).is_none());
    /// ```
    pub fn split(&mut self, n: usize) -> Option<Self> {
        if n > self.permits {
            return None;
        }

        self.permits -= n;

        Some(Self {
            sem: self.sem,
            permits: n,
        })
    }

    /// Returns how many permits this guard currently holds.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Semaphore::new(7);
    /// let guard = quota.try_acquire(4).unwrap();
    /// assert_eq!(guard.permits(), 4);
    /// ```
    pub const fn permits(&self) -> usize {
        self.permits
    }
}

impl Drop for SemaphorePermit<'_> {
    fn drop(&mut self) {
        self.sem.release(self.permits);
    }
}

/// A guard that holds permits and keeps the [`Semaphore`] alive through an [`Arc`].
///
/// Created by [`Semaphore::acquire_owned`] and [`Semaphore::try_acquire_owned`]. Dropping this
/// guard returns its permits to the semaphore unless you call [`forget`](Self::forget).
///
/// # Panics
///
/// Dropping this guard can panic if it would make more than `usize::MAX` permits available.
#[must_use = "permits are released immediately when dropped"]
pub struct OwnedSemaphorePermit {
    sem: Arc<Semaphore>,
    permits: usize,
}

impl fmt::Debug for OwnedSemaphorePermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedSemaphorePermit")
            .field("permits", &self.permits)
            .finish_non_exhaustive()
    }
}

impl OwnedSemaphorePermit {
    /// Consumes this guard and drops its [`Arc`] without returning its permits to the semaphore.
    ///
    /// Forgotten permits do not repay a deficit from [`Semaphore::reduce_permits`].
    /// Use [`Semaphore::release`] to add permits back later.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(6));
    /// let held = quota.try_acquire_owned(4).unwrap();
    /// held.forget();
    ///
    /// assert_eq!(quota.available_permits(), 2);
    /// quota.release(4);
    /// assert_eq!(quota.available_permits(), 6);
    /// ```
    pub fn forget(mut self) {
        self.permits = 0;
    }

    /// Moves all permits from `other` into this guard without returning them to the semaphore.
    ///
    /// # Panics
    ///
    /// Panics if the guards belong to different semaphores or their combined permit count
    /// exceeds `usize::MAX`. `self` keeps its permits and `other` is dropped during unwinding.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(8));
    /// let mut combined = quota.try_acquire_owned(2).unwrap();
    /// combined.merge(quota.try_acquire_owned(3).unwrap());
    ///
    /// assert_eq!(combined.permits(), 5);
    /// assert_eq!(quota.available_permits(), 3);
    ///
    /// drop(combined);
    /// assert_eq!(quota.available_permits(), 8);
    /// ```
    #[track_caller]
    pub fn merge(&mut self, mut other: Self) {
        assert!(
            Arc::ptr_eq(&self.sem, &other.sem),
            "cannot merge permits from different semaphores"
        );
        self.permits = self
            .permits
            .checked_add(other.permits)
            .expect("merged permit count would overflow usize::MAX");
        other.permits = 0;
    }

    /// Moves `n` permits into a new owned guard with a clone of this guard's [`Arc`].
    ///
    /// Returns [`None`] without changing this guard if it holds fewer than `n` permits.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(5));
    /// let mut whole = quota.try_acquire_owned(5).unwrap();
    /// let part = whole.split(2).unwrap();
    ///
    /// assert_eq!(whole.permits(), 3);
    /// assert_eq!(part.permits(), 2);
    /// assert!(whole.split(4).is_none());
    /// ```
    pub fn split(&mut self, n: usize) -> Option<Self> {
        if n > self.permits {
            return None;
        }

        self.permits -= n;

        Some(Self {
            sem: self.sem.clone(),
            permits: n,
        })
    }

    /// Returns how many permits this guard currently holds.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use asyncband::semaphore::Semaphore;
    ///
    /// let quota = Arc::new(Semaphore::new(7));
    /// let guard = quota.try_acquire_owned(4).unwrap();
    /// assert_eq!(guard.permits(), 4);
    /// ```
    pub const fn permits(&self) -> usize {
        self.permits
    }
}

impl Drop for OwnedSemaphorePermit {
    fn drop(&mut self) {
        self.sem.release(self.permits);
    }
}
