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

// Portions of the guard API originated from Tokio 1.42.0's RwLock implementation.
// Copyright (c) Tokio Contributors
// The Tokio-derived portions remain licensed under the MIT License.
// Asyncband rewrote the guard lifecycle around private access tokens; see LICENSE.
// Upstream source:
// https://github.com/tokio-rs/tokio/blob/bb9d57017e100985f86d8ca41ac105ee9140423e/tokio/src/sync/rwlock/owned_read_guard.rs

use std::fmt;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::rwlock::OwnedMappedRwLockReadGuard;
use crate::rwlock::RwLock;
use crate::rwlock::access::ReadAccess;

impl<T: ?Sized> RwLock<T> {
    /// Waits for a reader slot and returns a guard retaining this `Arc`.
    ///
    /// Ordering follows [`Self::read`]. The guard keeps the lock alive without borrowing the
    /// caller's `Arc`.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future leaves the lock unchanged. Dropping a pending future removes the
    /// request and releases any reader slot already assigned to it. In either case, the future
    /// releases its owned [`Arc`]. Retrying joins the back of the queue.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this method while holding a read guard for the same lock can deadlock if a writer
    /// is queued ahead or the reader limit is one. Holding a write guard for the same lock while
    /// awaiting this method deadlocks.
    pub async fn read_owned(self: Arc<Self>) -> OwnedRwLockReadGuard<T> {
        OwnedRwLockReadGuard {
            access: ReadAccess::acquire(self).await,
        }
    }

    /// Returns an owned read guard immediately, or `None` when no reader slot is available.
    ///
    /// Only a successful acquisition clones this `Arc`.
    pub fn try_read_owned(self: &Arc<Self>) -> Option<OwnedRwLockReadGuard<T>> {
        Some(OwnedRwLockReadGuard {
            access: ReadAccess::try_acquire_owned(self)?,
        })
    }
}

/// Shared access to a locked value kept alive by an `Arc`.
///
/// Created by [`RwLock::read_owned`], [`RwLock::try_read_owned`], and
/// [`OwnedRwLockWriteGuard::downgrade`](crate::rwlock::OwnedRwLockWriteGuard::downgrade). Dropping
/// the guard releases its access.
#[must_use = "dropping the guard releases its read access immediately"]
pub struct OwnedRwLockReadGuard<T: ?Sized> {
    pub(crate) access: ReadAccess<Arc<RwLock<T>>>,
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for OwnedRwLockReadGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for OwnedRwLockReadGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<T: ?Sized> Deref for OwnedRwLockReadGuard<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        // SAFETY: `access` holds a read permit on the lock, so no writer can reach the cell
        // while this guard lives.
        unsafe { &*self.access.owner().c.get() }
    }
}

impl<T: ?Sized> OwnedRwLockReadGuard<T> {
    /// Selects a component while retaining the same lock access.
    ///
    /// The closure runs while the original guard is held.
    /// Call this as `OwnedRwLockReadGuard::map(guard, f)` to avoid shadowing methods of the
    /// value.
    ///
    /// # Panics
    ///
    /// If `f` panics, unwinding drops the consumed guard and releases its lock access.
    pub fn map<U, F>(orig: Self, f: F) -> OwnedMappedRwLockReadGuard<T, U>
    where
        F: FnOnce(&T) -> &U,
        U: ?Sized,
    {
        let d = NonNull::from(f(&*orig));
        OwnedMappedRwLockReadGuard::new(d, orig.access)
    }

    /// Attempts to select a component while retaining the same lock access.
    ///
    /// Call this as `OwnedRwLockReadGuard::filter_map(guard, f)`.
    ///
    /// # Errors
    ///
    /// Returns `Err(orig)` if `f` returns `None`. The original guard still holds its lock access;
    /// no unlock occurs on this path.
    ///
    /// # Panics
    ///
    /// If `f` panics, unwinding drops the consumed guard and releases its lock access.
    pub fn filter_map<U, F>(orig: Self, f: F) -> Result<OwnedMappedRwLockReadGuard<T, U>, Self>
    where
        F: FnOnce(&T) -> Option<&U>,
        U: ?Sized,
    {
        match f(&*orig) {
            Some(d) => {
                let d = NonNull::from(d);
                Ok(OwnedMappedRwLockReadGuard::new(d, orig.access))
            }
            None => Err(orig),
        }
    }
}
