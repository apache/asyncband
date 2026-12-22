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
// https://github.com/tokio-rs/tokio/blob/bb9d57017e100985f86d8ca41ac105ee9140423e/tokio/src/sync/rwlock/read_guard.rs

use std::fmt;
use std::ops::Deref;
use std::ptr::NonNull;

use crate::rwlock::MappedRwLockReadGuard;
use crate::rwlock::RwLock;
use crate::rwlock::access::ReadAccess;

impl<T: ?Sized> RwLock<T> {
    /// Waits for a reader slot and returns a guard borrowing this lock.
    ///
    /// An earlier queued writer must finish first. See the [module documentation](crate::rwlock)
    /// for queue ordering.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future has no effect. Dropping a pending future removes the request and
    /// releases any reader slot already assigned to it. Retrying joins the back of the queue.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this method while holding a read guard for the same lock can deadlock if a writer
    /// is queued ahead or the reader limit is one. Holding a write guard for the same lock while
    /// awaiting this method deadlocks.
    pub async fn read(&self) -> RwLockReadGuard<'_, T> {
        RwLockReadGuard {
            access: ReadAccess::acquire(self).await,
        }
    }

    /// Returns a read guard immediately, or `None` when a reader slot cannot be acquired.
    ///
    /// Readers cannot bypass an earlier queued writer.
    pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
        Some(RwLockReadGuard {
            access: ReadAccess::try_acquire(self)?,
        })
    }
}

/// Shared access to a locked value borrowed for the guard lifetime.
///
/// Created by [`RwLock::read`], [`RwLock::try_read`],
/// [`RwLockWriteGuard::downgrade`](crate::rwlock::RwLockWriteGuard::downgrade),
/// [`UpgradableRwLock::read`](crate::rwlock::UpgradableRwLock::read),
/// [`UpgradableRwLock::try_read`](crate::rwlock::UpgradableRwLock::try_read), and
/// [`RwLockUpgradableReadGuard::downgrade`](crate::rwlock::RwLockUpgradableReadGuard::downgrade).
/// Dropping the guard releases its access.
#[must_use = "dropping the guard releases its read access immediately"]
pub struct RwLockReadGuard<'a, T: ?Sized> {
    pub(crate) access: ReadAccess<&'a RwLock<T>>,
}

// SAFETY: Moving `RwLockReadGuard<'_, T>` to another thread only grants `&T` access and releases a
// read permit on drop without moving or dropping `T`, which is safe when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Send for RwLockReadGuard<'_, T> {}

// SAFETY: `&RwLockReadGuard<'_, T>` exposes only `&T` and provides no `&RwLock<T>` accessor, so
// sharing it across threads is safe when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Sync for RwLockReadGuard<'_, T> {}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for RwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<T: ?Sized> Deref for RwLockReadGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        // SAFETY: `access` holds a read permit on the lock, so no writer can reach the cell
        // while this guard lives.
        unsafe { &*self.access.owner().c.get() }
    }
}

impl<'a, T: ?Sized> RwLockReadGuard<'a, T> {
    /// Selects a component while retaining the same lock access.
    ///
    /// The closure runs while the original guard is held.
    /// Call this as `RwLockReadGuard::map(guard, f)` to avoid shadowing methods of the value.
    ///
    /// # Panics
    ///
    /// If `f` panics, unwinding drops the consumed guard and releases its lock access.
    pub fn map<U, F>(orig: Self, f: F) -> MappedRwLockReadGuard<'a, U>
    where
        F: FnOnce(&T) -> &U,
        U: ?Sized,
    {
        let d = NonNull::from(f(&*orig));
        MappedRwLockReadGuard::new(d, orig.access.into_state())
    }

    /// Attempts to select a component while retaining the same lock access.
    ///
    /// Call this as `RwLockReadGuard::filter_map(guard, f)`.
    ///
    /// # Errors
    ///
    /// Returns `Err(orig)` if `f` returns `None`. The original guard still holds its lock access;
    /// no unlock occurs on this path.
    ///
    /// # Panics
    ///
    /// If `f` panics, unwinding drops the consumed guard and releases its lock access.
    pub fn filter_map<U, F>(orig: Self, f: F) -> Result<MappedRwLockReadGuard<'a, U>, Self>
    where
        F: FnOnce(&T) -> Option<&U>,
        U: ?Sized,
    {
        match f(&*orig) {
            Some(d) => {
                let d = NonNull::from(d);
                Ok(MappedRwLockReadGuard::new(d, orig.access.into_state()))
            }
            None => Err(orig),
        }
    }
}
