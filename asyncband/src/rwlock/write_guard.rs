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
// https://github.com/tokio-rs/tokio/blob/bb9d57017e100985f86d8ca41ac105ee9140423e/tokio/src/sync/rwlock/write_guard.rs

use std::fmt;
use std::ops::Deref;
use std::ops::DerefMut;
use std::ptr::NonNull;

use crate::rwlock::MappedRwLockWriteGuard;
use crate::rwlock::RwLock;
use crate::rwlock::RwLockReadGuard;
use crate::rwlock::access::WriteAccess;

/// Transfers an already acquired exclusive access token into a borrowed write guard.
pub fn from_access<T: ?Sized>(access: WriteAccess<&RwLock<T>>) -> RwLockWriteGuard<'_, T> {
    RwLockWriteGuard { access }
}

impl<T: ?Sized> RwLock<T> {
    /// Waits for exclusive access and returns a guard borrowing this lock.
    ///
    /// See the [module documentation](crate::rwlock) for queue ordering.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future has no effect. Dropping a pending future removes the request and
    /// releases any reader slots or exclusive access already granted to it. Retrying joins the back
    /// of the queue.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this method while holding any read or write guard for the same lock deadlocks.
    pub async fn write(&self) -> RwLockWriteGuard<'_, T> {
        let access = WriteAccess::acquire(self).await;
        RwLockWriteGuard { access }
    }

    /// Returns a write guard immediately, or `None` when exclusive access is unavailable.
    pub fn try_write(&self) -> Option<RwLockWriteGuard<'_, T>> {
        let access = WriteAccess::try_acquire(self)?;
        Some(RwLockWriteGuard { access })
    }
}

/// Exclusive access to a locked value borrowed for the guard lifetime.
///
/// Created by [`RwLock::write`], [`RwLock::try_write`],
/// [`UpgradableRwLock::write`](crate::rwlock::UpgradableRwLock::write),
/// [`UpgradableRwLock::try_write`](crate::rwlock::UpgradableRwLock::try_write),
/// [`RwLockUpgradableReadGuard::upgrade`](crate::rwlock::RwLockUpgradableReadGuard::upgrade), and
/// [`RwLockUpgradableReadGuard::try_upgrade`](crate::rwlock::RwLockUpgradableReadGuard::try_upgrade).
/// Dropping the guard releases its access.
#[must_use = "dropping the guard releases its write access immediately"]
pub struct RwLockWriteGuard<'a, T: ?Sized> {
    access: WriteAccess<&'a RwLock<T>>,
}

// SAFETY: `&RwLockWriteGuard<'_, T>` exposes only `&T` and provides no `&RwLock<T>` accessor, so
// sharing it across threads is safe when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Sync for RwLockWriteGuard<'_, T> {}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLockWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for RwLockWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<T: ?Sized> Deref for RwLockWriteGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        // SAFETY: `access` holds the write permit on the lock, so this guard is the only path to
        // the cell while it lives.
        unsafe { &*self.access.owner().c.get() }
    }
}

impl<T: ?Sized> DerefMut for RwLockWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: `access` holds the write permit on the lock, so this guard is the only path to
        // the cell while it lives.
        unsafe { &mut *self.access.owner().c.get() }
    }
}

impl<'a, T: ?Sized> RwLockWriteGuard<'a, T> {
    /// Selects a component while retaining the same lock access.
    ///
    /// The closure runs while the original guard is held.
    /// Call this as `RwLockWriteGuard::map(guard, f)` to avoid shadowing methods of the
    /// value.
    ///
    /// # Panics
    ///
    /// If `f` panics, unwinding drops the consumed guard and releases its lock access. Changes
    /// already made through the guard are not rolled back.
    pub fn map<U, F>(mut orig: Self, f: F) -> MappedRwLockWriteGuard<'a, U>
    where
        F: FnOnce(&mut T) -> &mut U,
        U: ?Sized,
    {
        let d = NonNull::from(f(&mut *orig));
        MappedRwLockWriteGuard::new(d, orig.access.into_state())
    }

    /// Attempts to select a component while retaining the same lock access.
    ///
    /// Call this as `RwLockWriteGuard::filter_map(guard, f)`.
    ///
    /// # Errors
    ///
    /// Returns `Err(orig)` if `f` returns `None`. The original guard still holds its lock access;
    /// no unlock occurs on this path.
    ///
    /// # Panics
    ///
    /// If `f` panics, unwinding drops the consumed guard and releases its lock access. Changes
    /// already made through the guard are not rolled back.
    pub fn filter_map<U, F>(mut orig: Self, f: F) -> Result<MappedRwLockWriteGuard<'a, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
        U: ?Sized,
    {
        match f(&mut *orig) {
            Some(d) => {
                let d = NonNull::from(d);
                Ok(MappedRwLockWriteGuard::new(d, orig.access.into_state()))
            }
            None => Err(orig),
        }
    }

    /// Retains shared access while releasing exclusive access.
    ///
    /// There is no unlocked interval in which another writer can modify the value. Queued
    /// requests retain their order, so a waiting writer can prevent later readers from joining.
    ///
    /// To keep shared access to a component, call this before [`RwLockReadGuard::map`] or
    /// [`RwLockReadGuard::filter_map`]. Mapped write guards cannot be downgraded.
    pub fn downgrade(self) -> RwLockReadGuard<'a, T> {
        RwLockReadGuard {
            access: self.access.downgrade(),
        }
    }
}
