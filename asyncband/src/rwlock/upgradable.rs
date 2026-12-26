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

use std::fmt;
use std::mem;
use std::num::NonZeroUsize;
use std::ops::Deref;

use crate::rwlock::RwLock;
use crate::rwlock::RwLockReadGuard;
use crate::rwlock::RwLockWriteGuard;
use crate::rwlock::access::ReadAccess;
use crate::rwlock::access::Reservation;
use crate::rwlock::access::WriteAccess;
use crate::rwlock::write_guard;

/// Shared and exclusive access with a single reader that can reserve an atomic upgrade.
///
/// Ordinary readers and one upgradable reader may coexist, up to the configured reader limit.
/// Writers exclude all readers. An upgrade retains its reader slot until exclusive access is
/// granted, so no writer can modify the value between inspection and mutation. Panics do not
/// poison the lock. Ordinary read and write guards are the same types returned by [`RwLock`].
///
/// # Ordering
///
/// Writers and upgradable readers acquire a shared reservation in FIFO order, before requesting
/// reader slots. An upgradable reader retains this reservation until upgrade, downgrade, or drop.
/// A writer releases it once it has exclusive access. Thus a writer waiting behind an upgradable
/// reader cannot enter the reader-slot queue ahead of that reader's upgrade and deadlock it.
/// A writer already waiting for the reservation precedes a later upgradable acquisition.
///
/// Ordinary readers bypass the reservation. Reader slots are assigned in FIFO order: once a
/// writer or upgrade queues for them, later readers cannot pass it. Readers already queued before
/// an upgrade may finish first. With a reader limit of one, upgrading needs no additional reader
/// slots and completes immediately, even if readers are queued.
///
/// There is no single FIFO order across both queues. Readers may pass writers still waiting for
/// the reservation, including while an upgradable guard is held. Progress assumes holders release
/// their guards and granted futures are polled or cancelled; an indefinitely held upgradable guard
/// can indefinitely delay writers. Like [`RwLock`], recursive acquisition can deadlock: do not
/// retain another read guard while awaiting an upgrade, or await a writer while retaining the
/// upgradable guard. An ordinary read guard cannot be upgraded.
///
/// # Synchronization
///
/// Writes made under an exclusive guard happen-before subsequent successful read, upgradable-read,
/// or write acquisitions after that guard is dropped or downgraded. A successful upgrade also
/// synchronizes with the readers whose release allows it to complete. These guarantees apply to
/// both asynchronous and successful `try_` acquisitions; failed `try_` calls grant no access.
///
/// # Cancellation
///
/// Dropping a pending acquisition releases any reservation and assigned reader slots, losing its
/// queue position. [`upgrade`](RwLockUpgradableReadGuard::upgrade) consumes its guard; cancelling
/// that future releases the guard as well, including before its first poll.
///
/// # Examples
///
/// ```
/// use asyncband::rwlock::RwLockUpgradableReadGuard;
/// use asyncband::rwlock::UpgradableRwLock;
///
/// # #[tokio::main]
/// # async fn main() {
/// let routes = UpgradableRwLock::new(vec!["/health"]);
/// let snapshot = routes.upgradable_read().await;
/// let snapshot = if !snapshot.contains(&"/metrics") {
///     let mut edit = RwLockUpgradableReadGuard::upgrade(snapshot).await;
///     edit.push("/metrics");
///     edit.downgrade()
/// } else {
///     snapshot.downgrade()
/// };
/// assert_eq!(*snapshot, ["/health", "/metrics"]);
/// # }
/// ```
pub struct UpgradableRwLock<T: ?Sized> {
    // Every operation taking more than one data slot must first hold this reservation.
    // It is never exposed, nor is the inner lock, so writers cannot bypass it.
    reservation: Reservation,
    inner: RwLock<T>,
}

impl<T> UpgradableRwLock<T> {
    /// Wraps a value with a reader limit of `usize::MAX >> 1`.
    pub const fn new(value: T) -> Self {
        Self::with_max_readers(value, NonZeroUsize::new(usize::MAX >> 1).unwrap())
    }

    /// Wraps a value with an explicit nonzero limit on simultaneously held read guards.
    ///
    /// An upgradable or downgraded guard occupies one reader slot. Every `NonZeroUsize` is
    /// accepted.
    pub const fn with_max_readers(value: T, max_readers: NonZeroUsize) -> Self {
        Self {
            reservation: Reservation::new(),
            inner: RwLock::with_max_readers(value, max_readers),
        }
    }

    /// Unwraps the value by consuming its lock.
    pub fn into_inner(self) -> T {
        self.inner.into_inner()
    }
}

impl<T: ?Sized> UpgradableRwLock<T> {
    /// Borrows the value exclusively through an exclusive borrow of the lock itself.
    pub const fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut()
    }

    /// Waits for a reader slot, bypassing the reservation queue.
    ///
    /// Writers and upgrades already queued for reader slots must finish first.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future has no effect. Dropping a pending future removes the request and
    /// releases any reader slot already assigned to it. Retrying joins the back of the queue.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this method while holding a read guard for the same lock can deadlock if a writer
    /// or upgrade is queued ahead or the reader limit is one. Holding a write guard for the same
    /// lock while awaiting this method deadlocks.
    pub async fn read(&self) -> RwLockReadGuard<'_, T> {
        self.inner.read().await
    }

    /// Returns a read guard immediately, or `None` when a reader slot cannot be acquired.
    pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
        self.inner.try_read()
    }

    /// Waits for the reservation, then for exclusive access.
    ///
    /// See [ordering](Self#ordering) for how ordinary readers may pass this request.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future has no effect. Dropping a pending future removes the request and
    /// releases any reservation and any reader slots or exclusive access already granted to it.
    /// Retrying rejoins the back of the reservation queue.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this method while holding any read or write guard for the same lock deadlocks.
    pub async fn write(&self) -> RwLockWriteGuard<'_, T> {
        let reservation = ReadAccess::acquire(&self.reservation).await;
        let write = self.inner.write().await;
        drop(reservation);
        write
    }

    /// Returns a write guard immediately, or `None` when the reservation or exclusive access is
    /// unavailable. Failure retains neither a reservation nor a queue position.
    pub fn try_write(&self) -> Option<RwLockWriteGuard<'_, T>> {
        let reservation = ReadAccess::try_acquire(&self.reservation)?;
        let write = self.inner.try_write();
        drop(reservation);
        write
    }

    /// Waits for the reservation, then for one reader slot.
    ///
    /// The returned guard excludes other upgradable readers and reserves priority over later
    /// writers. Ordinary readers can coexist with it.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future has no effect. Dropping a pending future removes the request and
    /// releases any reservation and reader slot already assigned to it. Retrying rejoins the back
    /// of the reservation queue.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this method while holding an upgradable read or write guard for the same lock
    /// deadlocks. Holding an ordinary read guard can also deadlock if a writer or upgrade is ahead
    /// or the reader limit is one.
    pub async fn upgradable_read(&self) -> RwLockUpgradableReadGuard<'_, T> {
        let reservation = ReadAccess::acquire(&self.reservation).await;
        RwLockUpgradableReadGuard {
            access: ReadAccess::acquire(&self.inner).await,
            reservation,
        }
    }

    /// Returns an upgradable guard immediately, or `None` when the reservation or a reader slot
    /// is unavailable. Failure retains neither a reservation nor a queue position.
    pub fn try_upgradable_read(&self) -> Option<RwLockUpgradableReadGuard<'_, T>> {
        let reservation = ReadAccess::try_acquire(&self.reservation)?;
        Some(RwLockUpgradableReadGuard {
            access: ReadAccess::try_acquire(&self.inner)?,
            reservation,
        })
    }
}

impl<T> From<T> for UpgradableRwLock<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T: Default> Default for UpgradableRwLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for UpgradableRwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("UpgradableRwLock");
        match self.try_read() {
            Some(inner) => d.field("data", &&*inner),
            None => d.field("data", &format_args!("<locked>")),
        };
        d.finish()
    }
}

/// Shared access with the unique reservation to upgrade to exclusive access.
///
/// Created by [`UpgradableRwLock::upgradable_read`] and [`UpgradableRwLock::try_upgradable_read`].
/// Dropping the guard releases its reader slot and reservation. This guard cannot be mapped:
/// promotion always protects the original value.
#[must_use = "dropping the guard releases its read access and upgrade reservation immediately"]
pub struct RwLockUpgradableReadGuard<'a, T: ?Sized> {
    // Unlike an ordinary read guard, this token must retain T: Send + Sync for Send: moving the
    // guard to another thread also moves the ability to acquire mutable access by upgrading.
    access: ReadAccess<&'a RwLock<T>>,
    reservation: ReadAccess<&'a Reservation>,
}

// SAFETY: `&RwLockUpgradableReadGuard<'_, T>` exposes only `&T` and provides no `&RwLock<T>`
// accessor. Upgrading consumes the guard, so sharing it across threads is safe when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Sync for RwLockUpgradableReadGuard<'_, T> {}

impl<T: ?Sized> Deref for RwLockUpgradableReadGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: the token owns one reader slot, excluding writers for this borrow's lifetime.
        // Upgrade consumes the guard, so it cannot overlap a shared reference borrowed from it.
        unsafe { &*self.access.owner().c.get() }
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLockUpgradableReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for RwLockUpgradableReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<'a, T: ?Sized> RwLockUpgradableReadGuard<'a, T> {
    /// Waits for exclusive access without releasing the reader slot.
    ///
    /// The reservation prevents writers from queuing ahead of this upgrade. Ordinary readers
    /// already ahead in the reader-slot queue may finish first; later readers cannot pass it.
    ///
    /// # Cancellation
    ///
    /// This method consumes the guard. Dropping even an unpolled future releases the original
    /// reader slot and reservation. Dropping a pending future also removes the upgrade request and
    /// releases any additional reader slots already assigned to it. Retrying requires a new
    /// upgradable guard.
    ///
    /// # Deadlocks
    ///
    /// Awaiting an upgrade while holding another read guard for the same lock deadlocks.
    pub async fn upgrade(this: Self) -> RwLockWriteGuard<'a, T> {
        let lock = *this.access.owner();
        // Keep both RAII tokens alive across the await. The semaphore's acquisition future owns
        // additional permits until completion and returns them if cancelled, even after a grant.
        lock.state
            .semaphore()
            .acquire(lock.state.upgrade_permits())
            .await;
        this.into_write()
    }

    /// Converts immediately to exclusive access, or returns the unchanged guard on failure.
    ///
    /// With a reader limit of one, this always succeeds.
    ///
    /// # Errors
    ///
    /// Returns the original upgradable guard if exclusive access is unavailable. It retains its
    /// reader slot and reservation without taking additional reader slots or joining the queue.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::rwlock::RwLockUpgradableReadGuard;
    /// use asyncband::rwlock::UpgradableRwLock;
    ///
    /// let lock = UpgradableRwLock::new(1);
    /// let upgradable = lock.try_upgradable_read().unwrap();
    /// let reader = lock.try_read().unwrap();
    /// let upgradable = RwLockUpgradableReadGuard::try_upgrade(upgradable).unwrap_err();
    /// drop(reader);
    /// let mut writer = RwLockUpgradableReadGuard::try_upgrade(upgradable).unwrap();
    /// *writer += 1;
    /// ```
    pub fn try_upgrade(this: Self) -> Result<RwLockWriteGuard<'a, T>, Self> {
        let lock = *this.access.owner();
        if lock
            .state
            .semaphore()
            .try_acquire(lock.state.upgrade_permits())
        {
            Ok(this.into_write())
        } else {
            Err(this)
        }
    }

    /// Releases the upgrade reservation while retaining an ordinary reader slot.
    ///
    /// There is no unlocked interval. A queued writer may prevent new readers from joining, but
    /// cannot modify the value until the returned guard is dropped.
    pub fn downgrade(self) -> RwLockReadGuard<'a, T> {
        let Self {
            access,
            reservation,
        } = self;
        let read = RwLockReadGuard { access };
        drop(reservation);
        read
    }

    // Called only after acquiring all remaining reader slots so that `lock` holds `writer_permits`
    // in total. No await or callback occurs during the transfer.
    fn into_write(self) -> RwLockWriteGuard<'a, T> {
        let Self {
            access,
            reservation,
        } = self;
        let lock = *access.owner();
        mem::forget(access);
        let write = write_guard::from_access(WriteAccess::new(lock));
        drop(reservation);
        write
    }
}

#[cfg(doctest)]
mod compile_fail_tests {
    /// ```compile_fail
    /// use asyncband::rwlock::RwLockUpgradableReadGuard;
    ///
    /// fn shorten<'lock, 'short: 'lock>(
    ///     guard: RwLockUpgradableReadGuard<'lock, &'static str>,
    /// ) -> RwLockUpgradableReadGuard<'lock, &'short str> {
    ///     guard
    /// }
    /// ```
    struct UpgradableGuardIsInvariant;

    /// ```compile_fail
    /// use std::sync::MutexGuard;
    /// use asyncband::rwlock::RwLockUpgradableReadGuard;
    ///
    /// fn assert_send<T: Send>() {}
    /// // MutexGuard is Sync but not Send: promotion could move its value on another thread.
    /// assert_send::<RwLockUpgradableReadGuard<'_, MutexGuard<'static, ()>>>();
    /// ```
    struct UpgradableGuardRequiresSend;

    /// ```compile_fail
    /// use std::cell::Cell;
    /// use asyncband::rwlock::RwLockUpgradableReadGuard;
    ///
    /// fn assert_send<T: Send>() {}
    /// assert_send::<RwLockUpgradableReadGuard<'_, Cell<u8>>>();
    /// ```
    struct UpgradableGuardRequiresSync;

    /// ```compile_fail,E0277
    /// use std::cell::Cell;
    /// use asyncband::rwlock::RwLockUpgradableReadGuard;
    ///
    /// fn assert_sync<T: Sync>() {}
    /// assert_sync::<RwLockUpgradableReadGuard<'_, Cell<u8>>>();
    /// ```
    struct SharingUpgradableGuardRequiresSyncValue;

    /// ```compile_fail,E0505
    /// use asyncband::rwlock::RwLockUpgradableReadGuard;
    /// use asyncband::rwlock::UpgradableRwLock;
    ///
    /// let lock = UpgradableRwLock::new(0);
    /// let guard = lock.try_upgradable_read().unwrap();
    /// let borrowed = &*guard;
    /// let mut writer = RwLockUpgradableReadGuard::try_upgrade(guard).unwrap();
    /// *writer = 1;
    /// assert_eq!(*borrowed, 0);
    /// ```
    struct UpgradeExcludesOutstandingBorrows;
}
