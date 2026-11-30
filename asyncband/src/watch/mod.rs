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

//! A channel that retains and distributes the latest state.
//!
//! Every receiver independently tracks whether it has observed the current value. Intermediate
//! updates may be coalesced, so a slow receiver observes the latest state rather than every update.
//! The receiver returned by [`channel`] considers the initial value observed, as does a receiver
//! created by [`Sender::subscribe`]. Cloning a receiver preserves the source receiver's observed
//! version and then tracks future observations independently.
//!
//! [`Receiver::get`] returns a clone of the current value without marking its version observed.
//! [`Receiver::recv`] waits for an unseen version, then returns an owning clone and marks that
//! version observed. Callers can use an [`Arc`] as the watched value when cloning the underlying
//! state would be expensive.
//!
//! # Publication model
//!
//! Both [`Sender`] and [`Receiver`] are cloneable. Successful publications from every sender are
//! serialized into one channel-wide order, and the last publication in that order becomes the
//! current state. The order of concurrent calls is unspecified, so callers that need semantic
//! writer priority or ordering should coordinate before publishing.
//!
//! This makes a watch channel a last-publication-wins state register, not an event log. A receiver
//! may coalesce any number of intermediate publications and only observe the latest state. Use a
//! queue or broadcast channel when every update must be processed.
//!
//! If all senders are dropped after publishing a final unseen value, each receiver can still
//! observe that value once before [`RecvError::Disconnected`] is reported.
//!
//! # Thread safety
//!
//! [`Sender`] and [`Receiver`] are `Send` and `Sync` only when `T: Send + Sync`, matching the
//! other shared-read primitives.
//!
//! # Examples
//!
//! ```
//! use asyncband::watch;
//!
//! # #[tokio::main]
//! # async fn main() {
//! let (tx, mut rx) = watch::channel(0);
//! tx.send(1).unwrap();
//! tx.send(2).unwrap();
//!
//! assert_eq!(rx.recv().await.unwrap(), 2);
//! assert_eq!(rx.has_changed(), Ok(false));
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem;
use std::pin::Pin;
use std::process;
use std::sync::Arc;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::mutex::Mutex;
use crate::internal::waker_batch::WakerBatch;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

mod error;
pub use self::error::RecvError;
pub use self::error::SendError;

#[cfg(test)]
mod tests;

/// Creates a watch channel with an initial value.
///
/// The receiver returned by this function considers the initial value already observed.
///
/// # Examples
///
/// ```
/// use asyncband::watch;
///
/// let (_tx, rx) = watch::channel("ready");
/// assert_eq!(rx.get(), "ready");
/// ```
pub fn channel<T>(initial: T) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        version: Version::new(0),
        closed: AtomicBool::new(false),
        senders: AtomicUsize::new(1),
        receivers: AtomicUsize::new(1),
        waiters: Mutex::new(WakerSet::new()),
        slot: Mutex::new(Slot {
            value: initial,
            version: 0,
        }),
        thread_safety: PhantomData,
    });
    let sender = Sender {
        shared: shared.clone(),
    };
    let receiver = Receiver { shared, seen: 0 };
    (sender, receiver)
}

#[cfg(target_has_atomic = "64")]
struct Version(AtomicU64);

#[cfg(target_has_atomic = "64")]
impl Version {
    const fn new(initial: u64) -> Self {
        Self(AtomicU64::new(initial))
    }

    #[inline]
    fn load(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    #[inline]
    fn store(&self, version: u64) {
        self.0.store(version, Ordering::Release);
    }
}

#[cfg(not(target_has_atomic = "64"))]
struct Version(Mutex<u64>);

#[cfg(not(target_has_atomic = "64"))]
impl Version {
    const fn new(initial: u64) -> Self {
        Self(Mutex::new(initial))
    }

    #[inline]
    fn load(&self) -> u64 {
        *self.0.lock()
    }

    #[inline]
    fn store(&self, version: u64) {
        *self.0.lock() = version;
    }
}

struct Shared<T> {
    version: Version,
    closed: AtomicBool,
    senders: AtomicUsize,
    receivers: AtomicUsize,
    waiters: Mutex<WakerSet>,
    slot: Mutex<Slot<T>>,
    // Require `T: Send + Sync` for cross-thread endpoints, matching the shared-read primitives;
    // the exclusive slot mutex alone would make `Shared` `Sync` for any `T: Send`. Test builds do
    // not report the unread field, so `expect` would be unfulfilled there.
    #[allow(dead_code)]
    thread_safety: PhantomData<std::sync::RwLock<T>>,
}

struct Slot<T> {
    value: T,
    version: u64,
}

impl<T> Shared<T> {
    #[inline]
    fn add_sender(&self) {
        if self.senders.fetch_add(1, Ordering::Relaxed) >= isize::MAX as usize {
            process::abort();
        }
    }

    #[inline]
    fn add_receiver(&self) {
        if self.receivers.fetch_add(1, Ordering::Relaxed) >= isize::MAX as usize {
            process::abort();
        }
    }

    #[inline]
    fn change_since(&self, seen: u64) -> Poll<Result<u64, RecvError>> {
        let version = self.version.load();
        if version != seen {
            return Poll::Ready(Ok(version));
        }
        if self.closed.load(Ordering::Acquire) {
            // Re-check `version` after acquiring `closed` so a final update published right before
            // the last sender dropped is reported before disconnection.
            let version = self.version.load();
            if version != seen {
                return Poll::Ready(Ok(version));
            }
            return Poll::Ready(Err(RecvError::Disconnected));
        }
        Poll::Pending
    }

    // Leave the old value with the caller so it can be dropped after unlocking. Borrowing the
    // input also keeps its destructor outside the lock if the version counter overflows.
    fn publish_and_wake(&self, mut slot: MutexGuard<'_, Slot<T>>, value: &mut T) {
        let next_version = slot
            .version
            .checked_add(1)
            .expect("watch channel version counter overflowed");
        slot.version = next_version;
        mem::swap(&mut slot.value, value);

        let mut waiters = self.waiters.lock();
        if waiters.is_empty() {
            self.version.store(next_version);
            return;
        }

        let mut wakers = WakerBatch::new();
        // Detach registrations before publishing the new version to lock-free observers.
        waiters.drain_into(&mut wakers);
        self.version.store(next_version);
        drop(waiters);
        drop(slot);
        wakers.wake_all();
    }

    #[cold]
    fn close(&self) {
        let wakers = {
            let mut waiters = self.waiters.lock();
            // Detach registrations before publishing `closed` to lock-free observers.
            let wakers = mem::take(&mut *waiters);
            self.closed.store(true, Ordering::Release);
            wakers
        };
        wakers.wake_all();
    }

    fn wait_for_change(&self, seen: u64) -> Change<'_, T> {
        Change {
            shared: self,
            seen,
            token: None,
        }
    }

    fn register_change(
        &self,
        seen: u64,
        token: &mut Option<WakerToken>,
        waker: &Waker,
    ) -> Poll<Result<u64, RecvError>> {
        let mut waiters = self.waiters.lock();
        if let Poll::Ready(result) = self.change_since(seen) {
            // Publication and the final sender drop both detach registrations under this lock.
            *token = None;
            return Poll::Ready(result);
        }
        let retired_waker = waiters.register(token, waker);
        drop(waiters);
        drop(retired_waker);
        Poll::Pending
    }

    fn unregister_change(&self, seen: u64, token: &mut Option<WakerToken>) {
        let mut waiters = self.waiters.lock();
        if self.change_since(seen).is_ready() {
            // A publication or terminal sender drop already detached this registration.
            return;
        }
        let waker = waiters.unregister(token);
        drop(waiters);
        drop(waker);
    }
}

/// The sending side of a watch channel.
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Sender<T> {
    #[inline]
    fn clone(&self) -> Self {
        self.shared.add_sender();
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        let previous = self.shared.senders.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(
            previous > 0,
            "a live watch sender must own one sender count"
        );
        if previous == 1 {
            self.shared.close();
        }
    }
}

impl<T> Sender<T> {
    /// Publishes `value` as the new current value and notifies receivers.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing `value` if no receivers remain. The retained value is
    /// unchanged on error.
    ///
    /// # Panics
    ///
    /// Panics if the channel has already published `u64::MAX` updates.
    pub fn send(&self, mut value: T) -> Result<(), SendError<T>> {
        let slot = self.shared.slot.lock();
        if self.shared.receivers.load(Ordering::Acquire) == 0 {
            drop(slot);
            return Err(SendError::new(value));
        }
        self.shared.publish_and_wake(slot, &mut value);
        Ok(())
    }

    /// Publishes a new current value and returns the previous value.
    ///
    /// Unlike [`Sender::send`], this method updates the retained value even when no receivers
    /// exist. Every call creates a new version and notifies all current receivers.
    ///
    /// # Panics
    ///
    /// Panics if the channel has already published `u64::MAX` updates.
    pub fn send_replace(&self, mut value: T) -> T {
        let slot = self.shared.slot.lock();
        self.shared.publish_and_wake(slot, &mut value);
        value
    }

    /// Creates a receiver that considers the current value already observed.
    #[must_use = "the receiver is dropped immediately if it is not retained"]
    pub fn subscribe(&self) -> Receiver<T> {
        let seen = {
            let slot = self.shared.slot.lock();
            self.shared.add_receiver();
            slot.version
        };
        Receiver {
            shared: self.shared.clone(),
            seen,
        }
    }
}

/// A receiver for a watch channel.
///
/// Each receiver independently tracks the latest version it has observed.
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
    seen: u64,
}

impl<T> Clone for Receiver<T> {
    #[inline]
    fn clone(&self) -> Self {
        self.shared.add_receiver();
        Self {
            shared: self.shared.clone(),
            seen: self.seen,
        }
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

impl<T> Drop for Receiver<T> {
    #[inline]
    fn drop(&mut self) {
        let previous = self.shared.receivers.fetch_sub(1, Ordering::Release);
        debug_assert!(
            previous > 0,
            "a live watch receiver must own one receiver count"
        );
    }
}

impl<T> Receiver<T> {
    /// Returns a clone of the current value without marking its version observed.
    ///
    /// Use `T = `[`Arc`]`<U>` when the underlying state is expensive to clone.
    ///
    /// # Deadlocks
    ///
    /// The clone is created while publication is locked. The clone implementation must not reenter
    /// this channel.
    pub fn get(&self) -> T
    where
        T: Clone,
    {
        self.shared.slot.lock().value.clone()
    }

    /// Returns whether a version newer than the last observed version exists.
    ///
    /// An unseen final version returns `Ok(true)` even after all senders have been dropped.
    /// `Ok(false)` is a snapshot: a sender may publish a new version immediately afterward.
    /// This call does not mark a version observed.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] when all senders have been dropped and no unseen
    /// version remains.
    pub fn has_changed(&self) -> Result<bool, RecvError> {
        match self.shared.change_since(self.seen) {
            Poll::Ready(result) => result.map(|_| true),
            Poll::Pending => Ok(false),
        }
    }

    /// Waits for a newer version and marks it observed.
    ///
    /// Intermediate updates may be coalesced. An unseen final version remains available after all
    /// senders have been dropped. Use [`recv`](Self::recv) when the value is needed.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] when all senders have been dropped and no unseen
    /// version remains.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future leaves the observed version unchanged. A later call can still
    /// observe the latest unseen version.
    pub async fn changed(&mut self) -> Result<(), RecvError> {
        self.seen = self.shared.wait_for_change(self.seen).await?;
        Ok(())
    }

    /// Waits for a newer version, returns a clone of its latest value, and marks it observed.
    ///
    /// Intermediate updates may be coalesced. An unseen final version remains available after all
    /// senders have been dropped.
    /// The returned value and observed version correspond to the same publication. Use `T =
    /// `[`Arc`]`<U>` when cloning the underlying value is expensive.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] when all senders have been dropped and no unseen
    /// version remains.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future leaves the observed version unchanged. A later call can still
    /// observe the latest unseen version.
    ///
    /// # Panics
    ///
    /// If `T::clone` panics, the version remains unseen and may be received by a later call.
    ///
    /// # Deadlocks
    ///
    /// Cloning runs while publication is locked. The clone implementation must not reenter this
    /// channel.
    pub async fn recv(&mut self) -> Result<T, RecvError>
    where
        T: Clone,
    {
        self.shared.wait_for_change(self.seen).await?;
        let slot = self.shared.slot.lock();
        let value = slot.value.clone();
        self.seen = slot.version;
        Ok(value)
    }

    /// Returns whether all senders have been dropped.
    ///
    /// This does not mark the current version observed. Even if it returns `true`,
    /// [`Receiver::has_changed`] can report a final unseen value that [`Receiver::changed`]
    /// can mark observed or [`Receiver::recv`] can return.
    pub fn is_disconnected(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }
}

struct Change<'a, T> {
    shared: &'a Shared<T>,
    seen: u64,
    token: Option<WakerToken>,
}

impl<T> Future for Change<'_, T> {
    type Output = Result<u64, RecvError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Poll::Ready(result) = this.shared.change_since(this.seen) {
            this.token = None;
            return Poll::Ready(result);
        }
        this.shared
            .register_change(this.seen, &mut this.token, cx.waker())
    }
}

impl<T> Drop for Change<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if self.token.is_none() {
            return;
        }
        if self.shared.change_since(self.seen).is_ready() {
            return;
        }
        self.shared.unregister_change(self.seen, &mut self.token);
    }
}

#[cfg(doctest)]
mod compile_fail_tests {
    /// ```compile_fail
    /// use std::cell::Cell;
    ///
    /// use asyncband::watch;
    ///
    /// fn assert_send<T: Send>() {}
    ///
    /// assert_send::<watch::Sender<Cell<u8>>>();
    /// ```
    struct SenderRequiresSyncPayload;

    /// ```compile_fail
    /// use std::cell::Cell;
    ///
    /// use asyncband::watch;
    ///
    /// fn assert_sync<T: Sync>() {}
    ///
    /// assert_sync::<watch::Receiver<Cell<u8>>>();
    /// ```
    struct ReceiverRequiresSyncPayload;
}
