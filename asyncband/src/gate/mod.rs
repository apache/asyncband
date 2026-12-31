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

//! Stop admitting work and wait for existing work to finish.
//!
//! Each successful admission holds a guard. Closing a [`DrainGate`] permanently stops new
//! admissions. The gate drains once it is closed and all guards have been dropped.
//!
//! Writes before each guard drop happen-before completion of [`DrainGate::wait`] or
//! [`DrainGate::wait_owned`] and any [`DrainGate::is_drained`] call that returns `true`.
//! Leaking a guard with [`mem::forget`] is memory-safe but keeps the gate from draining.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use std::sync::Arc;
//!
//! use asyncband::gate::DrainGate;
//!
//! let gate = Arc::new(DrainGate::new());
//! let guard = gate.enter_owned().unwrap();
//! let worker = tokio::spawn(async move {
//!     tokio::task::yield_now().await;
//!     drop(guard);
//! });
//!
//! gate.close();
//! assert!(gate.enter().is_none());
//! gate.wait().await;
//! assert!(gate.is_drained());
//! worker.await.unwrap();
//! # }
//! ```

use std::fmt;
use std::mem;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;

use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

#[cfg(test)]
mod tests;

// Admission and closure must compete on the same word.
const CLOSED: usize = 1;
const COUNT_SHIFT: u32 = 1;
const ONE: usize = 1 << COUNT_SHIFT;

/// A one-way gate that tracks admitted work until its guards are dropped.
pub struct DrainGate {
    state: AtomicUsize,
    waiters: Mutex<WakerSet>,
}

impl Default for DrainGate {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for DrainGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.load(Ordering::Acquire);
        f.debug_struct("DrainGate")
            .field("is_closed", &(state & CLOSED != 0))
            .field("in_flight", &(state >> COUNT_SHIFT))
            .finish_non_exhaustive()
    }
}

impl DrainGate {
    /// Creates an open gate with no work in flight.
    pub const fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            waiters: Mutex::new(WakerSet::new()),
        }
    }

    /// Admits one unit of work until the returned guard is dropped.
    ///
    /// Returns `None` if the gate is closed. Admission is atomic with respect to [`Self::close`].
    ///
    /// # Panics
    ///
    /// Panics without changing the gate if it is open and already has `usize::MAX >> 1` guards.
    pub fn enter(&self) -> Option<GateGuard<'_>> {
        self.try_acquire_unit()?;
        Some(GateGuard { gate: self })
    }

    /// Admits one unit of work and keeps the gate alive until the returned guard is dropped.
    ///
    /// Returns `None` without cloning the [`Arc`] if the gate is closed.
    ///
    /// # Panics
    ///
    /// Panics without changing the gate if it is open and already has `usize::MAX >> 1` guards.
    pub fn enter_owned(self: &Arc<Self>) -> Option<OwnedGateGuard> {
        self.try_acquire_unit()?;
        Some(OwnedGateGuard {
            gate: Arc::clone(self),
        })
    }

    /// Permanently stops new admissions without waiting for existing guards.
    ///
    /// Returns `true` only for the call that closes the gate. If no guards remain, closing
    /// the gate wakes all waiters immediately.
    pub fn close(&self) -> bool {
        let previous = self.state.fetch_or(CLOSED, Ordering::AcqRel);
        if previous == 0 {
            self.wake_all();
        }
        (previous & CLOSED) == 0
    }

    /// Returns whether the gate has stopped accepting work.
    pub fn is_closed(&self) -> bool {
        (self.state.load(Ordering::Acquire) & CLOSED) != 0
    }

    /// Returns whether the gate is closed and all guards have been dropped.
    ///
    /// A `true` result observes all writes made before each guard was dropped.
    pub fn is_drained(&self) -> bool {
        self.state.load(Ordering::Acquire) == CLOSED
    }

    /// Returns a snapshot of the number of outstanding guards.
    pub fn in_flight(&self) -> usize {
        self.state.load(Ordering::Acquire) >> COUNT_SHIFT
    }

    /// Waits until the gate is closed and all guards have been dropped.
    ///
    /// Waiting leaves an open gate open, even when no work is in flight. Completion observes
    /// all writes made before each guard was dropped.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future removes only this wait. It never reopens the gate or affects
    /// guards or other waiters. Retrying starts a new wait on the same gate.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this future while holding a guard from this gate prevents it from draining.
    pub fn wait(&self) -> impl Future<Output = ()> {
        GateWait {
            gate: self,
            token: None,
        }
    }

    /// Waits for the same drain as [`Self::wait`] while owning this [`Arc`].
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future releases its `Arc` and removes only this wait. It never
    /// reopens the gate or affects guards or other waiters. Another handle can retry the wait.
    ///
    /// # Deadlocks
    ///
    /// Awaiting this future while holding a guard from this gate prevents it from draining.
    pub fn wait_owned(self: Arc<Self>) -> impl Future<Output = ()> + 'static {
        GateWait {
            gate: self,
            token: None,
        }
    }

    fn try_acquire_unit(&self) -> Option<()> {
        // Admission publishes no caller data. Every mutation of `state` is an RMW, so a
        // Relaxed CAS preserves the release sequence for `is_drained` and `wait`.
        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if state & CLOSED != 0 {
                return None;
            }
            let next = state
                .checked_add(ONE)
                .expect("DrainGate in-flight count overflow");
            match self.state.compare_exchange_weak(
                state,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(()),
                Err(observed) => state = observed,
            }
        }
    }

    fn leave(&self) {
        let previous = self.state.fetch_sub(ONE, Ordering::AcqRel);
        debug_assert!(previous >= ONE, "DrainGate in-flight count underflow");
        if previous == (CLOSED | ONE) {
            self.wake_all();
        }
    }

    #[cold]
    fn wake_all(&self) {
        let wakers = mem::take(&mut *self.waiters.lock());
        wakers.wake_all();
    }
}

/// A borrowed admission that releases one unit of work on drop.
#[must_use = "dropping the guard releases the admission"]
pub struct GateGuard<'a> {
    gate: &'a DrainGate,
}

impl<'a> GateGuard<'a> {
    /// Returns the gate that admitted this work.
    pub const fn gate(&self) -> &'a DrainGate {
        self.gate
    }
}

impl fmt::Debug for GateGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateGuard").finish_non_exhaustive()
    }
}

impl Drop for GateGuard<'_> {
    fn drop(&mut self) {
        self.gate.leave();
    }
}

/// An admission that owns an [`Arc`] to its gate and releases one unit of work on drop.
///
/// This guard does not implement [`Clone`] so that [`DrainGate::in_flight`] cannot increase
/// after [`DrainGate::close`]. If admitted work spawns subtasks, wrap the guard in an [`Arc`]
/// to keep the same admission alive across them without calling [`DrainGate::enter`] again.
#[must_use = "dropping the guard releases the admission"]
pub struct OwnedGateGuard {
    gate: Arc<DrainGate>,
}

impl OwnedGateGuard {
    /// Returns the gate that admitted this work.
    pub const fn gate(&self) -> &Arc<DrainGate> {
        &self.gate
    }
}

impl fmt::Debug for OwnedGateGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedGateGuard").finish_non_exhaustive()
    }
}

impl Drop for OwnedGateGuard {
    fn drop(&mut self) {
        self.gate.leave();
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct GateWait<G: Deref<Target = DrainGate>> {
    gate: G,
    token: Option<WakerToken>,
}

impl<G: Deref<Target = DrainGate> + Unpin> Future for GateWait<G> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self { gate, token } = self.get_mut();
        if gate.is_drained() {
            *token = None;
            return Poll::Ready(());
        }

        let mut waiters = gate.waiters.lock();
        // Drain may have detached the registrations since the first check.
        if gate.is_drained() {
            *token = None;
            return Poll::Ready(());
        }

        let retired_waker = waiters.register(token, cx.waker());
        drop(waiters);
        drop(retired_waker);
        Poll::Pending
    }
}

impl<G: Deref<Target = DrainGate>> Drop for GateWait<G> {
    fn drop(&mut self) {
        if self.token.is_some() && !self.gate.is_drained() {
            let mut waiters = self.gate.waiters.lock();
            if self.gate.is_drained() {
                return;
            }
            let removed_waker = waiters.unregister(&mut self.token);
            drop(waiters);
            drop(removed_waker);
        }
    }
}
