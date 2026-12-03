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

// This file contains code derived from the oneshot crate.
// Asyncband uses the upstream crate's Apache-2.0 license option for that code.
// The incorporated code has been modified for use in Apache Asyncband.
// Upstream source (oneshot v0.1.11, before its channel code was split into modules):
// https://github.com/faern/oneshot/blob/25274e995ee0a702b3e9e1ac81e577f8c3ce0892/src/lib.rs

//! Single-value channel linking one producer to one consumer across async or blocking boundaries.
//!
//! Call [`channel`] to create a matched [`Sender`] and [`Receiver`] pair. Sending completes
//! synchronously without awaiting, so values can be handed off from ordinary threads, drop
//! destructors, or tasks running on a different executor while the receiving side awaits
//! completion.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use asyncband::oneshot;
//!
//! let (tx, rx) = oneshot::channel();
//!
//! let producer = tokio::spawn(async move {
//!     tx.send("pong").unwrap();
//! });
//!
//! assert_eq!(rx.await, Ok("pong"));
//! producer.await.unwrap();
//! # }
//! ```
//!
//! Dropping the [`Sender`] without sending causes awaiting the [`Receiver`] to fail with
//! [`RecvError::Disconnected`]:
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use asyncband::oneshot;
//!
//! let (tx, rx) = oneshot::channel::<i32>();
//! drop(tx);
//!
//! assert_eq!(rx.await, Err(oneshot::RecvError::Disconnected));
//! # }
//! ```
//!
//! Dropping the [`Receiver`] before a send lets the caller recover its payload from [`SendError`]:
//!
//! ```
//! use asyncband::oneshot;
//!
//! let (tx, rx) = oneshot::channel::<i32>();
//! drop(rx);
//!
//! let error = tx.send(99).unwrap_err();
//! assert_eq!(error.into_inner(), 99);
//! ```
//!
//! # Cancellation
//!
//! Awaiting a [`Receiver`] converts it into a [`Recv`] future that owns the receiving endpoint.
//! Dropping either the receiver or its future disconnects the channel and discards any unread
//! message.
//!
//! To keep a pending operation alive when another branch wins, call [`Receiver::into_future`]
//! before selecting and borrow the resulting future as `&mut Recv`.

use std::cell::UnsafeCell;
use std::mem;
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::sync::atomic::fence;
use std::task::Poll;
use std::task::Waker;

use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

mod receiver;
pub use self::receiver::Receiver;
pub use self::receiver::Recv;
pub use self::receiver::RecvError;
pub use self::receiver::TryRecvError;

mod sender;
pub use self::sender::SendError;
pub use self::sender::Sender;

#[cfg(test)]
mod tests;

/// Creates a new oneshot channel and returns the [`Sender`] and [`Receiver`].
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let channel_ptr = NonNull::from(Box::leak(Box::new(Channel::new())));
    (Sender::new(channel_ptr), Receiver::new(channel_ptr))
}

const EMPTY: u8 = 0b011;
const RECEIVING: u8 = 0b000;
const AWAKING: u8 = 0b001;
const MESSAGE: u8 = 0b100;
const DISCONNECTED: u8 = 0b010;

/// Shared storage and state machine for a oneshot channel.
///
/// The atomic state publishes access to the `message` and `waker` slots. Initializing a slot does
/// not by itself transfer ownership; the corresponding release operation does, and an acquire
/// operation is required before the other endpoint accesses it.
///
/// * `EMPTY`: no message or waker is published. The sender may be initializing the message, and the
///   receiver may temporarily own a reclaimed waker, but neither slot is available to the other
///   endpoint.
/// * `RECEIVING`: the receiver has published an initialized waker. It may reclaim the waker by
///   returning to `EMPTY`, or the sender may move to `AWAKING` and take ownership of it. The sender
///   retains ownership of any message that it has not yet published.
/// * `AWAKING`: the sender exclusively owns the published waker and any unpublished message while
///   it publishes either a message or the channel's disconnected state. The receiver must not
///   access either slot; cancellation may only transfer allocation cleanup to the sender by moving
///   to `DISCONNECTED`.
/// * `MESSAGE`: the sender has published an initialized message and no longer accesses the channel.
///   The receiver owns the message and the allocation.
/// * `DISCONNECTED`: no message can subsequently be received. The transition that reaches or
///   observes this state determines which endpoint owns any remaining message, waker, and
///   allocation cleanup.
///
/// The state is no longer meaningful after an operation obtains exclusive ownership of the whole
/// allocation, such as when `send` creates a `SendError`.
pub(crate) struct Channel<T> {
    state: AtomicU8,
    message: UnsafeCell<MaybeUninit<T>>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    // Lazily populated only when `Sender::disconnected` waits (`Some`) or sealed on receiver
    // drop before publishing `DISCONNECTED` (`None`).
    disconnect: OnceLock<Option<Arc<DisconnectWaiters>>>,
}

impl<T> Channel<T> {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(EMPTY),
            message: UnsafeCell::new(MaybeUninit::uninit()),
            waker: UnsafeCell::new(MaybeUninit::uninit()),
            disconnect: OnceLock::new(),
        }
    }

    /// Seals the disconnect waiter registry before transitioning `state` to `DISCONNECTED` and
    /// returns an owned handle to wake any registered waiters after releasing the channel.
    fn close_disconnect(&self) -> Option<Arc<DisconnectWaiters>> {
        self.disconnect.get_or_init(|| None).clone()
    }

    /// Returns a shared reference to the initialized message.
    ///
    /// # Safety
    ///
    /// The message must be initialized and remain initialized and immutably accessible for the
    /// returned reference's lifetime.
    #[inline(always)]
    unsafe fn message(&self) -> &T {
        unsafe {
            let slot = &*self.message.get();
            slot.assume_init_ref()
        }
    }

    /// Moves the initialized message out of its slot.
    ///
    /// # Safety
    ///
    /// The caller must exclusively own an initialized message and must not subsequently read or
    /// drop the slot as initialized unless it is initialized again.
    #[inline(always)]
    unsafe fn take_message(&self) -> T {
        unsafe {
            let slot = &*self.message.get();
            slot.assume_init_read()
        }
    }

    /// Disconnects the receiver and takes the published message.
    ///
    /// # Safety
    ///
    /// * The caller must have exclusive access to the receiving endpoint.
    /// * `state` must be `MESSAGE`, read atomically on the current thread to pair with the acquire
    ///   fence in this method.
    #[inline]
    unsafe fn take_published_message(&self) -> T {
        // ORDERING: MESSAGE is terminal for the sender, so this receiver-only update publishes
        // no data. The fence pairs the caller's observation with the sender's Release publication.
        self.state.store(DISCONNECTED, Ordering::Relaxed);
        fence(Ordering::Acquire);
        // SAFETY: The receiver exclusively owns the message and has synchronized with its write.
        unsafe { self.take_message() }
    }

    /// Initializes the message slot.
    ///
    /// # Safety
    ///
    /// The message slot must be uninitialized and exclusively accessible to the caller. The caller
    /// must publish the initialized message before another thread accesses it.
    #[inline(always)]
    unsafe fn write_message(&self, message: T) {
        unsafe {
            let slot = &mut *self.message.get();
            slot.as_mut_ptr().write(message);
        }
    }

    /// Drops the initialized message in place.
    ///
    /// # Safety
    ///
    /// The caller must exclusively own an initialized message. The slot must not subsequently be
    /// read or dropped as initialized unless it is initialized again.
    #[inline(always)]
    unsafe fn drop_message(&self) {
        unsafe {
            let slot = &mut *self.message.get();
            slot.assume_init_drop();
        }
    }

    /// Stores and publishes a receiver waker, resolving a raced terminal state immediately.
    ///
    /// # Safety
    ///
    /// * The `waker` field must not contain an initialized waker when calling this method.
    /// * The `state` must not be in the `RECEIVING` or `AWAKING` state when calling this method.
    /// * The caller must have exclusive access to the receiving endpoint.
    unsafe fn register_waker(&self, waker: Waker) -> Poll<Result<T, RecvError>> {
        // SAFETY: The sender cannot access the waker until the state becomes RECEIVING.
        unsafe {
            let slot = &mut *self.waker.get();
            slot.as_mut_ptr().write(waker);
        }

        // SAFETY: The waker was initialized above, and the caller upholds the remaining
        // requirements.
        unsafe { self.publish_waker() }
    }

    /// Publishes a reclaimed receiver waker again, first replacing it unless it already wakes the
    /// same task as `waker`, and resolves a raced terminal state immediately.
    ///
    /// # Safety
    ///
    /// * The `waker` field must contain an initialized waker owned by the receiver.
    /// * The `state` must not be in the `RECEIVING` or `AWAKING` state when calling this method.
    /// * The caller must have exclusive access to the receiving endpoint.
    unsafe fn reregister_waker(&self, waker: &Waker) -> Poll<Result<T, RecvError>> {
        // SAFETY: The sender cannot access the waker until the state becomes RECEIVING.
        unsafe {
            let slot = &mut *self.waker.get();
            if !slot.assume_init_ref().will_wake(waker) {
                // `Waker::clone_from` would hold the old waker across the clone and slow down
                // every poll, so drop it first.
                slot.assume_init_drop();
                slot.as_mut_ptr().write(waker.clone());
            }
        }

        // SAFETY: The slot holds a waker, and the caller upholds the remaining requirements.
        unsafe { self.publish_waker() }
    }

    /// Publishes the stored receiver waker, resolving a raced terminal state immediately.
    ///
    /// # Safety
    ///
    /// * The `waker` field must contain an initialized waker when calling this method.
    /// * The `state` must not be in the `RECEIVING` or `AWAKING` state when calling this method.
    /// * The caller must have exclusive access to the receiving endpoint.
    unsafe fn publish_waker(&self) -> Poll<Result<T, RecvError>> {
        // ORDERING: On success, Release publishes the initialized waker. Failure only observes the
        // current state; the MESSAGE branch performs its own conditional Acquire below, while the
        // DISCONNECTED branch does not access sender-owned data.
        match self
            .state
            .compare_exchange(EMPTY, RECEIVING, Ordering::Release, Ordering::Relaxed)
        {
            // The waker is registered for the sender to take and wake.
            Ok(_) => Poll::Pending,
            // The sender sent the message while we prepared to await.
            // We take the message and mark the channel disconnected.
            Err(MESSAGE) => {
                // SAFETY: The slot holds a waker. The sender cannot have observed the RECEIVING
                // state, so it has not accessed the waker. We must drop it.
                unsafe { self.drop_waker() };

                // SAFETY: The caller has exclusive access to the receiving endpoint, and the
                // failed compare-exchange read MESSAGE on this thread.
                Poll::Ready(Ok(unsafe { self.take_published_message() }))
            }
            // The sender was dropped before sending anything while we prepared to await.
            Err(DISCONNECTED) => {
                // SAFETY: The slot holds a waker. The sender cannot have observed the RECEIVING
                // state, so it has not accessed the waker. We must drop it.
                unsafe { self.drop_waker() };
                Poll::Ready(Err(RecvError::Disconnected))
            }
            Err(state) => unreachable!("unexpected channel state: {}", state),
        }
    }

    /// Drops the initialized waker in place.
    ///
    /// # Safety
    ///
    /// The caller must exclusively own an initialized waker. The slot must not subsequently be
    /// read or dropped as initialized unless it is initialized again.
    #[inline(always)]
    unsafe fn drop_waker(&self) {
        unsafe {
            let slot = &mut *self.waker.get();
            slot.assume_init_drop();
        }
    }

    /// Moves the initialized waker out of its slot.
    ///
    /// # Safety
    ///
    /// The caller must exclusively own an initialized waker. The slot must not subsequently be
    /// read or dropped as initialized unless it is initialized again.
    #[inline(always)]
    unsafe fn take_waker(&self) -> Waker {
        unsafe {
            let slot = &*self.waker.get();
            slot.assume_init_read()
        }
    }

    /// Finishes the sender-owned `AWAKING` state by taking the receiver waker and publishing the
    /// final channel state.
    ///
    /// Returns the waker and whether the receiver still owns allocation cleanup. If the receiver
    /// cancelled from `AWAKING`, this returns `false` and transfers cleanup to the caller.
    /// The receiver may reclaim the allocation before this function returns, so this must take a
    /// raw pointer rather than a reference that keeps the allocation borrowed for the entire call.
    ///
    /// # Safety
    ///
    /// * `final_state` must be `MESSAGE` or `DISCONNECTED`.
    /// * The caller must have just observed `RECEIVING` with an atomic read-modify-write that
    ///   changed the state to `AWAKING`. This gives the caller exclusive ownership of the
    ///   initialized waker and provides the atomic read paired with the acquire fence in this
    ///   method.
    /// * When publishing `MESSAGE`, the caller must own an initialized message that precedes the
    ///   release operation in this method.
    /// * `channel_ptr` must point to that channel, and the caller must not access the channel after
    ///   this call unless it returns `false` and transfers allocation cleanup to the caller.
    #[inline(always)]
    unsafe fn finish_sender_awakening(
        channel_ptr: NonNull<Self>,
        final_state: u8,
    ) -> (Waker, bool) {
        debug_assert!(matches!(final_state, MESSAGE | DISCONNECTED));

        // SAFETY: The RECEIVING-to-AWAKING transition keeps the allocation live until this swap.
        // Receiver cancellation can only transfer cleanup to this sender. This local reference
        // must not be used after the swap, which can let the receiver reclaim the allocation.
        let channel = unsafe { channel_ptr.as_ref() };

        // ORDERING: The caller's Release RMW read RECEIVING with a Relaxed load. Acquire
        // synchronizes that read with the receiver's Release publication before taking the waker.
        fence(Ordering::Acquire);

        // SAFETY: The caller's RECEIVING-to-AWAKING transition transferred exclusive ownership of
        // the initialized waker to the sender.
        let waker = unsafe { channel.take_waker() };

        // ORDERING: Release publishes the message or disconnected state when this replaces
        // AWAKING. The RMW's load half is Relaxed; if it reads a receiver-written DISCONNECTED, the
        // conditional Acquire below completes the reverse allocation-ownership handoff.
        let previous_state = channel.state.swap(final_state, Ordering::Release);
        if matches!(previous_state, AWAKING) {
            (waker, true)
        } else {
            // The receiver has been dropped.
            debug_assert_eq!(previous_state, DISCONNECTED);

            // ORDERING: The swap read DISCONNECTED from the receiver's Release cancellation.
            // Acquire makes every preceding receiver access happen before sender-side reclamation.
            fence(Ordering::Acquire);

            (waker, false)
        }
    }
}

struct DisconnectState {
    closed: bool,
    waiters: WakerSet,
}

struct DisconnectWaiters {
    state: Mutex<DisconnectState>,
}

impl DisconnectWaiters {
    const fn new() -> Self {
        Self {
            state: Mutex::new(DisconnectState {
                closed: false,
                waiters: WakerSet::new(),
            }),
        }
    }

    fn poll(&self, token: &mut Option<WakerToken>, waker: &Waker) -> Poll<()> {
        let mut state = self.state.lock();
        if state.closed {
            *token = None;
            return Poll::Ready(());
        }
        let retired = state.waiters.register(token, waker);
        drop(state);
        drop(retired);
        Poll::Pending
    }

    fn unregister(&self, token: &mut Option<WakerToken>) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        let waker = state.waiters.unregister(token);
        drop(state);
        drop(waker);
    }

    fn close_and_wake(&self) {
        let waiters = {
            let mut state = self.state.lock();
            state.closed = true;
            mem::take(&mut state.waiters)
        };
        waiters.wake_all();
    }
}

/// Deallocates a channel whose slots no longer contain values that need to be dropped.
///
/// # Safety
///
/// `channel_ptr` must retain the provenance of the live allocation created by `channel`. The caller
/// must exclusively own allocation cleanup, neither slot may contain a value that still needs to be
/// dropped, and no access through any pointer or reference may follow this call.
unsafe fn deallocate_empty_channel<T>(channel_ptr: NonNull<Channel<T>>) {
    // SAFETY: The caller transfers exclusive ownership of the original allocation to this function,
    // so this is the only Box reconstructed from the pointer.
    unsafe { drop(Box::from_raw(channel_ptr.as_ptr())) };
}

/// Drops the initialized message and then deallocates the channel.
///
/// # Safety
///
/// `channel_ptr` must retain the provenance of the live allocation created by `channel`. The caller
/// must exclusively own the initialized message and allocation cleanup, the waker slot must not
/// contain a value that still needs to be dropped, and no access through any pointer or reference
/// may follow this call.
unsafe fn drop_message_and_deallocate_channel<T>(channel_ptr: NonNull<Channel<T>>) {
    // SAFETY: The caller transfers exclusive allocation ownership to this function, so this is the
    // only Box reconstructed from the pointer.
    let channel = unsafe { Box::from_raw(channel_ptr.as_ptr()) };

    // SAFETY: The caller guarantees that the message is initialized and exclusively owned. The Box
    // deallocates the channel on normal return and during unwinding if `T::drop` panics. Since the
    // message is stored in MaybeUninit, dropping the Box will not drop it a second time.
    unsafe { channel.drop_message() };
}
