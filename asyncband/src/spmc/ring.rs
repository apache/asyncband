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

use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::panic::RefUnwindSafe;
use std::pin::Pin;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::cache_padded::CachePadded;
use crate::internal::mutex::Mutex;
use crate::internal::register_waker;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::ring::RingSlots;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;
use crate::spmc::RecvError;
use crate::spmc::SendError;
use crate::spmc::TryRecvError;
use crate::spmc::TrySendError;

// Ring cursors stay below twice the maximum preallocated capacity. Closing and publishing
// compete on the same word so the last receiver knows exactly which values it owns.
const CLOSED: usize = 1 << (usize::BITS - 1);

struct Producer {
    published: AtomicUsize,
    cached_limit: AtomicUsize,
}

struct Consumer {
    head: usize,
    cached_tail: usize,
    sender_alive: bool,
    receivers: usize,
    recv_waiters: WaitList<RetryWaiter>,
    send_waker: Option<Waker>,
    disconnect_waiters: Option<Box<WakerSet>>,
}

/// The exclusive sender borrow serializes publication. Receivers share one lock for the
/// read cursor, waiters and endpoint state. Sending only needs that lock to notify a
/// receiver or park on a full ring. Keep publication, reclamation and the contended
/// consumer lock on separate cache lines.
pub struct Shared<T> {
    producer: CachePadded<Producer>,
    consumer: CachePadded<Mutex<Consumer>>,
    reclaimed: CachePadded<AtomicUsize>,
    slots: RingSlots<T>,
    recv_waiting: AtomicBool,
}

// SAFETY: Only the unique producer writes slots. The consumer lock serializes reads.
// Publication orders a read after the write, and reclamation orders reuse after the read.
// Values cross threads by ownership, which requires T: Send.
unsafe impl<T: Send> Sync for Shared<T> {}

// Payload moves run no caller code. Closing detaches the initialized range before dropping it.
impl<T> RefUnwindSafe for Shared<T> {}

impl<T> Shared<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            producer: CachePadded(Producer {
                published: AtomicUsize::new(0),
                cached_limit: AtomicUsize::new(capacity),
            }),
            consumer: CachePadded(Mutex::new(Consumer {
                head: 0,
                cached_tail: 0,
                sender_alive: true,
                receivers: 1,
                recv_waiters: WaitList::new(),
                send_waker: None,
                disconnect_waiters: None,
            })),
            reclaimed: CachePadded(AtomicUsize::new(0)),
            slots: RingSlots::new(capacity),
            recv_waiting: AtomicBool::new(false),
        }
    }

    fn next_slot(&self) -> Result<usize, TrySendError<()>> {
        let next = self.producer.published.load(Ordering::Relaxed);
        if next & CLOSED != 0 {
            return Err(TrySendError::Disconnected(()));
        }
        // Reclamation can only extend the free range. A reservation may acquire the
        // range for a later send. The relaxed cache relies on the exclusive sender
        // to order those operations.
        if next == self.producer.cached_limit.load(Ordering::Relaxed) {
            let limit = self.slots.opposite(self.reclaimed.load(Ordering::Acquire));
            if next == limit {
                return Err(TrySendError::Full(()));
            }
            self.producer.cached_limit.store(limit, Ordering::Relaxed);
        }
        Ok(next)
    }

    pub fn has_sender(&self) -> bool {
        self.consumer.lock().sender_alive
    }

    pub fn has_receivers(&self) -> bool {
        self.producer.published.load(Ordering::Acquire) & CLOSED == 0
    }

    pub fn is_empty(&self) -> bool {
        !self.has_value(&mut self.consumer.lock())
    }

    fn has_value(&self, consumer: &mut Consumer) -> bool {
        if consumer.head == consumer.cached_tail {
            consumer.cached_tail = self.producer.published.load(Ordering::SeqCst) & !CLOSED;
        }
        consumer.head != consumer.cached_tail
    }

    fn pop(&self, consumer: &mut Consumer) -> Option<T> {
        if !self.has_value(consumer) {
            return None;
        }
        // SAFETY: The acquired tail covers this slot. No other receiver can read it and
        // the sender cannot reuse it until the release store below.
        let value = unsafe { self.slots.read(consumer.head) };
        consumer.head = self.slots.advance(consumer.head);
        self.reclaimed.store(consumer.head, Ordering::Release);
        Some(value)
    }

    fn update_recv_waiting(&self, consumer: &Consumer) {
        self.recv_waiting
            .store(!consumer.recv_waiters.is_empty(), Ordering::SeqCst);
    }

    fn notify_receiver(&self) {
        if !self.recv_waiting.load(Ordering::SeqCst) {
            return;
        }
        let wake = {
            let mut consumer = self.consumer.lock();
            // An active receiver can drain the ring between publication and this lock.
            // Leave the next waiter registered until there is a value to receive.
            if !self.has_value(&mut consumer) {
                return;
            }
            let wake = consumer.recv_waiters.notify_one();
            self.update_recv_waiting(&consumer);
            wake
        };
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    pub fn drop_sender(&self) {
        let mut waiters = {
            let mut consumer = self.consumer.lock();
            consumer.sender_alive = false;
            self.recv_waiting.store(false, Ordering::SeqCst);
            mem::replace(&mut consumer.recv_waiters, WaitList::new())
        };
        while let Some(waker) = waiters.notify_one() {
            waker.wake();
        }
    }

    pub fn clone_receiver(&self) {
        self.consumer.lock().receivers += 1;
    }

    pub fn drop_receiver(&self) {
        let (head, tail, wake, disconnect_waiters) = {
            let mut consumer = self.consumer.lock();
            consumer.receivers -= 1;
            if consumer.receivers != 0 {
                return;
            }
            let tail = self.producer.published.fetch_or(CLOSED, Ordering::AcqRel);
            (
                mem::replace(&mut consumer.head, tail),
                tail,
                consumer.send_waker.take(),
                consumer.disconnect_waiters.take(),
            )
        };
        // Notify a blocked sender and disconnect waiters before destroying buffered values, whose
        // destructors may panic.
        if let Some(waker) = wake {
            waker.wake();
        }
        if let Some(disconnect_waiters) = disconnect_waiters {
            disconnect_waiters.wake_all();
        }
        // SAFETY: Close acquired the final published range, and no receiver remains. We
        // deliberately leave reclaimed unchanged. A racing producer can only write a free
        // slot outside this range and will recover its value when publication fails.
        unsafe { self.slots.drop_range(head, tail) };
    }

    pub fn poll_disconnected(
        &self,
        token: &mut Option<WakerToken>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        if !self.has_receivers() {
            *token = None;
            return Poll::Ready(());
        }
        let mut consumer = self.consumer.lock();
        if consumer.receivers == 0 {
            *token = None;
            return Poll::Ready(());
        }
        let retired = consumer
            .disconnect_waiters
            .get_or_insert_default()
            .register(token, cx.waker());
        drop(consumer);
        drop(retired);
        Poll::Pending
    }

    pub fn cancel_disconnect_waiter(&self, token: WakerToken) {
        if !self.has_receivers() {
            return;
        }
        let mut consumer = self.consumer.lock();
        if consumer.receivers == 0 {
            return;
        }
        let retired = consumer
            .disconnect_waiters
            .as_mut()
            .map(|waiters| waiters.remove(token));
        drop(consumer);
        drop(retired);
    }

    /// # Safety
    ///
    /// The caller must have exclusive access to the only producer, including reservations.
    pub unsafe fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let next = match self.next_slot() {
            Ok(next) => next,
            Err(TrySendError::Disconnected(())) => return Err(TrySendError::Disconnected(value)),
            Err(TrySendError::Full(())) => return Err(TrySendError::Full(value)),
        };
        // SAFETY: The producer owns this free slot. On reuse the acquire that extended
        // cached_limit covers this slot. No receiver can see the write before publication.
        unsafe { self.slots.write(next, value) };
        match self.producer.published.compare_exchange(
            next,
            self.slots.advance(next),
            Ordering::SeqCst,
            Ordering::Relaxed,
        ) {
            // A receiver or close may already have taken the value. Do not access the slot.
            Ok(_) => {
                self.notify_receiver();
                Ok(())
            }
            Err(closed) => {
                // Only this producer changes the cursor, so a strong CAS fails only when close
                // sets the high bit. This value was never published and remains producer-owned.
                debug_assert_ne!(closed & CLOSED, 0);
                // SAFETY: No consumer can claim this unpublished slot.
                let value = unsafe { self.slots.read(next) };
                Err(TrySendError::Disconnected(value))
            }
        }
    }

    /// # Safety
    ///
    /// The caller must have exclusive access to the only producer during this call.
    pub unsafe fn try_reserve(&self) -> Result<(), TrySendError<()>> {
        self.next_slot().map(|_| ())
    }

    /// # Safety
    ///
    /// The caller must retain exclusive access to the only producer until this future
    /// completes or is dropped.
    pub async unsafe fn reserve(&self) -> Result<(), SendError<()>> {
        // SAFETY: The caller holds exclusive access throughout this reservation.
        match unsafe { self.try_reserve() } {
            Ok(()) => return Ok(()),
            Err(TrySendError::Disconnected(())) => return Err(SendError::new(())),
            Err(TrySendError::Full(())) => {}
        }
        let mut reserve = Reserve {
            shared: self,
            registered: false,
        };
        poll_fn(|cx| reserve.poll(cx)).await
    }

    /// # Safety
    ///
    /// The caller must be this queue's only producer, and must have reserved capacity with no
    /// producer call since.
    pub unsafe fn send_reserved(&self, value: T) -> Result<(), SendError<T>> {
        // SAFETY: The caller is the only producer.
        match unsafe { self.try_send(value) } {
            Ok(()) => Ok(()),
            Err(TrySendError::Disconnected(value)) => Err(SendError::new(value)),
            Err(TrySendError::Full(_)) => {
                unreachable!("only the reserving producer consumes capacity")
            }
        }
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let (value, wake) = {
            let mut consumer = self.consumer.lock();
            match self.pop(&mut consumer) {
                Some(value) => (value, consumer.send_waker.take()),
                None if !consumer.sender_alive => return Err(TryRecvError::Disconnected),
                None => return Err(TryRecvError::Empty),
            }
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        Ok(value)
    }

    #[inline]
    pub fn recv(&self) -> Recv<'_, T> {
        Recv {
            shared: self,
            waiter: None,
        }
    }
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        let head = self.consumer.get_mut().head;
        let tail = self.producer.published.load(Ordering::Relaxed) & !CLOSED;
        // SAFETY: Exclusive access covers every remaining initialized slot.
        unsafe { self.slots.drop_range(head, tail) };
    }
}

struct Reserve<'a, T> {
    shared: &'a Shared<T>,
    registered: bool,
}

impl<T> Reserve<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<()>>> {
        let mut consumer = self.shared.consumer.lock();
        if consumer.receivers == 0 {
            self.registered = false;
            return Poll::Ready(Err(SendError::new(())));
        }
        let next = self.shared.producer.published.load(Ordering::Relaxed);
        if consumer.head == self.shared.slots.opposite(next) {
            let retired = register_waker(&mut consumer.send_waker, cx.waker());
            self.registered = true;
            drop(consumer);
            drop(retired);
            return Poll::Pending;
        }
        self.registered = false;
        let retired = consumer.send_waker.take();
        drop(consumer);
        drop(retired);
        Poll::Ready(Ok(()))
    }
}

impl<T> Drop for Reserve<'_, T> {
    fn drop(&mut self) {
        if self.registered {
            let retired = self.shared.consumer.lock().send_waker.take();
            drop(retired);
        }
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Recv<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Future for Recv<'_, T> {
    type Output = Result<T, RecvError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut consumer = this.shared.consumer.lock();
        if this.waiter.is_none() {
            if let Some(value) = this.shared.pop(&mut consumer) {
                let wake = consumer.send_waker.take();
                drop(consumer);
                if let Some(waker) = wake {
                    waker.wake();
                }
                return Poll::Ready(Ok(value));
            }
            return this.poll_slow(consumer, cx, true);
        }
        this.poll_slow(consumer, cx, false)
    }
}

impl<T> Recv<'_, T> {
    #[cold]
    fn poll_slow(
        &mut self,
        mut consumer: MutexGuard<'_, Consumer>,
        cx: &mut Context<'_>,
        already_empty: bool,
    ) -> Poll<Result<T, RecvError>> {
        if !consumer.sender_alive {
            // Closing detached every registration.
            self.waiter = None;
        }
        let mut flipped_waiting = false;
        let popped = if already_empty {
            None
        } else {
            self.shared.pop(&mut consumer)
        };
        let value = match popped {
            Some(value) => value,
            None if !consumer.sender_alive => return Poll::Ready(Err(RecvError::Disconnected)),
            None => {
                // Pair with the sender's SeqCst publication followed by its recv_waiting load.
                // Either this recheck sees the value or the sender takes the lock to notify us.
                self.shared.recv_waiting.store(true, Ordering::SeqCst);
                flipped_waiting = true;
                let Some(value) = self.shared.pop(&mut consumer) else {
                    let retired = consumer.recv_waiters.register(&mut self.waiter, cx.waker());
                    drop(consumer);
                    drop(retired);
                    return Poll::Pending;
                };
                value
            }
        };
        let retired = self
            .waiter
            .take()
            .map(|id| consumer.recv_waiters.remove(id));
        if flipped_waiting || matches!(retired, Some(RetryWaiter::Waiting(_))) {
            self.shared.update_recv_waiting(&consumer);
        }
        let wake = consumer.send_waker.take();
        drop(consumer);
        if let Some(waker) = wake {
            waker.wake();
        }
        drop(retired);
        Poll::Ready(Ok(value))
    }

    #[cold]
    fn cancel_waiter(&self, id: WaiterId) {
        let (retired, wake) = {
            let mut consumer = self.shared.consumer.lock();
            if !consumer.sender_alive {
                return;
            }
            let retired = consumer.recv_waiters.remove(id);
            let wake = if matches!(retired, RetryWaiter::Notified)
                && self.shared.has_value(&mut consumer)
            {
                consumer.recv_waiters.notify_one()
            } else {
                None
            };
            self.shared.update_recv_waiting(&consumer);
            (retired, wake)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        drop(retired);
    }
}

impl<T> Drop for Recv<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if let Some(id) = self.waiter.take() {
            self.cancel_waiter(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use super::*;
    use crate::test_support::WakeCounter;
    use crate::test_support::poll_once;

    #[test]
    fn draining_before_notification_keeps_the_waiter_registered() {
        let shared = Shared::new(2);
        let (waker, wakes) = WakeCounter::new();
        let mut cx = Context::from_waker(&waker);
        let mut receive = pin!(shared.recv());
        assert!(receive.as_mut().poll(&mut cx).is_pending());

        // Resume the producer's notification after a competing receiver drained the ring.
        shared.notify_receiver();
        assert_eq!(wakes.count(), 0);

        // SAFETY: This is the only producer.
        unsafe { shared.try_send(7) }.unwrap();
        assert_eq!(wakes.count(), 1);
        assert_eq!(poll_once(receive.as_mut()), Poll::Ready(Ok(7)));
    }
}
