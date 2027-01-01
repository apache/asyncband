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

// The bounded ring's cursor design derives in part from crossbeam-channel 0.5.17's array flavor.
// Copyright (c) 2019 The Crossbeam Project Developers
// Asyncband uses the upstream project's Apache-2.0 license option for the incorporated portions.
// Asyncband serializes completed transfers on each side, caches peer progress, and accounts
// for capacity separately from publication.
// Upstream source:
// https://github.com/crossbeam-rs/crossbeam/blob/2920c984290229ab4e0ca0452ef09e48a82063f3/crossbeam-channel/src/flavors/array.rs

use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::panic::RefUnwindSafe;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::cache_padded::CachePadded;
use crate::internal::grant_waiter::GrantWaiter;
use crate::internal::mutex::Mutex;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::ring::RingSlots;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;
use crate::mpmc::RecvError;
use crate::mpmc::SendError;
use crate::mpmc::TryRecvError;
use crate::mpmc::TrySendError;

/// Each side owns the waiters it can satisfy. A producer publishes and selects a receiver
/// under one lock. A consumer moves a value out and grants capacity under the other.
///
/// A reservation uses capacity without choosing a position in the FIFO. The available
/// capacity is `limit.wrapping_sub(acquired)`. The rest belongs to buffered values,
/// permits or grants to waiting senders. Contention fallbacks take both locks,
/// always producer first.
///
/// Waiters contend on their side's lock. Keep lock traffic off the progress counters
/// that the other side reads without taking the lock.
pub struct Shared<T> {
    published: CachePadded<AtomicUsize>,
    producer: CachePadded<Mutex<Producer>>,
    receiver_count: AtomicUsize,
    slots: RingSlots<T>,
    sender_count: AtomicUsize,
    consumer: CachePadded<Mutex<Consumer>>,
    capacity_limit: CachePadded<AtomicUsize>,
    consumed: CachePadded<AtomicUsize>,
}

struct Producer {
    tail: usize,
    acquired: usize,
    cached_limit: usize,
    recv_waiters: WaitList<RetryWaiter>,
}

struct Consumer {
    head: usize,
    cached_tail: usize,
    limit: usize,
    send_waiters: WaitList<GrantWaiter>,
    disconnect_waiters: Option<Box<WakerSet>>,
}

// SAFETY: Each lock serializes its own side's slot accesses. Publication orders reads after
// writes. A released capacity unit orders the next write after a read via the release counter
// or the consumer lock protecting a grant. Values move by ownership, so T only needs to be Send.
unsafe impl<T: Send> Sync for Shared<T> {}

// Payload moves run no caller code. Callbacks and message destruction run after unlocking.
impl<T> RefUnwindSafe for Shared<T> {}

impl<T> Shared<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            producer: CachePadded(Mutex::new(Producer {
                tail: 0,
                acquired: 0,
                cached_limit: capacity,
                recv_waiters: WaitList::new(),
            })),
            consumer: CachePadded(Mutex::new(Consumer {
                head: 0,
                cached_tail: 0,
                limit: capacity,
                send_waiters: WaitList::new(),
                disconnect_waiters: None,
            })),
            published: CachePadded(AtomicUsize::new(0)),
            capacity_limit: CachePadded(AtomicUsize::new(capacity)),
            consumed: CachePadded(AtomicUsize::new(0)),
            sender_count: AtomicUsize::new(1),
            receiver_count: AtomicUsize::new(1),
            slots: RingSlots::new(capacity),
        }
    }

    // Acquiring capacity does not choose a message position. The limit leads acquired by
    // at most the ring capacity, so equality is unambiguous even when the counters wrap.
    fn acquire(&self, producer: &mut Producer) -> bool {
        if producer.acquired == producer.cached_limit {
            producer.cached_limit = self.capacity_limit.load(Ordering::Acquire);
            if producer.acquired == producer.cached_limit {
                return false;
            }
        }
        producer.acquired = producer.acquired.wrapping_add(1);
        true
    }

    // A direct grant keeps the unit acquired. Only surplus capacity becomes visible to
    // try_send and try_reserve, so neither can bypass an older waiter.
    fn release(&self, consumer: &mut Consumer) -> Option<Waker> {
        if let Some(waker) = consumer.send_waiters.grant_one() {
            return Some(waker);
        }
        consumer.limit = consumer.limit.wrapping_add(1);
        self.capacity_limit.store(consumer.limit, Ordering::Release);
        None
    }

    fn publish(&self, producer: &mut Producer, value: T) -> Option<Waker> {
        // SAFETY: Each publication spends one unit of capacity. FIFO reads and writes
        // ensure the next slot is free regardless of the order permits are used. Reuse is
        // ordered after the read by acquiring capacity_limit or claiming a grant under
        // the consumer lock. The producer lock carries that ordering across later sends.
        unsafe { self.slots.write(producer.tail, value) };
        producer.tail = self.slots.advance(producer.tail);
        self.published.store(producer.tail, Ordering::Release);
        producer.recv_waiters.notify_one()
    }

    fn has_value(&self, consumer: &mut Consumer) -> bool {
        if consumer.head == consumer.cached_tail {
            consumer.cached_tail = self.published.load(Ordering::Acquire);
        }
        consumer.head != consumer.cached_tail
    }

    fn pop(&self, consumer: &mut Consumer) -> Option<(T, Option<Waker>)> {
        if !self.has_value(consumer) {
            return None;
        }
        // SAFETY: The acquired tail covers this initialized slot. The lock protects the read
        // until we have moved the value out and returned its capacity.
        let value = unsafe { self.slots.read(consumer.head) };
        consumer.head = self.slots.advance(consumer.head);
        // Publish this hint before returning capacity. A sender cannot lap a stale
        // hint because every reuse synchronizes with the read that freed its slot.
        self.consumed.store(consumer.head, Ordering::Relaxed);
        Some((value, self.release(consumer)))
    }

    pub fn clone_sender(&self) {
        self.sender_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn drop_sender(&self) {
        if self.sender_count.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let mut waiters = mem::replace(&mut self.producer.lock().recv_waiters, WaitList::new());
        while let Some(waker) = waiters.notify_one() {
            waker.wake();
        }
    }

    pub fn clone_receiver(&self) {
        self.receiver_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn drop_receiver(&self) {
        if self.receiver_count.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        // The producer lock waits out any publication that observed a live receiver.
        // Taking producer before consumer also lets a racing Reserve::poll acquire
        // consumer and register before close drains the waiters.
        let tail = self.producer.lock().tail;
        let (head, mut waiters, disconnect_waiters) = {
            let mut consumer = self.consumer.lock();
            (
                mem::replace(&mut consumer.head, tail),
                mem::replace(&mut consumer.send_waiters, WaitList::new()),
                consumer.disconnect_waiters.take(),
            )
        };
        // Notify blocked senders and disconnect waiters before destroying buffered values, whose
        // destructors may panic.
        while let Some(waker) = waiters.take_waiting_waker() {
            waker.wake();
        }
        if let Some(disconnect_waiters) = disconnect_waiters {
            disconnect_waiters.wake_all();
        }
        // SAFETY: The last receiver is gone and no producer can publish past this tail.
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
        if !self.has_receivers() {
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
        if !self.has_receivers() {
            return;
        }
        let retired = consumer
            .disconnect_waiters
            .as_mut()
            .map(|waiters| waiters.remove(token));
        drop(consumer);
        drop(retired);
    }

    pub fn has_senders(&self) -> bool {
        self.sender_count.load(Ordering::Acquire) != 0
    }

    pub fn has_receivers(&self) -> bool {
        self.receiver_count.load(Ordering::Acquire) != 0
    }

    pub fn is_empty(&self) -> bool {
        !self.has_value(&mut self.consumer.lock())
    }

    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let wake = {
            let mut producer = self.producer.lock();
            if !self.has_receivers() {
                return Err(TrySendError::Disconnected(value));
            }
            if !self.acquire(&mut producer) {
                return Err(TrySendError::Full(value));
            }
            self.publish(&mut producer, value)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        Ok(())
    }

    pub fn try_reserve(&self) -> Result<(), TrySendError<()>> {
        let mut producer = self.producer.lock();
        if !self.has_receivers() {
            return Err(TrySendError::Disconnected(()));
        }
        if self.acquire(&mut producer) {
            Ok(())
        } else {
            Err(TrySendError::Full(()))
        }
    }

    pub fn reserve(&self) -> impl Future<Output = Result<(), SendError<()>>> {
        let mut reserve = Reserve {
            shared: self,
            waiter: None,
        };
        poll_fn(move |cx| reserve.poll(cx))
    }

    /// # Safety
    ///
    /// The caller must consume one outstanding reservation for this queue.
    pub unsafe fn send_reserved(&self, value: T) -> Result<(), SendError<T>> {
        let wake = {
            let mut producer = self.producer.lock();
            if !self.has_receivers() {
                return Err(SendError::new(value));
            }
            self.publish(&mut producer, value)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        Ok(())
    }

    /// # Safety
    ///
    /// The caller must return one outstanding reservation for this queue.
    pub unsafe fn release_reserved(&self) {
        if !self.has_receivers() {
            return;
        }
        let wake = self.release(&mut self.consumer.lock());
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let (value, wake) = {
            let mut consumer = self.consumer.lock();
            match self.pop(&mut consumer) {
                Some(result) => result,
                None => self.pop_or_closed(&mut consumer)?,
            }
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        Ok(value)
    }

    #[cold]
    fn pop_or_closed(&self, consumer: &mut Consumer) -> Result<(T, Option<Waker>), TryRecvError> {
        if self.has_senders() {
            return Err(TryRecvError::Empty);
        }
        // Observing the last sender's release must precede the final tail check.
        self.pop(consumer).ok_or(TryRecvError::Disconnected)
    }

    pub async fn recv(&self) -> Result<T, RecvError> {
        // Avoid taking the consumer lock just to find an empty queue. The slow path
        // rechecks under the producer lock before it can return Pending.
        if self.published.load(Ordering::Relaxed) != self.consumed.load(Ordering::Relaxed) {
            match self.try_recv() {
                Ok(value) => return Ok(value),
                Err(TryRecvError::Disconnected) => return Err(RecvError::Disconnected),
                Err(TryRecvError::Empty) => {}
            }
        }
        let mut recv = Recv {
            shared: self,
            waiter: None,
        };
        poll_fn(|cx| recv.poll(cx)).await
    }
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        let head = self.consumer.get_mut().head;
        let tail = self.producer.get_mut().tail;
        // SAFETY: Exclusive access covers every remaining initialized slot.
        unsafe { self.slots.drop_range(head, tail) };
    }
}

struct Reserve<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Reserve<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<()>>> {
        let mut consumer = if self.waiter.is_some() {
            let mut consumer = self.shared.consumer.lock();
            if !self.shared.has_receivers() {
                self.waiter = None;
                return Poll::Ready(Err(SendError::new(())));
            }
            if consumer.send_waiters.claim_grant(&mut self.waiter) {
                return Poll::Ready(Ok(()));
            }
            consumer
        } else {
            let mut producer = self.shared.producer.lock();
            if !self.shared.has_receivers() {
                return Poll::Ready(Err(SendError::new(())));
            }
            if self.shared.acquire(&mut producer) {
                return Poll::Ready(Ok(()));
            }
            // Hold producer until we acquire consumer so drop_receiver cannot
            // drain waiters before we register. Recheck capacity under consumer.
            let consumer = self.shared.consumer.lock();
            if producer.acquired != consumer.limit {
                producer.cached_limit = consumer.limit;
                producer.acquired = producer.acquired.wrapping_add(1);
                return Poll::Ready(Ok(()));
            }
            consumer
        };
        let retired = consumer
            .send_waiters
            .register_waiter(&mut self.waiter, cx.waker());
        drop(consumer);
        drop(retired);
        Poll::Pending
    }
}

impl<T> Drop for Reserve<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else { return };
        let (retired, wake) = {
            let mut consumer = self.shared.consumer.lock();
            if !self.shared.has_receivers() {
                return;
            }
            let retired = consumer.send_waiters.remove(id);
            let wake = if matches!(retired, GrantWaiter::Granted) {
                self.shared.release(&mut consumer)
            } else {
                None
            };
            (retired, wake)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        drop(retired);
    }
}

struct Recv<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Recv<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        // The producer lock excludes publication while we test for work and park.
        let mut producer = self.shared.producer.lock();
        if !self.shared.has_senders() {
            self.waiter = None;
        } else if producer.tail == self.shared.consumed.load(Ordering::Relaxed) {
            let retired = producer.recv_waiters.register(&mut self.waiter, cx.waker());
            drop(producer);
            drop(retired);
            return Poll::Pending;
        }
        let retired = self
            .waiter
            .take()
            .map(|id| producer.recv_waiters.remove(id));
        drop(producer);
        drop(retired);
        match self.shared.try_recv() {
            Ok(value) => return Poll::Ready(Ok(value)),
            Err(TryRecvError::Disconnected) => {
                return Poll::Ready(Err(RecvError::Disconnected));
            }
            Err(TryRecvError::Empty) => {}
        }

        // A stale consumed cursor or another receiver can leave us empty. Hold both
        // locks to pop or park without racing another receiver again in this poll.
        let mut producer = self.shared.producer.lock();
        let mut consumer = self.shared.consumer.lock();
        if let Some((value, wake)) = self.shared.pop(&mut consumer) {
            drop(consumer);
            drop(producer);
            if let Some(waker) = wake {
                waker.wake();
            }
            return Poll::Ready(Ok(value));
        }
        if !self.shared.has_senders() {
            return Poll::Ready(Err(RecvError::Disconnected));
        }
        drop(consumer);
        let retired = producer.recv_waiters.register(&mut self.waiter, cx.waker());
        drop(producer);
        drop(retired);
        Poll::Pending
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else { return };
        let (retired, wake) = {
            let mut producer = self.shared.producer.lock();
            if !self.shared.has_senders() {
                return;
            }
            let retired = producer.recv_waiters.remove(id);
            let wake = if matches!(retired, RetryWaiter::Notified)
                && producer.tail != self.shared.consumed.load(Ordering::Relaxed)
            {
                producer.recv_waiters.notify_one()
            } else {
                None
            };
            (retired, wake)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        drop(retired);
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use super::*;

    #[test]
    fn reservations_and_messages_survive_complete_cursor_wraps() {
        let mut shared = Shared::new(3);
        // Start just before the capacity counters wrap, independently of ring position.
        let acquired = usize::MAX - 4;
        shared.producer.get_mut().acquired = acquired;
        shared.producer.get_mut().cached_limit = acquired + 3;
        shared.consumer.get_mut().limit = acquired + 3;
        *shared.capacity_limit.get_mut() = acquired + 3;

        // A held permit must survive both kinds of wrap without taking a FIFO position.
        shared.try_reserve().unwrap();
        for value in (0..128).step_by(2) {
            shared.try_send(value).unwrap();
            shared.try_send(value + 1).unwrap();
            assert_eq!(shared.try_send(999), Err(TrySendError::Full(999)));
            assert_eq!(shared.try_recv(), Ok(value));
            assert_eq!(shared.try_recv(), Ok(value + 1));
            assert_eq!(shared.try_recv(), Err(TryRecvError::Empty));
        }
        // SAFETY: The initial reservation is still held.
        unsafe { shared.send_reserved(128) }.unwrap();
        assert_eq!(shared.try_recv(), Ok(128));
    }

    #[test]
    fn ready_payload_transfers_do_not_acquire_the_opposite_lock() {
        let shared = Shared::new(3);
        {
            let _consumer = shared.consumer.lock();
            shared.try_send(1).unwrap();
        }
        {
            let _producer = shared.producer.lock();
            assert_eq!(shared.try_recv(), Ok(1));
        }
    }

    #[test]
    fn cancelling_a_grant_before_wake_transfers_capacity_exactly_once() {
        let shared = Shared::new(3);
        shared.try_send(0).unwrap();
        shared.try_send(1).unwrap();
        shared.try_send(2).unwrap();

        let mut cx = Context::from_waker(Waker::noop());
        let mut first = Box::pin(shared.reserve());
        let mut next = pin!(shared.reserve());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(next.as_mut().poll(&mut cx).is_pending());

        // Pause the first receiver after granting capacity but before calling wake.
        let (value, wake) = shared.pop(&mut shared.consumer.lock()).unwrap();
        assert_eq!(value, 0);
        assert_eq!(shared.try_reserve(), Err(TrySendError::Full(())));
        drop(first);
        assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(Ok(())));

        // Another receiver frees surplus capacity while the original wake is in flight.
        assert_eq!(shared.try_recv(), Ok(1));
        shared.try_send(3).unwrap();
        wake.unwrap().wake();
        assert_eq!(shared.try_send(4), Err(TrySendError::Full(4)));
        // SAFETY: Spend the grant claimed by next.
        unsafe { shared.send_reserved(4) }.unwrap();
        assert_eq!(shared.try_recv(), Ok(2));
        assert_eq!(shared.try_recv(), Ok(3));
        assert_eq!(shared.try_recv(), Ok(4));
        assert_eq!(shared.try_recv(), Err(TryRecvError::Empty));
    }
}
