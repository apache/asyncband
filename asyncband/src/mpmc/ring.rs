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
// Asyncband serializes completed transfers on each side, caches peer progress, and accounts for
// reservations under the producer lock instead of using per-slot stamps or packed capacity bits.
// Upstream source:
// https://github.com/crossbeam-rs/crossbeam/blob/2920c984290229ab4e0ca0452ef09e48a82063f3/crossbeam-channel/src/flavors/array.rs

use std::future::poll_fn;
use std::mem;
use std::panic::RefUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::mutex::Mutex;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::ring::CachePadded;
use crate::internal::ring::RingSlots;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::waker_batch::WakerBatch;
use crate::mpmc::RecvError;
use crate::mpmc::SendError;
use crate::mpmc::TryRecvError;
use crate::mpmc::TrySendError;
use crate::mpmc::queue::SendWaiter;

/// Bounded storage with separate production and consumption critical sections.
///
/// Each cursor denotes completed payload transfers, not claims. Its owner holds the corresponding
/// lock from the first peer-progress check through the payload move and cursor publication.
/// Cursors wrap at twice the capacity; neither side can lap a peer snapshot before refreshing it.
/// There are no suspended claims outside the locks and no slot stamps or generation assumptions.
pub struct Shared<T> {
    producer: CachePadded<Mutex<Producer>>,
    consumer: CachePadded<Mutex<Consumer>>,
    recv_waiters: Mutex<WaitList<RetryWaiter>>,
    published: CachePadded<AtomicUsize>,
    reclaimed: CachePadded<AtomicUsize>,
    send_waiting: AtomicBool,
    recv_waiting: AtomicBool,
    senders_closed: AtomicBool,
    receivers_closed: AtomicBool,
    sender_count: AtomicUsize,
    receiver_count: AtomicUsize,
    slots: RingSlots<T>,
}

struct Producer {
    cursor: usize,
    cached_reclaimed: usize,
    // All permits and detached grants are counted here; only the producer lock changes it.
    reserved: usize,
    waiters: WaitList<SendWaiter>,
}

struct Consumer {
    cursor: usize,
    cached_published: usize,
}

// SAFETY: Producer and consumer locks each serialize their side's slot accesses. Publication makes
// initialized values visible; reclamation permits reuse only after the value has been moved out.
// Peer snapshots are acquired while holding the owning lock. Values move by ownership, not by
// shared reference, so T only needs to be Send.
unsafe impl<T: Send> Sync for Shared<T> {}

// Payload transfers and state transitions run no caller code. Callbacks and message destruction
// happen after the associated state is settled and locks are released.
impl<T> RefUnwindSafe for Shared<T> {}

impl<T> Shared<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            producer: CachePadded::new(Mutex::new(Producer {
                cursor: 0,
                cached_reclaimed: 0,
                reserved: 0,
                waiters: WaitList::new(),
            })),
            consumer: CachePadded::new(Mutex::new(Consumer {
                cursor: 0,
                cached_published: 0,
            })),
            recv_waiters: Mutex::new(WaitList::new()),
            published: CachePadded::new(AtomicUsize::new(0)),
            reclaimed: CachePadded::new(AtomicUsize::new(0)),
            send_waiting: AtomicBool::new(false),
            recv_waiting: AtomicBool::new(false),
            senders_closed: AtomicBool::new(false),
            receivers_closed: AtomicBool::new(false),
            sender_count: AtomicUsize::new(1),
            receiver_count: AtomicUsize::new(1),
            slots: RingSlots::new(capacity),
        }
    }

    fn has_capacity(&self, producer: &mut Producer) -> bool {
        let used =
            |reclaimed| self.slots.len_between(reclaimed, producer.cursor) + producer.reserved;
        if used(producer.cached_reclaimed) == self.slots.len() {
            // Also the capacity recheck after publishing send_waiting. The matching consumer cursor
            // publication precedes its SeqCst send_waiting check.
            producer.cached_reclaimed = self.reclaimed.load(Ordering::SeqCst);
        }
        used(producer.cached_reclaimed) < self.slots.len()
    }

    fn has_value(&self, consumer: &mut Consumer) -> bool {
        if consumer.cursor == consumer.cached_published {
            // Also the message recheck after receiver registration.
            consumer.cached_published = self.published.load(Ordering::SeqCst);
        }
        consumer.cursor != consumer.cached_published
    }

    /// Requires the producer lock and one unreserved capacity unit.
    fn publish(&self, producer: &mut Producer, value: T) {
        // SAFETY: Initially slots are uninitialized. On reuse, the cached reclaimed range was
        // acquired after consumers finished reading it. Held reservations cannot be spent by
        // other producers, and no sender can advance this cursor while its lock is held.
        unsafe { self.slots.write(producer.cursor, value) };
        producer.cursor = self.slots.advance(producer.cursor);
        self.published.store(producer.cursor, Ordering::SeqCst);
    }

    fn pop(&self, consumer: &mut Consumer) -> Option<T> {
        if !self.has_value(consumer) {
            return None;
        }
        // SAFETY: The acquired publication covers this initialized slot. Only this consumer
        // owns its cursor, and reclamation is published after the move, before allowing reuse.
        let value = unsafe { self.slots.read(consumer.cursor) };
        consumer.cursor = self.slots.advance(consumer.cursor);
        self.reclaimed.store(consumer.cursor, Ordering::SeqCst);
        Some(value)
    }

    pub fn clone_sender(&self) {
        self.sender_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn drop_sender(&self) {
        if self.sender_count.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let mut waiters = {
            let mut waiters = self.recv_waiters.lock();
            self.senders_closed.store(true, Ordering::SeqCst);
            self.recv_waiting.store(false, Ordering::SeqCst);
            mem::replace(&mut *waiters, WaitList::new())
        };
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
        let mut waiters = {
            let mut producer = self.producer.lock();
            // All earlier sends have finished publication; later ones observe the close.
            self.receivers_closed.store(true, Ordering::SeqCst);
            self.send_waiting.store(false, Ordering::SeqCst);
            mem::replace(&mut producer.waiters, WaitList::new())
        };
        while let Some(waker) = waiters.take_waiting_waker() {
            waker.wake();
        }
        drop(waiters);
        self.discard();
    }

    fn discard(&self) {
        let (head, tail) = {
            let mut consumer = self.consumer.lock();
            let tail = self.published.load(Ordering::SeqCst);
            consumer.cached_published = tail;
            (mem::replace(&mut consumer.cursor, tail), tail)
        };
        // SAFETY: The acquired publication covers this range, and the consumer cursor has passed
        // it. Reclamation stays behind it, so no sender can reuse these slots.
        unsafe { self.slots.drop_range(head, tail) };
    }

    pub fn has_senders(&self) -> bool {
        !self.senders_closed.load(Ordering::Acquire)
    }

    pub fn has_receivers(&self) -> bool {
        !self.receivers_closed.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        !self.has_value(&mut self.consumer.lock())
    }

    fn peek(&self) -> Result<(), TryRecvError> {
        let mut consumer = self.consumer.lock();
        if self.has_value(&mut consumer) {
            Ok(())
        } else if self.senders_closed.load(Ordering::Acquire) {
            // Closing is independent of the cursor lock. Acquire the close before rechecking
            // publication so the final sender's messages cannot be mistaken for a drained queue.
            if self.has_value(&mut consumer) {
                Ok(())
            } else {
                Err(TryRecvError::Disconnected)
            }
        } else {
            Err(TryRecvError::Empty)
        }
    }

    fn try_acquire<V>(
        &self,
        value: V,
        acquired: impl FnOnce(&mut Producer, V),
    ) -> Result<(), TrySendError<V>> {
        let mut producer = self.producer.lock();
        if self.receivers_closed.load(Ordering::Relaxed) {
            return Err(TrySendError::Disconnected(value));
        }
        if !self.has_capacity(&mut producer) {
            return Err(TrySendError::Full(value));
        }
        if producer.waiters.is_empty() {
            acquired(&mut producer, value);
            return Ok(());
        }

        // Consumers publish reclamation before notifying senders. Give older waiters their
        // slots first, then use any surplus without waiting for those notifications.
        let mut wakers = WakerBatch::new();
        self.grant_waiters(&mut producer, &mut wakers);
        let result = if producer.waiters.is_empty() && self.has_capacity(&mut producer) {
            acquired(&mut producer, value);
            Ok(())
        } else {
            Err(TrySendError::Full(value))
        };
        drop(producer);
        wakers.wake_all();
        result
    }

    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.try_acquire(value, |producer, value| self.publish(producer, value))?;
        self.notify_receiver();
        Ok(())
    }

    pub async fn send(&self, value: T) -> Result<(), SendError<T>> {
        let value = match self.try_send(value) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Disconnected(value)) => return Err(SendError::new(value)),
            Err(TrySendError::Full(value)) => value,
        };
        let mut value = Some(value);
        // Drop the reservation before the caller's unsent value on cancellation.
        let mut reserve = Reserve {
            shared: self,
            waiter: None,
        };
        let result = poll_fn(|cx| {
            reserve.poll_acquire(cx, |producer| {
                producer.reserved -= 1;
                self.publish(producer, value.take().expect("pending send owns its value"));
            })
        })
        .await;
        match result {
            Ok(()) => {
                self.notify_receiver();
                Ok(())
            }
            Err(_) => Err(SendError::new(
                value.take().expect("failed send owns its value"),
            )),
        }
    }

    pub fn try_reserve(&self) -> Result<(), TrySendError<()>> {
        self.try_acquire((), |producer, ()| producer.reserved += 1)
    }

    pub async fn reserve(&self) -> Result<(), SendError<()>> {
        match self.try_reserve() {
            Ok(()) => return Ok(()),
            Err(TrySendError::Disconnected(())) => return Err(SendError::new(())),
            Err(TrySendError::Full(())) => {}
        }
        let mut reserve = Reserve {
            shared: self,
            waiter: None,
        };
        poll_fn(|cx| reserve.poll_acquire(cx, |_| ())).await
    }

    pub fn send_reserved(&self, value: T) -> Result<(), SendError<T>> {
        {
            let mut producer = self.producer.lock();
            if self.receivers_closed.load(Ordering::Relaxed) {
                return Err(SendError::new(value));
            }
            producer.reserved -= 1;
            self.publish(&mut producer, value);
        }
        self.notify_receiver();
        Ok(())
    }

    pub fn release_reserved(&self) {
        let mut producer = self.producer.lock();
        if self.receivers_closed.load(Ordering::Relaxed) {
            return;
        }
        producer.reserved -= 1;
        if producer.waiters.is_empty() {
            return;
        }
        let mut wakers = WakerBatch::new();
        self.grant_waiters(&mut producer, &mut wakers);
        drop(producer);
        wakers.wake_all();
    }

    fn grant_waiters(&self, producer: &mut Producer, wakers: &mut WakerBatch) {
        while !producer.waiters.is_empty() && self.has_capacity(producer) {
            producer.reserved += 1;
            wakers.push(
                producer
                    .waiters
                    .grant_one()
                    .expect("wait queue is not empty"),
            );
        }
        self.send_waiting
            .store(!producer.waiters.is_empty(), Ordering::SeqCst);
    }

    fn notify_sender(&self) {
        if !self.send_waiting.load(Ordering::SeqCst) {
            return;
        }
        let mut wakers = WakerBatch::new();
        {
            let mut producer = self.producer.lock();
            if !self.receivers_closed.load(Ordering::Relaxed) {
                self.grant_waiters(&mut producer, &mut wakers);
            }
        }
        wakers.wake_all();
    }

    fn notify_receiver(&self) {
        if !self.recv_waiting.load(Ordering::SeqCst) {
            return;
        }
        let wake = {
            let mut waiters = self.recv_waiters.lock();
            let wake = waiters.notify_one();
            self.recv_waiting
                .store(!waiters.is_empty(), Ordering::SeqCst);
            wake
        };
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let value = {
            let mut consumer = self.consumer.lock();
            match self.pop(&mut consumer) {
                Some(value) => value,
                None if self.senders_closed.load(Ordering::Acquire) => {
                    self.pop(&mut consumer).ok_or(TryRecvError::Disconnected)?
                }
                None => return Err(TryRecvError::Empty),
            }
        };
        self.notify_sender();
        Ok(value)
    }

    pub async fn recv(&self) -> Result<T, RecvError> {
        match self.try_recv() {
            Ok(value) => return Ok(value),
            Err(TryRecvError::Disconnected) => return Err(RecvError::Disconnected),
            Err(TryRecvError::Empty) => {}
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
        self.discard();
    }
}

struct Reserve<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Reserve<'_, T> {
    // The callback is internal capacity consumption, never caller-provided code.
    fn poll_acquire<R>(
        &mut self,
        cx: &mut Context<'_>,
        acquired: impl FnOnce(&mut Producer) -> R,
    ) -> Poll<Result<R, SendError<()>>> {
        let mut producer = self.shared.producer.lock();
        if self.shared.receivers_closed.load(Ordering::Relaxed) {
            self.waiter = None;
            return Poll::Ready(Err(SendError::new(())));
        }
        if let Some(id) = self.waiter {
            if matches!(producer.waiters.waiter_mut(id), SendWaiter::Granted) {
                producer.waiters.remove_unlinked_waiter(id);
                self.waiter = None;
                return Poll::Ready(Ok(acquired(&mut producer)));
            }
        } else if producer.waiters.is_empty() {
            // A consumer observing this flag must acquire the producer lock. Recheck before
            // linking the first waiter so an immediately ready acquisition never wakes itself.
            self.shared.send_waiting.store(true, Ordering::SeqCst);
            if self.shared.has_capacity(&mut producer) {
                self.shared.send_waiting.store(false, Ordering::SeqCst);
                producer.reserved += 1;
                return Poll::Ready(Ok(acquired(&mut producer)));
            }
        }
        let retired = producer
            .waiters
            .register_waiter(&mut self.waiter, cx.waker());
        drop(producer);
        drop(retired);
        Poll::Pending
    }
}

impl<T> Drop for Reserve<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else { return };
        let mut wakers = WakerBatch::new();
        let retired = {
            let mut producer = self.shared.producer.lock();
            if self.shared.receivers_closed.load(Ordering::Relaxed) {
                return;
            }
            let retired = producer.waiters.remove(id);
            if matches!(retired, SendWaiter::Granted) {
                producer.reserved -= 1;
            }
            self.shared.grant_waiters(&mut producer, &mut wakers);
            retired
        };
        wakers.wake_all();
        drop(retired);
    }
}

struct Recv<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Recv<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        let mut check_first = self.waiter.is_some();
        loop {
            let state = if check_first {
                self.shared.peek()
            } else {
                check_first = true;
                Err(TryRecvError::Empty)
            };
            match state {
                Ok(()) => {}
                Err(TryRecvError::Disconnected) => {
                    self.waiter = None;
                    return Poll::Ready(Err(RecvError::Disconnected));
                }
                Err(TryRecvError::Empty) => {
                    if !self.register(cx.waker()) {
                        continue;
                    }
                    if self.shared.peek() == Err(TryRecvError::Empty) {
                        return Poll::Pending;
                    }
                }
            }
            // Leave the wait queue before consuming. No notification may be assigned to this
            // future after it takes another value. Neither hot-path lock is nested in the other.
            self.unregister();
            match self.shared.try_recv() {
                Ok(value) => return Poll::Ready(Ok(value)),
                Err(TryRecvError::Disconnected) => {
                    return Poll::Ready(Err(RecvError::Disconnected));
                }
                Err(TryRecvError::Empty) => {}
            }
        }
    }

    fn register(&mut self, waker: &Waker) -> bool {
        let retired = {
            let mut waiters = self.shared.recv_waiters.lock();
            if self.shared.senders_closed.load(Ordering::Relaxed) {
                self.waiter = None;
                return false;
            }
            let retired = waiters.register(&mut self.waiter, waker);
            self.shared.recv_waiting.store(true, Ordering::SeqCst);
            retired
        };
        drop(retired);
        true
    }

    fn unregister(&mut self) {
        let Some(id) = self.waiter.take() else { return };
        let retired = {
            let mut waiters = self.shared.recv_waiters.lock();
            if self.shared.senders_closed.load(Ordering::Relaxed) {
                return;
            }
            let retired = waiters.remove(id);
            self.shared
                .recv_waiting
                .store(!waiters.is_empty(), Ordering::SeqCst);
            retired
        };
        drop(retired);
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else { return };
        let (retired, wake) = {
            let mut waiters = self.shared.recv_waiters.lock();
            if self.shared.senders_closed.load(Ordering::Relaxed) {
                return;
            }
            let retired = waiters.remove(id);
            let wake = if matches!(retired, RetryWaiter::Notified)
                && self.shared.has_value(&mut self.shared.consumer.lock())
            {
                waiters.notify_one()
            } else {
                None
            };
            self.shared
                .recv_waiting
                .store(!waiters.is_empty(), Ordering::SeqCst);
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
    use std::sync::Arc;
    use std::task::Wake;

    use super::*;

    struct CountWakes(AtomicUsize);

    impl Wake for CountWakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn wake_counter() -> (Waker, Arc<CountWakes>) {
        let wakes = Arc::new(CountWakes(AtomicUsize::new(0)));
        (Waker::from(wakes.clone()), wakes)
    }

    fn reservation_state<T>(shared: &Shared<T>) -> (usize, bool) {
        let producer = shared.producer.lock();
        (producer.reserved, !producer.waiters.is_empty())
    }

    #[test]
    fn reservations_and_messages_survive_complete_cursor_wraps() {
        let shared = Shared::new(3);
        for round in 0..32 {
            shared.try_reserve().unwrap();
            shared.try_send(round * 3).unwrap();
            shared.try_send(round * 3 + 1).unwrap();
            assert_eq!(shared.try_send(999), Err(TrySendError::Full(999)));
            shared.send_reserved(round * 3 + 2).unwrap();
            for value in round * 3..round * 3 + 3 {
                assert_eq!(shared.try_recv(), Ok(value));
            }
            assert_eq!(shared.try_recv(), Err(TryRecvError::Empty));
            assert_eq!(reservation_state(&shared), (0, false));
            // These are complete cursor-value wraps, not just slot-index wraps.
            let expected = if round % 2 == 0 { 3 } else { 0 };
            assert_eq!(shared.published.load(Ordering::Relaxed), expected);
            assert_eq!(shared.reclaimed.load(Ordering::Relaxed), expected);
        }

        // Hold one reservation across many cursor wraps on a 2-slot ring.
        let shared = Shared::new(2);
        shared.try_reserve().unwrap();
        for value in 0..128 {
            shared.try_send(value).unwrap();
            assert_eq!(shared.try_send(999), Err(TrySendError::Full(999)));
            assert_eq!(shared.try_recv(), Ok(value));
            assert_eq!(reservation_state(&shared), (1, false));
        }
        shared.send_reserved(128).unwrap();
        assert_eq!(shared.try_recv(), Ok(128));
        assert_eq!(reservation_state(&shared), (0, false));
    }

    #[test]
    fn ready_payload_transfers_do_not_acquire_the_opposite_lock() {
        let shared = Shared::new(2);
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
    fn try_operations_can_use_capacity_left_after_older_waiters() {
        for reserve in [false, true] {
            let shared = Shared::new(2);
            shared.clone_receiver();
            shared.try_send(1).unwrap();
            shared.try_send(2).unwrap();
            let (waker, wakes) = wake_counter();
            let mut cx = Context::from_waker(&waker);
            let mut first = pin!(shared.reserve());
            assert!(first.as_mut().poll(&mut cx).is_pending());

            // Both receivers have reclaimed a slot but have yet to notify the producer.
            assert_eq!(shared.pop(&mut shared.consumer.lock()), Some(1));
            assert_eq!(shared.pop(&mut shared.consumer.lock()), Some(2));
            if reserve {
                shared.try_reserve().unwrap();
                shared.send_reserved(3).unwrap();
            } else {
                shared.try_send(3).unwrap();
            }
            assert_eq!(shared.try_send(4), Err(TrySendError::Full(4)));
            shared.notify_sender();
            shared.notify_sender();
            assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
            assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
            shared.send_reserved(4).unwrap();
            // With just one reclamation the next waiter owns all available capacity.
            let mut next = pin!(shared.send(5));
            assert!(next.as_mut().poll(&mut cx).is_pending());
            assert_eq!(shared.pop(&mut shared.consumer.lock()), Some(3));
            assert_eq!(shared.try_reserve(), Err(TrySendError::Full(())));
            shared.notify_sender();
            assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
            assert_eq!(shared.try_recv(), Ok(4));
            assert_eq!(shared.try_recv(), Ok(5));
        }
    }

    #[test]
    fn a_ready_reservation_only_wakes_older_waiters() {
        let shared = Shared::new(2);
        shared.clone_receiver();
        shared.try_send(1).unwrap();
        shared.try_send(2).unwrap();
        let (first_waker, first_wakes) = wake_counter();
        let mut cx = Context::from_waker(&first_waker);
        let mut first = pin!(shared.reserve());
        assert!(first.as_mut().poll(&mut cx).is_pending());

        assert_eq!(shared.pop(&mut shared.consumer.lock()), Some(1));
        assert_eq!(shared.pop(&mut shared.consumer.lock()), Some(2));
        let (second_waker, second_wakes) = wake_counter();
        assert_eq!(
            pin!(shared.reserve()).poll(&mut Context::from_waker(&second_waker)),
            Poll::Ready(Ok(()))
        );
        assert_eq!(first_wakes.0.load(Ordering::Relaxed), 1);
        assert_eq!(second_wakes.0.load(Ordering::Relaxed), 0);
        assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }

    #[test]
    fn receiver_that_takes_a_silently_published_value_leaves_the_wait_queue() {
        let shared = Shared::new(2);
        shared.clone_receiver();
        let (first_waker, first_wakes) = wake_counter();
        let (second_waker, second_wakes) = wake_counter();
        let mut first = Recv {
            shared: &shared,
            waiter: None,
        };
        let mut second = Recv {
            shared: &shared,
            waiter: None,
        };
        assert!(
            first
                .poll(&mut Context::from_waker(&first_waker))
                .is_pending()
        );
        assert!(
            second
                .poll(&mut Context::from_waker(&second_waker))
                .is_pending()
        );
        // Delay notification after publication; a spurious poll must remove its registration.
        shared.publish(&mut shared.producer.lock(), 1);
        assert_eq!(
            first.poll(&mut Context::from_waker(&first_waker)),
            Poll::Ready(Ok(1))
        );
        shared.try_send(2).unwrap();
        assert_eq!(first_wakes.0.load(Ordering::Relaxed), 0);
        assert_eq!(second_wakes.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            second.poll(&mut Context::from_waker(&second_waker)),
            Poll::Ready(Ok(2))
        );
    }
}
