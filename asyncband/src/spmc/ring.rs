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

use std::cell::UnsafeCell;
use std::future::poll_fn;
use std::hint;
use std::mem;
use std::panic::RefUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::thread;

use crate::internal::mutex::Mutex;
use crate::internal::register_waker;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::ring::CachePadded;
use crate::internal::ring::RingSlots;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::spmc::RecvError;
use crate::spmc::SendError;
use crate::spmc::TryRecvError;
use crate::spmc::TrySendError;

// The high bit closes publication in `published`, and owns the short consumer claim gate in
// `consumer.position`. The cursor portion always stays in 0..2*capacity.
const FLAG: usize = 1 << (usize::BITS - 1);

// A claim normally covers one slot move. A holder that stays longer was likely preempted, so
// waiting receivers stop spinning and yield to let it run.
const CLAIM_SPINS: u32 = 64;

struct Producer {
    published: AtomicUsize,
    // Only the unique producer accesses this cache.
    cached_reclaimed: UnsafeCell<usize>,
}

struct Consumer {
    position: AtomicUsize,
    // Only the owner of the claim gate accesses this cache.
    cached_published: UnsafeCell<usize>,
}

struct Control {
    receivers: usize,
    recv_waiters: WaitList<RetryWaiter>,
    send_waker: Option<Waker>,
}

/// Bounded SPMC ring with a unique lockless producer and a short consumer claim gate.
///
/// Each side caches the peer cursor and refreshes it only when its cached range is exhausted.
/// Reclamation is published after moving the value out, so no per-slot completion flags are
/// needed. Wait queues and endpoint counts share `control` off the uncontended transfer path.
#[repr(C)]
pub struct Shared<T> {
    producer: CachePadded<Producer>,
    consumer: CachePadded<Consumer>,
    slots: RingSlots<T>,
    sender_closed: AtomicBool,
    recv_waiting: AtomicBool,
    send_waiting: AtomicBool,
    control: CachePadded<Mutex<Control>>,
}

// SAFETY: There is one producer as required by the unsafe producer methods. The consumer gate
// protects index claims, payload reads, and the non-atomic publication cache. The unique producer
// alone accesses the reclamation cache. Publication and reclamation cursors order all cross-thread
// payload accesses; reclamation advances only after the value is moved out. T: Send permits moves.
unsafe impl<T: Send> Sync for Shared<T> {}

// Publication, reclamation, and cache updates run no caller code. Discard settles the cursors
// before running destructors, and its claim guard releases them even if one unwinds.
impl<T> RefUnwindSafe for Shared<T> {}

impl<T> Shared<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            producer: CachePadded::new(Producer {
                published: AtomicUsize::new(0),
                cached_reclaimed: UnsafeCell::new(0),
            }),
            consumer: CachePadded::new(Consumer {
                position: AtomicUsize::new(0),
                cached_published: UnsafeCell::new(0),
            }),
            slots: RingSlots::new(capacity),
            sender_closed: AtomicBool::new(false),
            recv_waiting: AtomicBool::new(false),
            send_waiting: AtomicBool::new(false),
            control: CachePadded::new(Mutex::new(Control {
                receivers: 1,
                recv_waiters: WaitList::new(),
                send_waker: None,
            })),
        }
    }

    /// Reports whether the slot at producer cursor `next` is free, refreshing the cached
    /// reclamation cursor only when its range is exhausted.
    ///
    /// # Safety
    ///
    /// Only the unique producer may call this.
    unsafe fn has_capacity(&self, next: usize) -> bool {
        let full_head = self.slots.opposite(next);
        // SAFETY: Only this ring's unique producer accesses its reclamation cache.
        let reclaimed = unsafe { &mut *self.producer.cached_reclaimed.get() };
        if *reclaimed == full_head {
            *reclaimed = self.consumer.position.load(Ordering::SeqCst) & !FLAG;
        }
        *reclaimed != full_head
    }

    fn is_closed(&self) -> bool {
        self.producer.published.load(Ordering::SeqCst) & FLAG != 0
    }

    pub fn has_sender(&self) -> bool {
        !self.sender_closed.load(Ordering::SeqCst)
    }

    pub fn has_receivers(&self) -> bool {
        !self.is_closed()
    }

    pub fn is_empty(&self) -> bool {
        !self.claim().has_value()
    }

    fn claim(&self) -> Claim<'_, T> {
        let mut head = self.consumer.position.load(Ordering::SeqCst);
        loop {
            if head & FLAG != 0 {
                head = self.wait_unclaimed();
            }
            match self.consumer.position.compare_exchange_weak(
                head,
                head | FLAG,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Claim { shared: self, head },
                Err(current) => head = current,
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn wait_unclaimed(&self) -> usize {
        let mut spins = 0;
        loop {
            if spins < CLAIM_SPINS {
                spins += 1;
                hint::spin_loop();
            } else {
                thread::yield_now();
            }
            let head = self.consumer.position.load(Ordering::SeqCst);
            if head & FLAG == 0 {
                return head;
            }
        }
    }

    fn pop_ring(&self) -> Option<T> {
        let mut claim = self.claim();
        if !claim.has_value() {
            return None;
        }
        // SAFETY: This consumer claimed a published index exclusively. The acquired publication
        // cache makes the initialized value visible. The producer cannot reuse the slot until the
        // guard releases the advanced cursor, after this read. Moving T runs no caller code.
        let value = unsafe { self.slots.read(claim.head) };
        claim.head = self.slots.advance(claim.head);
        drop(claim);
        Some(value)
    }

    fn discard(&self) {
        let mut claim = self.claim();
        let head = claim.head;
        claim.head = self.producer.published.load(Ordering::SeqCst) & !FLAG;
        // SAFETY: Only the gate owner accesses the publication cache.
        unsafe { *self.consumer.cached_published.get() = claim.head };
        // SAFETY: The gate excludes other consumers and makes the producer see the old head, so it
        // cannot reuse these published slots until the guard releases the advanced cursor. The
        // guard does so even if a destructor unwinds.
        unsafe { self.slots.drop_range(head, claim.head) };
    }

    fn update_recv_waiting(&self, control: &Control) {
        self.recv_waiting
            .store(!control.recv_waiters.is_empty(), Ordering::SeqCst);
    }

    fn notify_receiver(&self) {
        if !self.recv_waiting.load(Ordering::SeqCst) {
            return;
        }
        let wake = {
            let mut control = self.control.lock();
            let wake = control.recv_waiters.notify_one();
            self.update_recv_waiting(&control);
            wake
        };
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    fn take_send_waker(&self, control: &mut Control) -> Option<Waker> {
        let wake = control.send_waker.take()?;
        self.send_waiting.store(false, Ordering::SeqCst);
        Some(wake)
    }

    fn notify_sender(&self) {
        if !self.send_waiting.load(Ordering::SeqCst) {
            return;
        }
        let wake = self.take_send_waker(&mut self.control.lock());
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    pub fn drop_sender(&self) {
        let mut waiters = {
            let mut control = self.control.lock();
            self.sender_closed.store(true, Ordering::SeqCst);
            self.recv_waiting.store(false, Ordering::SeqCst);
            mem::replace(&mut control.recv_waiters, WaitList::new())
        };
        while let Some(waker) = waiters.notify_one() {
            waker.wake();
        }
    }

    pub fn clone_receiver(&self) {
        self.control.lock().receivers += 1;
    }

    pub fn drop_receiver(&self) {
        let wake = {
            let mut control = self.control.lock();
            control.receivers -= 1;
            if control.receivers != 0 {
                return;
            }
            // Competes with publication, not with payload initialization. An unpublished value
            // remains owned by its producer, which returns it after its publication CAS fails.
            self.producer.published.fetch_or(FLAG, Ordering::SeqCst);
            self.take_send_waker(&mut control)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        self.discard();
    }

    /// # Safety
    ///
    /// The caller must be this queue's only producer, and its calls must not overlap.
    pub unsafe fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        // Only this producer advances the cursor bits.
        let next = self.producer.published.load(Ordering::Relaxed) & !FLAG;
        // SAFETY: The caller is the unique producer.
        if !unsafe { self.has_capacity(next) } {
            return Err(if self.is_closed() {
                TrySendError::Disconnected(value)
            } else {
                TrySendError::Full(value)
            });
        }
        // SAFETY: Slots are initially uninitialized. On reuse, the cached reclaimed range was
        // acquired after consumers finished moving its values out. The unique producer cannot
        // overrun it without refreshing the cache. Consumers cannot see this value until
        // publication.
        unsafe { self.slots.write(next, value) };
        match self.producer.published.compare_exchange(
            next,
            self.slots.advance(next),
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            // A receiver or close may already have taken the value. Do not access the slot.
            Ok(_) => {
                self.notify_receiver();
                Ok(())
            }
            Err(closed) => {
                // Only this producer changes the cursor, so a strong CAS fails only when close
                // sets the high bit. This value was never published and remains producer-owned.
                debug_assert_ne!(closed & FLAG, 0);
                // SAFETY: No consumer can claim this unpublished slot.
                let value = unsafe { self.slots.read(next) };
                Err(TrySendError::Disconnected(value))
            }
        }
    }

    /// # Safety
    ///
    /// The caller must be this queue's only producer, and its calls must not overlap.
    pub unsafe fn try_reserve(&self) -> Result<(), TrySendError<()>> {
        // Only this producer advances the cursor bits.
        let next = self.producer.published.load(Ordering::Relaxed) & !FLAG;
        // SAFETY: The caller is the unique producer.
        let has_capacity = unsafe { self.has_capacity(next) };
        // Discard frees queued slots only after close. Checking close after capacity keeps them
        // from being reported as reservable.
        if self.is_closed() {
            Err(TrySendError::Disconnected(()))
        } else if has_capacity {
            Ok(())
        } else {
            Err(TrySendError::Full(()))
        }
    }

    /// # Safety
    ///
    /// The caller must be the unique producer, with no overlapping producer calls across the await.
    pub async unsafe fn send(&self, value: T) -> Result<(), SendError<T>> {
        // SAFETY: The caller remains the only producer throughout this operation.
        let value = match unsafe { self.try_send(value) } {
            Ok(()) => return Ok(()),
            Err(TrySendError::Disconnected(value)) => return Err(SendError::new(value)),
            Err(TrySendError::Full(value)) => value,
        };
        // SAFETY: The caller remains the only producer across the await.
        match unsafe { self.reserve().await } {
            // SAFETY: The caller is still the unique producer and now holds available capacity.
            Ok(()) => unsafe { self.send_reserved(value) },
            Err(_) => Err(SendError::new(value)),
        }
    }

    /// # Safety
    ///
    /// The caller must be the unique producer, with no overlapping producer calls across the await.
    pub async unsafe fn reserve(&self) -> Result<(), SendError<()>> {
        // SAFETY: The caller remains the only producer throughout this operation.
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
        let value = match self.pop_ring() {
            Some(value) => value,
            None if self.sender_closed.load(Ordering::SeqCst) => {
                self.pop_ring().ok_or(TryRecvError::Disconnected)?
            }
            None => return Err(TryRecvError::Empty),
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

struct Claim<'a, T> {
    shared: &'a Shared<T>,
    head: usize,
}

impl<T> Claim<'_, T> {
    fn has_value(&mut self) -> bool {
        // SAFETY: This guard exclusively owns the consumer gate. An acquiring gate CAS observes
        // the previous owner's released cache update and the payload publication it acquired.
        let cached = unsafe { &mut *self.shared.consumer.cached_published.get() };
        if self.head == *cached {
            // Once the cached range is exhausted, obtain the next published range. The producer
            // cannot lap this fixed head, since it can never get more than capacity slots ahead.
            *cached = self.shared.producer.published.load(Ordering::SeqCst) & !FLAG;
        }
        self.head != *cached
    }
}

impl<T> Drop for Claim<'_, T> {
    fn drop(&mut self) {
        // Also releases the claim gate when an empty observation leaves the cursor unchanged.
        self.shared
            .consumer
            .position
            .store(self.head, Ordering::SeqCst);
    }
}

struct Reserve<'a, T> {
    shared: &'a Shared<T>,
    registered: bool,
}

impl<T> Reserve<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<()>>> {
        let mut control = self.shared.control.lock();
        if control.receivers == 0 {
            self.registered = false;
            return Poll::Ready(Err(SendError::new(())));
        }
        let next = self.shared.producer.published.load(Ordering::Relaxed) & !FLAG;
        // SAFETY: Only Shared::reserve constructs Reserve, whose caller is the only producer.
        let mut has_capacity = self.registered && unsafe { self.shared.has_capacity(next) };
        let mut retired = None;
        if !has_capacity {
            retired = register_waker(&mut control.send_waker, cx.waker());
            self.registered = true;
            // Reclamation publication precedes the consumer's notification check. Registering
            // before the SeqCst capacity recheck makes it impossible for both sides to miss.
            self.shared.send_waiting.store(true, Ordering::SeqCst);
            // SAFETY: Only Shared::reserve constructs Reserve.
            has_capacity = unsafe { self.shared.has_capacity(next) };
            if !has_capacity {
                drop(control);
                drop(retired);
                return Poll::Pending;
            }
        }
        self.registered = false;
        let registration = self.shared.take_send_waker(&mut control);
        drop(control);
        drop(registration);
        drop(retired);
        Poll::Ready(Ok(()))
    }
}

impl<T> Drop for Reserve<'_, T> {
    fn drop(&mut self) {
        if self.registered {
            let retired = self.shared.take_send_waker(&mut self.shared.control.lock());
            drop(retired);
        }
    }
}

struct Recv<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Recv<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        let mut control = self.shared.control.lock();
        // The sender closes under the control lock.
        let closed = self.shared.sender_closed.load(Ordering::Relaxed);
        if closed {
            self.waiter = None;
        }
        let mut value = if self.waiter.is_some() || closed {
            self.shared.pop_ring()
        } else {
            None
        };
        let mut retired = None;
        if value.is_none() && !closed {
            retired = control.recv_waiters.register(&mut self.waiter, cx.waker());
            self.shared.recv_waiting.store(true, Ordering::SeqCst);
            value = self.shared.pop_ring();
            if value.is_none() {
                drop(control);
                drop(retired);
                return Poll::Pending;
            }
        }
        let registration = self.waiter.take().map(|id| control.recv_waiters.remove(id));
        if registration.is_some() {
            self.shared.update_recv_waiting(&control);
        }
        let wake = if value.is_some() {
            self.shared.take_send_waker(&mut control)
        } else {
            None
        };
        drop(control);
        if let Some(waker) = wake {
            waker.wake();
        }
        drop(registration);
        drop(retired);
        Poll::Ready(value.ok_or(RecvError::Disconnected))
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else {
            return;
        };
        let (retired, wake) = {
            let mut control = self.shared.control.lock();
            if self.shared.sender_closed.load(Ordering::Relaxed) {
                return;
            }
            let retired = control.recv_waiters.remove(id);
            let wake = if matches!(retired, RetryWaiter::Notified) && !self.shared.is_empty() {
                control.recv_waiters.notify_one()
            } else {
                None
            };
            self.shared.update_recv_waiting(&control);
            (retired, wake)
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        drop(retired);
    }
}
