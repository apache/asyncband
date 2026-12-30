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
use std::fmt;
use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::panic::RefUnwindSafe;
use std::panic::UnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;

use crate::broadcast::mpmc::common;
use crate::broadcast::mpmc::common::Received;
use crate::broadcast::mpmc::error::RecvError;
use crate::broadcast::mpmc::error::TryRecvError;
use crate::broadcast::mpmc::error::TrySendError;
use crate::internal::cache_padded::CachePadded;
use crate::internal::mutex::Mutex;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::waker_batch::WakerBatch;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

#[cfg(test)]
mod tests;

/// Creates a new broadcast channel that retains at most `capacity` messages.
///
/// Every accepted value stays readable by every receiver that was active when it was accepted.
/// While at least one receiver is active, once retained messages and held [`Permit`]s fill
/// `capacity`, [`BoundedSender::send`] waits and [`BoundedSender::try_send`] reports
/// [`TrySendError::Full`] until the slowest active receiver frees a message, all receivers are
/// dropped, or an unused [`Permit`] is dropped. [`BoundedSender::reserve`] and
/// [`BoundedSender::try_reserve`] enforce the same `capacity` limit even when no receivers are
/// active, waiting or returning [`TrySendError::Full`] until a slot is freed.
///
/// Waiting producers are woken as capacity frees without reserving a slot for them, so a
/// concurrent [`BoundedSender::try_send`] or [`BoundedSender::try_reserve`] can claim freed
/// capacity first. Publication is indivisible: cancelling a `send` future or dropping a
/// [`Permit`] never leaves a gap in the committed order.
///
/// # Panics
///
/// Panics if `capacity` is zero.
///
/// # Examples
///
/// ```
/// use asyncband::broadcast::mpmc;
/// use asyncband::broadcast::mpmc::TrySendError;
///
/// let (tx, mut fast) = mpmc::bounded(2);
/// let slow = tx.subscribe();
/// tx.try_send(1).unwrap();
/// tx.try_send(2).unwrap();
///
/// // Both messages are still unread by `slow`.
/// assert_eq!(*fast.try_recv().unwrap(), 1);
/// assert_eq!(tx.retained_message_count(), 2);
/// assert_eq!(tx.try_send(3), Err(TrySendError::Full(3)));
///
/// // Dropping `slow` frees the first slot. `fast` still needs the second message.
/// drop(slow);
/// assert_eq!(tx.retained_message_count(), 1);
/// tx.try_send(3).unwrap();
/// ```
#[track_caller]
pub fn bounded<T>(capacity: usize) -> (BoundedSender<T>, BoundedReceiver<T>) {
    assert!(
        capacity > 0,
        "broadcast bounded channel requires capacity > 0"
    );

    let shared = Arc::new(Shared::new(capacity));
    let sender = BoundedSender {
        shared: shared.clone(),
    };
    let receiver = BoundedReceiver { shared, next: 0 };
    (sender, receiver)
}

struct Control {
    /// Next committed message version.
    next_pos: u64,
    /// Receivers that see publications committed from now on.
    active_receivers: usize,
    /// Messages covered by live permits.
    reserved: usize,
    /// Messages accepted while at least one receiver was active.
    committed: u64,
    recv_waiters: WakerSet,
    send_waiters: WaitList<RetryWaiter>,
}

impl Control {
    const fn new() -> Self {
        Self {
            next_pos: 0,
            active_receivers: 1,
            reserved: 0,
            committed: 0,
            recv_waiters: WakerSet::new(),
            send_waiters: WaitList::new(),
        }
    }
}

/// One retained message shared by every receiver active at publication.
///
/// `remaining` counts the receivers that have not yet read or dropped the message. Receivers clone
/// the shared payload concurrently while the sender only overwrites the slot after the previous
/// message's last remaining receiver has released it.
struct Slot<T> {
    remaining: AtomicUsize,
    msg: UnsafeCell<Option<Arc<T>>>,
}

// SAFETY: Slot reads only clone the shared `Arc` while `remaining` keeps the message retained.
// The last receiver takes the slot value and clears `remaining` before capacity is released, and
// the sender only writes a new message after acquiring that released capacity.
unsafe impl<T: Send + Sync> Sync for Slot<T> {}

impl<T> Slot<T> {
    const fn new() -> Self {
        Self {
            remaining: AtomicUsize::new(0),
            msg: UnsafeCell::new(None),
        }
    }

    /// # Safety
    ///
    /// The caller must own one remaining receive for this slot, and the slot must be retained.
    #[inline]
    unsafe fn clone_msg(&self) -> Arc<T> {
        // SAFETY: A remaining receiver keeps the message published and no writer accesses it.
        unsafe {
            (*self.msg.get())
                .as_ref()
                .expect("retained slot must hold a message")
                .clone()
        }
    }

    /// # Safety
    ///
    /// The caller must be the last remaining receiver for this slot.
    #[inline]
    unsafe fn take_msg(&self) -> Arc<T> {
        // SAFETY: All other receivers have already released the slot, so no reader accesses it.
        unsafe {
            (*self.msg.get())
                .take()
                .expect("retained slot must hold a message")
        }
    }

    /// # Safety
    ///
    /// The caller must have exclusive write access after all previous receivers released the slot.
    #[inline]
    unsafe fn write_msg(&self, msg: Arc<T>) {
        // SAFETY: The previous occupant was taken by its last receiver; no reader can access it.
        unsafe { *self.msg.get() = Some(msg) };
    }
}

struct Shared<T> {
    control: Mutex<Control>,
    slots: Box<[Slot<T>]>,
    capacity: usize,
    senders: AtomicUsize,
    /// Committed tail version, updated after a slot write so receivers can read lock-free.
    published: AtomicU64,
    /// Messages released by every receiver eligible to read them.
    reclaimed: CachePadded<AtomicU64>,
    /// Whether any producer is linked on `control.send_waiters`.
    send_waiting: CachePadded<AtomicBool>,
}

// SAFETY: Payload access is synchronized by the per-slot remaining counts and the control lock's
// publication/reclamation protocol. Values move or are shared as `Arc<T>`, which requires
// `T: Send + Sync`.
unsafe impl<T: Send + Sync> Send for Shared<T> {}
unsafe impl<T: Send + Sync> Sync for Shared<T> {}

impl<T> UnwindSafe for Shared<T> {}
impl<T> RefUnwindSafe for Shared<T> {}

impl<T> Shared<T> {
    fn new(capacity: usize) -> Self {
        Self {
            control: Mutex::new(Control::new()),
            slots: (0..capacity).map(|_| Slot::new()).collect(),
            capacity,
            senders: AtomicUsize::new(1),
            published: AtomicU64::new(0),
            reclaimed: CachePadded(AtomicU64::new(0)),
            send_waiting: CachePadded(AtomicBool::new(false)),
        }
    }

    #[inline]
    fn slot_index(&self, pos: u64) -> usize {
        (pos % self.capacity as u64) as usize
    }

    #[inline]
    fn unread(&self, next: u64) -> usize {
        let published = self.published.load(Ordering::Acquire);
        usize::try_from(published.saturating_sub(next))
            .expect("unread broadcast message count exceeds usize")
    }

    #[inline]
    fn has_capacity(&self, control: &Control) -> bool {
        let retained = control
            .committed
            .saturating_sub(self.reclaimed.load(Ordering::SeqCst));
        retained.saturating_add(control.reserved as u64) < self.capacity as u64
    }

    #[inline]
    fn update_send_waiting(&self, control: &Control) {
        if control.send_waiters.is_empty() {
            self.send_waiting.store(false, Ordering::Release);
        } else {
            self.send_waiting.store(true, Ordering::SeqCst);
        }
    }

    #[inline]
    fn write_slot(&self, pos: u64, active: usize, msg: Arc<T>) {
        let slot = &self.slots[self.slot_index(pos)];
        debug_assert_eq!(slot.remaining.load(Ordering::Relaxed), 0);
        // SAFETY: Capacity accounting guarantees no receiver still owns this ring slot. The
        // published tail orders the write before any receiver can observe this position.
        unsafe { slot.write_msg(msg) };
        slot.remaining.store(active, Ordering::Release);
    }

    fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let mut unretained = Some(value);
        let mut wakers = WakerBatch::new();
        {
            let mut control = self.control.lock();
            let active = control.active_receivers;
            if active != 0 && !self.has_capacity(&control) {
                return Err(TrySendError::Full(unretained.take().unwrap()));
            }
            let next = control
                .next_pos
                .checked_add(1)
                .expect("broadcast channel version counter overflowed");
            let pos = control.next_pos;
            if active != 0 {
                let msg = Arc::new(unretained.take().unwrap());
                self.write_slot(pos, active, msg);
                control.committed += 1;
            }
            control.next_pos = next;
            self.published.store(next, Ordering::Release);
            control.recv_waiters.drain_into(&mut wakers);
        }
        wakers.wake_all();
        Ok(())
    }

    fn try_reserve(&self) -> Result<(), TrySendError<()>> {
        let mut control = self.control.lock();
        if !self.has_capacity(&control) {
            return Err(TrySendError::Full(()));
        }
        control.reserved += 1;
        Ok(())
    }

    fn subscribe(&self) -> u64 {
        let mut control = self.control.lock();
        control.active_receivers += 1;
        control.next_pos
    }

    fn drop_sender(&self) {
        if self.senders.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let waiters = {
            let mut control = self.control.lock();
            mem::take(&mut control.recv_waiters)
        };
        waiters.wake_all();
    }

    fn drop_receiver(&self, next: u64) {
        let mut wakers = WakerBatch::new();
        let reclaimed = {
            let mut control = self.control.lock();
            control.active_receivers -= 1;
            let tail = control.next_pos;
            let mut reclaimed = Vec::new();
            let mut freed = 0;
            for pos in next..tail {
                let slot = &self.slots[self.slot_index(pos)];
                let previous = slot.remaining.fetch_sub(1, Ordering::AcqRel);
                debug_assert!(previous > 0);
                if previous == 1 {
                    // SAFETY: This receiver was the last remaining receiver for the slot.
                    reclaimed.push(unsafe { slot.take_msg() });
                    freed += 1;
                }
            }
            if freed != 0 {
                self.reclaimed.fetch_add(freed as u64, Ordering::SeqCst);
            }
            if control.active_receivers == 0 {
                control.send_waiters.notify_all(&mut wakers);
            } else {
                control.send_waiters.notify_up_to(freed, &mut wakers);
            }
            self.update_send_waiting(&control);
            reclaimed
        };
        // Wake producers before payload destructors can panic, and run both unlocked.
        wakers.wake_all();
        drop(reclaimed);
    }

    fn publish_reserved(&self, unretained: &mut Option<T>, permit: &mut Permit<'_, T>) {
        let mut sender_waker = None;
        let mut wakers = WakerBatch::new();
        {
            let mut control = self.control.lock();
            let next = control
                .next_pos
                .checked_add(1)
                .expect("broadcast channel version counter overflowed");
            let pos = control.next_pos;
            let active = control.active_receivers;
            if active != 0 {
                let msg = Arc::new(unretained.take().unwrap());
                self.write_slot(pos, active, msg);
                control.committed += 1;
            }
            control.next_pos = next;
            self.published.store(next, Ordering::Release);
            permit.shared = None;
            control.reserved -= 1;
            if active == 0 {
                sender_waker = control.send_waiters.notify_one();
            }
            self.update_send_waiting(&control);
            control.recv_waiters.drain_into(&mut wakers);
        }
        if let Some(waker) = sender_waker {
            waker.wake();
        }
        wakers.wake_all();
    }

    fn try_receive(&self, next: &mut u64) -> Result<Received<T>, TryRecvError> {
        let published = self.published.load(Ordering::Acquire);
        if *next < published {
            return Ok(self.read_slot(next));
        }
        if self.senders.load(Ordering::Acquire) == 0 {
            // Recheck after observing sender termination so a publication committed before the last
            // sender dropped is still delivered before disconnection.
            let published = self.published.load(Ordering::Acquire);
            if *next < published {
                return Ok(self.read_slot(next));
            }
            return Err(TryRecvError::Disconnected);
        }
        Err(TryRecvError::Empty)
    }

    fn read_slot(&self, next: &mut u64) -> Received<T> {
        let pos = *next;
        let slot = &self.slots[self.slot_index(pos)];
        let (msg, reclaimed) = if slot.remaining.load(Ordering::Acquire) == 1 {
            // SAFETY: This receiver is the only remaining reader for the slot.
            let msg = unsafe { slot.take_msg() };
            slot.remaining.store(0, Ordering::Release);
            (msg, true)
        } else {
            // SAFETY: The slot remains retained until this receiver decrements `remaining`.
            let msg = unsafe { slot.clone_msg() };
            let previous = slot.remaining.fetch_sub(1, Ordering::AcqRel);
            if previous == 1 {
                // Other receivers finished while this one cloned, so it also retires the slot.
                // SAFETY: The fetch_sub made this receiver the last remaining reader.
                let original = unsafe { slot.take_msg() };
                drop(msg);
                (original, true)
            } else {
                (msg, false)
            }
        };
        *next += 1;
        if reclaimed {
            self.reclaimed.fetch_add(1, Ordering::SeqCst);
            if self.send_waiting.load(Ordering::SeqCst) {
                let sender_waker = {
                    let mut control = self.control.lock();
                    let waker = control.send_waiters.notify_one();
                    self.update_send_waiting(&control);
                    waker
                };
                if let Some(waker) = sender_waker {
                    waker.wake();
                }
            }
        }
        Received { msg, reclaimed }
    }

    #[cfg(test)]
    fn set_tail(&self, tail: u64) {
        let mut control = self.control.lock();
        assert_eq!(control.committed, self.reclaimed.load(Ordering::SeqCst));
        control.next_pos = tail;
        self.published.store(tail, Ordering::Release);
    }
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        let mut messages = Vec::new();
        for slot in &self.slots {
            // SAFETY: Exclusive access means no receiver or sender can access the slots.
            if let Some(msg) = unsafe { (*slot.msg.get()).take() } {
                messages.push(msg);
            }
        }
        drop(messages);
    }
}

struct SendWait<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Drop for SendWait<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else {
            return;
        };
        let (retired, next_waker) = {
            let mut control = self.shared.control.lock();
            let retired = control.send_waiters.remove(id);
            // Hand an unconsumed notification to the next producer while capacity remains.
            let next_waker = if matches!(&retired, RetryWaiter::Notified)
                && self.shared.has_capacity(&control)
            {
                control.send_waiters.notify_one()
            } else {
                None
            };
            self.shared.update_send_waiting(&control);
            (retired, next_waker)
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
        drop(retired);
    }
}

impl<'a, T> SendWait<'a, T> {
    fn poll_reserve(&mut self, cx: &mut Context<'_>) -> Poll<Permit<'a, T>> {
        let mut control = self.shared.control.lock();
        if !self.shared.has_capacity(&control) {
            let retired_waker = control.send_waiters.register(&mut self.waiter, cx.waker());
            self.shared.update_send_waiting(&control);
            if !self.shared.has_capacity(&control) {
                drop(control);
                drop(retired_waker);
                return Poll::Pending;
            }
            let retired_waiter = self.waiter.take().map(|id| control.send_waiters.remove(id));
            self.shared.update_send_waiting(&control);
            control.reserved += 1;
            drop(control);
            drop(retired_waker);
            drop(retired_waiter);
            return Poll::Ready(Permit {
                shared: Some(self.shared),
            });
        }
        let retired_waiter = self.waiter.take().map(|id| control.send_waiters.remove(id));
        self.shared.update_send_waiting(&control);
        control.reserved += 1;
        drop(control);
        drop(retired_waiter);
        Poll::Ready(Permit {
            shared: Some(self.shared),
        })
    }
}

/// The sending side of a bounded broadcast channel.
///
/// Cloning this handle adds another producer. Dropping the final sender disconnects
/// the channel. Each receiver may drain its own buffered messages before observing disconnection.
pub struct BoundedSender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for BoundedSender<T> {
    fn clone(&self) -> Self {
        // Relaxed is enough because borrowing `&self` keeps `senders > 0`; terminal disconnection
        // synchronizes through the `AcqRel` decrement chain in `Drop`.
        self.shared.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> fmt::Debug for BoundedSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedSender").finish_non_exhaustive()
    }
}

impl<T> Drop for BoundedSender<T> {
    fn drop(&mut self) {
        self.shared.drop_sender();
    }
}

impl<T> BoundedSender<T> {
    /// Broadcasts a value to all active receivers, waiting for capacity if the channel is full.
    ///
    /// The wait ends when the slowest active receiver consumes a retained message, a lagging
    /// receiver is dropped, or an unused [`Permit`] is dropped. If no receivers are active, the
    /// message is dropped immediately and this returns without waiting.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future does not publish the value and drops the unsent input. Publication
    /// is indivisible: it cannot leave a reserved but unfilled position in the message order. Use
    /// [`reserve`](Self::reserve) to wait for capacity before constructing a value.
    ///
    /// # Panics
    ///
    /// Panics if the internal message version counter overflows. After `u64::MAX` successful
    /// publications on one channel instance, the next attempt to publish a message panics.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// let (publisher, mut receiver) = mpmc::bounded(1);
    /// publisher.send("ready").await;
    /// assert_eq!(*receiver.recv().await.unwrap(), "ready");
    /// # }
    /// ```
    pub async fn send(&self, value: T) {
        struct SendState<'a, T> {
            // Declared first so dropping a pending send releases its waiter and wakes any follower
            // before running `value`'s destructor.
            wait: SendWait<'a, T>,
            value: Option<T>,
        }

        impl<T> SendState<'_, T> {
            fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<()> {
                let unretained;
                let retired_waiter;
                let retired_waker;
                let mut wakers = WakerBatch::new();
                {
                    let mut control = self.wait.shared.control.lock();
                    let active = control.active_receivers;
                    retired_waker = if active != 0 && !self.wait.shared.has_capacity(&control) {
                        let retired_waker = control
                            .send_waiters
                            .register(&mut self.wait.waiter, cx.waker());
                        self.wait.shared.update_send_waiting(&control);
                        if !self.wait.shared.has_capacity(&control) {
                            drop(control);
                            drop(retired_waker);
                            return Poll::Pending;
                        }
                        retired_waker
                    } else {
                        None
                    };
                    assert!(
                        self.value.is_some(),
                        "bounded broadcast send polled after completion"
                    );
                    let Some(next) = control.next_pos.checked_add(1) else {
                        let retired_waiter = self
                            .wait
                            .waiter
                            .take()
                            .map(|id| control.send_waiters.remove(id));
                        let next_waker = if matches!(&retired_waiter, Some(RetryWaiter::Notified))
                            && self.wait.shared.has_capacity(&control)
                        {
                            control.send_waiters.notify_one()
                        } else {
                            None
                        };
                        self.wait.shared.update_send_waiting(&control);
                        drop(control);
                        if let Some(waker) = next_waker {
                            waker.wake();
                        }
                        drop(retired_waker);
                        drop(retired_waiter);
                        panic!("broadcast channel version counter overflowed");
                    };
                    let pos = control.next_pos;
                    if active != 0 {
                        let msg = Arc::new(self.value.take().expect("send value must exist"));
                        self.wait.shared.write_slot(pos, active, msg);
                        control.committed += 1;
                    }
                    control.next_pos = next;
                    self.wait.shared.published.store(next, Ordering::Release);
                    unretained = self.value.take();
                    retired_waiter = self
                        .wait
                        .waiter
                        .take()
                        .map(|id| control.send_waiters.remove(id));
                    self.wait.shared.update_send_waiting(&control);
                    control.recv_waiters.drain_into(&mut wakers);
                }
                wakers.wake_all();
                drop(retired_waker);
                drop(retired_waiter);
                drop(unretained);
                Poll::Ready(())
            }
        }

        let mut send = SendState {
            wait: SendWait {
                shared: &self.shared,
                waiter: None,
            },
            value: Some(value),
        };
        poll_fn(|cx| send.poll_send(cx)).await
    }

    /// Reserves capacity for one message before constructing its value.
    ///
    /// The returned [`Permit`] holds one capacity slot until it is used with [`Permit::send`] or
    /// dropped. Holding a permit does not assign a broadcast sequence position: message order is
    /// established only when [`Permit::send`] commits a value.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending `reserve` future removes its waiter without retaining capacity. If this
    /// waiter had been notified while capacity remains available, the notification is forwarded to
    /// the next waiting producer.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// let (publisher, mut receiver) = mpmc::bounded(1);
    /// let permit = publisher.reserve().await;
    /// permit.send(String::from("constructed after capacity became available"));
    /// assert_eq!(
    ///     *receiver.recv().await.unwrap(),
    ///     "constructed after capacity became available"
    /// );
    /// # }
    /// ```
    pub async fn reserve(&self) -> Permit<'_, T> {
        let mut wait = SendWait {
            shared: &self.shared,
            waiter: None,
        };
        poll_fn(|cx| wait.poll_reserve(cx)).await
    }

    /// Reserves capacity for one message without waiting.
    ///
    /// Dropping the returned [`Permit`] releases its capacity slot. See [`reserve`](Self::reserve)
    /// for how reservations interact with publication order.
    ///
    /// # Errors
    ///
    /// Returns [`TrySendError::Full`] carrying `()` if retained messages and held permits already
    /// occupy the channel's full capacity.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    /// use asyncband::broadcast::mpmc::TrySendError;
    ///
    /// let (publisher, mut receiver) = mpmc::bounded::<i32>(1);
    /// let permit = publisher.try_reserve().unwrap();
    /// assert_eq!(publisher.try_reserve().unwrap_err(), TrySendError::Full(()));
    ///
    /// permit.send(7);
    /// assert_eq!(*receiver.try_recv().unwrap(), 7);
    /// ```
    pub fn try_reserve(&self) -> Result<Permit<'_, T>, TrySendError<()>> {
        self.shared.try_reserve()?;
        Ok(Permit {
            shared: Some(&self.shared),
        })
    }

    /// Broadcasts a value to all active receivers without waiting for capacity.
    ///
    /// If no receivers are active, the value is discarded and this returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// Returns [`TrySendError::Full`] containing the unsent value if the channel has no capacity.
    /// The value has not been published.
    ///
    /// # Panics
    ///
    /// Panics if the channel's message version counter would overflow.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    /// use asyncband::broadcast::mpmc::TrySendError;
    ///
    /// let (publisher, mut receiver) = mpmc::bounded(1);
    /// publisher.try_send("first").unwrap();
    /// assert_eq!(
    ///     publisher.try_send("second"),
    ///     Err(TrySendError::Full("second"))
    /// );
    ///
    /// assert_eq!(*receiver.try_recv().unwrap(), "first");
    /// publisher.try_send("second").unwrap();
    /// ```
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.shared.try_send(value)
    }

    /// Returns the number of messages currently retained by the channel.
    ///
    /// This is not the number of messages any single receiver can still read. It is the shared
    /// backlog kept alive by the slowest active receiver; held [`Permit`]s are not included here,
    /// though they also occupy [`capacity`](BoundedSender::capacity).
    ///
    /// The returned value is an instantaneous snapshot. It is suitable for diagnostics and soft
    /// flow-control decisions, but other tasks may change it immediately by sending or receiving.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (publisher, mut receiver) = mpmc::bounded(4);
    /// publisher.try_send("pending").unwrap();
    /// assert_eq!(publisher.retained_message_count(), 1);
    ///
    /// assert_eq!(*receiver.try_recv().unwrap(), "pending");
    /// assert_eq!(publisher.retained_message_count(), 0);
    /// ```
    pub fn retained_message_count(&self) -> usize {
        let control = self.shared.control.lock();
        let retained = control
            .committed
            .saturating_sub(self.shared.reclaimed.load(Ordering::SeqCst));
        usize::try_from(retained).expect("retained broadcast message count exceeds usize")
    }

    /// Returns the maximum number of retained messages and held [`Permit`]s this channel allows
    /// before producers wait.
    ///
    /// This is the value passed to [`bounded`] and never changes. Both
    /// [`retained_message_count`](BoundedSender::retained_message_count) and outstanding
    /// [`Permit`]s count against this limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (publisher, _receiver) = mpmc::bounded::<i32>(8);
    /// assert_eq!(publisher.capacity(), 8);
    /// ```
    pub fn capacity(&self) -> usize {
        self.shared.capacity
    }

    /// Subscribes a new receiver for values published from this point forward.
    ///
    /// Subscribing never consumes capacity: the new cursor starts at the tail, so it retains
    /// nothing that was not already retained.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    /// use asyncband::broadcast::mpmc::TryRecvError;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// let (publisher, _initial) = mpmc::bounded(4);
    /// publisher.send("earlier").await;
    ///
    /// let mut late = publisher.subscribe();
    /// assert_eq!(late.try_recv(), Err(TryRecvError::Empty));
    /// publisher.send("later").await;
    /// assert_eq!(*late.recv().await.unwrap(), "later");
    /// # }
    /// ```
    #[must_use = "the receiver is dropped immediately if it is not retained"]
    pub fn subscribe(&self) -> BoundedReceiver<T> {
        let next = self.shared.subscribe();
        BoundedReceiver {
            shared: self.shared.clone(),
            next,
        }
    }
}

/// A receiver for a bounded broadcast channel.
///
/// Each receiver sees every message sent to the channel while the receiver is active. A receiver
/// that stops draining holds capacity for the whole channel, so dropping one that will not keep up
/// is how a caller releases producers.
pub struct BoundedReceiver<T> {
    shared: Arc<Shared<T>>,
    next: u64,
}

impl<T> fmt::Debug for BoundedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedReceiver").finish_non_exhaustive()
    }
}

impl<T> Drop for BoundedReceiver<T> {
    fn drop(&mut self) {
        self.shared.drop_receiver(self.next);
    }
}

impl<T> BoundedReceiver<T> {
    /// Waits for this receiver's next value and returns the channel's shared [`Arc`]`<T>`.
    ///
    /// Receiving never clones `T`. The [`Arc`] outlives the message's stay in the backlog: a
    /// caller that keeps it keeps the payload alive but holds no capacity. Use
    /// [`recv_cloned`](BoundedReceiver::recv_cloned) to take an owned value instead.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] once all senders have been dropped and this
    /// receiver has consumed its remaining messages.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future leaves this receiver's cursor unchanged, so a subsequent receive
    /// observes the same next value.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// let (publisher, mut receiver) = mpmc::bounded(4);
    /// publisher.send("ready").await;
    /// assert_eq!(*receiver.recv().await.unwrap(), "ready");
    /// # }
    /// ```
    pub async fn recv(&mut self) -> Result<Arc<T>, RecvError> {
        Ok(self.wait_next().await?.msg)
    }

    /// Waits for this receiver's next value and returns it as an owned `T`.
    ///
    /// The payload is moved out of the channel without cloning when this read reclaims the message
    /// and nothing else still refers to it, such as an [`Arc`] kept from a shared receive or
    /// another receiver's clone still in progress. Otherwise it is cloned with the channel
    /// unlocked.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] once all senders have been dropped and this
    /// receiver has consumed its remaining messages.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future leaves this receiver's cursor unchanged, so a subsequent receive
    /// observes the same next value.
    ///
    /// # Panics
    ///
    /// If `T::clone` panics, this receiver has already advanced past the message. Retrying
    /// receives a later message rather than the one whose clone panicked.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// let (publisher, mut receiver) = mpmc::bounded(4);
    /// publisher.send(String::from("owned")).await;
    /// assert_eq!(receiver.recv_cloned().await, Ok(String::from("owned")));
    /// # }
    /// ```
    pub async fn recv_cloned(&mut self) -> Result<T, RecvError>
    where
        T: Clone,
    {
        let received = self.wait_next().await?;
        Ok(common::take_msg(received))
    }

    /// Attempts to take this receiver's next value without waiting, as the channel's shared
    /// [`Arc`]`<T>`.
    ///
    /// See [`recv`](BoundedReceiver::recv) for what keeping the [`Arc`] means, and
    /// [`try_recv_cloned`](BoundedReceiver::try_recv_cloned) to take an owned value instead.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when no message is available but a sender remains.
    /// Returns [`TryRecvError::Disconnected`] once all senders have been dropped and this
    /// receiver has consumed its remaining messages.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (publisher, mut receiver) = mpmc::bounded(4);
    /// publisher.try_send("ready").unwrap();
    /// assert_eq!(*receiver.try_recv().unwrap(), "ready");
    /// ```
    pub fn try_recv(&mut self) -> Result<Arc<T>, TryRecvError> {
        Ok(self.receive_released()?.msg)
    }

    /// Attempts to take this receiver's next value without waiting and returns it as an owned
    /// `T`.
    ///
    /// See [`recv_cloned`](BoundedReceiver::recv_cloned) for when the payload is moved out rather
    /// than cloned.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when no message is available but a sender remains.
    /// Returns [`TryRecvError::Disconnected`] once all senders have been dropped and this
    /// receiver has consumed its remaining messages.
    ///
    /// # Panics
    ///
    /// If `T::clone` panics, this receiver has already advanced past the message. Retrying
    /// receives a later message rather than the one whose clone panicked.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (publisher, mut receiver) = mpmc::bounded(4);
    /// publisher.try_send(String::from("owned")).unwrap();
    /// assert_eq!(receiver.try_recv_cloned(), Ok(String::from("owned")));
    /// ```
    pub fn try_recv_cloned(&mut self) -> Result<T, TryRecvError>
    where
        T: Clone,
    {
        let received = self.receive_released()?;
        Ok(common::take_msg(received))
    }

    fn receive_released(&mut self) -> Result<Received<T>, TryRecvError> {
        self.shared.try_receive(&mut self.next)
    }

    /// Creates a new subscription positioned after all values already published to the channel.
    ///
    /// The new receiver skips every value already published, including the latest retained value.
    /// The original receiver is unchanged and continues to retain its own backlog until it
    /// consumes those messages or is dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (publisher, mut original) = mpmc::bounded(4);
    /// publisher.try_send("first").unwrap();
    /// publisher.try_send("second").unwrap();
    ///
    /// let mut fresh = original.resubscribe();
    /// publisher.try_send("third").unwrap();
    ///
    /// assert_eq!(*fresh.try_recv().unwrap(), "third");
    /// ```
    #[must_use = "the receiver is dropped immediately if it is not retained"]
    pub fn resubscribe(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            next: self.shared.subscribe(),
        }
    }

    /// Returns the number of messages this receiver can still read.
    ///
    /// This count is specific to this receiver, unlike
    /// [`BoundedSender::retained_message_count`], which reports the shared backlog retained by the
    /// slowest active receiver.
    ///
    /// The returned value is an instantaneous snapshot. It is suitable for detecting that this
    /// receiver is falling behind, but other tasks may publish more messages immediately.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (tx, mut rx) = mpmc::bounded(4);
    /// assert_eq!(rx.unread_message_count(), 0);
    ///
    /// tx.try_send(10).unwrap();
    /// tx.try_send(20).unwrap();
    /// assert_eq!(rx.unread_message_count(), 2);
    ///
    /// assert_eq!(*rx.try_recv().unwrap(), 10);
    /// assert_eq!(rx.unread_message_count(), 1);
    /// ```
    pub fn unread_message_count(&self) -> usize {
        self.shared.unread(self.next)
    }

    /// Returns `true` if all senders have been dropped.
    ///
    /// Unread messages buffered for this receiver remain available after disconnection, so
    /// [`recv`](Self::recv) and [`try_recv`](Self::try_recv) report disconnection only once this
    /// receiver has drained its remaining backlog. A `false` result can become outdated immediately
    /// if the last sender is dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (tx, mut rx) = mpmc::bounded(2);
    /// tx.try_send(1).unwrap();
    /// assert!(!rx.is_disconnected());
    ///
    /// drop(tx);
    /// assert!(rx.is_disconnected());
    /// assert_eq!(*rx.try_recv().unwrap(), 1);
    /// ```
    pub fn is_disconnected(&self) -> bool {
        self.shared.senders.load(Ordering::Acquire) == 0
    }

    /// Returns `true` if this receiver has no unread messages waiting in the backlog.
    ///
    /// Messages already consumed by this receiver that remain retained for slower receivers do not
    /// count, nor do held [`Permit`]s or sends waiting for capacity. The result is an instantaneous
    /// snapshot and may become stale as other tasks publish.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (tx, mut fast) = mpmc::bounded(2);
    /// let _slow = tx.subscribe();
    /// assert!(fast.is_empty());
    ///
    /// tx.try_send(10).unwrap();
    /// assert!(!fast.is_empty());
    ///
    /// assert_eq!(*fast.try_recv().unwrap(), 10);
    /// assert!(fast.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.unread_message_count() == 0
    }

    fn wait_next(&mut self) -> Recv<'_, T> {
        Recv {
            receiver: self,
            token: None,
        }
    }
}

struct Recv<'a, T> {
    receiver: &'a mut BoundedReceiver<T>,
    token: Option<WakerToken>,
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        if self.token.is_none() {
            return;
        }
        let shared = &self.receiver.shared;
        let mut control = shared.control.lock();
        if shared.published.load(Ordering::Acquire) > self.receiver.next
            || shared.senders.load(Ordering::Acquire) == 0
        {
            self.token = None;
            return;
        }
        let waker = control.recv_waiters.unregister(&mut self.token);
        drop(control);
        drop(waker);
    }
}

impl<T> Future for Recv<'_, T> {
    type Output = Result<Received<T>, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { receiver, token } = self.get_mut();
        loop {
            match receiver.receive_released() {
                Ok(received) => {
                    *token = None;
                    return Poll::Ready(Ok(received));
                }
                Err(TryRecvError::Disconnected) => {
                    *token = None;
                    return Poll::Ready(Err(RecvError::Disconnected));
                }
                Err(TryRecvError::Empty) => {}
            }
            let mut control = receiver.shared.control.lock();
            if receiver.next < receiver.shared.published.load(Ordering::Acquire) {
                drop(control);
                continue;
            }
            if receiver.shared.senders.load(Ordering::Acquire) == 0 {
                *token = None;
                return Poll::Ready(Err(RecvError::Disconnected));
            }
            let retired_waker = control.recv_waiters.register(token, cx.waker());
            drop(control);
            drop(retired_waker);
            return Poll::Pending;
        }
    }
}

/// Capacity reserved for one message on a bounded broadcast channel.
///
/// Created by [`BoundedSender::reserve`] or [`BoundedSender::try_reserve`]. Holding a permit
/// counts one slot against the channel's [`capacity`](BoundedSender::capacity) without assigning a
/// message position in the broadcast sequence. Dropping the permit without sending releases that
/// slot and notifies a waiting producer.
#[must_use = "dropping the permit releases its reserved capacity"]
pub struct Permit<'a, T> {
    shared: Option<&'a Shared<T>>,
}

impl<T> fmt::Debug for Permit<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit").finish_non_exhaustive()
    }
}

impl<T> Permit<'_, T> {
    /// Broadcasts `value` to all active receivers using this reserved capacity without waiting.
    ///
    /// If no receivers are active when this method is called, `value` is discarded immediately and
    /// the freed capacity notifies a waiting producer.
    ///
    /// # Panics
    ///
    /// Panics if the channel has already published `u64::MAX` messages. On panic, `value` is
    /// dropped outside the channel lock and this permit's reserved capacity is released.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::broadcast::mpmc;
    ///
    /// let (publisher, mut receiver) = mpmc::bounded(1);
    /// let permit = publisher.try_reserve().unwrap();
    /// permit.send("published");
    /// assert_eq!(*receiver.try_recv().unwrap(), "published");
    /// ```
    pub fn send(self, value: T) {
        // Bind `unretained` before `this` so on an overflow unwind `this` drops first, releasing
        // the reserved slot and waking any waiting producer before `value`'s destructor runs.
        let mut unretained = Some(value);
        let mut this = self;
        let shared = this
            .shared
            .expect("broadcast permit must hold a channel reference");
        shared.publish_reserved(&mut unretained, &mut this);
        drop(unretained);
    }
}

impl<T> Drop for Permit<'_, T> {
    #[inline]
    fn drop(&mut self) {
        let Some(shared) = self.shared.take() else {
            return;
        };
        let next_waker = {
            let mut control = shared.control.lock();
            control.reserved -= 1;
            let waker = control.send_waiters.notify_one();
            shared.update_send_waiting(&control);
            waker
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}
