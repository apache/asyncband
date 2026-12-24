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

use std::collections::VecDeque;
use std::future::Future;
use std::future::poll_fn;
use std::mem;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::grant_waiter::GrantWaiter;
use crate::internal::mutex::Mutex;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::segmented_queue::SegmentedQueue;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;
use crate::mpmc::RecvError;
use crate::mpmc::SendError;
use crate::mpmc::TryRecvError;
use crate::mpmc::TrySendError;

pub struct Shared<T> {
    state: Mutex<State<T>>,
}

/// Values, endpoint counts, and both waiter queues share one lock, so each transition and the
/// waiter it selects are decided together. Wake callbacks and waker or value destructors run
/// outside the lock, because they may reenter the queue.
struct State<T> {
    values: SegmentedQueue<T>,
    // None is an unbounded queue. In a bounded queue, each slot belongs to available,
    // a queued value, a Permit, or a detached waiter with a grant.
    available: Option<usize>,
    senders: usize,
    receivers: usize,
    recv_waiters: WaitList<RetryWaiter>,
    send_waiters: WaitList<GrantWaiter>,
    disconnect_waiters: Option<Box<WakerSet>>,
}

impl<T> State<T> {
    fn has_capacity(&self) -> bool {
        self.available.is_none_or(|available| available != 0)
    }

    fn acquire(&mut self) -> Result<(), TrySendError<()>> {
        if self.receivers == 0 {
            return Err(TrySendError::Disconnected(()));
        }
        if !self.has_capacity() {
            return Err(TrySendError::Full(()));
        }
        if let Some(available) = &mut self.available {
            *available -= 1;
        }
        Ok(())
    }

    fn release(&mut self) -> Option<Waker> {
        if self.receivers == 0 {
            return None;
        }
        let Some(available) = &mut self.available else {
            return None;
        };
        if let Some(waker) = self.send_waiters.grant_one() {
            return Some(waker);
        }
        *available += 1;
        None
    }

    /// Queues a value and selects a waiting receiver's waker.
    fn push(&mut self, value: T) -> Option<Waker> {
        self.values.push(value);
        self.recv_waiters.notify_one()
    }

    /// Takes the next value and grants its capacity to the first waiting operation.
    ///
    /// Drop `retired` storage after unlocking.
    fn pop(
        &mut self,
        retired: &mut Option<VecDeque<T>>,
    ) -> Result<(T, Option<Waker>), TryRecvError> {
        if let Some(value) = self.values.pop(retired) {
            Ok((value, self.release()))
        } else if self.senders == 0 {
            Err(TryRecvError::Disconnected)
        } else {
            Err(TryRecvError::Empty)
        }
    }
}

impl<T> Shared<T> {
    pub fn bounded(capacity: usize) -> Self {
        Self::new(Some(capacity))
    }

    pub fn unbounded() -> Self {
        Self::new(None)
    }

    fn new(capacity: Option<usize>) -> Self {
        Self {
            state: Mutex::new(State {
                values: SegmentedQueue::new(),
                available: capacity,
                senders: 1,
                receivers: 1,
                recv_waiters: WaitList::new(),
                send_waiters: WaitList::new(),
                disconnect_waiters: None,
            }),
        }
    }

    pub fn clone_sender(&self) {
        self.state.lock().senders += 1;
    }

    pub fn drop_sender(&self) {
        let mut waiters = {
            let mut state = self.state.lock();
            state.senders -= 1;
            if state.senders != 0 {
                return;
            }
            // Disconnection invalidates every receiver waiter ID. Move the storage out so both
            // notification and reclamation happen without holding the queue lock.
            mem::replace(&mut state.recv_waiters, WaitList::new())
        };
        while let Some(waker) = waiters.notify_one() {
            waker.wake();
        }
    }

    pub fn clone_receiver(&self) {
        self.state.lock().receivers += 1;
    }

    pub fn drop_receiver(&self) {
        let (discarded, mut waiters, disconnect_waiters) = {
            let mut state = self.state.lock();
            state.receivers -= 1;
            if state.receivers != 0 {
                return;
            }
            (
                mem::replace(&mut state.values, SegmentedQueue::new()),
                mem::replace(&mut state.send_waiters, WaitList::new()),
                state.disconnect_waiters.take(),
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
        drop(discarded);
    }

    pub fn disconnected(&self) -> Disconnected<'_, T> {
        Disconnected {
            shared: self,
            token: None,
        }
    }

    pub fn poll_disconnected(
        &self,
        token: &mut Option<WakerToken>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        let mut state = self.state.lock();
        if state.receivers == 0 {
            *token = None;
            return Poll::Ready(());
        }
        let retired = state
            .disconnect_waiters
            .get_or_insert_default()
            .register(token, cx.waker());
        drop(state);
        drop(retired);
        Poll::Pending
    }

    pub fn cancel_disconnect_waiter(&self, token: WakerToken) {
        let mut state = self.state.lock();
        if state.receivers == 0 {
            return;
        }
        let retired = state
            .disconnect_waiters
            .as_mut()
            .map(|waiters| waiters.remove(token));
        drop(state);
        drop(retired);
    }

    pub fn has_senders(&self) -> bool {
        self.state.lock().senders != 0
    }

    pub fn has_receivers(&self) -> bool {
        self.state.lock().receivers != 0
    }

    pub fn is_empty(&self) -> bool {
        self.state.lock().values.is_empty()
    }

    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let waker = {
            let mut state = self.state.lock();
            match state.acquire() {
                Ok(()) => {}
                Err(TrySendError::Full(())) => return Err(TrySendError::Full(value)),
                Err(TrySendError::Disconnected(())) => {
                    return Err(TrySendError::Disconnected(value));
                }
            }
            state.push(value)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    pub fn try_reserve(&self) -> Result<(), TrySendError<()>> {
        self.state.lock().acquire()
    }

    pub async fn reserve(&self) -> Result<(), SendError<()>> {
        let mut reserve = Reserve {
            shared: self,
            waiter: None,
        };
        poll_fn(|cx| reserve.poll(cx)).await
    }

    pub fn send_reserved(&self, value: T) -> Result<(), SendError<T>> {
        let waker = {
            let mut state = self.state.lock();
            if state.receivers == 0 {
                return Err(SendError::new(value));
            }
            state.push(value)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    pub fn release_reserved(&self) {
        let waker = self.state.lock().release();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let mut storage = None;
        let (value, waker) = self.state.lock().pop(&mut storage)?;
        if let Some(waker) = waker {
            waker.wake();
        }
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

struct Reserve<'a, T> {
    shared: &'a Shared<T>,
    waiter: Option<WaiterId>,
}

impl<T> Reserve<'_, T> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<()>>> {
        let mut state = self.shared.state.lock();
        // The last receiver may have dropped while this reservation was waiting or granted.
        if state.receivers == 0 {
            self.waiter = None;
            return Poll::Ready(Err(SendError::new(())));
        }
        if state.send_waiters.claim_grant(&mut self.waiter) {
            return Poll::Ready(Ok(()));
        }
        if self.waiter.is_none() && state.has_capacity() {
            // This reservation has not queued yet and can claim unassigned capacity immediately.
            if let Some(available) = &mut state.available {
                *available -= 1;
            }
            return Poll::Ready(Ok(()));
        }
        // Otherwise, wait for a slot or refresh the waker of the queued reservation.
        let retired = state
            .send_waiters
            .register_waiter(&mut self.waiter, cx.waker());
        drop(state);
        drop(retired);
        Poll::Pending
    }
}

impl<T> Drop for Reserve<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else {
            return;
        };
        let (retired, waker) = {
            let mut state = self.shared.state.lock();
            if state.receivers == 0 {
                return;
            }
            let retired = state.send_waiters.remove(id);
            // A grant already owns a slot, so returning it does not require a capacity check.
            let waker = if matches!(retired, GrantWaiter::Granted) {
                state.release()
            } else {
                None
            };
            (retired, waker)
        };
        if let Some(waker) = waker {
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
        let mut storage = None;
        let mut state = self.shared.state.lock();
        if state.senders == 0 {
            // Buffered values remain readable after the waiter storage has been detached.
            self.waiter = None;
        }
        let outcome = match state.pop(&mut storage) {
            Ok(popped) => Ok(popped),
            Err(TryRecvError::Disconnected) => Err(RecvError::Disconnected),
            Err(TryRecvError::Empty) => {
                let retired = state.recv_waiters.register(&mut self.waiter, cx.waker());
                drop(state);
                drop(retired);
                return Poll::Pending;
            }
        };
        let retired = self.waiter.take().map(|id| state.recv_waiters.remove(id));
        drop(state);
        let result = outcome.map(|(value, waker)| {
            if let Some(waker) = waker {
                waker.wake();
            }
            value
        });
        drop(retired);
        Poll::Ready(result)
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter.take() else {
            return;
        };
        let (retired, waker) = {
            let mut state = self.shared.state.lock();
            if state.senders == 0 {
                return;
            }
            let retired = state.recv_waiters.remove(id);
            // Hand an unconsumed notification to the next receiver while a value still waits.
            let waker = if matches!(retired, RetryWaiter::Notified) && !state.values.is_empty() {
                state.recv_waiters.notify_one()
            } else {
                None
            };
            (retired, waker)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        drop(retired);
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Disconnected<'a, T> {
    shared: &'a Shared<T>,
    token: Option<WakerToken>,
}

impl<T> Future for Disconnected<'_, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        this.shared.poll_disconnected(&mut this.token, cx)
    }
}

impl<T> Drop for Disconnected<'_, T> {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.shared.cancel_disconnect_waiter(token);
        }
    }
}
