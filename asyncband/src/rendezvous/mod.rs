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

//! Multi-producer, multi-consumer zero-capacity rendezvous channels for direct handoff between
//! asynchronous tasks.
//!
//! Enable the `rendezvous` Cargo feature to use this module. Unlike buffered channels such as
//! [`mpmc`](crate::mpmc) or [`mpsc`](crate::mpsc), a rendezvous channel stores no queued values:
//! every transfer directly synchronizes a [`Sender::send`] with a [`Receiver::recv`] or
//! [`Receiver::try_recv`].
//!
//! Both [`Sender`] and [`Receiver`] can be cloned and shared across tasks. Pending sends hand off
//! their values in FIFO registration order, and each value is delivered to at most one receiver.
//! Waiting receivers are notified in FIFO order when senders arrive, though a concurrent
//! [`Receiver::recv`] or [`Receiver::try_recv`] may claim a waiting sender's value before a
//! previously notified receiver polls again.
//!
//! Dropping the final [`Sender`] immediately disconnects every receiver, because no buffered
//! messages remain to drain. Dropping the final [`Receiver`] causes waiting sends to fail with
//! [`SendError`], returning their unsent values, and wakes any [`Sender::disconnected`] waits.
//! A send whose value was already taken before the final receiver dropped still completes with
//! `Ok(())`.
//!
//! No internal lock is held across an await point, while waking tasks, or while dropping values or
//! wakers.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use asyncband::rendezvous;
//!
//! let (tx, rx) = rendezvous::channel();
//!
//! let producer = tokio::spawn(async move {
//!     tx.send("hello").await.unwrap();
//! });
//!
//! assert_eq!(rx.recv().await, Ok("hello"));
//! producer.await.unwrap();
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::mutex::Mutex;
use crate::internal::retry_waiter::RetryWaiter;
use crate::internal::update_waker;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::waker_batch::WakerBatch;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

mod error;
pub use self::error::RecvError;
pub use self::error::SendError;
pub use self::error::TryRecvError;

#[cfg(test)]
mod tests;

/// Creates a zero-capacity rendezvous channel and returns its [`Sender`] and [`Receiver`].
///
/// Every value sent through [`Sender::send`] waits until a receiver accepts it via
/// [`Receiver::recv`] or [`Receiver::try_recv`]. Both returned endpoints can be cloned to add
/// competing producers or consumers.
///
/// # Examples
///
/// ```
/// # #[tokio::main]
/// # async fn main() {
/// use asyncband::rendezvous;
///
/// let (tx, rx) = rendezvous::channel();
/// let sender = tokio::spawn(async move {
///     tx.send(1).await.unwrap();
///     tx.send(2).await.unwrap();
/// });
///
/// assert_eq!(rx.recv().await, Ok(1));
/// assert_eq!(rx.recv().await, Ok(2));
/// sender.await.unwrap();
/// assert_eq!(rx.recv().await, Err(rendezvous::RecvError::Disconnected));
/// # }
/// ```
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared::new());
    (
        Sender {
            shared: shared.clone(),
        },
        Receiver { shared },
    )
}

/// Sends values directly to an associated [`Receiver`] without buffering.
///
/// Instances are created by [`channel`] and can be cloned to add competing producers.
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.shared.clone_sender();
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
    fn drop(&mut self) {
        self.shared.drop_sender();
    }
}

impl<T> Sender<T> {
    /// Sends a value, waiting until a [`Receiver`] accepts it.
    ///
    /// Because a rendezvous channel has no buffer, this future completes with `Ok(())` only after
    /// a receiver has actually taken `value` in [`Receiver::recv`] or [`Receiver::try_recv`]. If a
    /// receiver is already waiting, the first poll notifies a waiting receiver and remains pending
    /// until a receiver takes `value`. Waiting sends hand off their values in FIFO registration
    /// order.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing the unsent `value` if all receivers have been dropped
    /// before a receiver takes it. If a receiver took `value` before the final receiver dropped,
    /// this future still completes with `Ok(())`.
    ///
    /// # Cancellation
    ///
    /// Creating this future does not register it or wake any receiver; dropping an unpolled future
    /// drops `value` without affecting channel state.
    ///
    /// Dropping a pending `send` future before a receiver takes `value` unregisters the wait and
    /// drops `value` without delivering it. If a receiver already took `value` before this future
    /// was dropped, delivery has already happened and cannot be rolled back; dropping the future
    /// only releases its wait slot.
    ///
    /// # Panics
    ///
    /// Polling the returned future after it has returned [`Poll::Ready`] panics.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::rendezvous;
    ///
    /// let (tx, rx) = rendezvous::channel();
    /// let consumer = tokio::spawn(async move { rx.recv().await });
    ///
    /// tx.send(42).await.unwrap();
    /// assert_eq!(consumer.await.unwrap(), Ok(42));
    /// # }
    /// ```
    pub fn send(&self, value: T) -> impl Future<Output = Result<(), SendError<T>>> {
        Send {
            shared: &self.shared,
            state: SendState::Init(value),
        }
    }

    /// Returns `true` if every [`Receiver`] has been dropped.
    ///
    /// Once this returns `true`, every later [`send`](Self::send) fails with [`SendError`]. A
    /// `false` result can be outdated as soon as it is returned, because the final receiver may be
    /// dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::rendezvous;
    ///
    /// let (tx, rx) = rendezvous::channel::<u8>();
    /// let other_rx = rx.clone();
    /// drop(rx);
    /// assert!(!tx.is_disconnected());
    /// drop(other_rx);
    /// assert!(tx.is_disconnected());
    /// ```
    pub fn is_disconnected(&self) -> bool {
        !self.shared.has_receivers()
    }

    /// Waits until every [`Receiver`] has been dropped.
    ///
    /// Completes immediately if [`is_disconnected`](Self::is_disconnected) is already `true`.
    /// Subsequent calls, as well as polling the returned future again after [`Poll::Ready`],
    /// continue to return `Poll::Ready(())`. Once this completes, every later [`send`](Self::send)
    /// fails with [`SendError`].
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait without changing channel state or
    /// other senders. Calling `disconnected` again observes the same receiver disconnection state
    /// and completes immediately if every receiver has already been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::future::pending;
    ///
    /// use asyncband::rendezvous;
    ///
    /// let (tx, rx) = rendezvous::channel::<u32>();
    /// let other_rx = rx.clone();
    /// let producer = tokio::spawn(async move {
    ///     tokio::select! {
    ///         _ = pending::<u32>() => false,
    ///         _ = tx.disconnected() => true,
    ///     }
    /// });
    ///
    /// drop(rx);
    /// // Still connected while a receiver remains.
    /// drop(other_rx);
    /// assert!(producer.await.unwrap());
    /// # }
    /// ```
    pub fn disconnected(&self) -> impl Future<Output = ()> {
        Disconnected {
            shared: &self.shared,
            token: None,
        }
    }
}

/// Receives values directly from an associated [`Sender`] without buffering.
///
/// Instances are created by [`channel`] and can be cloned to add competing consumers.
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        self.shared.clone_receiver();
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.shared.drop_receiver();
    }
}

impl<T> Receiver<T> {
    /// Waits for and receives a value directly from a waiting [`Sender`].
    ///
    /// If a sender is already waiting, this takes the oldest waiting sender's value immediately,
    /// wakes that sender to complete, and returns the value. Otherwise, the receiver waits until a
    /// sender arrives or all senders are dropped.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] once all senders have been dropped.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending `recv` future never takes or discards a value. If this wait was already
    /// notified of a waiting sender, dropping it forwards the notification to the next waiting
    /// receiver while the sender keeps waiting with its value.
    ///
    /// # Panics
    ///
    /// Polling the returned future after it has returned [`Poll::Ready`] panics.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::rendezvous;
    ///
    /// let (tx, rx) = rendezvous::channel();
    /// let producer = tokio::spawn(async move { tx.send("handoff").await });
    ///
    /// assert_eq!(rx.recv().await, Ok("handoff"));
    /// assert_eq!(producer.await.unwrap(), Ok(()));
    /// # }
    /// ```
    pub fn recv(&self) -> impl Future<Output = Result<T, RecvError>> {
        Recv {
            shared: Some(&self.shared),
            waiter: None,
        }
    }

    /// Receives a value from the oldest waiting [`Sender`] without waiting.
    ///
    /// Succeeds only when a [`Sender::send`] future is already registered and waiting to hand off
    /// a value; on success, that sender is woken to complete with `Ok(())`.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] if no sender is currently waiting and at least one sender
    /// remains. Returns [`TryRecvError::Disconnected`] once all senders have been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::pin::pin;
    /// use std::task::Context;
    /// use std::task::Poll;
    /// use std::task::Waker;
    ///
    /// use asyncband::rendezvous;
    /// use asyncband::rendezvous::TryRecvError;
    ///
    /// let (tx, rx) = rendezvous::channel();
    /// assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    ///
    /// let mut cx = Context::from_waker(Waker::noop());
    /// {
    ///     let mut send = pin!(tx.send(7));
    ///     assert!(send.as_mut().poll(&mut cx).is_pending());
    ///
    ///     assert_eq!(rx.try_recv(), Ok(7));
    ///     assert_eq!(send.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    /// }
    /// drop(tx);
    /// assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    /// ```
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.shared.try_recv()
    }

    /// Returns `true` if every [`Sender`] has been dropped.
    ///
    /// Because a rendezvous channel has no buffer, once this returns `true` every later
    /// [`recv`](Self::recv) and [`try_recv`](Self::try_recv) fails with disconnection. A `false`
    /// result can be outdated as soon as it is returned, because the final sender may be dropped
    /// concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::rendezvous;
    ///
    /// let (tx, rx) = rendezvous::channel::<u8>();
    /// let other_tx = tx.clone();
    /// drop(tx);
    /// assert!(!rx.is_disconnected());
    /// drop(other_tx);
    /// assert!(rx.is_disconnected());
    /// ```
    pub fn is_disconnected(&self) -> bool {
        !self.shared.has_senders()
    }
}

struct Shared<T> {
    state: Mutex<State<T>>,
}

/// Endpoint counts and both waiter queues share one lock so handoffs, cancellations, and
/// disconnection transitions linearize atomically. Wake callbacks and waker or payload destructors
/// always run outside this lock so they may reenter the channel without deadlocking.
///
/// Liveness invariant: whenever `recv_waiters` has any linked `Waiting` receiver, the number of
/// detached `Notified` receivers is at least the number of linked `Waiting` senders. Every sender
/// arrival notifies one receiver, and cancelling a `Notified` receiver while any sender still
/// waits passes that notification to the next linked receiver.
struct State<T> {
    senders: usize,
    receivers: usize,
    send_waiters: WaitList<SendWaiter<T>>,
    recv_waiters: WaitList<RetryWaiter>,
    disconnect_waiters: Option<Box<WakerSet>>,
}

/// Lifecycle of a registered [`Send`] future's slot in `State::send_waiters`.
///
/// Only `Waiting` nodes remain linked in the FIFO list. Receivers and receiver-drop disconnection
/// unlink a `Waiting` node and transition it in place without removing the slot; the owning `Send`
/// future always removes its own slot on completion or drop.
enum SendWaiter<T> {
    Waiting { value: T, waker: Waker },
    Delivered,
    Disconnected(T),
}

impl<T> State<T> {
    fn take_waiting_sender(&mut self) -> Option<(T, Waker)> {
        let (_, waiter) = self.send_waiters.unlink_first_waiter()?;
        let SendWaiter::Waiting { value, waker } = mem::replace(waiter, SendWaiter::Delivered)
        else {
            unreachable!("only waiting senders remain linked");
        };
        Some((value, waker))
    }
}

impl<T> Shared<T> {
    fn new() -> Self {
        Self {
            state: Mutex::new(State {
                senders: 1,
                receivers: 1,
                send_waiters: WaitList::new(),
                recv_waiters: WaitList::new(),
                disconnect_waiters: None,
            }),
        }
    }

    fn clone_sender(&self) {
        self.state.lock().senders += 1;
    }

    fn drop_sender(&self) {
        let mut waiters = {
            let mut state = self.state.lock();
            state.senders -= 1;
            if state.senders != 0 {
                return;
            }
            debug_assert!(state.send_waiters.is_empty());
            // Disconnection invalidates every receiver waiter ID. Move the storage out so both
            // notification and reclamation happen without holding the state lock.
            mem::replace(&mut state.recv_waiters, WaitList::new())
        };
        while let Some(waker) = waiters.notify_one() {
            waker.wake();
        }
    }

    fn clone_receiver(&self) {
        self.state.lock().receivers += 1;
    }

    fn drop_receiver(&self) {
        let (mut send_wakers, disconnect_waiters) = {
            let mut state = self.state.lock();
            state.receivers -= 1;
            if state.receivers != 0 {
                return;
            }
            // Only linked `Waiting` senders transition to `Disconnected(value)`. Detached
            // `Delivered` nodes remain intact so their futures still observe `Ok(())`, and no
            // payload is dropped here.
            let mut send_wakers = WakerBatch::new();
            while let Some((_, waiter)) = state.send_waiters.unlink_first_waiter() {
                let SendWaiter::Waiting { value, waker } =
                    mem::replace(waiter, SendWaiter::Delivered)
                else {
                    unreachable!("only waiting senders remain linked");
                };
                *waiter = SendWaiter::Disconnected(value);
                send_wakers.push(waker);
            }
            (send_wakers, state.disconnect_waiters.take())
        };
        send_wakers.wake_all();
        if let Some(disconnect_waiters) = disconnect_waiters {
            disconnect_waiters.wake_all();
        }
    }

    fn has_senders(&self) -> bool {
        self.state.lock().senders != 0
    }

    fn has_receivers(&self) -> bool {
        self.state.lock().receivers != 0
    }

    fn try_recv(&self) -> Result<T, TryRecvError> {
        let taken = {
            let mut state = self.state.lock();
            if let Some(taken) = state.take_waiting_sender() {
                Ok(taken)
            } else if state.senders == 0 {
                Err(TryRecvError::Disconnected)
            } else {
                Err(TryRecvError::Empty)
            }
        };
        let (value, sender_waker) = taken?;
        sender_waker.wake();
        Ok(value)
    }

    fn poll_disconnected(&self, token: &mut Option<WakerToken>, cx: &mut Context<'_>) -> Poll<()> {
        let retired = {
            let mut state = self.state.lock();
            if state.receivers == 0 {
                *token = None;
                return Poll::Ready(());
            }
            state
                .disconnect_waiters
                .get_or_insert_default()
                .register(token, cx.waker())
        };
        drop(retired);
        Poll::Pending
    }

    fn cancel_disconnect_waiter(&self, token: WakerToken) {
        let retired = {
            let mut state = self.state.lock();
            if state.receivers == 0 {
                return;
            }
            state
                .disconnect_waiters
                .as_mut()
                .map(|waiters| waiters.remove(token))
        };
        drop(retired);
    }
}

enum SendState<T> {
    Init(T),
    Waiting(WaiterId),
    Done,
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct Send<'a, T> {
    shared: &'a Shared<T>,
    state: SendState<T>,
}

// `Send` never pins its payload; it moves `T` by value into `State::send_waiters` or `SendError`.
impl<T> Unpin for Send<'_, T> {}

impl<T> Future for Send<'_, T> {
    type Output = Result<(), SendError<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match mem::replace(&mut this.state, SendState::Done) {
            SendState::Init(value) => {
                let (poll, recv_waker) = {
                    let mut state = this.shared.state.lock();
                    if state.receivers == 0 {
                        (Poll::Ready(Err(SendError::new(value))), None)
                    } else {
                        let id = state.send_waiters.push_back(SendWaiter::Waiting {
                            value,
                            waker: cx.waker().clone(),
                        });
                        this.state = SendState::Waiting(id);
                        (Poll::Pending, state.recv_waiters.notify_one())
                    }
                };
                if let Some(waker) = recv_waker {
                    waker.wake();
                }
                poll
            }
            SendState::Waiting(id) => {
                let (poll, retired) = {
                    let mut state = this.shared.state.lock();
                    match state.send_waiters.waiter_mut(id) {
                        SendWaiter::Delivered => {
                            state.send_waiters.remove_unlinked_waiter(id);
                            (Poll::Ready(Ok(())), None)
                        }
                        SendWaiter::Disconnected(_) => {
                            let SendWaiter::Disconnected(value) =
                                state.send_waiters.remove_unlinked_waiter(id)
                            else {
                                unreachable!("waiter state was just matched as Disconnected");
                            };
                            (Poll::Ready(Err(SendError::new(value))), None)
                        }
                        SendWaiter::Waiting { waker, .. } => {
                            this.state = SendState::Waiting(id);
                            (Poll::Pending, update_waker(waker, cx.waker()))
                        }
                    }
                };
                drop(retired);
                poll
            }
            SendState::Done => panic!("rendezvous send polled after completion"),
        }
    }
}

impl<T> Drop for Send<'_, T> {
    fn drop(&mut self) {
        match mem::replace(&mut self.state, SendState::Done) {
            SendState::Init(_) | SendState::Done => {}
            SendState::Waiting(id) => {
                let removed = self.shared.state.lock().send_waiters.remove(id);
                drop(removed);
            }
        }
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct Recv<'a, T> {
    shared: Option<&'a Shared<T>>,
    waiter: Option<WaiterId>,
}

impl<T> Future for Recv<'_, T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let shared = this
            .shared
            .expect("rendezvous recv polled after completion");

        let (outcome, retired) = {
            let mut state = shared.state.lock();
            if state.senders == 0 {
                // Disconnection detached `recv_waiters`; clear any stale waiter ID.
                this.waiter = None;
                debug_assert!(state.send_waiters.is_empty());
                (Some(Err(RecvError::Disconnected)), None)
            } else if let Some((value, sender_waker)) = state.take_waiting_sender() {
                let retired = this.waiter.take().map(|id| state.recv_waiters.remove(id));
                (Some(Ok((value, sender_waker))), retired)
            } else {
                let retired = state.recv_waiters.register(&mut this.waiter, cx.waker());
                drop(state);
                drop(retired);
                return Poll::Pending;
            }
        };

        this.shared = None;
        let result = outcome
            .expect("pending path returned early")
            .map(|(value, sender_waker)| {
                sender_waker.wake();
                value
            });
        drop(retired);
        Poll::Ready(result)
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        let Some((shared, id)) = self.shared.zip(self.waiter.take()) else {
            return;
        };
        let (retired, waker) = {
            let mut state = shared.state.lock();
            if state.senders == 0 {
                return;
            }
            let retired = state.recv_waiters.remove(id);
            // Hand an unconsumed notification to the next receiver while a sender still waits.
            let waker =
                if matches!(retired, RetryWaiter::Notified) && !state.send_waiters.is_empty() {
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
struct Disconnected<'a, T> {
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
