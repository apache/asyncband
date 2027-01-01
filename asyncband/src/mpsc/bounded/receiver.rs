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

use std::fmt;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::ptr;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use crate::mpsc::RecvError;
use crate::mpsc::TryRecvError;
use crate::mpsc::bounded::queue::Shared;

/// The receiving endpoint of a bounded mpsc channel.
///
/// Instances are created by the [`bounded`](crate::mpsc::bounded) function. Dropping the receiver
/// discards queued values and causes pending `send` and `reserve` operations to fail. Use
/// [`close`](Self::close) to stop senders and recover values accepted before closure.
pub struct BoundedReceiver<T> {
    shared: Arc<Shared<T>>,
    head: u64,
}

impl<T> fmt::Debug for BoundedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedReceiver").finish_non_exhaustive()
    }
}

impl<T> Drop for BoundedReceiver<T> {
    fn drop(&mut self) {
        self.shared.drop_receiver(self.head);
    }
}

impl<T> BoundedReceiver<T> {
    pub(crate) fn new(shared: Arc<Shared<T>>) -> Self {
        Self { shared, head: 0 }
    }

    /// Closes the channel and returns values accepted before closure in FIFO order.
    ///
    /// New sends and reservations fail, and pending `send` and `reserve` operations complete with
    /// [`SendError`](crate::mpsc::SendError). A [`Permit`](crate::mpsc::Permit) acquired before
    /// closure returns its value from [`Permit::send`](crate::mpsc::Permit::send). Consuming the
    /// receiver avoids leaving a closed endpoint behind.
    ///
    /// If a sender has claimed the next queue slot but has not finished copying its value, this
    /// method waits for that write to finish before returning.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpsc;
    ///
    /// let (tx, rx) = mpsc::bounded(3);
    /// tx.try_send("first").unwrap();
    /// tx.try_send("second").unwrap();
    ///
    /// let recovered = rx.close();
    /// assert_eq!(recovered, ["first", "second"]);
    /// assert!(tx.is_disconnected());
    /// ```
    #[must_use = "the recovered values are dropped immediately if the result is unused"]
    pub fn close(self) -> Vec<T> {
        let this = ManuallyDrop::new(self);
        // SAFETY: `this` is never dropped, and its fields are moved out exactly once.
        let shared = unsafe { ptr::read(&this.shared) };
        let head = this.head;
        shared.collect_receiver(head)
    }

    /// Receives the next queued value without waiting for future sends, freeing one capacity slot.
    ///
    /// Only messages that have already claimed a queue slot are visible; held
    /// [`Permit`](crate::mpsc::Permit)s and concurrent sends that have acquired capacity but not yet
    /// claimed a slot are not queued values, so [`TryRecvError::Empty`] may be returned while
    /// capacity is already full. If the sender that claimed the head slot is still copying its
    /// value, this call briefly waits for that slot write to finish before returning the message.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when the queue is empty but a sender remains.
    /// Returns [`TryRecvError::Disconnected`] once all senders have been dropped and the queue is
    /// empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpsc::TryRecvError;
    /// use asyncband::mpsc::bounded;
    ///
    /// let (tx, mut rx) = bounded(2);
    /// tx.try_send("first").unwrap();
    /// tx.try_send("second").unwrap();
    ///
    /// assert_eq!(rx.try_recv(), Ok("first"));
    /// assert_eq!(rx.try_recv(), Ok("second"));
    /// assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    /// drop(tx);
    /// assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    /// ```
    #[inline]
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let head = self.head;
        let base = self.shared.claim_read_slot(head)?;
        self.head = head + 1;
        // SAFETY: `claim_read_slot` confirmed readiness of `base` at `head`.
        Ok(unsafe { self.shared.read_claimed_slot_with(base, |value| value) })
    }

    /// Waits for and receives the next queued value, freeing one capacity slot.
    ///
    /// Queued values remain receivable after disconnection.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] once all senders have been dropped and the queue is
    /// empty.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters this wait without removing a value from the queue. A
    /// later call on this receiver can still receive the next value.
    ///
    /// The dropped future no longer wakes its task. Code that polls manually must keep the same
    /// future across polls to be woken.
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
    /// use asyncband::mpsc;
    /// let (tx, mut rx) = mpsc::bounded(2);
    ///
    /// tx.send("first").await.unwrap();
    /// tx.send("second").await.unwrap();
    /// drop(tx);
    ///
    /// assert_eq!(rx.recv().await, Ok("first"));
    /// assert_eq!(rx.recv().await, Ok("second"));
    /// assert_eq!(rx.recv().await, Err(mpsc::RecvError::Disconnected));
    /// # }
    /// ```
    #[inline]
    pub fn recv(&mut self) -> impl Future<Output = Result<T, RecvError>> {
        Recv {
            receiver: Some(self),
        }
    }

    /// Returns `true` if every sender has been dropped.
    ///
    /// Queued messages stay receivable after disconnection, so [`recv`](Self::recv) and
    /// [`try_recv`](Self::try_recv) report disconnection only once the buffer has been drained. A
    /// `false` result can be outdated as soon as it is returned, because the last sender may be
    /// dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpsc::bounded;
    ///
    /// let (tx, mut rx) = bounded(1);
    /// tx.try_send(1).unwrap();
    /// assert!(!rx.is_disconnected());
    /// drop(tx);
    /// assert!(rx.is_disconnected());
    /// assert_eq!(rx.try_recv(), Ok(1));
    /// ```
    #[inline]
    pub fn is_disconnected(&self) -> bool {
        !self.shared.has_senders()
    }

    /// Returns `true` if no queued value has claimed a slot for delivery.
    ///
    /// Held [`Permit`](crate::mpsc::Permit)s, sends waiting for capacity, and concurrent sends that have
    /// acquired capacity but not yet claimed a queue slot are not queued values. A `true` result
    /// may become stale as senders publish values. A `false` result means the head slot has been
    /// claimed, so the next receive on this receiver will observe a message, though
    /// [`recv`](Self::recv) may suspend once and [`try_recv`](Self::try_recv) may briefly wait if
    /// the sender is still copying its value into that slot.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpsc::bounded;
    ///
    /// let (tx, mut rx) = bounded(1);
    /// assert!(rx.is_empty());
    /// tx.try_send(1).unwrap();
    /// assert!(!rx.is_empty());
    /// assert_eq!(rx.try_recv(), Ok(1));
    /// assert!(rx.is_empty());
    /// ```
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.shared.is_empty_at(self.head)
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct Recv<'a, T> {
    receiver: Option<&'a mut BoundedReceiver<T>>,
}

impl<T> Future for Recv<'_, T> {
    type Output = Result<T, RecvError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(receiver) = this.receiver.take() else {
            panic!("bounded mpsc recv polled after completion");
        };
        let head = receiver.head;
        match receiver.shared.poll_claim_read_slot(head, cx) {
            Poll::Ready(Ok(base)) => {
                receiver.head = head + 1;
                // SAFETY: `poll_claim_read_slot` confirmed readiness of `base` at `head`.
                unsafe {
                    receiver
                        .shared
                        .read_claimed_slot_with(base, |value| Poll::Ready(Ok(value)))
                }
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => {
                this.receiver = Some(receiver);
                Poll::Pending
            }
        }
    }
}

impl<T> Drop for Recv<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if let Some(receiver) = self.receiver.take() {
            receiver.shared.cancel_recv_wait(receiver.head);
        }
    }
}
