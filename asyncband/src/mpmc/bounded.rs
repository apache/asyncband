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
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use crate::internal::ring::RingSlots;
use crate::internal::ring::Storage;
use crate::internal::wakerset::WakerToken;
use crate::mpmc::RecvError;
use crate::mpmc::SendError;
use crate::mpmc::TryRecvError;
use crate::mpmc::TrySendError;
use crate::mpmc::queue;
use crate::mpmc::ring;

type Shared<T> = Storage<Arc<ring::Shared<T>>, Arc<queue::Shared<T>>>;

/// Creates a bounded multi-producer, multi-consumer queue.
///
/// Queued values, held permits, and capacity granted to waiting senders occupy at most `capacity`
/// slots. Pending `send` and `reserve` operations receive capacity in wait-queue order. Sending
/// waits for a receiver to free capacity when none is available. Storage may be preallocated;
/// the smallest queues and very large queues use lazily allocated storage.
///
/// The `try_*` methods never wait for capacity or messages. No lock is held across an await point,
/// while waking tasks, or while dropping messages.
///
/// # Panics
///
/// Panics if `capacity` is zero.
#[track_caller]
pub fn bounded<T>(capacity: usize) -> (BoundedSender<T>, BoundedReceiver<T>) {
    assert!(capacity > 0, "mpmc bounded queue requires capacity > 0");
    // With at most two slots, frequent handoffs outweigh the benefit of overlapping
    // reads and writes. Keep those handoffs under a single lock.
    let shared = if capacity > 2 && RingSlots::<T>::supports(capacity) {
        Shared::Ring(Arc::new(ring::Shared::new(capacity)))
    } else {
        Shared::General(Arc::new(queue::Shared::bounded(capacity)))
    };
    (
        BoundedSender {
            shared: shared.clone(),
        },
        BoundedReceiver { shared },
    )
}

/// Sends values to the associated [`BoundedReceiver`] handles.
///
/// Instances are created by [`bounded`] and can be cloned to add producers.
pub struct BoundedSender<T> {
    shared: Shared<T>,
}

impl<T> Clone for BoundedSender<T> {
    fn clone(&self) -> Self {
        match &self.shared {
            Shared::Ring(shared) => shared.clone_sender(),
            Shared::General(shared) => shared.clone_sender(),
        }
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
        match &self.shared {
            Shared::Ring(shared) => shared.drop_sender(),
            Shared::General(shared) => shared.drop_sender(),
        }
    }
}

impl<T> BoundedSender<T> {
    /// Sends a value, waiting for capacity when the queue is full.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing the unsent value if all receivers have been dropped.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending `send` future loses its place in the wait queue and drops `value`.
    /// If capacity was already granted, it passes to the next waiting sender or becomes available
    /// again. Use [`reserve`](Self::reserve) to wait for capacity before constructing a value.
    pub async fn send(&self, value: T) -> Result<(), SendError<T>> {
        let value = match self.try_send(value) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Disconnected(value)) => return Err(SendError::new(value)),
            Err(TrySendError::Full(value)) => value,
        };
        match self.reserve().await {
            Ok(permit) => permit.send(value),
            Err(_) => Err(SendError::new(value)),
        }
    }

    /// Reserves capacity for one message before the caller supplies its value.
    ///
    /// The returned [`Permit`] holds one capacity slot. Dropping it releases that slot;
    /// [`Permit::send`] publishes a value without waiting for space. Holding a permit does not
    /// establish message order or keep a receiver alive.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`]`(())` if all receivers have been dropped. A successful reservation
    /// can still fail to send if disconnection happens before [`Permit::send`].
    ///
    /// # Cancellation
    ///
    /// Dropping a pending `reserve` future releases its place in the wait queue. If it was already
    /// granted capacity, that capacity passes to the next waiter or becomes available again.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::bounded(1);
    /// let permit = sender.reserve().await.unwrap();
    /// let message = String::from("constructed after capacity became available");
    /// permit.send(message).unwrap();
    /// assert_eq!(
    ///     receiver.recv().await.unwrap(),
    ///     "constructed after capacity became available"
    /// );
    /// # }
    /// ```
    pub async fn reserve(&self) -> Result<Permit<'_, T>, SendError<()>> {
        match &self.shared {
            Shared::Ring(shared) => shared.reserve().await?,
            Shared::General(shared) => shared.reserve().await?,
        }
        Ok(Permit {
            shared: &self.shared,
        })
    }

    /// Reserves capacity for one message without waiting.
    ///
    /// Dropping the returned [`Permit`] releases its capacity. See [`reserve`](Self::reserve)
    /// for reservation and message ordering.
    ///
    /// # Errors
    ///
    /// Returns [`TrySendError::Full`] if capacity is unavailable, or
    /// [`TrySendError::Disconnected`] if all receivers have been dropped. Errors carry `()`
    /// because no message has been supplied.
    pub fn try_reserve(&self) -> Result<Permit<'_, T>, TrySendError<()>> {
        match &self.shared {
            Shared::Ring(shared) => shared.try_reserve()?,
            Shared::General(shared) => shared.try_reserve()?,
        }
        Ok(Permit {
            shared: &self.shared,
        })
    }

    /// Sends a value without waiting for capacity.
    ///
    /// # Errors
    ///
    /// Returns [`TrySendError::Full`] if capacity is unavailable, or
    /// [`TrySendError::Disconnected`] if all receivers have been dropped. Both errors contain the
    /// unsent value; nothing is enqueued on error.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        match &self.shared {
            Shared::Ring(shared) => shared.try_send(value),
            Shared::General(shared) => shared.try_send(value),
        }
    }

    /// Returns `true` if every receiver has been dropped.
    ///
    /// Once this returns `true`, every later [`send`](Self::send), [`try_send`](Self::try_send),
    /// [`reserve`](Self::reserve) or [`try_reserve`](Self::try_reserve) fails with a disconnection
    /// error, as does [`Permit::send`] on a permit reserved earlier. A `false` result can be
    /// outdated as soon as it is returned, because the last receiver may be dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::bounded::<u8>(1);
    /// let competing = receiver.clone();
    /// drop(receiver);
    /// assert!(!sender.is_disconnected());
    /// drop(competing);
    /// assert!(sender.is_disconnected());
    /// ```
    pub fn is_disconnected(&self) -> bool {
        match &self.shared {
            Shared::Ring(shared) => !shared.has_receivers(),
            Shared::General(shared) => !shared.has_receivers(),
        }
    }

    /// Waits until every receiver has been dropped.
    ///
    /// Completes immediately if [`is_disconnected`](Self::is_disconnected) is already `true`.
    /// Subsequent calls, as well as polling the returned future again after [`Poll::Ready`],
    /// continue to return `Poll::Ready(())`. Once this completes, every later [`send`](Self::send),
    /// [`try_send`](Self::try_send), [`reserve`](Self::reserve), or
    /// [`try_reserve`](Self::try_reserve) fails with a disconnection error, as does
    /// [`Permit::send`] on a permit reserved earlier.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait without changing queue state,
    /// capacity, or other senders. Calling `disconnected` again observes the same receiver
    /// disconnection state and completes immediately if every receiver has already been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::future::pending;
    ///
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::bounded::<u32>(1);
    /// let competing = receiver.clone();
    /// let producer = tokio::spawn(async move {
    ///     tokio::select! {
    ///         _ = pending::<u32>() => false,
    ///         _ = sender.disconnected() => true,
    ///     }
    /// });
    ///
    /// drop(receiver);
    /// // Still connected while a receiver remains.
    /// drop(competing);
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

/// Receives values from the associated [`BoundedSender`] handles.
///
/// Cloned receivers compete for values, and every accepted value is returned by exactly one
/// receiver while a receiver remains. Dropping the final receiver releases buffered values.
pub struct BoundedReceiver<T> {
    shared: Shared<T>,
}

impl<T> Clone for BoundedReceiver<T> {
    fn clone(&self) -> Self {
        match &self.shared {
            Shared::Ring(shared) => shared.clone_receiver(),
            Shared::General(shared) => shared.clone_receiver(),
        }
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> fmt::Debug for BoundedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedReceiver").finish_non_exhaustive()
    }
}

impl<T> Drop for BoundedReceiver<T> {
    fn drop(&mut self) {
        match &self.shared {
            Shared::Ring(shared) => shared.drop_receiver(),
            Shared::General(shared) => shared.drop_receiver(),
        }
    }
}

impl<T> BoundedReceiver<T> {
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
    /// Dropping a pending future does not remove a value from the queue or prevent another receiver
    /// from receiving it.
    pub async fn recv(&self) -> Result<T, RecvError> {
        match &self.shared {
            Shared::Ring(shared) => shared.recv().await,
            Shared::General(shared) => shared.recv().await,
        }
    }

    /// Receives the next queued value without waiting for a message, freeing one capacity slot.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when the queue is empty but a sender remains.
    /// Returns [`TryRecvError::Disconnected`] once all senders have been dropped and the queue is
    /// empty.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        match &self.shared {
            Shared::Ring(shared) => shared.try_recv(),
            Shared::General(shared) => shared.try_recv(),
        }
    }

    /// Returns `true` if every sender has been dropped.
    ///
    /// Buffered values stay receivable after disconnection, so [`recv`](Self::recv) and
    /// [`try_recv`](Self::try_recv) report disconnection only once the queue has been drained. A
    /// `false` result can be outdated as soon as it is returned, because the last sender may be
    /// dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::bounded(1);
    /// sender.try_send(1).unwrap();
    /// assert!(!receiver.is_disconnected());
    /// drop(sender);
    /// assert!(receiver.is_disconnected());
    /// assert_eq!(receiver.try_recv(), Ok(1));
    /// ```
    pub fn is_disconnected(&self) -> bool {
        match &self.shared {
            Shared::Ring(shared) => !shared.has_senders(),
            Shared::General(shared) => !shared.has_senders(),
        }
    }

    /// Returns `true` if no queued value is waiting to be received.
    ///
    /// Held [`Permit`]s and sends still waiting for capacity are not queued values. The result is
    /// an instantaneous observation and may become stale as other tasks send or receive.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::bounded(1);
    /// assert!(receiver.is_empty());
    /// sender.try_send(1).unwrap();
    /// assert!(!receiver.is_empty());
    /// assert_eq!(receiver.try_recv(), Ok(1));
    /// assert!(receiver.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        match &self.shared {
            Shared::Ring(shared) => shared.is_empty(),
            Shared::General(shared) => shared.is_empty(),
        }
    }
}

/// Capacity reserved for one value on a bounded MPMC queue.
///
/// A permit does not keep any receiver alive or claim message order. Dropping it without sending
/// passes its capacity to the next waiting sender or makes it available again.
#[must_use = "dropping the permit releases its reserved capacity"]
pub struct Permit<'a, T> {
    shared: &'a Shared<T>,
}

impl<T> fmt::Debug for Permit<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit").finish_non_exhaustive()
    }
}

impl<T> Permit<'_, T> {
    /// Publishes a value using this reserved capacity without waiting for space.
    ///
    /// This consumes the permit, including when sending fails.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing the unsent value if all receivers have been dropped.
    pub fn send(self, value: T) -> Result<(), SendError<T>> {
        let shared = self.shared;
        mem::forget(self);
        match shared {
            // SAFETY: This permit owns one reservation. Forgetting it above prevents
            // Drop from returning the same capacity.
            Shared::Ring(shared) => unsafe { shared.send_reserved(value) },
            Shared::General(shared) => shared.send_reserved(value),
        }
    }
}

impl<T> Drop for Permit<'_, T> {
    fn drop(&mut self) {
        match self.shared {
            // SAFETY: Only an unspent permit reaches Drop.
            Shared::Ring(shared) => unsafe { shared.release_reserved() },
            Shared::General(shared) => shared.release_reserved(),
        }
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
        match this.shared {
            Shared::Ring(shared) => shared.poll_disconnected(&mut this.token, cx),
            Shared::General(shared) => shared.poll_disconnected(&mut this.token, cx),
        }
    }
}

impl<T> Drop for Disconnected<'_, T> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        match self.shared {
            Shared::Ring(shared) => shared.cancel_disconnect_waiter(token),
            Shared::General(shared) => shared.cancel_disconnect_waiter(token),
        }
    }
}
