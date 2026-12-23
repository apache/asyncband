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
use std::sync::Arc;

use crate::mpmc::RecvError;
use crate::mpmc::SendError;
use crate::mpmc::TryRecvError;
use crate::mpmc::TrySendError;
use crate::mpmc::queue::Shared;

/// Creates an unbounded multi-producer, multi-consumer queue.
///
/// Sends are synchronous and values may be buffered until available memory is exhausted.
///
/// Storage is reclaimed incrementally as values are received. A bounded amount of empty storage may
/// be retained for reuse, independently of the queue's previous peak occupancy.
///
/// Sending and trying to receive never wait for capacity or new messages. No lock is held across
/// an await point, while waking tasks, or while dropping messages.
pub fn unbounded<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let shared = Arc::new(Shared::unbounded());
    (
        UnboundedSender {
            shared: shared.clone(),
        },
        UnboundedReceiver { shared },
    )
}

/// Sends values to the associated [`UnboundedReceiver`] handles.
///
/// Instances are created by [`unbounded`] and can be cloned to add producers.
pub struct UnboundedSender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for UnboundedSender<T> {
    fn clone(&self) -> Self {
        self.shared.clone_sender();
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> fmt::Debug for UnboundedSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnboundedSender").finish_non_exhaustive()
    }
}

impl<T> Drop for UnboundedSender<T> {
    fn drop(&mut self) {
        self.shared.drop_sender();
    }
}

impl<T> UnboundedSender<T> {
    /// Enqueues a value without waiting for capacity.
    ///
    /// Success does not guarantee that a receiver will consume the value before being dropped.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing the unsent value if all receivers have been dropped.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        match self.shared.try_send(value) {
            Ok(()) => Ok(()),
            Err(TrySendError::Disconnected(value)) => Err(SendError::new(value)),
            Err(TrySendError::Full(_)) => unreachable!("unbounded queue cannot be full"),
        }
    }

    /// Returns `true` if every receiver has been dropped.
    ///
    /// Once this returns `true`, every later [`send`](Self::send) fails with a disconnection
    /// error. A `false` result can be outdated as soon as it is returned, because the last
    /// receiver may be dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::unbounded::<u8>();
    /// let competing = receiver.clone();
    /// drop(receiver);
    /// assert!(!sender.is_disconnected());
    /// drop(competing);
    /// assert!(sender.is_disconnected());
    /// ```
    pub fn is_disconnected(&self) -> bool {
        !self.shared.has_receivers()
    }

    /// Waits until every receiver has been dropped.
    ///
    /// Completes immediately if [`is_disconnected`](Self::is_disconnected) is already `true`.
    /// Subsequent calls, as well as polling the returned future again after
    /// [`Poll::Ready`](std::task::Poll::Ready), continue to return `Poll::Ready(())`. Once this
    /// completes, every later [`send`](Self::send) fails with a disconnection error.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait without changing queue state or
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
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::unbounded::<u32>();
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
        self.shared.disconnected()
    }
}

/// Receives values from the associated [`UnboundedSender`] handles.
///
/// Cloned receivers compete for values, and every accepted value is returned by exactly one
/// receiver while a receiver remains. Dropping the final receiver releases buffered values.
pub struct UnboundedReceiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for UnboundedReceiver<T> {
    fn clone(&self) -> Self {
        self.shared.clone_receiver();
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> fmt::Debug for UnboundedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnboundedReceiver").finish_non_exhaustive()
    }
}

impl<T> Drop for UnboundedReceiver<T> {
    fn drop(&mut self) {
        self.shared.drop_receiver();
    }
}

impl<T> UnboundedReceiver<T> {
    /// Waits for and receives the next queued value.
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
        self.shared.recv().await
    }

    /// Receives the next queued value without waiting for a message.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when the queue is empty but a sender remains.
    /// Returns [`TryRecvError::Disconnected`] once all senders have been dropped and the queue is
    /// empty.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.shared.try_recv()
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
    /// let (sender, receiver) = mpmc::unbounded();
    /// sender.send(1).unwrap();
    /// assert!(!receiver.is_disconnected());
    /// drop(sender);
    /// assert!(receiver.is_disconnected());
    /// assert_eq!(receiver.try_recv(), Ok(1));
    /// ```
    pub fn is_disconnected(&self) -> bool {
        !self.shared.has_senders()
    }

    /// Returns `true` if no queued value is waiting to be received.
    ///
    /// The result is an instantaneous observation and may become stale as other tasks send or
    /// receive.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpmc;
    ///
    /// let (sender, receiver) = mpmc::unbounded();
    /// assert!(receiver.is_empty());
    /// sender.send(1).unwrap();
    /// assert!(!receiver.is_empty());
    /// assert_eq!(receiver.try_recv(), Ok(1));
    /// assert!(receiver.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.shared.is_empty()
    }
}
