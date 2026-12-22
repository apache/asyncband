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
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerToken;
use crate::mpsc::SendError;
use crate::mpsc::unbounded::State;

/// The sending endpoint of an unbounded mpsc channel.
///
/// Instances are created by the [`unbounded`](crate::mpsc::unbounded) function.
pub struct UnboundedSender<T> {
    shared: Arc<Mutex<State<T>>>,
}

impl<T> Clone for UnboundedSender<T> {
    fn clone(&self) -> Self {
        self.shared.lock().senders += 1;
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
        let wake = {
            let mut state = self.shared.lock();
            state.senders -= 1;
            if state.senders == 0 {
                state.recv_waker.take()
            } else {
                None
            }
        };
        if let Some(waker) = wake {
            waker.wake();
        }
    }
}

impl<T> UnboundedSender<T> {
    pub(crate) fn new(shared: Arc<Mutex<State<T>>>) -> Self {
        Self { shared }
    }

    /// Enqueues a value without waiting for capacity.
    ///
    /// Success does not guarantee that a receiver will consume the value before being dropped.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] containing the unsent `value` if the receiver has been dropped.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let waker = {
            let mut state = self.shared.lock();
            if !state.receiver {
                return Err(SendError::new(value));
            }
            state.buffer.push(value);
            state.recv_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Returns `true` if the receiver has been dropped.
    ///
    /// Once this returns `true`, every later [`send`](Self::send) fails with a disconnection
    /// error. A `false` result can be outdated as soon as it is returned, because the receiver
    /// may be dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::mpsc::unbounded;
    ///
    /// let (tx, rx) = unbounded::<u8>();
    /// assert!(!tx.is_disconnected());
    /// drop(rx);
    /// assert!(tx.is_disconnected());
    /// ```
    pub fn is_disconnected(&self) -> bool {
        !self.shared.lock().receiver
    }

    /// Waits until the receiver has been dropped.
    ///
    /// Completes immediately if [`is_disconnected`](Self::is_disconnected) is already `true`.
    /// Subsequent calls, as well as polling the returned future again after [`Poll::Ready`],
    /// continue to return `Poll::Ready(())`. Once this completes, every later [`send`](Self::send)
    /// fails with a disconnection error.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait without changing channel state or
    /// other senders. Calling `disconnected` again observes the same receiver disconnection state
    /// and completes immediately if the receiver has already been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::future::pending;
    ///
    /// use asyncband::mpsc;
    ///
    /// let (tx, rx) = mpsc::unbounded::<u32>();
    /// let producer = tokio::spawn(async move {
    ///     tokio::select! {
    ///         _ = pending::<u32>() => false,
    ///         _ = tx.disconnected() => true,
    ///     }
    /// });
    ///
    /// drop(rx);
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

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct Disconnected<'a, T> {
    shared: &'a Mutex<State<T>>,
    token: Option<WakerToken>,
}

impl<T> Future for Disconnected<'_, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = this.shared.lock();
        if !state.receiver {
            this.token = None;
            return Poll::Ready(());
        }
        let retired = state
            .disconnect_waiters
            .get_or_insert_default()
            .register(&mut this.token, cx.waker());
        drop(state);
        drop(retired);
        Poll::Pending
    }
}

impl<T> Drop for Disconnected<'_, T> {
    fn drop(&mut self) {
        if self.token.is_none() {
            return;
        }
        let mut state = self.shared.lock();
        if !state.receiver {
            return;
        }
        let retired = state
            .disconnect_waiters
            .as_mut()
            .and_then(|waiters| waiters.unregister(&mut self.token));
        drop(state);
        drop(retired);
    }
}
