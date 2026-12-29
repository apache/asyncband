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
use std::sync::Arc;

use crate::broadcast::mpmc;
use crate::broadcast::spmc::RecvError;
use crate::broadcast::spmc::TryRecvError;

/// An independent subscription to an unbounded single-producer broadcast channel.
///
/// This receiver observes every value published after its subscription point and retains its own
/// position in the shared backlog.
#[must_use = "the receiver is dropped immediately if it is not retained"]
pub struct UnboundedReceiver<T> {
    receiver: mpmc::UnboundedReceiver<T>,
}

impl<T> fmt::Debug for UnboundedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnboundedReceiver").finish_non_exhaustive()
    }
}

impl<T> UnboundedReceiver<T> {
    /// Waits for this receiver's next value and returns the channel's shared [`Arc`]`<T>`.
    ///
    /// Receiving never clones `T`. The [`Arc`] outlives the value's stay in the backlog, so keeping it keeps the payload alive. Use [`recv_cloned`](Self::recv_cloned) to take an owned value instead.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] once the sender has been dropped and this receiver has consumed its remaining messages.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future leaves this receiver's cursor unchanged, so a subsequent receive observes the same next value.
    ///
    /// # Panics
    ///
    /// Polling the returned future after it has returned panics.
    pub async fn recv(&mut self) -> Result<Arc<T>, RecvError> {
        self.receiver.recv().await.map_err(map_recv_error)
    }

    /// Waits for this receiver's next value and returns it as an owned `T`.
    ///
    /// The payload is moved out of the channel without cloning when this read reclaims the message and nothing else still refers to it, such as an [`Arc`] kept from a shared read or another receiver's clone still in progress. Otherwise it is cloned.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Disconnected`] once the sender has been dropped and this receiver has consumed its remaining messages.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future leaves this receiver's cursor unchanged, so a subsequent receive observes the same next value.
    ///
    /// # Panics
    ///
    /// If `T::clone` panics, this receiver has already advanced past the message. Retrying receives a later message rather than the one whose clone panicked.
    /// Polling the returned future after it has returned also panics.
    pub async fn recv_cloned(&mut self) -> Result<T, RecvError>
    where
        T: Clone,
    {
        self.receiver
            .recv_cloned()
            .await
            .map_err(map_recv_error)
    }

    /// Attempts to take this receiver's next value without waiting for new messages, as the channel's shared [`Arc`]`<T>`.
    ///
    /// If a concurrent sender has already claimed the next message and is still writing its slot, this call waits for that in-flight publication to finish before returning it.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when no message is available but the sender remains. Returns [`TryRecvError::Disconnected`] once the sender has been dropped and this receiver has consumed its remaining messages.
    pub fn try_recv(&mut self) -> Result<Arc<T>, TryRecvError> {
        self.receiver.try_recv().map_err(map_try_recv_error)
    }

    /// Attempts to take this receiver's next value without waiting for new messages and returns it as an owned `T`.
    ///
    /// If a concurrent sender has already claimed the next message and is still writing its slot, this call waits for that in-flight publication to finish.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] when no message is available but the sender remains. Returns [`TryRecvError::Disconnected`] once the sender has been dropped and this receiver has consumed its remaining messages.
    ///
    /// # Panics
    ///
    /// If `T::clone` panics, this receiver has already advanced past the message. Retrying receives a later message rather than the one whose clone panicked.
    pub fn try_recv_cloned(&mut self) -> Result<T, TryRecvError>
    where
        T: Clone,
    {
        self.receiver
            .try_recv_cloned()
            .map_err(map_try_recv_error)
    }

    /// Creates a new subscription positioned after all values already published to the channel.
    ///
    /// The new receiver skips this receiver's unread backlog. The original receiver remains at its current position and continues retaining those values until it consumes them or is dropped.
    #[must_use = "the receiver is dropped immediately if it is not retained"]
    pub fn resubscribe(&self) -> Self {
        Self {
            receiver: self.receiver.resubscribe(),
        }
    }

    /// Returns this receiver's unread value count.
    ///
    /// Claimed versions whose slot writes are still in flight are included, so a non-zero result matches `!`[`is_empty`](Self::is_empty). The observation may become stale as other tasks publish values.
    pub fn unread_message_count(&self) -> usize {
        self.receiver.unread_message_count()
    }

    /// Returns `true` if the sender has been dropped.
    ///
    /// Unread buffered values remain available after disconnection, so receive methods report disconnection only after draining them. A `false` result can become outdated immediately if the sender is dropped concurrently.
    pub fn is_disconnected(&self) -> bool {
        self.receiver.is_disconnected()
    }

    /// Returns `true` if no unread value has been claimed for this receiver.
    ///
    /// Values already consumed by this receiver that remain retained for slower receivers do not count. A `false` result means the next receive observes a value, though [`recv`](Self::recv) may briefly suspend and [`try_recv`](Self::try_recv) may wait if its publication is still in flight.
    pub fn is_empty(&self) -> bool {
        self.receiver.is_empty()
    }

    pub(crate) fn new(receiver: mpmc::UnboundedReceiver<T>) -> Self {
        Self { receiver }
    }
}

fn map_recv_error(_: mpmc::RecvError) -> RecvError {
    RecvError::Disconnected
}

fn map_try_recv_error(error: mpmc::TryRecvError) -> TryRecvError {
    match error {
        mpmc::TryRecvError::Empty => TryRecvError::Empty,
        mpmc::TryRecvError::Disconnected => TryRecvError::Disconnected,
    }
}
