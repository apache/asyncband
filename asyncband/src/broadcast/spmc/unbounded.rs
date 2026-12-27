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

use crate::broadcast::mpmc;
use crate::broadcast::spmc::UnboundedReceiver;

/// Creates an unbounded single-producer broadcast channel and its first receiver.
///
/// The receiver is subscribed before any value can be published. Additional independent
/// receivers can be added with [`UnboundedSender::subscribe`].
///
/// # Examples
///
/// ```
/// use asyncband::broadcast::spmc;
///
/// let (mut publisher, mut receiver) = spmc::unbounded();
/// publisher.send("ready");
/// assert_eq!(*receiver.try_recv().unwrap(), "ready");
/// ```
pub fn unbounded<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let (sender, receiver) = mpmc::unbounded();
    (UnboundedSender { sender }, UnboundedReceiver::new(receiver))
}

/// A non-cloneable publishing handle for an unbounded broadcast channel.
///
/// Sending requires exclusive access to this sender. Once it is dropped, receivers can drain
/// their remaining values and then observe disconnection.
pub struct UnboundedSender<T> {
    sender: mpmc::UnboundedSender<T>,
}

impl<T> fmt::Debug for UnboundedSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnboundedSender").finish_non_exhaustive()
    }
}

impl<T> UnboundedSender<T> {
    /// Publishes `msg` to every receiver currently subscribed.
    ///
    /// Sending has no backpressure. The channel retains the value until every eligible receiver
    /// consumes it or is dropped. When no receivers exist, `msg` is discarded.
    ///
    /// # Panics
    ///
    /// Panics if the channel has already published `u64::MAX` values.
    #[inline]
    pub fn send(&mut self, msg: T) {
        self.sender.send(msg);
    }

    /// Returns the number of values in the shared backlog.
    ///
    /// This is not an unread count for any particular receiver. A value remains included until the
    /// last receiver eligible for it advances or is dropped.
    ///
    /// The approximate result includes claimed publications still in flight, may briefly
    /// overcount while receivers consume messages or are being dropped, and may become stale as
    /// other tasks send or receive.
    pub fn retained_message_count(&self) -> usize {
        self.sender.retained_message_count()
    }

    /// Subscribes a new receiver for values published from this point forward.
    ///
    /// Values already in the backlog are not visible to the new receiver.
    #[must_use = "the receiver is dropped immediately if it is not retained"]
    pub fn subscribe(&self) -> UnboundedReceiver<T> {
        UnboundedReceiver::new(self.sender.subscribe())
    }
}

#[cfg(doctest)]
mod compile_fail_tests {
    /// ```compile_fail,E0596
    /// use asyncband::broadcast::spmc::UnboundedSender;
    ///
    /// fn publish(sender: &UnboundedSender<u8>) {
    ///     sender.send(1);
    /// }
    /// ```
    struct SenderRequiresExclusiveAccess;

    /// ```compile_fail,E0277
    /// fn require_clone<T: Clone>() {}
    ///
    /// require_clone::<asyncband::broadcast::spmc::UnboundedSender<()>>();
    /// ```
    struct SenderIsNotClone;
}
