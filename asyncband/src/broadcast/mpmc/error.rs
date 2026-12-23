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

use std::any::type_name;
use std::error::Error;
use std::fmt;

/// Error returned by [`BoundedSender::try_send`] and [`BoundedSender::try_reserve`].
///
/// A bounded broadcast channel is lossless, so an operation that would exceed the configured
/// capacity is rejected rather than displacing a retained message. An unsent message can be
/// retrieved with [`TrySendError::into_inner`].
///
/// [`BoundedSender::try_send`]: crate::broadcast::mpmc::BoundedSender::try_send
/// [`BoundedSender::try_reserve`]: crate::broadcast::mpmc::BoundedSender::try_reserve
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The channel is at capacity because retained messages and held
    /// [`Permit`](crate::broadcast::mpmc::Permit)s occupy every slot.
    Full(T),
}

impl<T> TrySendError<T> {
    /// Returns a reference to the message that failed to be sent.
    pub const fn as_inner(&self) -> &T {
        match self {
            TrySendError::Full(msg) => msg,
        }
    }

    /// Consumes the error and returns the message that failed to be sent.
    pub fn into_inner(self) -> T {
        match self {
            TrySendError::Full(msg) => msg,
        }
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TrySendError::Full(_) => "sending on a full channel",
        })
    }
}

impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ty = type_name::<T>();
        match self {
            TrySendError::Full(_) => write!(f, "TrySendError<{ty}>::Full(..)"),
        }
    }
}

impl<T> Error for TrySendError<T> {}

/// Returned by [`BoundedReceiver::recv`](crate::broadcast::mpmc::BoundedReceiver::recv)
/// and [`UnboundedReceiver::recv`](crate::broadcast::mpmc::UnboundedReceiver::recv).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvError {
    /// All senders have been dropped, and this receiver has no remaining messages.
    Disconnected,
}

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("receiving on a disconnected channel")
    }
}

impl Error for RecvError {}

/// Returned by [`BoundedReceiver::try_recv`](crate::broadcast::mpmc::BoundedReceiver::try_recv)
/// and [`UnboundedReceiver::try_recv`](crate::broadcast::mpmc::UnboundedReceiver::try_recv).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// No message is currently available, but at least one sender remains.
    Empty,
    /// All senders have been dropped, and this receiver has no remaining messages.
    Disconnected,
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TryRecvError::Empty => "receiving on an empty channel",
            TryRecvError::Disconnected => "receiving on a disconnected channel",
        })
    }
}

impl Error for TryRecvError {}
