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

/// An error returned when sending on a disconnected rendezvous channel.
///
/// Returned by [`Sender::send`](crate::rendezvous::Sender::send) when all
/// [`Receiver`](crate::rendezvous::Receiver) handles have been dropped before the value is
/// received. Access the unsent value with [`as_inner`](Self::as_inner) or recover it with
/// [`into_inner`](Self::into_inner).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(T);

impl<T> SendError<T> {
    /// Returns a reference to the value that failed to be sent.
    pub const fn as_inner(&self) -> &T {
        &self.0
    }

    /// Consumes the error and returns the value that failed to be sent.
    pub fn into_inner(self) -> T {
        self.0
    }

    pub(crate) fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("sending on a disconnected channel")
    }
}

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SendError<{}>(..)", type_name::<T>())
    }
}

impl<T> Error for SendError<T> {}

/// An error returned when receiving from a disconnected rendezvous channel.
///
/// Returned by [`Receiver::recv`](crate::rendezvous::Receiver::recv) once all
/// [`Sender`](crate::rendezvous::Sender) handles have been dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvError {
    /// All senders have been dropped, so no further values can arrive.
    Disconnected,
}

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("receiving on a disconnected channel")
    }
}

impl Error for RecvError {}

/// An error returned by a non-waiting receive attempt on a rendezvous channel.
///
/// Returned by [`Receiver::try_recv`](crate::rendezvous::Receiver::try_recv).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// No sender is currently waiting to hand off a value, but at least one sender remains.
    Empty,
    /// All senders have been dropped, so no further values can arrive.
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
