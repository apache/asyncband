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

use std::error::Error;
use std::fmt;

use crate::broadcast::mpmc;

/// Returned by [`UnboundedReceiver::recv`](crate::broadcast::spmc::UnboundedReceiver::recv) and [`UnboundedReceiver::recv_cloned`](crate::broadcast::spmc::UnboundedReceiver::recv_cloned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvError {
    /// All senders have been dropped, and this receiver has no remaining messages.
    Disconnected,
}

impl From<mpmc::RecvError> for RecvError {
    fn from(_: mpmc::RecvError) -> Self {
        Self::Disconnected
    }
}

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("receiving on a disconnected channel")
    }
}

impl Error for RecvError {}

/// Returned by [`UnboundedReceiver::try_recv`](crate::broadcast::spmc::UnboundedReceiver::try_recv) and [`UnboundedReceiver::try_recv_cloned`](crate::broadcast::spmc::UnboundedReceiver::try_recv_cloned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// No message is currently available, but at least one sender remains.
    Empty,
    /// All senders have been dropped, and this receiver has no remaining messages.
    Disconnected,
}

impl From<mpmc::TryRecvError> for TryRecvError {
    fn from(error: mpmc::TryRecvError) -> Self {
        match error {
            mpmc::TryRecvError::Empty => Self::Empty,
            mpmc::TryRecvError::Disconnected => Self::Disconnected,
        }
    }
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "receiving on an empty channel",
            Self::Disconnected => "receiving on a disconnected channel",
        })
    }
}

impl Error for TryRecvError {}
