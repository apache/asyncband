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

//! Bounded multi-producer, single-consumer channel with capacity backpressure.

use std::num::NonZeroUsize;

use crate::mpsc::bounded::queue::Shared;

mod receiver;
pub use self::receiver::BoundedReceiver;

mod sender;
pub use self::sender::BoundedSender;
pub use self::sender::Permit;

mod queue;

/// Creates a bounded mpsc channel with a fixed capacity of `buffer` messages.
///
/// Queued messages and held [`Permit`](crate::mpsc::Permit)s share this capacity. Pending
/// [`BoundedSender::send`] and [`BoundedSender::reserve`] calls receive capacity in FIFO order
/// as slots become available.
///
/// Held permits and in-flight sends can cause [`BoundedSender::try_send`] to report
/// [`TrySendError::Full`](crate::mpsc::TrySendError::Full) even when [`BoundedReceiver::is_empty`]
/// returns `true`. [`BoundedReceiver::try_recv`] may briefly wait for a concurrent sender to
/// finish writing the next message.
///
/// No lock is held across an await point, while waking tasks, or while dropping messages.
///
/// # Panics
///
/// Panics if `buffer` is zero or the message buffer exceeds the allocation size limit.
#[track_caller]
pub fn bounded<T>(buffer: usize) -> (BoundedSender<T>, BoundedReceiver<T>) {
    let Some(capacity) = NonZeroUsize::new(buffer) else {
        panic!("mpsc bounded channel capacity {buffer} must be nonzero");
    };
    let shared = Shared::new(capacity);
    (
        BoundedSender::new(shared.clone()),
        BoundedReceiver::new(shared),
    )
}
