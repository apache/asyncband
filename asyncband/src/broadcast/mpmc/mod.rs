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

//! Multi-producer, multi-consumer broadcast channels.
//!
//! Both channels are lossless: every value a channel accepts stays readable by every subscription
//! that was active when it was accepted, so receiving never reports lag. They differ in what a
//! producer does when the slowest subscription stops reclaiming. [`bounded`] retains at most the
//! capacity it was built with and makes producers wait for that subscription. [`unbounded`] never
//! waits to send and lets the retained backlog grow instead.
//!
//! # Delivery and processing
//!
//! Receiving a value advances the subscription before returning that value. The channel tracks
//! unread messages, not application work: retaining a received value or processing it
//! asynchronously does not hold backlog capacity.
//!
//! [`BoundedReceiver::recv`] and
//! [`BoundedReceiver::try_recv`] return the
//! same `Arc<T>` to all subscribers for a given message. Keeping the `Arc` keeps the payload alive
//! after it leaves the backlog. Subscribers can observe changes to shared interior mutable state.
//!
//! For an owned `T`, use
//! [`BoundedReceiver::recv_cloned`] or
//! [`BoundedReceiver::try_recv_cloned`].
//! Cloning follows `T`'s `Clone` semantics and may still share state. If `T::clone` panics, the
//! subscription has already advanced past the value.
//!
//! [`UnboundedReceiver`] offers the same four methods
//! with the same ownership and delivery guarantees.
//!
//! Sending with no subscriptions discards the value and succeeds. A later subscription starts
//! with future publications; it does not replay discarded or previously retained values.
//!
//! Sending a value does not wait for subscribers to receive or process that value. No internal
//! lock is held across an await point or while cloning or dropping payloads.
//!
//! On a bounded channel, `try_*` methods never wait for messages or capacity. On an unbounded
//! channel, [`UnboundedReceiver::try_recv`](crate::broadcast::mpmc::UnboundedReceiver::try_recv)
//! and [`UnboundedReceiver::try_recv_cloned`](crate::broadcast::mpmc::UnboundedReceiver::try_recv_cloned)
//! never wait for new messages, though they may wait if a concurrent publisher is finishing
//! a publication it has already claimed.

mod bounded;
pub use self::bounded::BoundedReceiver;
pub use self::bounded::BoundedSender;
pub use self::bounded::Permit;
pub use self::bounded::bounded;

mod error;
pub use self::error::RecvError;
pub use self::error::TryRecvError;
pub use self::error::TrySendError;

mod unbounded;
pub use self::unbounded::UnboundedReceiver;
pub use self::unbounded::UnboundedSender;
pub use self::unbounded::unbounded;

mod common;
