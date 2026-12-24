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

//! Coordinate completion across a dynamically sized group of participants.
//!
//! A [`WaitGroup`] starts with one participant. Cloning a handle registers another participant,
//! dropping a handle marks its participant complete without waiting, and awaiting a handle marks
//! its participant complete before waiting for every other participant to complete.
//!
//! Participants are symmetric: workers can drop their handles when done while a coordinator awaits
//! its own handle, or multiple participants can each await completion. Converting a handle into
//! [`Wait`] marks that participant complete immediately, and cloning [`Wait`] creates additional
//! observers without registering new participants. Existing handles may register more participants
//! until the last live handle completes; completion is one-shot.
//!
//! Completion acquires the state published before every participant completed, so writes performed
//! before each handle completed are visible after [`Wait`] completes.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use asyncband::waitgroup::WaitGroup;
//!
//! async fn do_work() {}
//!
//! let group = WaitGroup::new();
//!
//! for _ in 0..3 {
//!     let participant = group.clone();
//!     tokio::spawn(async move {
//!         do_work().await;
//!         drop(participant);
//!     });
//! }
//!
//! group.await;
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::future::IntoFuture;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use crate::internal::waitgroup;

/// A handle representing one participant in a dynamically sized wait group.
///
/// See the [module level documentation](self) for more.
#[must_use = "dropping a WaitGroup marks its participant complete"]
pub struct WaitGroup {
    group: waitgroup::WaitGroup,
}

impl fmt::Debug for WaitGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaitGroup").finish_non_exhaustive()
    }
}

impl Default for WaitGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl WaitGroup {
    /// Creates a new `WaitGroup` containing one participant.
    #[inline]
    pub fn new() -> Self {
        Self {
            group: waitgroup::WaitGroup::new(),
        }
    }
}

impl Clone for WaitGroup {
    /// Registers another participant and returns its handle.
    ///
    /// The group completes after every participant has completed, either by awaiting or dropping
    /// its handle.
    #[inline]
    fn clone(&self) -> Self {
        Self {
            group: self.group.clone(),
        }
    }
}

impl Drop for WaitGroup {
    #[inline]
    fn drop(&mut self) {
        // Keep the public `Drop` impl; dropping `group` afterwards marks this participant complete.
    }
}

impl IntoFuture for WaitGroup {
    type Output = ();
    type IntoFuture = Wait;

    /// Marks this participant complete and returns a future observing group completion.
    ///
    /// # Cancellation
    ///
    /// Conversion marks this participant complete immediately. Dropping the returned future does
    /// not undo that completion; see [`Wait`] for observer cancellation.
    #[inline]
    fn into_future(self) -> Self::IntoFuture {
        let wait = self.group.observer();
        drop(self);
        Wait { wait }
    }
}

/// A future that completes when every [`WaitGroup`] participant has completed.
///
/// Converting a [`WaitGroup`] into this future immediately marks that participant complete,
/// even before the future is polled. Cloning `Wait` adds an observer without a participant.
/// Once this future returns [`Poll::Ready`], polling it again continues to return `Poll::Ready(())`
/// without side effects.
///
/// # Cancellation
///
/// Dropping a pending future unregisters only that observer. The participant remains complete
/// and other observers are unaffected.
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Wait {
    wait: waitgroup::Wait,
}

impl Clone for Wait {
    /// Creates a new future that observes the same group completion.
    ///
    /// This does not register another participant.
    ///
    /// # Cancellation
    ///
    /// Dropping the returned future unregisters only that observer; see [`Wait`].
    #[inline]
    fn clone(&self) -> Self {
        Wait {
            wait: self.wait.clone(),
        }
    }
}

impl fmt::Debug for Wait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wait").finish_non_exhaustive()
    }
}

impl Future for Wait {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().wait).poll(cx)
    }
}

impl Drop for Wait {
    #[inline]
    fn drop(&mut self) {
        // Keep the public `Drop` impl; dropping `wait` afterwards unregisters this observer.
    }
}
