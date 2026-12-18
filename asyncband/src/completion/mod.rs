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

//! A shared one-shot completion primitive.
//!
//! A single-use [`Completer`] publishes one value, while any number of cloned [`Completion`]
//! observers wait for that same value. Observers created after completion see it immediately.
//! If the completer is dropped without publishing a value, every observer returns [`Abandoned`].
//! The stored value is returned by reference, so callers decide whether to borrow it, clone it, or
//! use an [`Arc`]-wrapped value when they need independently owned shared results.
//!
//! Unlike `oneshot`, which transfers one value to one receiver, completion can fan one result out
//! to many current and future observers without creating and managing one channel per observer.
//! Unlike `OnceCell`, initialization is controlled only by the distinct completer capability;
//! observers can only inspect or wait for the result.
//!
//! # Examples
//!
//! ```
//! use asyncband::completion;
//!
//! # #[tokio::main]
//! # async fn main() {
//! let (completer, completion) = completion::new();
//! let first = completion.clone();
//! let second = completion.clone();
//!
//! completer.complete(String::from("ready")).unwrap();
//!
//! assert_eq!(first.wait().await.unwrap(), "ready");
//! assert_eq!(second.wait().await.unwrap(), "ready");
//! let late = completion.clone();
//! assert_eq!(late.wait().await.unwrap(), "ready");
//! # }
//! ```

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::process;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;

use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

#[cfg(test)]
mod tests;

const DISCONNECT_WAITERS_BIT: usize = 1 << (usize::BITS - 1);
const OBSERVER_COUNT_MASK: usize = !DISCONNECT_WAITERS_BIT;
// Leave half of the masked counter range as headroom so concurrent clones abort before carrying
// into `DISCONNECT_WAITERS_BIT`.
const MAX_OBSERVER_COUNT: usize = OBSERVER_COUNT_MASK >> 1;

/// Creates a single-use [`Completer`] and a cloneable [`Completion`] observer.
pub fn new<T>() -> (Completer<T>, Completion<T>) {
    let shared = Arc::new(Shared {
        result: OnceLock::new(),
        observers: AtomicUsize::new(1),
        waiters: Mutex::new(Waiters {
            observers: WakerSet::new(),
            disconnect: None,
        }),
    });
    let completer = Completer {
        shared: Some(shared.clone()),
    };
    let completion = Completion { shared };
    (completer, completion)
}

struct Waiters {
    observers: WakerSet,
    disconnect: Option<Box<WakerSet>>,
}

struct Shared<T> {
    // A stored None means abandonment. Initialization also publishes waiter detachment.
    result: OnceLock<Option<T>>,
    // Low bits count live `Completion` handles; `DISCONNECT_WAITERS_BIT` records whether
    // `Completer::disconnected` has ever registered under `waiters`.
    observers: AtomicUsize,
    waiters: Mutex<Waiters>,
}

impl<T> Shared<T> {
    #[inline]
    fn has_observers(&self) -> bool {
        (self.observers.load(Ordering::Acquire) & OBSERVER_COUNT_MASK) != 0
    }

    fn finish(&self, result: Option<T>) {
        let (wakers, disconnect) = {
            let mut waiters = self.waiters.lock();
            // Detach registrations before publishing completion to lock-free observers.
            let wakers = mem::take(&mut waiters.observers);
            let disconnect = waiters.disconnect.take();
            assert!(self.result.set(result).is_ok());
            (wakers, disconnect)
        };
        wakers.wake_all();
        drop(disconnect);
    }
}

/// The error returned by [`Completion::wait`] when the completer was dropped without a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Abandoned(());

impl fmt::Display for Abandoned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("completion was abandoned before a value was provided")
    }
}

impl Error for Abandoned {}

/// The capability that completes a [`Completion`] with one value.
///
/// This type deliberately does not implement [`Clone`], and [`complete`](Self::complete) consumes
/// it. Dropping it before completion abandons the primitive and wakes all pending observers.
#[must_use = "dropping the completer abandons the completion"]
pub struct Completer<T> {
    // Always `Some` while the completer is live; taken on completion or drop.
    shared: Option<Arc<Shared<T>>>,
}

// SAFETY: The completer can only move an owned `T` into the shared `OnceLock` while holding the
// waiter mutex; it never exposes or accesses the stored value afterward. `Completion<T>` retains
// its ordinary auto traits, so observers cannot cross threads unless `T` can be shared. `T: Send`
// also permits the shared allocation and its value to be destroyed by the completing thread if its
// strong reference is the last one.
unsafe impl<T: Send> Send for Completer<T> {}
unsafe impl<T: Send> Sync for Completer<T> {}

impl<T> fmt::Debug for Completer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Completer").finish_non_exhaustive()
    }
}

impl<T> Completer<T> {
    /// Publishes `value` and wakes all pending observers.
    ///
    /// Success does not guarantee that an observer remains alive long enough to read the value.
    ///
    /// # Errors
    ///
    /// Returns `Err(value)` if all observers have already been dropped.
    pub fn complete(mut self, value: T) -> Result<(), T> {
        let shared = self.shared.take().expect("completer cannot complete twice");
        if !shared.has_observers() {
            return Err(value);
        }
        shared.finish(Some(value));
        Ok(())
    }

    /// Returns `true` if all [`Completion`] observers have been dropped.
    ///
    /// Once this returns `true`, a later call to [`complete`](Self::complete) is guaranteed to
    /// return `Err(value)`. A `false` result can become outdated immediately if the last observer
    /// is dropped concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::completion;
    ///
    /// let (completer, completion) = completion::new::<u8>();
    /// assert!(!completer.is_disconnected());
    /// drop(completion);
    /// assert!(completer.is_disconnected());
    /// ```
    pub fn is_disconnected(&self) -> bool {
        !self.shared().has_observers()
    }

    /// Waits until all [`Completion`] observers have been dropped.
    ///
    /// Completes immediately if [`is_disconnected`](Self::is_disconnected) is already `true`.
    /// Subsequent calls, as well as polling the returned future again after [`Poll::Ready`],
    /// continue to return `Poll::Ready(())`. Once this completes, [`complete`](Self::complete) is
    /// guaranteed to return `Err(value)`.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait without modifying completion state or
    /// other waiters.
    pub fn disconnected(&self) -> impl Future<Output = ()> {
        Disconnected {
            completer: self,
            token: None,
        }
    }

    fn shared(&self) -> &Shared<T> {
        self.shared
            .as_ref()
            .expect("live completer must own shared state")
    }
}

impl<T> Drop for Completer<T> {
    fn drop(&mut self) {
        let Some(shared) = self.shared.take() else {
            return;
        };
        if !shared.has_observers() {
            return;
        }
        shared.finish(None);
    }
}

/// An observer of a shared one-shot completion.
///
/// Cloning this type creates another observer of the same eventual value. Each call to [`wait`]
/// registers independently and can be cancelled without affecting other observers.
///
/// [`wait`]: Completion::wait
pub struct Completion<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Completion<T> {
    fn clone(&self) -> Self {
        let shared = self.shared.clone();
        let prev = shared.observers.fetch_add(1, Ordering::Relaxed);
        if (prev & OBSERVER_COUNT_MASK) >= MAX_OBSERVER_COUNT {
            process::abort();
        }
        Self { shared }
    }
}

impl<T> Drop for Completion<T> {
    fn drop(&mut self) {
        if self.shared.observers.fetch_sub(1, Ordering::AcqRel) == (1 | DISCONNECT_WAITERS_BIT) {
            self.wake_disconnect_waiters();
        }
    }
}

impl<T> Completion<T> {
    #[cold]
    fn wake_disconnect_waiters(&self) {
        let disconnect = self.shared.waiters.lock().disconnect.take();
        if let Some(disconnect) = disconnect {
            disconnect.wake_all();
        }
    }
}

impl<T> fmt::Debug for Completion<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Completion").finish_non_exhaustive()
    }
}

impl<T> Completion<T> {
    /// Returns the settled result without waiting, or `None` while the completer is still alive
    /// and has not published a value.
    ///
    /// Returns `Some(Ok(&value))` after [`Completer::complete`] publishes a value, and
    /// `Some(Err(Abandoned))` if the completer was dropped without publishing one. Once this
    /// returns `Some(...)`, every subsequent call on any observer of this completion returns the
    /// same outcome.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::completion;
    ///
    /// let (completer, completion) = completion::new();
    /// assert_eq!(completion.get(), None);
    ///
    /// completer.complete("ready").unwrap();
    /// assert_eq!(completion.get(), Some(Ok(&"ready")));
    /// ```
    pub fn get(&self) -> Option<Result<&T, Abandoned>> {
        self.shared
            .result
            .get()
            .map(|result| result.as_ref().ok_or(Abandoned(())))
    }

    /// Waits for the shared value and returns a reference to it.
    ///
    /// # Errors
    ///
    /// Returns [`Abandoned`] if the completer is dropped before providing a value. Abandonment
    /// remains distinct from any error stored inside `T`.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait. It does not affect this observer,
    /// other waiters, or the eventual result.
    pub async fn wait(&self) -> Result<&T, Abandoned> {
        Wait {
            shared: &self.shared,
            token: None,
        }
        .await
    }
}

struct Wait<'a, T> {
    shared: &'a Shared<T>,
    token: Option<WakerToken>,
}

impl<'a, T> Future for Wait<'a, T> {
    type Output = Result<&'a T, Abandoned>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let shared = this.shared;
        let result = if let Some(result) = shared.result.get() {
            result
        } else {
            let mut waiters = shared.waiters.lock();
            if let Some(result) = shared.result.get() {
                result
            } else {
                let retired = waiters.observers.register(&mut this.token, cx.waker());
                drop(waiters);
                drop(retired);
                return Poll::Pending;
            }
        };

        this.token = None;
        Poll::Ready(result.as_ref().ok_or(Abandoned(())))
    }
}

impl<T> Drop for Wait<'_, T> {
    fn drop(&mut self) {
        if self.token.is_none() {
            return;
        }

        if self.shared.result.get().is_some() {
            return;
        }

        let mut waiters = self.shared.waiters.lock();
        if self.shared.result.get().is_some() {
            return;
        }

        let waker = waiters.observers.unregister(&mut self.token);
        drop(waiters);
        drop(waker);
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct Disconnected<'a, T> {
    completer: &'a Completer<T>,
    token: Option<WakerToken>,
}

impl<T> Future for Disconnected<'_, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.completer.is_disconnected() {
            this.token = None;
            return Poll::Ready(());
        }

        let shared = this.completer.shared();
        let mut waiters = shared.waiters.lock();
        let obs = shared.observers.load(Ordering::Acquire);
        if (obs & OBSERVER_COUNT_MASK) == 0 {
            this.token = None;
            return Poll::Ready(());
        }
        if (obs & DISCONNECT_WAITERS_BIT) == 0 {
            let prev = shared
                .observers
                .fetch_or(DISCONNECT_WAITERS_BIT, Ordering::AcqRel);
            if (prev & OBSERVER_COUNT_MASK) == 0 {
                this.token = None;
                return Poll::Ready(());
            }
        }

        let retired = waiters
            .disconnect
            .get_or_insert_default()
            .register(&mut this.token, cx.waker());
        drop(waiters);
        drop(retired);
        Poll::Pending
    }
}

impl<T> Drop for Disconnected<'_, T> {
    fn drop(&mut self) {
        if self.token.is_none() || self.completer.is_disconnected() {
            return;
        }

        let shared = self.completer.shared();
        let mut waiters = shared.waiters.lock();
        if !shared.has_observers() {
            return;
        }

        let waker = waiters
            .disconnect
            .as_mut()
            .and_then(|disconnect| disconnect.unregister(&mut self.token));
        drop(waiters);
        drop(waker);
    }
}
