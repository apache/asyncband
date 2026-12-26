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
//! [`oneshot`](crate::oneshot) transfers one value to one receiver. A completion shares one result
//! with any number of current and future observers. Unlike [`OnceCell`](crate::once::OnceCell),
//! a completion can only be initialized by its completer. Observers can only inspect or wait for
//! the result.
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
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::task::Context;
use std::task::Poll;

use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

#[cfg(test)]
mod tests;

/// Creates a single-use [`Completer`] and a cloneable [`Completion`] observer.
pub fn new<T>() -> (Completer<T>, Completion<T>) {
    let shared = Arc::new(Shared {
        result: OnceLock::new(),
        waiters: Mutex::new(WakerSet::new()),
    });
    let completer = Completer {
        shared: Arc::downgrade(&shared),
    };
    let completion = Completion { shared };
    (completer, completion)
}

struct Shared<T> {
    // A stored None means abandonment. Initialization also publishes waiter detachment.
    result: OnceLock<Option<T>>,
    waiters: Mutex<WakerSet>,
}

impl<T> Shared<T> {
    fn finish(&self, result: Option<T>) -> WakerSet {
        let mut waiters = self.waiters.lock();
        // Detach registrations before publishing completion to lock-free observers.
        let wakers = mem::take(&mut *waiters);
        assert!(self.result.set(result).is_ok());
        wakers
    }
}

/// The error reported by [`Completion::wait`] and [`Completion::get`] when the completer was
/// dropped without publishing a value.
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
///
/// You can share `&Completer<T>` across threads to call [`is_disconnected`](Self::is_disconnected)
/// for any `T`. Moving the completer itself to another thread requires `T: Send`.
#[must_use = "dropping the completer abandons the completion"]
pub struct Completer<T> {
    shared: Weak<Shared<T>>,
}

// SAFETY: The completer can only move an owned `T` into the shared `OnceLock` while holding the
// waiter mutex; it never exposes or accesses the stored value afterward. `Completion<T>` retains
// its ordinary auto traits, so observers cannot cross threads unless `T` can be shared. `T: Send`
// also permits the shared allocation and its value to be destroyed by the completing thread if its
// temporary strong reference is the last one.
unsafe impl<T: Send> Send for Completer<T> {}

// SAFETY: `Debug` reads no fields, and `is_disconnected` only reads the atomic strong count via
// `Weak::strong_count`. These operations never upgrade the weak reference, access `T`, or transfer
// ownership.
unsafe impl<T> Sync for Completer<T> {}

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
        let Some(shared) = self.shared.upgrade() else {
            return Err(value);
        };
        let wakers = shared.finish(Some(value));
        // Disarm abandonment handling before invoking wake callbacks.
        self.shared = Weak::new();
        wakers.wake_all();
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
        self.shared.strong_count() == 0
    }
}

impl<T> Drop for Completer<T> {
    fn drop(&mut self) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        shared.finish(None).wake_all();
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
        Self {
            shared: self.shared.clone(),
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
    /// `Some(Err(`[`Abandoned`]`))` if the completer was dropped without publishing one. Once this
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
                let retired = waiters.register(&mut this.token, cx.waker());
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

        let waker = waiters.unregister(&mut self.token);
        drop(waiters);
        drop(waker);
    }
}

#[cfg(doctest)]
mod compile_fail_tests {
    /// ```compile_fail,E0277
    /// use std::rc::Rc;
    /// use asyncband::completion::Completer;
    ///
    /// fn assert_send<T: Send>() {}
    /// assert_send::<Completer<Rc<u8>>>();
    /// ```
    struct MovingCompleterRequiresSendPayload;
}
