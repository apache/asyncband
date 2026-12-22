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

//! A condition variable that allows tasks to wait for a notification.
//!
//! A condition variable is normally paired with a predicate protected by a [`Mutex`]. The predicate
//! records the state of the application; notifications only wake tasks that may need to check that
//! state again. Notifications are not buffered, so calling [`Condvar::notify_one`] or
//! [`Condvar::notify_all`] when no task is waiting has no effect.
//!
//! [`Mutex`]: crate::mutex::Mutex
//!
//! Always check the predicate while holding the mutex and wait in a loop. [`Condvar::wait`]
//! registers the task before releasing the mutex, so a notifier that updates the predicate under
//! the same mutex cannot race with the transition into the wait state. [`Condvar::wait_while`]
//! expresses this pattern directly.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use std::sync::Arc;
//!
//! use asyncband::condvar::Condvar;
//! use asyncband::mutex::Mutex;
//!
//! let state = Arc::new((Mutex::new(false), Condvar::new()));
//! let notifier_state = state.clone();
//!
//! let notifier = tokio::spawn(async move {
//!     let (lock, cvar) = &*notifier_state;
//!     let mut ready = lock.lock().await;
//!     *ready = true;
//!     cvar.notify_one();
//! });
//!
//! let (lock, cvar) = &*state;
//! let ready = cvar.wait_while(lock.lock().await, |ready| !*ready).await;
//! assert!(*ready);
//! drop(ready);
//! notifier.await.unwrap();
//! # }
//! ```

use std::fmt;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::internal::mutex::Mutex;
use crate::internal::update_waker;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::waker_batch::WakerBatch;
use crate::mutex::MutexGuard;
use crate::mutex::OwnedMutexGuard;

/// A condition variable that allows tasks to wait for a notification.
///
/// See the [module level documentation](self) for more.
pub struct Condvar {
    waiters: Mutex<WaitList<WaitState>>,
}

#[derive(Debug)]
enum WaitState {
    Waiting(Waker),
    NotifiedOne,
    NotifiedAll,
}

fn notify_one_locked(waiters: &mut WaitList<WaitState>) -> Option<Waker> {
    let (_, state) = waiters.unlink_first_waiter()?;
    let WaitState::Waiting(waker) = mem::replace(state, WaitState::NotifiedOne) else {
        unreachable!("only waiting tasks remain linked")
    };
    Some(waker)
}

impl fmt::Debug for Condvar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Condvar").finish_non_exhaustive()
    }
}

impl Default for Condvar {
    fn default() -> Self {
        Self::new()
    }
}

impl Condvar {
    /// Creates a new condition variable.
    pub const fn new() -> Condvar {
        Condvar {
            waiters: Mutex::new(WaitList::new()),
        }
    }

    /// Wakes up one task currently blocked on this condition variable.
    ///
    /// If no task is currently waiting, this call has no effect. Notifications are not buffered for
    /// future calls to [`wait`](Self::wait) or [`wait_owned`](Self::wait_owned).
    ///
    /// If the selected task is cancelled before its wait completes, the notification is passed to
    /// another task that is waiting at that point, if one exists.
    pub fn notify_one(&self) {
        let waker = {
            let mut waiters = self.waiters.lock();
            notify_one_locked(&mut waiters)
        };

        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Wakes up all tasks currently blocked on this condition variable.
    ///
    /// If no task is currently waiting, this call has no effect. Notifications are not buffered for
    /// future calls to [`wait`](Self::wait) or [`wait_owned`](Self::wait_owned).
    pub fn notify_all(&self) {
        let mut wakers = WakerBatch::new();
        {
            let mut waiters = self.waiters.lock();

            while let Some((_, state)) = waiters.unlink_first_waiter() {
                let WaitState::Waiting(waker) = mem::replace(state, WaitState::NotifiedAll) else {
                    unreachable!("only waiting tasks remain linked")
                };
                wakers.push(waker);
            }
        }

        wakers.wake_all();
    }

    /// Waits for a notification, atomically releasing and then reacquiring the mutex.
    ///
    /// The task is registered with this condition variable before the mutex is released. When this
    /// function returns, the mutex has been reacquired. The associated predicate must be checked
    /// again after every return; prefer [`wait_while`](Self::wait_while) when possible.
    ///
    /// Unlike the standard library equivalent, this function does not check at runtime that the
    /// same mutex is always used with this condition variable.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future drops the guard and releases the mutex without registering a
    /// wait. Dropping a pending future removes the wait without returning the guard. If
    /// [`notify_one`](Self::notify_one) selected this task before it reacquired the mutex, the
    /// notification passes to another current waiter, if any. It is never buffered for a future
    /// waiter.
    pub async fn wait<'a, T: ?Sized>(&self, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
        let mutex = MutexGuard::mutex(&guard);
        let notify_one_baton = Wait {
            condvar: self,
            phase: WaitPhase::Holding(guard),
        }
        .await;
        let guard = mutex.lock().await;
        notify_one_baton.complete();
        guard
    }

    /// Waits for a notification, releasing and then reacquiring the owned mutex.
    ///
    /// The wait is registered before the mutex is released. The returned owned guard holds the
    /// mutex again; the caller must recheck its predicate as with [`wait`](Self::wait).
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future drops the guard and releases the mutex without registering a
    /// wait. Dropping a pending future removes the wait and releases its owned
    /// [`Arc`](std::sync::Arc) to the mutex. Notifications pass to another current waiter under the
    /// same conditions as in [`wait`](Self::wait).
    pub async fn wait_owned<T: ?Sized>(&self, guard: OwnedMutexGuard<T>) -> OwnedMutexGuard<T> {
        let mutex = OwnedMutexGuard::mutex(&guard).clone();
        let notify_one_baton = Wait {
            condvar: self,
            phase: WaitPhase::Holding(guard),
        }
        .await;
        let guard = mutex.lock_owned().await;
        notify_one_baton.complete();
        guard
    }

    /// Waits on this condition variable while `condition` returns `true`, returning the guard once
    /// `condition` evaluates to `false`.
    ///
    /// `condition` runs under the lock on the first poll and after each wakeup once the mutex has
    /// been reacquired. If it initially returns `false`, the guard is returned immediately.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future drops the guard without evaluating `condition`. Cancelling
    /// releases any guard it holds. Changes already made by `condition` are not rolled back. Each
    /// wait follows the cancellation rules of [`wait`](Self::wait).
    ///
    /// # Panics
    ///
    /// If `condition` panics, unwinding drops the guard and releases the mutex. Changes already
    /// made by the predicate are not rolled back.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::sync::Arc;
    ///
    /// use asyncband::condvar::Condvar;
    /// use asyncband::mutex::Mutex;
    ///
    /// let state = Arc::new((Mutex::new(false), Condvar::new()));
    /// let state_clone = state.clone();
    ///
    /// let notifier = tokio::spawn(async move {
    ///     let (lock, cvar) = &*state_clone;
    ///     let mut started = lock.lock().await;
    ///     *started = true;
    ///     cvar.notify_one();
    /// });
    ///
    /// let (lock, cvar) = &*state;
    /// let guard = cvar
    ///     .wait_while(lock.lock().await, |started| !*started)
    ///     .await;
    /// assert!(*guard);
    /// drop(guard);
    /// notifier.await.unwrap();
    /// # }
    /// ```
    pub async fn wait_while<'a, T: ?Sized, F>(
        &self,
        mut guard: MutexGuard<'a, T>,
        mut condition: F,
    ) -> MutexGuard<'a, T>
    where
        F: FnMut(&mut T) -> bool,
    {
        while condition(&mut *guard) {
            guard = self.wait(guard).await;
        }
        guard
    }

    /// Waits on this condition variable while `condition` returns `true`, returning the owned
    /// guard once `condition` evaluates to `false`.
    ///
    /// `condition` runs under the lock on the first poll and after each wakeup once the mutex has
    /// been reacquired. If it initially returns `false`, the guard is returned immediately.
    ///
    /// # Cancellation
    ///
    /// Dropping an unpolled future drops the guard without evaluating `condition`. Cancelling
    /// releases any guard it holds and the owned [`Arc`](std::sync::Arc) to the mutex. Changes
    /// already made by `condition` are not rolled back. Each wait follows the cancellation rules of
    /// [`wait_owned`](Self::wait_owned).
    ///
    /// # Panics
    ///
    /// If `condition` panics, unwinding drops the guard and releases the mutex. Changes already
    /// made by the predicate are not rolled back.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::sync::Arc;
    ///
    /// use asyncband::condvar::Condvar;
    /// use asyncband::mutex::Mutex;
    ///
    /// let state = (Arc::new(Mutex::new(false)), Arc::new(Condvar::new()));
    /// let state_clone = state.clone();
    ///
    /// let notifier = tokio::spawn(async move {
    ///     let (lock, cvar) = state_clone;
    ///     let mut started = lock.lock_owned().await;
    ///     *started = true;
    ///     cvar.notify_one();
    /// });
    ///
    /// let (lock, cvar) = state;
    /// let guard = cvar
    ///     .wait_while_owned(lock.lock_owned().await, |started| !*started)
    ///     .await;
    /// assert!(*guard);
    /// drop(guard);
    /// notifier.await.unwrap();
    /// # }
    /// ```
    pub async fn wait_while_owned<T: ?Sized, F>(
        &self,
        mut guard: OwnedMutexGuard<T>,
        mut condition: F,
    ) -> OwnedMutexGuard<T>
    where
        F: FnMut(&mut T) -> bool,
    {
        while condition(&mut *guard) {
            guard = self.wait_owned(guard).await;
        }
        guard
    }
}

struct Wait<'a, G> {
    condvar: &'a Condvar,
    phase: WaitPhase<G>,
}

enum WaitPhase<G> {
    Holding(G),
    Registered(WaiterId),
    Done,
}

impl<'a, G> Future for Wait<'a, G>
where
    G: Unpin,
{
    type Output = NotifyOneBaton<'a>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        let index = match this.phase {
            WaitPhase::Holding(_) => {
                let index = this
                    .condvar
                    .waiters
                    .lock()
                    .push_back(WaitState::Waiting(cx.waker().clone()));
                // Replacing Holding unlocks the associated mutex. A notifier that subsequently
                // acquires it must already be able to find this registration.
                this.phase = WaitPhase::Registered(index);
                return Poll::Pending;
            }
            WaitPhase::Registered(index) => index,
            WaitPhase::Done => panic!("wait future polled after completion"),
        };
        let mut waiters = this.condvar.waiters.lock();
        let condvar = match waiters.waiter_mut(index) {
            WaitState::Waiting(waker) => {
                let old_waker = update_waker(waker, cx.waker());
                drop(waiters);
                drop(old_waker);
                return Poll::Pending;
            }
            WaitState::NotifiedOne => Some(this.condvar),
            WaitState::NotifiedAll => None,
        };

        let waiter = waiters.remove_unlinked_waiter(index);
        this.phase = WaitPhase::Done;
        drop(waiters);
        drop(waiter);
        Poll::Ready(NotifyOneBaton { condvar })
    }
}

impl<G> Drop for Wait<'_, G> {
    fn drop(&mut self) {
        let WaitPhase::Registered(index) = self.phase else {
            return;
        };

        let (waiter, waker) = {
            let mut waiters = self.condvar.waiters.lock();
            let waiter = waiters.remove(index);

            let waker = match &waiter {
                WaitState::NotifiedOne => notify_one_locked(&mut waiters),
                _ => None,
            };
            (waiter, waker)
        };

        drop(waiter);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Passes a selected notification onward if the wait is cancelled while reacquiring its mutex.
struct NotifyOneBaton<'a> {
    condvar: Option<&'a Condvar>,
}

impl NotifyOneBaton<'_> {
    fn complete(mut self) {
        self.condvar = None;
    }
}

impl Drop for NotifyOneBaton<'_> {
    fn drop(&mut self) {
        if let Some(condvar) = self.condvar {
            condvar.notify_one();
        }
    }
}
