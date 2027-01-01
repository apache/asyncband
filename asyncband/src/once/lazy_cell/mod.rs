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

use std::cell::UnsafeCell;
use std::fmt;
use std::future;
use std::future::Future;
use std::future::Pending;
use std::future::Ready;
use std::future::poll_fn;
use std::mem;
use std::panic::RefUnwindSafe;
use std::panic::UnwindSafe;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use crate::internal::once_cell::OnceCell;
use crate::internal::once_state::InitGuard;
use crate::internal::once_state::OnceState;

/// A thread-safe value initialized by a stored asynchronous function on first access.
///
/// `LazyCell` stores the initializer's concrete future type without allocating or erasing it. The
/// caller chooses whether that future lives inline in the cell or behind a pointer such as
/// `Pin<Box<_>>`.
///
/// An `Unpin` future can be initialized with [`force`](Self::force). Otherwise, the cell itself
/// must be pinned and initialized with [`force_pin`](Self::force_pin). If the forcing caller is
/// cancelled, the initialization future remains in the cell and the next caller resumes that same
/// future instead of starting over.
///
/// The cell's `Send` and `Sync` implementations follow its value, initializer, and future. A local
/// future may therefore borrow local data or be non-`Send`, while a cell shared between threads
/// naturally requires those stored types to be `Send`.
///
/// `LazyCell` represents one asynchronous initialization attempt. If initialization needs
/// access-time arguments or should retry after returning an error, use
/// [`OnceCell::get_or_try_init`](crate::once::OnceCell::get_or_try_init) instead. A `Result` may
/// still be the stored value when an error should be cached.
///
/// # Poisoning
///
/// A panic while creating or polling the initialization future or dropping the completed future
/// permanently poisons the cell. The panic propagates to the caller, and all later forcing calls
/// panic.
///
/// # Examples
///
/// Pinning the future behind a box keeps the future in place while allowing its pointer to move.
/// The cell therefore remains movable and can be initialized with [`force`](Self::force):
///
/// ```
/// # #[tokio::main]
/// # async fn main() {
/// use asyncband::once::LazyCell;
///
/// let lazy = LazyCell::new(|| Box::pin(async { "ready".to_owned() }));
///
/// assert_eq!(LazyCell::get(&lazy), None);
/// assert_eq!(LazyCell::force(&lazy).await, "ready");
/// assert_eq!(LazyCell::get(&lazy).map(String::as_str), Some("ready"));
/// # }
/// ```
///
/// To store an `async` future inline, pin the cell itself and use
/// [`force_pin`](Self::force_pin). The cell cannot move once polling starts because its stored
/// future is not [`Unpin`]:
///
/// ```
/// # #[tokio::main]
/// # async fn main() {
/// use asyncband::once::LazyCell;
///
/// let lazy = LazyCell::new(|| async { "ready".to_owned() });
/// let lazy = Box::pin(lazy);
///
/// assert_eq!(LazyCell::force_pin(lazy.as_ref()).await, "ready");
/// # }
/// ```
///
/// [`Arc::pin`](std::sync::Arc::pin) provides shared ownership while keeping an inline future at a
/// stable address:
///
/// ```
/// # #[tokio::main]
/// # async fn main() {
/// use std::sync::Arc;
///
/// use asyncband::once::LazyCell;
///
/// let lazy = Arc::pin(LazyCell::new(|| async { 92 }));
/// let other = lazy.clone();
///
/// let (first, second) = tokio::join!(
///     LazyCell::force_pin(lazy.as_ref()),
///     LazyCell::force_pin(other.as_ref()),
/// );
/// assert_eq!((*first, *second), (92, 92));
/// # }
/// ```
pub struct LazyCell<T, Fut, F = fn() -> Fut> {
    cell: OnceCell<T>,
    state: UnsafeCell<State<F, Fut>>,
}

// SAFETY: `OnceState` grants exclusive access to `state` and publishes `T` before shared reads.
// Moving or resuming `F` and `Fut` across threads requires `Send`, while concurrent `&T` access
// requires `T: Send + Sync`.
unsafe impl<T: Send + Sync, Fut: Send, F: Send> Sync for LazyCell<T, Fut, F> {}

// Keep mutually exclusive phases in an enum so an inline future shares storage with its
// initializer instead of making the cell large enough to hold both at once.
enum State<F, Fut> {
    Initializer(F),
    Attempt(Fut),
    Empty,
}

impl<T, Fut, F> LazyCell<T, Fut, F> {
    /// Creates an uninitialized cell that runs `initializer` on first forced access.
    ///
    /// The initializer is not called until the first forcing future is polled. Its returned future
    /// is stored as-is; this method never boxes it.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use std::pin::pin;
    ///
    /// use asyncband::once::LazyCell;
    ///
    /// let lazy = LazyCell::new(async || 92);
    /// let lazy = pin!(lazy);
    /// assert_eq!(*LazyCell::force_pin(lazy.as_ref()).await, 92);
    /// # }
    /// ```
    ///
    /// Or explicitly box the future so the cell remains movable:
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::once::LazyCell;
    ///
    /// let lazy = LazyCell::new(|| Box::pin(async { 92 }));
    /// assert_eq!(*LazyCell::force(&lazy).await, 92);
    /// # }
    /// ```
    pub const fn new(initializer: F) -> Self
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        Self {
            cell: OnceCell::new(),
            state: UnsafeCell::new(State::Initializer(initializer)),
        }
    }

    /// Returns a shared reference to the initialized value, if available.
    ///
    /// This method never starts initialization or waits for an active attempt. It returns [`None`]
    /// when the cell is uninitialized, initializing, or poisoned.
    #[inline]
    pub fn get(this: &Self) -> Option<&T> {
        this.cell.get()
    }

    /// Returns an exclusive reference to the initialized value, if available.
    ///
    /// This method never starts initialization. It returns [`None`] when the cell is uninitialized
    /// or poisoned.
    #[inline]
    pub fn get_mut(this: &mut Self) -> Option<&mut T> {
        this.cell.get_mut()
    }

    #[inline]
    fn assert_unpoisoned(&self) {
        if self.cell.state().is_poisoned() {
            panic_poisoned();
        }
    }
}

impl<T, Fut, F> LazyCell<T, Fut, F>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T> + Unpin,
{
    /// Initializes the cell if needed and returns a reference to its value.
    ///
    /// The stored initialization future must be [`Unpin`]. Use a pinned cell and
    /// [`force_pin`](Self::force_pin) for an inline future that is not `Unpin`.
    /// Concurrent callers wait while one caller drives the initializer.
    ///
    /// # Cancellation
    ///
    /// Dropping a waiting call unregisters only that wait and leaves the active caller running.
    /// Dropping the call driving initialization preserves the future in the cell. A waiting or
    /// later caller resumes that same future without invoking the initializer again. Effects
    /// already performed remain in place. Initialization advances only when a caller polls it.
    ///
    /// # Panics
    ///
    /// Panics if the cell is poisoned. A panic while creating or polling the initialization
    /// future or dropping the completed future propagates to the caller and poisons the cell.
    ///
    /// # Deadlocks
    ///
    /// The initializer or initialization future must not await forced access to the same cell,
    /// because it would wait for its own completion.
    ///
    /// # Examples
    ///
    /// Box the future when the cell itself must remain movable:
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::once::LazyCell;
    ///
    /// let lazy = LazyCell::new(|| Box::pin(async { 92 }));
    /// assert_eq!(*LazyCell::force(&lazy).await, 92);
    /// # }
    /// ```
    #[inline]
    pub async fn force(this: &Self) -> &T {
        Self::force_pin(Pin::new(this)).await
    }

    /// Initializes the cell if needed and returns mutable access to its value.
    ///
    /// The stored initialization future must be [`Unpin`]. Use a pinned cell and
    /// [`force_pin_mut`](Self::force_pin_mut) for an inline future that is not `Unpin`.
    /// The exclusive borrow prevents another caller from driving initialization.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending call preserves the initialization future in the cell. A later caller
    /// resumes that same future instead of invoking the initializer again. Already performed
    /// effects remain in place; initialization does not continue without a caller polling it.
    ///
    /// # Panics
    ///
    /// Panics if the cell is poisoned. A panic while creating or polling the initialization
    /// future or dropping the completed future propagates to the caller and poisons the cell.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::once::LazyCell;
    ///
    /// let mut lazy = LazyCell::new(|| Box::pin(async { String::from("ready") }));
    /// LazyCell::force_mut(&mut lazy).await.push_str("!");
    /// assert_eq!(LazyCell::get(&lazy).map(String::as_str), Some("ready!"));
    /// # }
    /// ```
    pub async fn force_mut(this: &mut Self) -> &mut T {
        Self::force_pin_mut(Pin::new(this)).await
    }
}

impl<T, Fut, F> LazyCell<T, Fut, F>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    /// Initializes the pinned cell if needed and returns a reference to its value.
    ///
    /// Pinning keeps the stored initialization future at a stable address, including when it is
    /// not [`Unpin`].
    /// Concurrent callers wait while one caller drives the initializer.
    ///
    /// # Cancellation
    ///
    /// Dropping a waiting call unregisters only that wait and leaves the active caller running.
    /// Dropping the call driving initialization preserves the future in the cell. A waiting or
    /// later caller resumes that same future without invoking the initializer again. Effects
    /// already performed remain in place. Initialization advances only when a caller polls it.
    ///
    /// # Panics
    ///
    /// Panics if the cell is poisoned. A panic while creating or polling the initialization
    /// future or dropping the completed future propagates to the caller and poisons the cell.
    ///
    /// # Deadlocks
    ///
    /// The initializer or initialization future must not await forced access to the same cell,
    /// because it would wait for its own completion.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::once::LazyCell;
    ///
    /// // This async block produces a `!Unpin` future. Pin the cell that stores it inline.
    /// let lazy = Box::pin(LazyCell::new(|| async { 92 }));
    /// assert_eq!(*LazyCell::force_pin(lazy.as_ref()).await, 92);
    /// # }
    /// ```
    #[inline]
    pub async fn force_pin<'a>(this: Pin<&'a Self>) -> &'a T {
        let this_ref: &'a Self = Pin::get_ref(this);
        if let Some(value) = Self::get(this_ref) {
            return value;
        }
        this_ref.assert_unpoisoned();

        let Some(guard) = this_ref.cell.state().acquire_init().await else {
            if let Some(value) = Self::get(this_ref) {
                return value;
            }
            this_ref.assert_unpoisoned();
            unreachable!("completed LazyCell must contain a value or be poisoned");
        };

        struct PoisonOnUnwind<'a, 'b>(&'a mut Option<InitGuard<'b>>);

        impl Drop for PoisonOnUnwind<'_, '_> {
            #[cold]
            fn drop(&mut self) {
                if let Some(guard) = self.0.take() {
                    guard.poison();
                }
            }
        }

        // Arm poisoning only during a poll. Cancellation between polls hands off the attempt.
        let mut guard = Some(guard);
        let (value, guard) = poll_fn(move |cx| {
            let poison = PoisonOnUnwind(&mut guard);
            // SAFETY: `guard` holds exclusive ownership of `this_ref.state`, and `this`
            // remains pinned for the duration of the returned future.
            let state = unsafe { Pin::new_unchecked(&mut *this_ref.state.get()) };
            let poll = poll_pinned_attempt(state, cx);
            mem::forget(poison);
            poll.map(|value| (value, guard.take()))
        })
        .await;

        let guard = guard.expect("successful attempt must retain initialization ownership");
        // SAFETY: The guard was acquired from this cell and still owns its empty slot.
        unsafe { this_ref.cell.set_value(value, guard) }
    }

    /// Initializes the pinned cell if needed and returns mutable access to its value.
    ///
    /// Pinning keeps the stored initialization future at a stable address, including when it is
    /// not [`Unpin`].
    /// The exclusive borrow prevents another caller from driving initialization.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending call preserves the initialization future in the cell. A later caller
    /// resumes that same future instead of invoking the initializer again. Already performed
    /// effects remain in place; initialization does not continue without a caller polling it.
    ///
    /// # Panics
    ///
    /// Panics if the cell is poisoned. A panic while creating or polling the initialization
    /// future or dropping the completed future propagates to the caller and poisons the cell.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main]
    /// # async fn main() {
    /// use asyncband::once::LazyCell;
    ///
    /// let mut lazy = Box::pin(LazyCell::new(|| async { String::from("ready") }));
    /// let value = LazyCell::force_pin_mut(lazy.as_mut()).await;
    /// value.push_str("!");
    /// assert_eq!(value, "ready!");
    /// # }
    /// ```
    pub async fn force_pin_mut<'a>(this: Pin<&'a mut Self>) -> &'a mut T {
        // SAFETY: We do not move the structurally pinned future through this reference. The stored
        // value is not structurally pinned and may be accessed normally.
        let this: &'a mut Self = unsafe { Pin::get_unchecked_mut(this) };
        if this.cell.state_mut().is_completed_mut() {
            return this
                .cell
                .get_mut()
                .expect("completed LazyCell must contain a value");
        }
        if this.cell.state_mut().is_poisoned_mut() {
            panic_poisoned();
        }

        struct PoisonOnUnwind<'a>(&'a mut OnceState);

        impl Drop for PoisonOnUnwind<'_> {
            #[cold]
            fn drop(&mut self) {
                self.0.poison_mut();
            }
        }

        this.cell.state_mut().reset_mut();
        let value = poll_fn(|cx| {
            let poison = PoisonOnUnwind(this.cell.state_mut());
            // SAFETY: Exclusive access to the pinned cell pins its state in place for this call.
            let state = unsafe { Pin::new_unchecked(this.state.get_mut()) };
            let poll = poll_pinned_attempt(state, cx);
            mem::forget(poison);
            poll
        })
        .await;
        this.cell.set_value_mut(value)
    }
}

fn poll_pinned_attempt<T, F, Fut>(
    mut state: Pin<&mut State<F, Fut>>,
    cx: &mut Context<'_>,
) -> Poll<T>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    // SAFETY: Inspect the discriminant without borrowing the whole suspended future as shared.
    // Only the initializer can be moved out, since the attempt is structurally pinned.
    let slot = unsafe { state.as_mut().get_unchecked_mut() };
    if matches!(slot, State::Initializer(_)) {
        let State::Initializer(initializer) = mem::replace(slot, State::Empty) else {
            unreachable!();
        };
        state.set(State::Attempt(initializer()));
    }

    struct ClearAttemptOnUnwind<'a, F, Fut>(Pin<&'a mut State<F, Fut>>);

    impl<F, Fut> Drop for ClearAttemptOnUnwind<'_, F, Fut> {
        #[cold]
        fn drop(&mut self) {
            self.0.set(State::Empty);
        }
    }

    // Drop a panicked attempt before the caller publishes poison and wakes waiters.
    let mut clear_attempt = ClearAttemptOnUnwind(state.as_mut());
    // SAFETY: The attempt stays pinned across polls and is dropped in place by `Pin::set`.
    let attempt = unsafe {
        let State::Attempt(attempt) = clear_attempt.0.as_mut().get_unchecked_mut() else {
            unreachable!("uninitialized LazyCell must have an active attempt");
        };
        Pin::new_unchecked(attempt)
    };
    let poll = attempt.poll(cx);
    // Disarm before dropping a completed future since its destructor may itself panic.
    mem::forget(clear_attempt);
    if poll.is_ready() {
        state.set(State::Empty);
    }
    poll
}

// A default cell starts empty, so `Ready<T>` is a real attempt type: forcing the cell creates
// `T::default()` at access time and polls that allocation-free future to completion.
impl<T> Default for LazyCell<T, Ready<T>>
where
    T: Default,
{
    fn default() -> Self {
        fn initialize<T: Default>() -> Ready<T> {
            future::ready(T::default())
        }

        Self::new(initialize::<T>)
    }
}

// A future constructor starts in the attempt phase, so keep the caller's exact future type rather
// than replacing it with a marker or erasing it behind a pointer.
impl<T, Fut> LazyCell<T, Fut>
where
    Fut: Future<Output = T>,
{
    /// Creates a new `LazyCell` from an already-created asynchronous future.
    ///
    /// The future is stored as-is without being polled, boxed, or erased. Pin the returned cell
    /// before forcing it when `Fut` is not `Unpin`.
    pub const fn from_future(future: Fut) -> Self {
        Self {
            cell: OnceCell::new(),
            state: UnsafeCell::new(State::Attempt(future)),
        }
    }
}

// A value constructor never creates or polls an attempt. `Pending<T>` supplies the required
// `Future<Output = T>` shape without reserving another `T` beside the stored value.
impl<T> LazyCell<T, Pending<T>> {
    /// Creates a new `LazyCell` that already contains `value`.
    pub const fn from_value(value: T) -> Self {
        Self {
            cell: OnceCell::from_value(value),
            state: UnsafeCell::new(State::Empty),
        }
    }
}

impl<T: fmt::Debug, Fut, F> fmt::Debug for LazyCell<T, Fut, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut tuple = f.debug_tuple("LazyCell");
        match Self::get(self) {
            Some(value) => tuple.field(value),
            None => tuple.field(&format_args!("<uninit>")),
        };
        tuple.finish()
    }
}

impl<T, Fut: Unpin, F> Unpin for LazyCell<T, Fut, F> {}

impl<T: UnwindSafe, Fut: UnwindSafe, F: UnwindSafe> UnwindSafe for LazyCell<T, Fut, F> {}

impl<T: RefUnwindSafe + UnwindSafe, Fut: UnwindSafe, F: UnwindSafe> RefUnwindSafe
    for LazyCell<T, Fut, F>
{
}

#[cold]
#[inline(never)]
fn panic_poisoned() -> ! {
    panic!("LazyCell instance has previously been poisoned")
}
