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

use std::cell::Cell;
use std::future::Ready;
use std::future::pending;
use std::future::poll_fn;
use std::future::ready;
use std::marker::PhantomPinned;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::ptr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::thread;

use asyncband::once::LazyCell;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tokio::sync::Notify;

struct DropPanic;

impl Drop for DropPanic {
    fn drop(&mut self) {
        panic!("future drop panic");
    }
}

#[tokio::test]
async fn initializer_starts_when_force_is_polled() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let lazy = LazyCell::new({
        let attempts = attempts.clone();
        move || {
            attempts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { 42 })
        }
    });

    let force = LazyCell::force(&lazy);
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    drop(force);
    assert_eq!(attempts.load(Ordering::SeqCst), 0);

    assert_eq!(LazyCell::force(&lazy).await, &42);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn concurrent_force_runs_initializer_once() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let lazy = Arc::new(LazyCell::new({
        let attempts = attempts.clone();
        move || {
            Box::pin(async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                42
            })
        }
    }));

    let mut tasks = vec![];
    for _ in 0..32 {
        let lazy = lazy.clone();
        tasks.push(tokio::spawn(async move { *LazyCell::force(&lazy).await }));
    }

    for task in tasks {
        assert_eq!(task.await.unwrap(), 42);
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_preserves_initialization_future() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let lazy = Arc::new(LazyCell::new({
        let attempts = attempts.clone();
        let started = started.clone();
        let resume = resume.clone();
        move || {
            Box::pin(async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                resume.notified().await;
                42
            })
        }
    }));

    let task = {
        let lazy = lazy.clone();
        tokio::spawn(async move { *LazyCell::force(&lazy).await })
    };
    started.notified().await;
    assert_eq!(LazyCell::get(&lazy), None);

    let mut follower = Box::pin(LazyCell::force(&lazy));
    assert!(poll_once(follower.as_mut()).is_pending());

    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    resume.notify_one();
    assert_eq!(*follower.await, 42);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn from_future_does_not_poll_until_forced() {
    let polls = Arc::new(AtomicUsize::new(0));
    let lazy = LazyCell::from_future({
        let polls = polls.clone();
        async move {
            polls.fetch_add(1, Ordering::SeqCst);
            42
        }
    });
    let lazy = pin!(lazy);

    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert_eq!(LazyCell::force_pin(lazy.as_ref()).await, &42);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn from_future_cancellation_preserves_the_same_future() {
    let executions = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let lazy = Arc::pin(LazyCell::from_future({
        let executions = executions.clone();
        let started = started.clone();
        let resume = resume.clone();
        async move {
            executions.fetch_add(1, Ordering::SeqCst);
            started.notify_one();
            resume.notified().await;
            42
        }
    }));

    let task = {
        let lazy = lazy.clone();
        tokio::spawn(async move { *LazyCell::force_pin(lazy.as_ref()).await })
    };
    started.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    resume.notify_one();
    assert_eq!(*LazyCell::force_pin(lazy.as_ref()).await, 42);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unrelated_unwind_does_not_poison_pending_attempt() {
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let lazy = Arc::new(LazyCell::new({
        let started = started.clone();
        let resume = resume.clone();
        move || {
            Box::pin(async move {
                started.notify_one();
                resume.notified().await;
                42
            })
        }
    }));

    let task = {
        let lazy = lazy.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = LazyCell::force(&lazy) => {}
                _ = async {
                    started.notified().await;
                    panic!("unrelated panic");
                } => {}
            }
        })
    };
    assert!(task.await.unwrap_err().is_panic());

    resume.notify_one();
    assert_eq!(LazyCell::force(&lazy).await, &42);
}

#[tokio::test]
async fn dropping_cell_drops_suspended_attempt() {
    let held = Arc::new(());
    let weak = Arc::downgrade(&held);
    let started = Arc::new(Notify::new());
    let lazy = Arc::new(LazyCell::new({
        let started = started.clone();
        move || {
            Box::pin(async move {
                started.notify_one();
                pending::<()>().await;
                drop(held);
                42
            })
        }
    }));

    let task = {
        let lazy = lazy.clone();
        tokio::spawn(async move { *LazyCell::force(&lazy).await })
    };
    started.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    drop(Arc::try_unwrap(lazy).ok().unwrap());
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn result_is_cached_as_the_value() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let lazy = LazyCell::new({
        let attempts = attempts.clone();
        move || {
            Box::pin(async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err::<u32, _>("cached")
            })
        }
    });

    assert_eq!(LazyCell::force(&lazy).await, &Err("cached"));
    assert_eq!(LazyCell::force(&lazy).await, &Err("cached"));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn initializer_poll_panic_permanently_poisons_cell() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let lazy = Arc::new(LazyCell::new({
        let attempts = attempts.clone();
        move || {
            Box::pin(async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                panic!("initializer panic");
            })
        }
    }));

    let first = {
        let lazy = lazy.clone();
        tokio::spawn(async move {
            let _ = LazyCell::force(&lazy).await;
        })
    };
    assert!(first.await.unwrap_err().is_panic());
    assert_eq!(LazyCell::get(&lazy), None);

    let second = {
        let lazy = lazy.clone();
        tokio::spawn(async move {
            let _ = LazyCell::force(&lazy).await;
        })
    };
    assert!(second.await.unwrap_err().is_panic());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    let mut lazy = Arc::try_unwrap(lazy).ok().unwrap();
    let third = tokio::spawn(async move {
        let _ = LazyCell::force_mut(&mut lazy).await;
    });
    assert!(third.await.unwrap_err().is_panic());
}

#[tokio::test]
async fn completed_future_drop_panic_permanently_poisons_cell() {
    let lazy = Arc::new(LazyCell::new(|| {
        let guard = DropPanic;
        poll_fn(move |_| {
            let _ = &guard;
            Poll::Ready(42)
        })
    }));

    let first = {
        let lazy = lazy.clone();
        tokio::spawn(async move {
            let _ = LazyCell::force(&lazy).await;
        })
    };
    assert!(first.await.unwrap_err().is_panic());
    assert_eq!(LazyCell::get(&lazy), None);

    let second = tokio::spawn(async move {
        let _ = LazyCell::force(&lazy).await;
    });
    assert!(second.await.unwrap_err().is_panic());
}

#[tokio::test]
async fn initializer_creation_panic_permanently_poisons_cell() {
    let lazy = Arc::new(LazyCell::new(|| -> Ready<u32> {
        panic!("initializer creation panic")
    }));

    let first = {
        let lazy = lazy.clone();
        tokio::spawn(async move {
            let _ = LazyCell::force(&lazy).await;
        })
    };
    assert!(first.await.unwrap_err().is_panic());

    let second = tokio::spawn(async move {
        let _ = LazyCell::force(&lazy).await;
    });
    assert!(second.await.unwrap_err().is_panic());
}

#[tokio::test]
async fn force_mut_resumes_a_started_attempt() {
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let lazy = Arc::new(LazyCell::new({
        let started = started.clone();
        let resume = resume.clone();
        move || {
            Box::pin(async move {
                started.notify_one();
                resume.notified().await;
                42
            })
        }
    }));

    let task = {
        let lazy = lazy.clone();
        tokio::spawn(async move {
            let _ = LazyCell::force(&lazy).await;
        })
    };
    started.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    let mut lazy = Arc::try_unwrap(lazy).ok().unwrap();
    resume.notify_one();
    *LazyCell::force_mut(&mut lazy).await += 1;
    assert_eq!(LazyCell::get(&lazy), Some(&43));
}

#[tokio::test]
async fn value_constructors_support_local_and_const_values() {
    struct ConstReady(u32);

    impl Future for ConstReady {
        type Output = u32;

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u32> {
            Poll::Ready(self.0)
        }
    }

    let lazy = LazyCell::<u32, Ready<u32>>::default();
    assert_eq!(LazyCell::force(&lazy).await, &0);

    let local = LazyCell::<Rc<u32>, Ready<Rc<u32>>>::default();
    assert_eq!(**LazyCell::force(&local).await, 0);

    let lazy = const { LazyCell::from_value(42) };
    assert_eq!(LazyCell::get(&lazy), Some(&42));

    let lazy = const { LazyCell::from_future(ConstReady(42)) };
    assert_eq!(LazyCell::force(&lazy).await, &42);
}

#[tokio::test]
async fn initializer_need_not_be_sync() {
    fn assert_sync<T: Sync>(_: &T) {}

    let count = Cell::new(0);
    let lazy = LazyCell::new(move || {
        Box::pin(async move {
            count.set(count.get() + 1);
            count.get()
        })
    });

    assert_sync(&lazy);
    assert_eq!(LazyCell::force(&lazy).await, &1);
}

fn static_initializer() -> Ready<u32> {
    ready(42)
}

static STATIC_LAZY: LazyCell<u32, Ready<u32>> = LazyCell::new(static_initializer);

#[tokio::test]
async fn function_pointer_initializer_supports_statics() {
    assert_eq!(LazyCell::force(&STATIC_LAZY).await, &42);
}

#[tokio::test]
async fn inline_future_supports_local_non_send_state() {
    let local = Rc::new(41);
    let lazy = LazyCell::new({
        let local = Rc::clone(&local);
        async move || {
            tokio::task::yield_now().await;
            *local + 1
        }
    });
    let mut lazy = pin!(lazy);

    assert_eq!(*LazyCell::force_pin(lazy.as_ref()).await, 42);
    assert_eq!(LazyCell::get(&lazy), Some(&42));

    *LazyCell::force_pin_mut(lazy.as_mut()).await += 1;
    assert_eq!(LazyCell::get(&lazy), Some(&43));
}

#[tokio::test]
async fn cancellation_preserves_inline_initialization_future() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let lazy = LazyCell::new({
        let attempts = Arc::clone(&attempts);
        let started = Arc::clone(&started);
        let resume = Arc::clone(&resume);
        async move || {
            attempts.fetch_add(1, Ordering::SeqCst);
            started.notify_one();
            resume.notified().await;
            42
        }
    });
    let lazy = pin!(lazy);

    tokio::select! {
        biased;
        _ = LazyCell::force_pin(lazy.as_ref()) => panic!("initializer unexpectedly completed"),
        _ = started.notified() => {}
    }

    resume.notify_one();
    assert_eq!(*LazyCell::force_pin(lazy.as_ref()).await, 42);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[test]
fn paused_head_waiter_does_not_block_completion_or_poisoning() {
    assert_completes_without_deadlock(|| {
        let open = AtomicBool::new(false);
        let lazy = pin!(LazyCell::from_future(poll_fn(|_| {
            if open.load(Ordering::Acquire) {
                Poll::Ready(92)
            } else {
                Poll::Pending
            }
        })));

        let mut leader = pin!(LazyCell::force_pin(lazy.as_ref()));
        assert!(poll_once(leader.as_mut()).is_pending());

        let (paused_waker, paused_wakes) = WakeCounter::new();
        let (active_waker, active_wakes) = WakeCounter::new();
        let mut paused_waiter = pin!(LazyCell::force_pin(lazy.as_ref()));
        let mut active_waiter = pin!(LazyCell::force_pin(lazy.as_ref()));
        assert!(poll_with(paused_waiter.as_mut(), &paused_waker).is_pending());
        assert!(poll_with(active_waiter.as_mut(), &active_waker).is_pending());

        open.store(true, Ordering::Release);
        assert_eq!(poll_once(leader.as_mut()), Poll::Ready(&92));
        assert_eq!(paused_wakes.count(), 1);
        assert_eq!(active_wakes.count(), 1);

        // Leave `paused_waiter` suspended without dropping or polling it.
        assert_eq!(
            poll_with(active_waiter.as_mut(), &active_waker),
            Poll::Ready(&92)
        );

        let should_panic = AtomicBool::new(false);
        let poisoned = pin!(LazyCell::from_future(poll_fn(|_| {
            if should_panic.load(Ordering::Acquire) {
                panic!("boom");
            }
            Poll::<i32>::Pending
        })));

        let mut leader = pin!(LazyCell::force_pin(poisoned.as_ref()));
        assert!(poll_once(leader.as_mut()).is_pending());

        let (paused_waker, paused_wakes) = WakeCounter::new();
        let (active_waker, active_wakes) = WakeCounter::new();
        let mut paused_waiter = pin!(LazyCell::force_pin(poisoned.as_ref()));
        let mut active_waiter = pin!(LazyCell::force_pin(poisoned.as_ref()));
        assert!(poll_with(paused_waiter.as_mut(), &paused_waker).is_pending());
        assert!(poll_with(active_waiter.as_mut(), &active_waker).is_pending());

        should_panic.store(true, Ordering::Release);
        assert!(catch_unwind(AssertUnwindSafe(|| poll_once(leader.as_mut()))).is_err());
        assert_eq!(paused_wakes.count(), 1);
        assert_eq!(active_wakes.count(), 1);

        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _ = poll_with(active_waiter.as_mut(), &active_waker);
            }))
            .is_err()
        );
    });
}

struct AddressSensitiveFuture {
    address: Cell<usize>,
    #[expect(
        dead_code,
        reason = "opts out of Unpin so the future cannot be moved after pinning"
    )]
    pin: PhantomPinned,
}

impl AddressSensitiveFuture {
    fn new() -> Self {
        Self {
            address: Cell::new(0),
            pin: PhantomPinned,
        }
    }
}

impl Future for AddressSensitiveFuture {
    type Output = i32;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_ref().get_ref();
        let current = ptr::from_ref(this).addr();
        let first = this.address.get();
        if first == 0 {
            this.address.set(current);
            Poll::Pending
        } else {
            assert_eq!(first, current);
            Poll::Ready(42)
        }
    }
}

#[test]
fn lazy_cell_resumes_a_pinned_attempt_in_place() {
    let lazy = Arc::pin(LazyCell::from_future(AddressSensitiveFuture::new()));

    let mut first = Box::pin(LazyCell::force_pin(lazy.as_ref()));
    assert!(poll_once(first.as_mut()).is_pending());

    let mut queued = Box::pin(LazyCell::force_pin(lazy.as_ref()));
    assert!(poll_once(queued.as_mut()).is_pending());
    drop(first);

    thread::scope(|scope| {
        let published = scope
            .spawn(move || {
                assert_eq!(poll_once(queued.as_mut()), Poll::Ready(&42));
            })
            .join();
        published.unwrap();
    });
    assert_eq!(LazyCell::get(&lazy), Some(&42));
}
