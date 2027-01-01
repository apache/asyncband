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

use std::future::pending;
use std::mem;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;

use asyncband::blocking::FutureExt;
use asyncband::once::OnceCell;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tokio::sync::Barrier;

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn dropping_the_cell_drops_its_value() {
    let dropped = Arc::new(AtomicBool::new(false));

    {
        let cell = OnceCell::new();
        cell.get_or_init(async || DropFlag(dropped.clone())).await;
        assert!(!dropped.load(Ordering::Acquire));
    }

    assert!(dropped.load(Ordering::Acquire));
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_publish_one_value() {
    const TASKS: usize = 100;

    let cell = Arc::new(OnceCell::new());
    let attempts = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(TASKS + 1));
    let mut tasks = Vec::with_capacity(TASKS);

    for value in 0..TASKS {
        let cell = cell.clone();
        let attempts = attempts.clone();
        let start = start.clone();
        tasks.push(tokio::spawn(async move {
            start.wait().await;
            *cell
                .get_or_init(async || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    [value; 32]
                })
                .await
        }));
    }

    start.wait().await;
    let expected = tasks.remove(0).await.unwrap();
    assert_eq!(expected, [expected[0]; 32]);
    for task in tasks {
        assert_eq!(task.await.unwrap(), expected);
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancelled_initialization_can_be_retried() {
    let cell = OnceCell::new();
    let mut first = Box::pin(cell.get_or_init(async || pending::<u8>().await));

    assert!(poll_once(first.as_mut()).is_pending());
    drop(first);

    assert_eq!(*cell.get_or_init(async || 2).await, 2);
}

#[test]
fn cancelling_a_partial_waiter_does_not_start_another_initializer() {
    let cell = OnceCell::new();
    let mut first = Box::pin(cell.get_or_init(async || pending::<u8>().await));
    let mut cancelled = Box::pin(cell.get_or_init(async || unreachable!()));
    let mut next = pin!(cell.get_or_init(async || 2));
    let (waker, wakes) = WakeCounter::new();

    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_once(cancelled.as_mut()).is_pending());
    assert!(poll_with(next.as_mut(), &waker).is_pending());
    drop(cancelled);
    assert_eq!(wakes.count(), 0);
    assert!(poll_with(next.as_mut(), &waker).is_pending());
    assert_eq!(cell.get(), None);

    drop(first);
    assert_eq!(wakes.count(), 1);
    assert_eq!(expect_ready(poll_with(next.as_mut(), &waker)), &2);
}

#[test]
fn cancelling_a_granted_waiter_passes_initialization_to_the_next() {
    let cell = OnceCell::new();
    let mut first = Box::pin(cell.get_or_init(async || pending::<u8>().await));
    let mut cancelled = Box::pin(cell.get_or_init(async || unreachable!()));
    let mut next = pin!(cell.get_or_init(async || 3));
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let (next_waker, next_wakes) = WakeCounter::new();

    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_with(cancelled.as_mut(), &cancelled_waker).is_pending());
    assert!(poll_with(next.as_mut(), &next_waker).is_pending());
    drop(first);
    assert_eq!(cancelled_wakes.count(), 1);
    assert_eq!(next_wakes.count(), 0);

    drop(cancelled);
    assert_eq!(next_wakes.count(), 1);
    assert_eq!(expect_ready(poll_with(next.as_mut(), &next_waker)), &3);
}

#[test]
fn failed_initialization_wakes_a_registered_retry() {
    let cell = OnceCell::new();
    let (finish, ready) = tokio::sync::oneshot::channel();
    let mut first = pin!(cell.get_or_try_init(async || {
        ready.await.unwrap();
        Err::<u8, _>("not ready")
    }));
    let mut next = pin!(cell.get_or_init(async || 2));
    let (waker, wakes) = WakeCounter::new();

    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_with(next.as_mut(), &waker).is_pending());
    finish.send(()).unwrap();
    assert_eq!(expect_ready(poll_once(first.as_mut())), Err("not ready"));
    assert_eq!(wakes.count(), 1);
    assert_eq!(expect_ready(poll_with(next.as_mut(), &waker)), &2);
}

#[test]
fn completed_initialization_survives_cancellation_of_a_notified_waiter() {
    let cell = OnceCell::new();
    let (finish, ready) = tokio::sync::oneshot::channel();
    let mut first = pin!(cell.get_or_init(async || {
        ready.await.unwrap();
        [42; 32]
    }));
    let mut cancelled = Box::pin(cell.get_or_init(async || unreachable!()));
    let mut next = pin!(cell.get_or_init(async || unreachable!()));
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let (old_waker, old_wakes) = WakeCounter::new();
    let (waker, wakes) = WakeCounter::new();

    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_with(cancelled.as_mut(), &cancelled_waker).is_pending());
    assert!(poll_with(next.as_mut(), &old_waker).is_pending());
    assert!(poll_with(next.as_mut(), &waker).is_pending());
    finish.send(()).unwrap();
    assert_eq!(expect_ready(poll_once(first.as_mut())), &[42; 32]);
    assert_eq!(cancelled_wakes.count(), 1);
    assert_eq!(old_wakes.count(), 0);
    assert_eq!(wakes.count(), 1);

    drop(cancelled);
    assert_eq!(old_wakes.count(), 0);
    assert_eq!(wakes.count(), 1);
    assert_eq!(expect_ready(poll_with(next.as_mut(), &waker)), &[42; 32]);
    assert_eq!(cell.get(), Some(&[42; 32]));
    assert_eq!(
        expect_ready(poll_once(pin!(cell.get_or_init(async || unreachable!())))),
        &[42; 32]
    );
}

#[test]
fn completion_unblocks_trailing_waiters_while_the_head_waiter_stays_paused() {
    let cell = OnceCell::new();
    let (finish, ready) = tokio::sync::oneshot::channel();
    let mut leader = pin!(cell.get_or_init(async || {
        ready.await.unwrap();
        99_u32
    }));
    let mut paused_head = pin!(cell.get_or_init(async || unreachable!()));
    let mut trailing = pin!(cell.get_or_init(async || unreachable!()));
    let (paused_waker, paused_wakes) = WakeCounter::new();
    let (trailing_waker, trailing_wakes) = WakeCounter::new();

    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_with(paused_head.as_mut(), &paused_waker).is_pending());
    assert!(poll_with(trailing.as_mut(), &trailing_waker).is_pending());

    finish.send(()).unwrap();
    assert_eq!(expect_ready(poll_once(leader.as_mut())), &99);
    assert_eq!(paused_wakes.count(), 1);
    assert_eq!(trailing_wakes.count(), 1);

    // Poll `trailing` before `paused_head` is polled or dropped.
    assert_eq!(
        expect_ready(poll_with(trailing.as_mut(), &trailing_waker)),
        &99
    );
    assert_eq!(
        expect_ready(poll_with(paused_head.as_mut(), &paused_waker)),
        &99
    );
}

#[test]
fn registered_waiter_observes_completion_from_another_thread() {
    assert_completes_without_deadlock(|| {
        let cell = OnceCell::new();
        let (finish, ready) = tokio::sync::oneshot::channel();
        let mut first = pin!(cell.get_or_init(async || {
            ready.await.unwrap();
            [42; 32]
        }));
        assert!(poll_once(first.as_mut()).is_pending());

        let (registered, registration) = mpsc::channel();
        thread::scope(|scope| {
            let cell = &cell;
            let registered_observer = registered.clone();
            scope.spawn(move || {
                let mut waiter = pin!(cell.get_or_init(async || unreachable!()));
                assert!(poll_once(waiter.as_mut()).is_pending());
                registered.send(()).unwrap();
                assert_eq!(waiter.block_on(), &[42; 32]);
            });
            scope.spawn(move || {
                let mut observer = pin!(cell.wait());
                assert!(poll_once(observer.as_mut()).is_pending());
                registered_observer.send(()).unwrap();
                assert_eq!(observer.block_on(), &[42; 32]);
            });
            registration.recv().unwrap();
            registration.recv().unwrap();
            finish.send(()).unwrap();
            assert_eq!(expect_ready(poll_once(first.as_mut())), &[42; 32]);
        });
    });
}

#[test]
fn taking_the_value_allows_reinitialization() {
    let mut cell = OnceCell::from_value(0);
    for value in 0..3 {
        assert_eq!(cell.take(), Some(value));
        assert_eq!(
            expect_ready(poll_once(pin!(cell.get_or_init(async || value + 1)))),
            &(value + 1)
        );
    }
}

#[cfg_attr(miri, ignore = "intentionally leaks boxed futures via mem::forget")]
#[test]
fn taking_an_empty_cell_clears_forgotten_initializers_and_observers() {
    let mut cell = OnceCell::new();
    let mut leader = Box::pin(cell.get_or_init(async || pending::<u8>().await));
    let mut queued = Box::pin(cell.set(1));
    let (waker, wakes) = WakeCounter::new();
    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_with(queued.as_mut(), &waker).is_pending());
    mem::forget(leader);
    mem::forget(queued);
    drop(waker);

    assert_eq!(cell.take(), None);
    assert_eq!(WakeCounter::live_wakers(&wakes), 0);
    assert_eq!(expect_ready(poll_once(pin!(cell.set(2)))), Ok(()));
    assert_eq!(wakes.count(), 0);

    let mut cell = OnceCell::new();
    let mut leader = Box::pin(cell.get_or_init(async || pending::<u8>().await));
    let mut granted = Box::pin(cell.set(1));
    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_once(granted.as_mut()).is_pending());
    drop(leader);
    mem::forget(granted);

    assert_eq!(cell.take(), None);
    assert_eq!(expect_ready(poll_once(pin!(cell.set(2)))), Ok(()));

    let mut cell = OnceCell::new();
    let mut observers = Vec::new();
    for _ in 0..4 {
        let (waker, wakes) = WakeCounter::new();
        let mut observer = Box::pin(cell.wait());
        assert!(poll_with(observer.as_mut(), &waker).is_pending());
        mem::forget(observer);
        observers.push(wakes);
    }

    assert_eq!(cell.take(), None);
    for wakes in &observers {
        assert_eq!(WakeCounter::live_wakers(wakes), 0);
    }
    assert_eq!(expect_ready(poll_once(pin!(cell.set(2)))), Ok(()));
    for wakes in observers {
        assert_eq!(wakes.count(), 0);
    }
}

#[tokio::test]
async fn failed_initialization_can_be_retried_and_success_is_cached() {
    let cell = OnceCell::new();
    let attempts = AtomicUsize::new(0);

    let error = cell
        .get_or_try_init(async || {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err::<u8, _>("not ready")
        })
        .await;
    assert_eq!(error, Err("not ready"));

    let value = cell
        .get_or_try_init(async || {
            attempts.fetch_add(1, Ordering::SeqCst);
            Ok::<_, &str>(2)
        })
        .await;
    assert_eq!(value, Ok(&2));

    let cached = cell
        .get_or_try_init(async || {
            attempts.fetch_add(1, Ordering::SeqCst);
            Ok::<_, &str>(3)
        })
        .await;
    assert_eq!(cached, Ok(&2));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn exclusive_initialization_returns_mutable_access() {
    let mut cell: OnceCell<u32> = OnceCell::new();

    let failed = cell
        .get_mut_or_try_init(async || Err::<u32, _>("not ready"))
        .await;
    assert_eq!(failed, Err("not ready"));
    assert_eq!(cell.get_mut(), None);

    let value = cell.get_mut_or_init(async || 41).await;
    *value += 1;

    let value = tokio::spawn(async move { *cell.get_or_init(async || 0).await })
        .await
        .unwrap();
    assert_eq!(value, 42);
}

#[test]
fn wait_stays_pending_across_aborted_attempts_and_wakes_on_publication() {
    let mut cell = OnceCell::new();
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let (observer_waker, observer_wakes) = WakeCounter::new();

    {
        let mut cancelled_observer = Box::pin(cell.wait());
        let mut observer = pin!(cell.wait());
        assert!(poll_with(cancelled_observer.as_mut(), &cancelled_waker).is_pending());
        assert!(poll_with(observer.as_mut(), &observer_waker).is_pending());

        // Failed and cancelled initializers must not wake pure observers.
        assert_eq!(
            expect_ready(poll_once(pin!(
                cell.get_or_try_init(async || Err::<u32, _>("retry"))
            ))),
            Err("retry")
        );
        assert_eq!(observer_wakes.count(), 0);

        let mut aborted = Box::pin(cell.get_or_init(async || pending::<u32>().await));
        assert!(poll_once(aborted.as_mut()).is_pending());
        drop(cancelled_observer);
        assert_eq!(cancelled_wakes.count(), 0);
        drop(aborted);
        assert_eq!(observer_wakes.count(), 0);
        assert!(poll_with(observer.as_mut(), &observer_waker).is_pending());

        assert_eq!(expect_ready(poll_once(pin!(cell.set(77)))), Ok(()));
        assert_eq!(observer_wakes.count(), 1);
        assert_eq!(
            expect_ready(poll_with(observer.as_mut(), &observer_waker)),
            &77
        );
        assert_eq!(expect_ready(poll_once(pin!(cell.wait()))), &77);
    }

    assert_eq!(cell.take(), Some(77));
    assert!(poll_once(pin!(cell.wait())).is_pending());
}

#[test]
fn contended_try_insert_and_set_return_unused_values_after_winner_publishes() {
    let cell = OnceCell::new();
    let (finish, ready) = tokio::sync::oneshot::channel();
    let mut leader = pin!(cell.get_or_init(async || {
        ready.await.unwrap();
        10_u32
    }));
    let mut cancelled_insert = Box::pin(cell.try_insert(11));
    let mut losing_insert = pin!(cell.try_insert(12));
    let mut losing_set = pin!(cell.set(13));
    let (insert_waker, insert_wakes) = WakeCounter::new();
    let (set_waker, set_wakes) = WakeCounter::new();

    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_once(cancelled_insert.as_mut()).is_pending());
    assert!(poll_with(losing_insert.as_mut(), &insert_waker).is_pending());
    assert!(poll_with(losing_set.as_mut(), &set_waker).is_pending());

    drop(cancelled_insert);
    assert_eq!(insert_wakes.count(), 0);
    assert_eq!(set_wakes.count(), 0);

    finish.send(()).unwrap();
    assert_eq!(expect_ready(poll_once(leader.as_mut())), &10);
    assert_eq!(insert_wakes.count(), 1);
    assert_eq!(set_wakes.count(), 1);
    assert_eq!(
        expect_ready(poll_with(losing_insert.as_mut(), &insert_waker)),
        Err((&10, 12))
    );
    assert_eq!(
        expect_ready(poll_with(losing_set.as_mut(), &set_waker)),
        Err(13)
    );
    assert_eq!(
        expect_ready(poll_once(pin!(cell.try_insert(14)))),
        Err((&10, 14))
    );
    assert_eq!(expect_ready(poll_once(pin!(cell.set(15)))), Err(15));
}

#[test]
fn try_insert_and_set_acquire_handoff_and_drop_cancelled_inputs() {
    let cancelled_dropped = Arc::new(AtomicBool::new(false));
    let winner_dropped = Arc::new(AtomicBool::new(false));

    let mut cell = OnceCell::new();
    {
        let mut aborted = Box::pin(cell.get_or_init(async || pending::<DropFlag>().await));
        let mut cancelled_set = Box::pin(cell.set(DropFlag(cancelled_dropped.clone())));
        let mut winning_insert = pin!(cell.try_insert(DropFlag(winner_dropped.clone())));
        let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
        let (winner_waker, winner_wakes) = WakeCounter::new();

        assert!(poll_once(aborted.as_mut()).is_pending());
        assert!(poll_with(cancelled_set.as_mut(), &cancelled_waker).is_pending());
        assert!(poll_with(winning_insert.as_mut(), &winner_waker).is_pending());

        drop(aborted);
        assert_eq!(cancelled_wakes.count(), 1);
        assert_eq!(winner_wakes.count(), 0);

        drop(cancelled_set);
        assert!(cancelled_dropped.load(Ordering::Acquire));
        assert_eq!(winner_wakes.count(), 1);
        assert!(expect_ready(poll_with(winning_insert.as_mut(), &winner_waker)).is_ok());
        assert!(!winner_dropped.load(Ordering::Acquire));
    }

    drop(cell.take());
    assert!(winner_dropped.load(Ordering::Acquire));

    let replacement_dropped = Arc::new(AtomicBool::new(false));
    {
        let (finish, ready) = tokio::sync::oneshot::channel();
        let mut failing = pin!(cell.get_or_try_init(async || {
            ready.await.unwrap();
            Err::<DropFlag, _>("failed")
        }));
        let mut winning_set = pin!(cell.set(DropFlag(replacement_dropped.clone())));
        let (set_waker, set_wakes) = WakeCounter::new();

        assert!(poll_once(failing.as_mut()).is_pending());
        assert!(poll_with(winning_set.as_mut(), &set_waker).is_pending());
        finish.send(()).unwrap();
        assert!(expect_ready(poll_once(failing.as_mut())).is_err());
        assert_eq!(set_wakes.count(), 1);
        assert!(expect_ready(poll_with(winning_set.as_mut(), &set_waker)).is_ok());
        assert!(cell.get().is_some());
        assert!(!replacement_dropped.load(Ordering::Acquire));
    }
}
