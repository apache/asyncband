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
use std::hint;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread;

use asyncband::blocking::FutureExt;
use asyncband::semaphore::Semaphore;
use tests_integration::WakeCounter;
use tests_integration::expect_ready;
use tests_integration::poll_with;

#[test]
fn try_acquire_tracks_held_and_dropped_permits() {
    let semaphore = Semaphore::new(2);
    let first = semaphore.try_acquire(1).unwrap();
    assert_eq!(semaphore.available_permits(), 1);
    assert!(semaphore.try_acquire(2).is_none());

    let second = semaphore.try_acquire(1).unwrap();
    assert_eq!(semaphore.available_permits(), 0);
    assert!(semaphore.try_acquire(1).is_none());

    drop(first);
    assert_eq!(semaphore.available_permits(), 1);
    drop(second);
    assert_eq!(semaphore.available_permits(), 2);
}

#[test]
fn released_permit_wakes_a_pending_acquire() {
    let sem = Semaphore::new(1);
    let held = sem.try_acquire(1).unwrap();
    let mut acquire = pin!(sem.acquire(1));
    let (waker, wakes) = WakeCounter::new();
    assert!(poll_with(acquire.as_mut(), &waker).is_pending());

    drop(held);
    assert_eq!(wakes.count(), 1);
    let permit = expect_ready(poll_with(acquire.as_mut(), &waker));
    assert_eq!(sem.available_permits(), 0);
    drop(permit);
    assert_eq!(sem.available_permits(), 1);
}

#[test]
fn release_distributes_permits_across_multiple_batches() {
    const WAITER_COUNT: usize = 65;

    let semaphore = Semaphore::new(0);
    let mut waiters = Vec::new();
    for _ in 0..WAITER_COUNT {
        let (waker, wakes) = WakeCounter::new();
        let mut acquire = Box::pin(semaphore.acquire(1));
        assert!(poll_with(acquire.as_mut(), &waker).is_pending());
        waiters.push((acquire, wakes));
    }

    semaphore.release(WAITER_COUNT + 2);
    assert_eq!(semaphore.available_permits(), 2);
    for (mut acquire, wakes) in waiters {
        assert_eq!(wakes.count(), 1);
        expect_ready(poll_with(acquire.as_mut(), Waker::noop())).forget();
    }
    assert_eq!(semaphore.available_permits(), 2);
}

#[test]
fn forgetting_a_permit_permanently_consumes_capacity() {
    let semaphore = Semaphore::new(2);
    let held = semaphore.try_acquire(2).unwrap();
    assert_eq!(semaphore.available_permits(), 0);

    held.forget();
    assert_eq!(semaphore.available_permits(), 0);
    assert!(semaphore.try_acquire(1).is_none());

    semaphore.release(1);
    assert_eq!(semaphore.available_permits(), 1);
}

#[test]
fn maximum_capacity_can_be_acquired_and_returned() {
    let s = Semaphore::new(0);
    s.release(usize::MAX);
    let permit = s.try_acquire(usize::MAX).unwrap();
    assert!(s.try_acquire(1).is_none());
    drop(permit);
    assert_eq!(s.available_permits(), usize::MAX);
}

#[test]
fn release_overflow_preserves_permits() {
    let s = Semaphore::new(usize::MAX);
    let result = catch_unwind(|| s.release(1));

    assert!(result.is_err());
    assert_eq!(s.available_permits(), usize::MAX);

    let permit = s.try_acquire(1).unwrap();
    assert_eq!(s.available_permits(), usize::MAX - 1);
    drop(permit);
    assert_eq!(s.available_permits(), usize::MAX);
}

#[test]
fn merge_overflow_panics_without_losing_borrowed_permits() {
    let s = Semaphore::new(usize::MAX);
    let mut first = s.try_acquire(usize::MAX).unwrap();
    s.release(1);
    let second = s.try_acquire(1).unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| {
        first.merge(second);
    }));

    assert!(result.is_err());
    assert_eq!(first.permits(), usize::MAX);
    assert_eq!(s.available_permits(), 1);
    first.forget();
}

#[test]
fn merge_overflow_panics_without_losing_owned_permits() {
    let s = Arc::new(Semaphore::new(usize::MAX));
    let mut first = s.clone().try_acquire_owned(usize::MAX).unwrap();
    s.release(1);
    let second = s.clone().try_acquire_owned(1).unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| {
        first.merge(second);
    }));

    assert!(result.is_err());
    assert_eq!(first.permits(), usize::MAX);
    assert_eq!(s.available_permits(), 1);
    first.forget();
}

#[test]
fn dropping_pending_acquire_preserves_subsequent_releases() {
    let semaphore = Semaphore::new(1);
    let held = semaphore.try_acquire(1).unwrap();
    let (waker, wakes) = WakeCounter::new();

    {
        let mut waiter = pin!(semaphore.acquire(1));
        assert!(poll_with(waiter.as_mut(), &waker).is_pending());
    }

    drop(held);
    assert_eq!(wakes.count(), 0);
    assert_eq!(semaphore.available_permits(), 1);
}

#[test]
fn dropping_notified_waiters_returns_assigned_permits() {
    let semaphore = Semaphore::new(2);
    let held = semaphore.try_acquire(2).unwrap();
    let (waker1, wakes1) = WakeCounter::new();
    let (waker2, wakes2) = WakeCounter::new();

    let mut first = Box::pin(semaphore.acquire(1));
    let mut second = Box::pin(semaphore.acquire(1));
    assert!(poll_with(first.as_mut(), &waker1).is_pending());
    assert!(poll_with(second.as_mut(), &waker2).is_pending());

    drop(held);
    assert_eq!(wakes1.count(), 1);
    assert_eq!(wakes2.count(), 1);

    drop(second);
    drop(first);
    assert_eq!(semaphore.available_permits(), 2);
}

#[test]
fn cancellation_restores_permits_before_dropping_waker() {
    struct AssertPermitsOnDrop {
        semaphore: Arc<Semaphore>,
    }

    impl Wake for AssertPermitsOnDrop {
        fn wake(self: Arc<Self>) {
            panic!("cancellation must not wake the removed waiter");
        }
    }

    impl Drop for AssertPermitsOnDrop {
        fn drop(&mut self) {
            assert_eq!(self.semaphore.available_permits(), 1);
        }
    }

    let semaphore = Arc::new(Semaphore::new(1));
    let waker = Waker::from(Arc::new(AssertPermitsOnDrop {
        semaphore: semaphore.clone(),
    }));
    let mut acquire = Box::pin(semaphore.acquire(2));

    assert!(
        acquire
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    drop(acquire);
    assert_eq!(Arc::strong_count(&semaphore), 1);
}

#[test]
fn reduce_permits_takes_priority_over_pending_acquires() {
    let s = Semaphore::new(0);
    let mut acquire = pin!(s.acquire(1));
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);

    assert!(acquire.as_mut().poll(&mut context).is_pending());

    s.reduce_permits(1);
    s.release(1);
    assert!(acquire.as_mut().poll(&mut context).is_pending());

    s.release(1);
    let Poll::Ready(permit) = acquire.as_mut().poll(&mut context) else {
        panic!("acquire should complete after the reduction debt is repaid");
    };
    assert_eq!(s.available_permits(), 0);

    drop(permit);
    assert_eq!(s.available_permits(), 1);
}

#[test]
fn zero_permit_operations_succeed_without_disturbing_queue() {
    let s = Semaphore::new(1);
    let (waker, wakes) = WakeCounter::new();

    // Queue a waiter that consumes the single available permit and still needs two more, then add
    // priority debt at the head of the queue.
    let mut waiter = pin!(s.acquire(3));
    assert!(poll_with(waiter.as_mut(), &waker).is_pending());
    s.reduce_permits(1);

    let zero_try = s.try_acquire(0).expect("try_acquire(0) must succeed");
    assert_eq!(zero_try.permits(), 0);
    drop(zero_try);

    let mut zero_async = pin!(s.acquire(0));
    let zero_permit = expect_ready(poll_with(zero_async.as_mut(), Waker::noop()));
    assert_eq!(zero_permit.permits(), 0);
    drop(zero_permit);

    s.reduce_permits(0);
    assert_eq!(wakes.count(), 0);
    assert_eq!(s.available_permits(), 0);

    // Repay the priority debt first, then the two remaining permits for the queued waiter.
    s.release(1);
    assert_eq!(wakes.count(), 0);
    assert!(poll_with(waiter.as_mut(), &waker).is_pending());

    s.release(2);
    assert_eq!(wakes.count(), 1);
    let permit = expect_ready(poll_with(waiter.as_mut(), &waker));
    assert_eq!(permit.permits(), 3);
    assert_eq!(s.available_permits(), 0);

    drop(permit);
    assert_eq!(s.available_permits(), 3);
}

/// Releases race acquisitions that take all available permits and link waiters. The permit count
/// must be conserved, and no more permits than the capacity may ever be held at once.
#[test]
fn concurrent_releases_conserve_permits() {
    const PERMITS: usize = 3;
    const THREADS: usize = 8;
    const ITERATIONS: usize = if cfg!(miri) { 64 } else { 4_000 };

    fn next(state: &mut u64) -> usize {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (*state >> 33) as usize
    }

    let semaphore = Arc::new(Semaphore::new(PERMITS));
    let held = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(THREADS));
    let workers = (0..THREADS)
        .map(|seed| {
            let semaphore = semaphore.clone();
            let held = held.clone();
            let start = start.clone();
            thread::spawn(move || {
                let mut state = seed as u64 + 1;
                start.wait();
                let hold = |n: usize, state: &mut u64| {
                    let now = held.fetch_add(n, Ordering::AcqRel) + n;
                    assert!(now <= PERMITS, "{now} permits held at once");
                    for _ in 0..next(state) % 8 {
                        hint::spin_loop();
                    }
                    held.fetch_sub(n, Ordering::AcqRel);
                };
                for _ in 0..ITERATIONS {
                    let n = next(&mut state) % PERMITS + 1;
                    match next(&mut state) % 5 {
                        0 => {
                            if let Some(permit) = semaphore.try_acquire(n) {
                                hold(n, &mut state);
                                drop(permit);
                            }
                        }
                        1 => {
                            let permit = FutureExt::block_on(semaphore.acquire(n));
                            hold(n, &mut state);
                            permit.forget();
                            semaphore.release(n);
                        }
                        2 => {
                            semaphore.reduce_permits(n);
                            semaphore.release(n);
                        }
                        3 => {
                            let mut acquire = pin!(semaphore.acquire(n));
                            let poll = poll_with(acquire.as_mut(), Waker::noop());
                            if let Poll::Ready(permit) = poll {
                                hold(n, &mut state);
                                drop(permit);
                            }
                        }
                        _ => {
                            let permit = FutureExt::block_on(semaphore.acquire(n));
                            hold(n, &mut state);
                            drop(permit);
                        }
                    }
                }
            })
        })
        .collect::<Vec<_>>();

    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(semaphore.available_permits(), PERMITS);
    assert!(semaphore.try_acquire(PERMITS).is_some());
}

/// Two releases race with `usize::MAX - 1` permits available: exactly one may succeed, and the
/// other must panic before adding anything, whichever path each of them takes.
#[test]
fn concurrent_releases_at_the_limit_panic_exactly_once() {
    let semaphore = Arc::new(Semaphore::new(usize::MAX - 1));
    let start = Arc::new(Barrier::new(2));
    let workers = (0..2)
        .map(|_| {
            let semaphore = semaphore.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                std::panic::catch_unwind(|| semaphore.release(1)).is_ok()
            })
        })
        .collect::<Vec<_>>();
    let succeeded = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .filter(|succeeded| *succeeded)
        .count();
    assert_eq!(succeeded, 1);
    assert_eq!(semaphore.available_permits(), usize::MAX);
}

#[test]
fn acquire_synchronizes_with_every_earlier_release() {
    struct Data(UnsafeCell<u64>);

    // SAFETY: accesses are ordered only through the semaphore, which is the property under test.
    unsafe impl Sync for Data {}

    /// Sequences the steps in time without adding a happens-before edge.
    fn wait_for(step: &AtomicUsize, value: usize) {
        while step.load(Ordering::Relaxed) < value {
            thread::yield_now();
        }
    }

    fn run_once() {
        let semaphore = Arc::new(Semaphore::new(1));
        let data = Arc::new(Data(UnsafeCell::new(0)));
        let step = Arc::new(AtomicUsize::new(0));

        // Writes, then releases while a permit is still available.
        let writer = {
            let (semaphore, data, step) = (semaphore.clone(), data.clone(), step.clone());
            thread::spawn(move || {
                // SAFETY: the reader is ordered after this write by the semaphore.
                unsafe { *data.0.get() = 42 };
                semaphore.release(1);
                step.store(1, Ordering::Relaxed);
            })
        };

        // Takes every available permit.
        let drainer = {
            let (semaphore, step) = (semaphore.clone(), step.clone());
            thread::spawn(move || {
                wait_for(&step, 1);
                loop {
                    if let Some(permit) = semaphore.try_acquire(2) {
                        permit.forget();
                        break;
                    }
                    thread::yield_now();
                }
                step.store(2, Ordering::Relaxed);
            })
        };

        // Releases when no permits are available, without any synchronization with the writer.
        let releaser = {
            let (semaphore, step) = (semaphore.clone(), step.clone());
            thread::spawn(move || {
                wait_for(&step, 2);
                semaphore.release(1);
                step.store(3, Ordering::Relaxed);
            })
        };

        // Acquires the releaser's permit and reads the data.
        let reader = {
            let (semaphore, data, step) = (semaphore.clone(), data.clone(), step.clone());
            thread::spawn(move || {
                wait_for(&step, 3);
                let permit = loop {
                    if let Some(permit) = semaphore.try_acquire(1) {
                        break permit;
                    }
                    thread::yield_now();
                };
                // SAFETY: every release before this acquire happens-before it.
                let value = unsafe { *data.0.get() };
                drop(permit);
                value
            })
        };

        writer.join().unwrap();
        drainer.join().unwrap();
        releaser.join().unwrap();
        assert_eq!(reader.join().unwrap(), 42);
    }

    // A plain store would break the release sequence. Repeat so Miri can explore schedules
    // where the final acquire observes the latest permit count and exposes the race.
    for _ in 0..16 {
        run_once();
    }
}
