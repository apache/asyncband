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

use std::fmt;
use std::fmt::Write as _;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::blocking::FutureExt;
use asyncband::latch::Latch;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;
use tokio::sync::Barrier;

#[test]
fn latch_can_be_constructed_in_const_context() {
    static LATCH: Latch = Latch::new(1);
    let zero = const { Latch::new(0) };

    assert_eq!(zero.try_wait(), Ok(()));
    assert_eq!(LATCH.try_wait(), Err(1));
    LATCH.count_down();
    assert_eq!(LATCH.try_wait(), Ok(()));
}

#[test]
fn countdown_operations_saturate_at_zero() {
    let latch = Latch::new(5);

    latch.arrive(0);
    assert_eq!(latch.try_wait(), Err(5));

    latch.arrive(3);
    assert_eq!(latch.try_wait(), Err(2));

    latch.count_down();
    latch.arrive(2);
    assert_eq!(latch.try_wait(), Ok(()));

    latch.count_down();
    latch.arrive(u32::MAX);
    assert_eq!(latch.count(), 0);
}

#[test]
fn final_arrival_wakes_every_waiter() {
    let latch = Latch::new(2);
    let (first_waker, first_tracker) = WakeCounter::new();
    let (second_waker, second_tracker) = WakeCounter::new();
    let mut first = pin!(latch.wait());
    let mut second = pin!(latch.wait());

    assert!(poll_with(first.as_mut(), &first_waker).is_pending());
    assert!(poll_with(second.as_mut(), &second_waker).is_pending());

    latch.count_down();
    assert_eq!(first_tracker.count(), 0);
    assert_eq!(second_tracker.count(), 0);

    latch.count_down();
    assert_eq!(first_tracker.count(), 1);
    assert_eq!(second_tracker.count(), 1);
    assert!(poll_with(first.as_mut(), &first_waker).is_ready());
    assert!(poll_with(second.as_mut(), &second_waker).is_ready());
}

#[tokio::test]
async fn owned_wait_can_move_to_another_task() {
    let latch = Arc::new(Latch::new(1));
    let waiter = tokio::spawn(latch.clone().wait_owned());

    latch.count_down();
    waiter.await.unwrap();
}

#[test]
fn cancelling_an_owned_wait_releases_its_waker_and_latch_handle() {
    let latch = Arc::new(Latch::new(1));
    let (waker, tracker) = WakeCounter::new();
    let baseline = Arc::strong_count(&tracker);
    let mut wait = Box::pin(latch.clone().wait_owned());

    assert!(poll_with(wait.as_mut(), &waker).is_pending());
    assert_eq!(Arc::strong_count(&tracker), baseline + 1);
    assert_eq!(Arc::strong_count(&latch), 2);

    drop(wait);
    assert_eq!(Arc::strong_count(&tracker), baseline);
    assert_eq!(Arc::strong_count(&latch), 1);

    latch.count_down();
    assert_eq!(tracker.count(), 0);
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_arrivals_complete_the_latch() {
    const TASKS: usize = 32;

    let latch = Arc::new(Latch::new(TASKS as u32));
    let start = Arc::new(Barrier::new(TASKS + 1));
    let mut tasks = Vec::with_capacity(TASKS);

    for _ in 0..TASKS {
        let latch = latch.clone();
        let start = start.clone();
        tasks.push(tokio::spawn(async move {
            start.wait().await;
            latch.count_down();
        }));
    }

    start.wait().await;
    latch.wait().await;

    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(latch.count(), 0);
}

#[test]
fn polling_with_a_new_waker_replaces_the_registration() {
    let latch = Latch::new(1);
    let (first_waker, first_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let baseline = Arc::strong_count(&first_wakes);
    let mut wait = pin!(latch.wait());

    assert!(poll_with(wait.as_mut(), &first_waker).is_pending());
    assert_eq!(Arc::strong_count(&first_wakes), baseline + 1);

    assert!(poll_with(wait.as_mut(), &second_waker).is_pending());
    assert_eq!(Arc::strong_count(&first_wakes), baseline);

    latch.count_down();
    assert_eq!(first_wakes.count(), 0);
    assert_eq!(second_wakes.count(), 1);
    assert!(poll_with(wait.as_mut(), &second_waker).is_ready());
}

#[test]
fn waker_callbacks_can_reenter_the_latch() {
    assert_completes_without_deadlock(|| {
        let latch = Arc::new(Latch::new(2));
        let drops = Arc::new(AtomicUsize::new(0));
        let mut cancelled = Box::pin(latch.wait());

        for expected_drops in 0..2 {
            let waker = waker_on_drop({
                let latch = latch.clone();
                let drops = drops.clone();
                move || {
                    assert!(poll_once(pin!(latch.wait())).is_pending());
                    drops.fetch_add(1, Ordering::Relaxed);
                }
            });
            assert!(poll_with(cancelled.as_mut(), &waker).is_pending());
            drop(waker);
            assert_eq!(drops.load(Ordering::Relaxed), expected_drops);
        }

        drop(cancelled);
        assert_eq!(drops.load(Ordering::Relaxed), 2);

        let wakes = Arc::new(AtomicUsize::new(0));
        let wake_waker = waker_on_wake({
            let latch = latch.clone();
            let wakes = wakes.clone();
            move || {
                FutureExt::block_on(latch.wait());
                wakes.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut waiter = pin!(latch.wait());
        assert!(poll_with(waiter.as_mut(), &wake_waker).is_pending());

        latch.arrive(2);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert!(poll_once(waiter.as_mut()).is_ready());
    });
}

#[test]
fn debug_writer_can_reenter_the_same_latch() {
    struct LatchWriter<'a> {
        latch: &'a Latch,
        calls: usize,
    }

    impl fmt::Write for LatchWriter<'_> {
        fn write_str(&mut self, _: &str) -> fmt::Result {
            self.calls += 1;
            let mut wait = pin!(self.latch.wait());
            assert!(poll_once(wait.as_mut()).is_pending());
            Ok(())
        }
    }

    assert_completes_without_deadlock(|| {
        let latch = Latch::new(1);
        let (waker, wakes) = WakeCounter::new();
        let mut wait = pin!(latch.wait());
        assert!(poll_with(wait.as_mut(), &waker).is_pending());

        let mut writer = LatchWriter {
            latch: &latch,
            calls: 0,
        };
        write!(&mut writer, "{latch:?}").unwrap();
        assert!(writer.calls > 0);
        assert_eq!(latch.count(), 1);
        assert_eq!(wakes.count(), 0);

        latch.count_down();
        assert_eq!(wakes.count(), 1);
        assert!(poll_with(wait.as_mut(), &waker).is_ready());
    });
}
