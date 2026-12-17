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

use asyncband::barrier::Barrier;
use tests_integration::TestTask;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

#[test]
fn barrier_can_be_constructed_in_const_context() {
    static BARRIER: Barrier = Barrier::new(2);

    let _ = Barrier::new(u32::MAX);

    let mut first = TestTask::new(BARRIER.wait());
    assert!(first.poll().is_pending());
    let mut second = TestTask::new(BARRIER.wait());
    assert!(expect_ready(second.poll()).is_leader());
    assert!(!expect_ready(first.poll()).is_leader());
}

#[test]
fn zero_and_one_participant_generations_never_block() {
    for participants in [0, 1] {
        let barrier = Barrier::new(participants);
        for _ in 0..3 {
            let mut wait = TestTask::new(barrier.wait());
            assert!(expect_ready(wait.poll()).is_leader());
        }
    }
}

#[test]
fn cancelled_wait_still_counts_as_arrival() {
    let b = Barrier::new(2);

    let mut cancelled = TestTask::new(b.wait());
    assert!(cancelled.poll().is_pending());
    drop(cancelled);

    let mut remaining = TestTask::new(b.wait());
    assert!(expect_ready(remaining.poll()).is_leader());
}

#[test]
fn dropping_a_woken_wait_keeps_the_next_generation_registered() {
    let b = Barrier::new(2);

    let mut old = TestTask::new(b.wait());
    assert!(old.poll().is_pending());
    let mut old_leader = TestTask::new(b.wait());
    assert!(expect_ready(old_leader.poll()).is_leader());

    let mut next = TestTask::new(b.wait());
    assert!(next.poll().is_pending());
    drop(old);

    let mut next_leader = TestTask::new(b.wait());
    assert!(expect_ready(next_leader.poll()).is_leader());
    assert!(next.is_woken());
    assert!(!expect_ready(next.poll()).is_leader());
}

#[test]
fn repeated_generations_elect_exactly_one_leader() {
    let b = Barrier::new(100);

    for _ in 0..10 {
        let mut wait = vec![];
        for _ in 0..99 {
            let mut f = TestTask::new(b.wait());
            assert!(f.poll().is_pending());
            wait.push(f);
        }

        for f in &mut wait {
            assert!(!f.is_woken());
            assert!(f.poll().is_pending());
        }

        // pass the barrier
        let mut f = TestTask::new(b.wait());
        let mut found_leader = expect_ready(f.poll()).is_leader();
        for mut f in wait {
            assert!(f.is_woken());
            let leader = expect_ready(f.poll());
            if leader.is_leader() {
                assert!(!found_leader);
                found_leader = true;
            }
        }
        assert!(found_leader);
    }
}

#[test]
fn polling_with_a_new_waker_replaces_the_registration() {
    let barrier = Barrier::new(2);
    let (first_waker, first_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let baseline = Arc::strong_count(&first_wakes);
    let mut follower = pin!(barrier.wait());

    assert!(poll_with(follower.as_mut(), &first_waker).is_pending());
    assert_eq!(Arc::strong_count(&first_wakes), baseline + 1);

    assert!(poll_with(follower.as_mut(), &second_waker).is_pending());
    assert_eq!(Arc::strong_count(&first_wakes), baseline);

    assert!(expect_ready(poll_once(pin!(barrier.wait()))).is_leader());
    assert_eq!(first_wakes.count(), 0);
    assert_eq!(second_wakes.count(), 1);
    assert!(!expect_ready(poll_with(follower.as_mut(), &second_waker)).is_leader());
}

#[test]
fn wake_and_waker_destruction_happen_outside_the_barrier_lock() {
    assert_completes_without_deadlock(|| {
        let barrier = Arc::new(Barrier::new(2));
        let wakes = Arc::new(AtomicUsize::new(0));
        let wake_waker = waker_on_wake({
            let barrier = barrier.clone();
            let wakes = wakes.clone();
            move || {
                // Completes the current generation before waking followers, so this enters the
                // next generation without deadlocking on the barrier lock.
                assert!(poll_once(pin!(barrier.wait())).is_pending());
                wakes.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut follower = pin!(barrier.wait());
        assert!(poll_with(follower.as_mut(), &wake_waker).is_pending());

        assert!(expect_ready(poll_once(pin!(barrier.wait()))).is_leader());
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert!(!expect_ready(poll_once(follower.as_mut())).is_leader());
        assert!(expect_ready(poll_once(pin!(barrier.wait()))).is_leader());

        let barrier = Arc::new(Barrier::new(4));
        let drops = Arc::new(AtomicUsize::new(0));
        let mut cancelled = Box::pin(barrier.wait());
        for expected_drops in 0..2 {
            let waker = waker_on_drop({
                let barrier = barrier.clone();
                let drops = drops.clone();
                move || {
                    assert!(poll_once(pin!(barrier.wait())).is_pending());
                    drops.fetch_add(1, Ordering::Relaxed);
                }
            });
            assert!(poll_with(cancelled.as_mut(), &waker).is_pending());
            drop(waker);
            assert_eq!(drops.load(Ordering::Relaxed), expected_drops);
        }

        drop(cancelled);
        assert_eq!(drops.load(Ordering::Relaxed), 2);
        assert!(expect_ready(poll_once(pin!(barrier.wait()))).is_leader());
    });
}

#[test]
fn debug_writer_can_reenter_the_same_barrier() {
    struct BarrierWriter<'a> {
        barrier: &'a Barrier,
        calls: usize,
    }

    impl fmt::Write for BarrierWriter<'_> {
        fn write_str(&mut self, _: &str) -> fmt::Result {
            self.calls += 1;
            assert!(expect_ready(poll_once(pin!(self.barrier.wait()))).is_leader());
            Ok(())
        }
    }

    assert_completes_without_deadlock(|| {
        let barrier = Barrier::new(1);
        let mut writer = BarrierWriter {
            barrier: &barrier,
            calls: 0,
        };
        write!(&mut writer, "{barrier:?}").unwrap();
        assert!(writer.calls > 0);
    });
}
