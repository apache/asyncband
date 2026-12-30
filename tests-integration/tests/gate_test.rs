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

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::gate::DrainGate;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;
use tokio::sync::Barrier;

#[test]
fn gate_can_be_constructed_in_const_context() {
    static GATE: DrainGate = DrainGate::new();
    let gate = const { DrainGate::new() };

    assert!(GATE.close());
    assert!(GATE.is_drained());
    assert!(!gate.is_closed());
    assert!(!gate.is_drained());
}

#[test]
fn closing_an_empty_gate_wakes_all_waiters_once() {
    let gate = Arc::new(DrainGate::new());
    let mut first = gate.wait();
    let mut second = gate.clone().wait_owned();
    let (waker, wakes) = WakeCounter::new();
    assert!(poll_with(Pin::new(&mut first), &waker).is_pending());
    assert!(poll_with(Pin::new(&mut second), &waker).is_pending());

    drop(gate.enter().unwrap());
    assert_eq!(wakes.count(), 0);
    assert!(poll_with(Pin::new(&mut first), &waker).is_pending());

    assert!(gate.close());
    assert!(!gate.close());
    assert_eq!(wakes.count(), 2);
    for _ in 0..2 {
        assert!(poll_once(Pin::new(&mut first)).is_ready());
        assert!(poll_once(Pin::new(&mut second)).is_ready());
    }
}

#[test]
fn closed_gate_rejects_admissions_and_drains_on_last_drop() {
    let gate = Arc::new(DrainGate::new());
    let borrowed = gate.enter().unwrap();
    let owned = gate.enter_owned().unwrap();
    assert_eq!(gate.in_flight(), 2);
    assert!(gate.close());
    assert!(borrowed.gate().is_closed());
    assert!(owned.gate().is_closed());
    assert!(gate.enter().is_none());
    let handles = Arc::strong_count(&gate);
    assert!(gate.enter_owned().is_none());
    assert_eq!(Arc::strong_count(&gate), handles);

    let mut wait = gate.wait();
    let (waker, wakes) = WakeCounter::new();
    assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
    drop(borrowed);
    assert_eq!(gate.in_flight(), 1);
    assert_eq!(wakes.count(), 0);
    assert!(!gate.is_drained());
    drop(owned);
    assert_eq!(wakes.count(), 1);
    assert!(gate.is_drained());
    assert!(poll_once(Pin::new(&mut wait)).is_ready());
}

#[test]
fn cancellation_releases_only_the_cancelled_registrations() {
    let gate = Arc::new(DrainGate::new());
    let guard = gate.enter().unwrap();
    gate.close();
    let (waker, wakes) = WakeCounter::new();
    let baseline = Arc::strong_count(&wakes);
    let mut survivor = gate.wait();
    let mut borrowed = gate.wait();
    let mut owned = gate.clone().wait_owned();
    assert!(poll_with(Pin::new(&mut survivor), &waker).is_pending());
    assert!(poll_with(Pin::new(&mut borrowed), &waker).is_pending());
    assert!(poll_with(Pin::new(&mut owned), &waker).is_pending());
    assert_eq!(Arc::strong_count(&wakes), baseline + 3);
    assert_eq!(Arc::strong_count(&gate), 2);

    drop(borrowed);
    drop(owned);
    assert_eq!(Arc::strong_count(&wakes), baseline + 1);
    assert_eq!(Arc::strong_count(&gate), 1);
    assert!(gate.is_closed());
    assert_eq!(gate.in_flight(), 1);

    let mut retry = gate.clone().wait_owned();
    assert!(poll_with(Pin::new(&mut retry), &waker).is_pending());
    drop(guard);
    assert_eq!(wakes.count(), 2);
    assert!(poll_once(Pin::new(&mut survivor)).is_ready());
    assert!(poll_once(Pin::new(&mut retry)).is_ready());
}

#[test]
fn replaced_cancelled_and_woken_registrations_can_reenter_the_gate() {
    assert_completes_without_deadlock(|| {
        let gate = Arc::new(DrainGate::new());
        let drops = Arc::new(AtomicUsize::new(0));
        let mut wait = gate.wait();
        for expected in 0..2 {
            let waker = waker_on_drop({
                let gate = gate.clone();
                let drops = drops.clone();
                move || {
                    assert!(poll_once(Pin::new(&mut gate.wait())).is_pending());
                    drops.fetch_add(1, Ordering::Relaxed);
                }
            });
            assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
            drop(waker);
            assert_eq!(drops.load(Ordering::Relaxed), expected);
        }
        drop(wait);
        assert_eq!(drops.load(Ordering::Relaxed), 2);

        let mut wait = gate.wait();
        let (old, wakes) = WakeCounter::new();
        assert!(poll_with(Pin::new(&mut wait), &old).is_pending());
        let woke = Arc::new(AtomicBool::new(false));
        let current = waker_on_wake({
            let gate = gate.clone();
            let woke = woke.clone();
            move || {
                assert!(poll_once(Pin::new(&mut gate.wait())).is_ready());
                woke.store(true, Ordering::Relaxed);
            }
        });
        assert!(poll_with(Pin::new(&mut wait), &current).is_pending());
        gate.close();
        assert_eq!(wakes.count(), 0);
        assert!(woke.load(Ordering::Relaxed));
        assert!(poll_once(Pin::new(&mut wait)).is_ready());
    });
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_observes_writes_from_every_admitted_worker() {
    const WORKERS: usize = 8;
    let gate = Arc::new(DrainGate::new());
    let start = Arc::new(Barrier::new(WORKERS + 1));
    let writes = Arc::new(AtomicUsize::new(0));
    let mut workers = Vec::new();
    for index in 0..WORKERS {
        let gate = gate.clone();
        let start = start.clone();
        let writes = writes.clone();
        workers.push(tokio::spawn(async move {
            // Guarantee one admission even if close wins every race.
            let first = (index == 0).then(|| gate.enter().unwrap());
            start.wait().await;
            let Some(guard) = first.or_else(|| gate.enter()) else {
                return 0;
            };
            let bit = 1 << index;
            writes.fetch_or(bit, Ordering::Relaxed);
            drop(guard);
            bit
        }));
    }

    start.wait().await;
    gate.close();
    gate.wait().await;
    assert!(gate.enter().is_none());
    // Joining the workers would independently synchronize their writes.
    let observed = writes.load(Ordering::Relaxed);
    let mut admitted = 0;
    for worker in workers {
        admitted |= worker.await.unwrap();
    }
    assert_eq!(observed, admitted);
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn final_drop_races_registration_and_cancellation() {
    let gate = Arc::new(DrainGate::new());
    let guard = gate.enter_owned().unwrap();
    gate.close();
    let start = Arc::new(Barrier::new(3));
    let (cancel_waker, cancelled) = WakeCounter::new();
    let baseline = Arc::strong_count(&cancelled);
    let mut cancel = gate.clone().wait_owned();
    assert!(poll_with(Pin::new(&mut cancel), &cancel_waker).is_pending());
    let cancellation = tokio::spawn({
        let start = start.clone();
        async move {
            start.wait().await;
            drop(cancel);
        }
    });
    let release = tokio::spawn({
        let start = start.clone();
        async move {
            start.wait().await;
            drop(guard);
        }
    });

    let mut wait = gate.wait();
    let (waker, wakes) = WakeCounter::new();
    let registered = Arc::strong_count(&wakes);
    start.wait().await;
    let pending = poll_with(Pin::new(&mut wait), &waker).is_pending();
    release.await.unwrap();
    cancellation.await.unwrap();
    assert_eq!(wakes.count(), usize::from(pending));
    assert_eq!(Arc::strong_count(&wakes), registered);
    assert_eq!(Arc::strong_count(&cancelled), baseline);
    assert!(poll_once(Pin::new(&mut wait)).is_ready());
}
