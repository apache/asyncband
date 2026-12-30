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

// These run under Miri via `cargo x miri`, so they stay single-threaded and small. Behavior
// reachable from the public API is covered in `tests-integration/tests/broadcast_test/bounded.rs`.

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::task::Waker;

use super::*;
use crate::test_support::WakeCounter;

#[test]
#[should_panic(expected = "broadcast channel version counter overflowed")]
fn send_panics_on_version_overflow() {
    let (tx, _) = bounded(1);
    tx.shared.set_tail(u64::MAX);
    let _ = tx.try_send(());
}

#[test]
fn overflow_drops_payload_outside_the_channel_lock() {
    for has_receiver in [false, true] {
        let (tx, _) = bounded(1);
        tx.shared.set_tail(u64::MAX);
        let _receiver = has_receiver.then(|| tx.subscribe());
        let shared = tx.shared.clone();
        common::tests::assert_overflow_drops_unlocked(
            move || {
                shared.control.try_lock().map(|control| {
                    usize::try_from(control.committed - shared.reclaimed.load(Ordering::Acquire))
                        .unwrap()
                })
            },
            |value| {
                let _ = tx.try_send(value);
            },
        );
    }
}

#[test]
fn full_channel_rejects_the_value_at_the_last_version() {
    let (tx, _) = bounded(1);
    tx.shared.set_tail(u64::MAX - 1);
    let _receiver = tx.subscribe();
    tx.try_send(1).unwrap();
    assert!(matches!(tx.try_send(2), Err(TrySendError::Full(2))));
}

#[test]
fn overflow_in_permit_and_pending_send_releases_slot_unlocked() {
    let (tx, rx) = bounded(1);
    drop(rx);
    tx.shared.set_tail(u64::MAX);
    let _receiver = tx.subscribe();

    let permit = tx.try_reserve().unwrap();
    let mut noop_cx = Context::from_waker(Waker::noop());
    let mut send = pin!(tx.send(None));
    assert!(send.as_mut().poll(&mut noop_cx).is_pending());

    let (waker, wakes) = WakeCounter::new();
    let mut cx = Context::from_waker(&waker);
    let mut waiting = pin!(tx.reserve());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());

    let shared = tx.shared.clone();
    common::tests::assert_overflow_drops_unlocked(
        move || {
            shared.control.try_lock().map(|control| {
                usize::try_from(
                    control.committed - shared.reclaimed.load(Ordering::Acquire)
                        + control.reserved as u64,
                )
                .unwrap()
            })
        },
        |value| permit.send(Some(value)),
    );

    assert_eq!(wakes.count(), 0);
    assert!(catch_unwind(AssertUnwindSafe(|| send.as_mut().poll(&mut noop_cx))).is_err());
    assert!(wakes.count() > 0);
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn permit_send_after_forgotten_recv_wakes_producer_and_releases_stale_waker() {
    let (tx, mut rx) = bounded(1);
    let (recv_waker, tracker) = WakeCounter::new();
    let baseline = Arc::strong_count(&tracker);
    let mut recv_cx = Context::from_waker(&recv_waker);

    // Forget the stack-allocated wait to leave its registration behind without leaking a box.
    let mut recv = rx.wait_next();
    assert!(Pin::new(&mut recv).poll(&mut recv_cx).is_pending());
    assert_eq!(Arc::strong_count(&tracker), baseline + 1);
    mem::forget(recv);
    drop(rx);

    let permit = tx.try_reserve().unwrap();
    let (producer_waker, producer_wakes) = WakeCounter::new();
    let mut producer_cx = Context::from_waker(&producer_waker);
    let mut reserve = pin!(tx.reserve());
    assert!(reserve.as_mut().poll(&mut producer_cx).is_pending());

    permit.send(1);
    assert_eq!(producer_wakes.count(), 1);
    assert_eq!(Arc::strong_count(&tracker), baseline);
    assert!(reserve.as_mut().poll(&mut producer_cx).is_ready());
}
