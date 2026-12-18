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
use std::sync::atomic::AtomicBool;
use std::task::Wake;
use std::task::Waker;

use super::*;

#[test]
#[should_panic(expected = "broadcast bounded channel requires capacity > 0")]
fn bounded_panics_on_zero_capacity() {
    let _ = bounded::<()>(0);
}

#[test]
#[should_panic(expected = "broadcast channel version counter overflowed")]
fn send_panics_on_version_overflow() {
    let (tx, _) = bounded(1);
    tx.shared.inner.lock().log.set_tail(u64::MAX);
    let _ = tx.try_send(());
}

#[test]
fn overflow_drops_payload_outside_the_channel_lock() {
    for has_receiver in [false, true] {
        let (tx, _) = bounded(1);
        tx.shared.inner.lock().log.set_tail(u64::MAX);
        let _receiver = has_receiver.then(|| tx.subscribe());
        let shared = tx.shared.clone();
        common::tests::assert_overflow_drops_unlocked(
            move || shared.inner.try_lock().map(|inner| inner.log.retained()),
            |value| {
                let _ = tx.try_send(value);
            },
        );
    }
}

#[test]
fn full_channel_rejects_the_value_at_the_last_version() {
    let (tx, _) = bounded(1);
    tx.shared.inner.lock().log.set_tail(u64::MAX - 1);
    let _receiver = tx.subscribe();
    tx.try_send(1).unwrap();
    assert!(matches!(tx.try_send(2), Err(TrySendError::Full(2))));
}

#[test]
fn buffer_is_preallocated_and_never_shrinks() {
    let capacity = 128;
    let (tx, mut rx) = bounded(capacity);
    let allocated = tx.shared.inner.lock().log.buffer_capacity();
    assert!(allocated >= capacity);

    // Fill to capacity, drain completely, and repeat with a much smaller cycle. An elastic backlog
    // would hand the allocation back after the small cycle; a fixed one must not.
    for i in 0..capacity {
        tx.try_send(i).unwrap();
    }
    for i in 0..capacity {
        assert_eq!(rx.try_recv().as_deref(), Ok(&i));
    }
    tx.try_send(0).unwrap();
    assert_eq!(rx.try_recv().as_deref(), Ok(&0));

    assert_eq!(tx.retained_message_count(), 0);
    assert_eq!(tx.shared.inner.lock().log.buffer_capacity(), allocated);
}

#[test]
fn a_large_reclaim_leaves_no_sender_slack() {
    // Dropping a lagging subscription frees the whole backlog in one step, far more slots than the
    // single parked producer can use. Once that producer publishes, no unconsumed sender nodes or
    // wakeups remain queued.
    let capacity = 64;
    let (tx, mut fast) = bounded(capacity);
    let lagging = tx.subscribe();
    for value in 0..capacity {
        tx.try_send(value).unwrap();
    }
    for _ in 0..capacity {
        fast.try_recv().unwrap();
    }

    let mut cx = Context::from_waker(Waker::noop());
    let mut send = pin!(tx.send(capacity));
    assert!(send.as_mut().poll(&mut cx).is_pending());

    drop(lagging);
    assert!(send.as_mut().poll(&mut cx).is_ready());
    assert!(tx.shared.inner.lock().send_waiters.waiters.is_empty());
}

#[test]
fn overflow_in_permit_and_pending_send_releases_slot_unlocked() {
    #[derive(Default)]
    struct Woke(AtomicBool);

    impl Wake for Woke {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let (tx, rx) = bounded(1);
    drop(rx);
    tx.shared.inner.lock().log.set_tail(u64::MAX);
    let _receiver = tx.subscribe();

    let permit = tx.try_reserve().unwrap();
    let mut noop_cx = Context::from_waker(Waker::noop());
    let mut send = pin!(tx.send(None));
    assert!(send.as_mut().poll(&mut noop_cx).is_pending());

    let woke = Arc::new(Woke::default());
    let waker = Waker::from(woke.clone());
    let mut cx = Context::from_waker(&waker);
    let mut waiting = pin!(tx.reserve());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());

    let shared = tx.shared.clone();
    common::tests::assert_overflow_drops_unlocked(
        move || {
            shared
                .inner
                .try_lock()
                .map(|inner| inner.log.retained() + inner.send_waiters.reserved)
        },
        |value| permit.send(Some(value)),
    );

    assert!(!woke.0.load(Ordering::Relaxed));
    assert!(catch_unwind(AssertUnwindSafe(|| send.as_mut().poll(&mut noop_cx))).is_err());
    assert!(woke.0.load(Ordering::Relaxed));
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn permit_send_after_forgotten_recv_wakes_producer_and_releases_stale_waker() {
    struct DropWaker(Arc<AtomicBool>);

    #[expect(
        clippy::manual_noop_waker,
        reason = "waker records final drop rather than wake"
    )]
    impl Wake for DropWaker {
        fn wake(self: Arc<Self>) {}
    }

    impl Drop for DropWaker {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[derive(Default)]
    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let (tx, mut rx) = bounded(1);
    let stale_waker_dropped = Arc::new(AtomicBool::new(false));
    let recv_waker = Waker::from(Arc::new(DropWaker(stale_waker_dropped.clone())));
    let mut recv_cx = Context::from_waker(&recv_waker);

    // Use the stack-allocated `Unpin` `Recv` so forgetting it does not leak a heap `Box` under
    // Miri.
    let mut recv = rx.wait_next();
    assert!(Pin::new(&mut recv).poll(&mut recv_cx).is_pending());
    drop(recv_waker);

    mem::forget(recv);
    drop(rx);
    assert!(!stale_waker_dropped.load(Ordering::Acquire));

    let permit = tx.try_reserve().unwrap();
    let producer_wakes = Arc::new(WakeCount::default());
    let producer_waker = Waker::from(producer_wakes.clone());
    let mut producer_cx = Context::from_waker(&producer_waker);
    let mut reserve = pin!(tx.reserve());
    assert!(reserve.as_mut().poll(&mut producer_cx).is_pending());

    permit.send(1);
    assert_eq!(producer_wakes.0.load(Ordering::Relaxed), 1);
    assert!(stale_waker_dropped.load(Ordering::Acquire));
    assert!(tx.shared.inner.lock().waiters.is_empty());
    assert!(reserve.as_mut().poll(&mut producer_cx).is_ready());
}

fn publish(log: &mut Backlog<u64>, value: u64) -> Option<u64> {
    let mut payload = Some(value);
    log.publish(&mut payload, Arc::new);
    payload
}

/// Drives every cursor-count mutation point — subscribing, publishing, receiving, and dropping —
/// and checks the accounting after each step.
#[test]
fn cursor_accounting_holds_across_subscribe_receive_and_drop() {
    let mut log = Backlog::<u64>::new(16);

    let a = log.subscribe();
    let b = log.subscribe();
    log.assert_cursor_accounting();

    // The first publication picks up the caught-up cursors; a subscription registered mid-backlog
    // starts at the tail and counts against the next publication.
    assert!(publish(&mut log, 1).is_none());
    let c = log.subscribe();
    assert!(publish(&mut log, 2).is_none());
    assert!(publish(&mut log, 3).is_none());
    log.assert_cursor_accounting();

    assert_eq!(*log.receive(a).unwrap().msg, 1);
    log.assert_cursor_accounting();

    // Dropping a subscription parked mid-backlog only decrements that slot and reclaims nothing.
    assert!(log.remove_receiver(c).is_empty());
    log.assert_cursor_accounting();

    // `a` drains to the tail, leaving zero-count slots behind the lagging `b`.
    assert_eq!(*log.receive(a).unwrap().msg, 2);
    assert_eq!(*log.receive(a).unwrap().msg, 3);
    log.assert_cursor_accounting();
    assert!(log.receive(a).is_none());

    // Dropping a caught-up subscription reclaims nothing either.
    let d = log.subscribe();
    assert!(log.remove_receiver(d).is_empty());
    log.assert_cursor_accounting();

    // Dropping the lagging subscription releases the whole prefix it held back in one step.
    assert_eq!(log.remove_receiver(b).len(), 3);
    log.assert_cursor_accounting();

    // A call to `receive` that catches up to the tail releases the head slot and moves the cursor
    // back to `at_tail`.
    assert!(publish(&mut log, 4).is_none());
    let received = log.receive(a).unwrap();
    assert_eq!(*received.msg, 4);
    assert!(received.reclaimed);
    log.assert_cursor_accounting();

    // With no subscription left, a publication is discarded and nothing is counted.
    assert!(log.remove_receiver(a).is_empty());
    assert_eq!(publish(&mut log, 5), Some(5));
    log.assert_cursor_accounting();
}
