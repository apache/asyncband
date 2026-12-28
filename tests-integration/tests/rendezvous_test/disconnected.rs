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
use std::pin::pin;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::thread;

use asyncband::rendezvous;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

#[test]
fn sender_disconnected_receiver_drop_and_cancellation() {
    // Already disconnected completes immediately and remains ready on re-poll.
    let (tx, rx) = rendezvous::channel::<usize>();
    drop(rx);
    assert!(tx.is_disconnected());
    let mut wait = tx.disconnected();
    assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    assert_eq!(poll_once(pin!(tx.disconnected())), Poll::Ready(()));
    assert_eq!(
        expect_ready(poll_once(pin!(tx.send(1))))
            .unwrap_err()
            .into_inner(),
        1
    );

    // Dropping an unpolled wait does not alter channel state.
    let (tx, rx) = rendezvous::channel::<usize>();
    drop(tx.disconnected());
    {
        let mut send = pin!(tx.send(10));
        assert!(poll_once(send.as_mut()).is_pending());
        assert_eq!(rx.try_recv(), Ok(10));
        assert_eq!(expect_ready(poll_once(send.as_mut())), Ok(()));
    }

    // Dropping a non-final receiver does not wake waiters; cancellation and waker replacement
    // release only their own waker; dropping the final receiver wakes every remaining waiter.
    let other_tx = tx.clone();
    let other_rx = rx.clone();
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (replacement_waker, replacement_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let (dropped_after_close_waker, dropped_after_close_wakes) = WakeCounter::new();
    let cancelled_baseline = Arc::strong_count(&cancelled_wakes);
    {
        let mut cancelled = tx.disconnected();
        let mut wait_a = tx.disconnected();
        let mut wait_b = other_tx.disconnected();
        let mut wait_c = other_tx.disconnected();
        assert!(poll_with(Pin::new(&mut cancelled), &cancelled_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_a), &first_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_b), &second_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_c), &dropped_after_close_waker).is_pending());

        drop(cancelled);
        assert_eq!(Arc::strong_count(&cancelled_wakes), cancelled_baseline);

        drop(rx);
        assert!(!tx.is_disconnected());
        assert_eq!(
            cancelled_wakes.count()
                + first_wakes.count()
                + second_wakes.count()
                + dropped_after_close_wakes.count(),
            0
        );

        let first_baseline = Arc::strong_count(&first_wakes);
        assert!(poll_with(Pin::new(&mut wait_a), &replacement_waker).is_pending());
        assert_eq!(Arc::strong_count(&first_wakes), first_baseline - 1);

        drop(other_rx);
        assert_eq!(cancelled_wakes.count() + first_wakes.count(), 0);
        assert_eq!(replacement_wakes.count(), 1);
        assert_eq!(second_wakes.count(), 1);
        assert_eq!(dropped_after_close_wakes.count(), 1);
        assert!(tx.is_disconnected());
        assert!(other_tx.is_disconnected());

        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_b)), Poll::Ready(()));
        drop(wait_c);
    }
}

#[test]
fn sender_disconnected_callbacks_run_outside_locks() {
    assert_completes_without_deadlock(|| {
        let (tx, rx) = rendezvous::channel::<usize>();
        let tx = Arc::new(tx);
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = waker_on_wake({
            let tx = tx.clone();
            let wakes = wakes.clone();
            move || {
                assert!(tx.is_disconnected());
                assert_eq!(poll_once(pin!(tx.disconnected())), Poll::Ready(()));
                assert_eq!(
                    expect_ready(poll_once(pin!(tx.send(1))))
                        .unwrap_err()
                        .into_inner(),
                    1
                );
                wakes.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
        drop(rx);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));

        // Dropping a replaced waker runs outside the state lock.
        let (tx, rx) = rendezvous::channel::<usize>();
        let old_waker = waker_on_drop(move || drop(rx));
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &old_waker).is_pending());
        drop(old_waker);
        let (replacement, replacement_wakes) = WakeCounter::new();
        assert!(poll_with(Pin::new(&mut wait), &replacement).is_pending());
        assert_eq!(replacement_wakes.count(), 1);
        assert!(tx.is_disconnected());
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));

        // Dropping a cancelled waker runs outside the state lock.
        let (tx, rx) = rendezvous::channel::<usize>();
        let cancelled_waker = waker_on_drop(move || drop(rx));
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &cancelled_waker).is_pending());
        drop(cancelled_waker);
        drop(wait);
        assert!(tx.is_disconnected());
    });
}

#[test]
fn sender_disconnected_concurrent_drop_linearizes() {
    let rounds = if cfg!(miri) { 16 } else { 200 };
    for _ in 0..rounds {
        let (tx, rx) = rendezvous::channel::<usize>();
        let rx_clone = rx.clone();
        let start = Barrier::new(2);
        let (waker, wakes) = WakeCounter::new();
        let mut wait = tx.disconnected();
        let poll = thread::scope(|scope| {
            let (start, tx_ref) = (&start, &tx);
            let dropper = scope.spawn(move || {
                drop(rx_clone);
                start.wait();
                drop(rx);
                assert!(tx_ref.is_disconnected());
            });
            start.wait();
            let poll = poll_with(Pin::new(&mut wait), &waker);
            if poll.is_ready() {
                assert!(tx.is_disconnected());
            }
            dropper.join().unwrap();
            poll
        });
        if poll.is_pending() {
            assert!(wakes.count() > 0);
            assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
        }
        assert!(tx.is_disconnected());
        drop(wait);
    }

    for _ in 0..rounds {
        let (tx, rx) = rendezvous::channel::<usize>();
        let start = Barrier::new(2);
        let (waker, wakes) = WakeCounter::new();
        let baseline = Arc::strong_count(&wakes);
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
        thread::scope(|scope| {
            let start = &start;
            let dropper = scope.spawn(move || {
                start.wait();
                drop(rx);
            });
            start.wait();
            drop(wait);
            dropper.join().unwrap();
        });
        assert_eq!(Arc::strong_count(&wakes), baseline);
        assert!(tx.is_disconnected());
    }
}

#[tokio::test]
#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
async fn select_loop_stops_when_last_receiver_drops() {
    let (upstream_tx, upstream_rx) = rendezvous::channel();
    let (tx, rx) = rendezvous::channel();
    let other_rx = rx.clone();

    let forwarder = tokio::spawn(async move {
        let mut forwarded = 0usize;
        loop {
            tokio::select! {
                item = upstream_rx.recv() => {
                    let Ok(item) = item else { break };
                    if tx.send(item).await.is_err() {
                        break;
                    }
                    forwarded += 1;
                }
                _ = tx.disconnected() => break,
            }
        }
        forwarded
    });

    let feed = tokio::spawn(async move {
        upstream_tx.send(1).await.unwrap();
        upstream_tx.send(2).await.unwrap();
        upstream_tx
    });

    assert_eq!(rx.recv().await, Ok(1));
    drop(rx);

    assert_eq!(other_rx.recv().await, Ok(2));
    let upstream_tx = feed.await.unwrap();

    // Upstream stays alive and idle; dropping the last receiver must wake `disconnected()`.
    drop(other_rx);
    assert_eq!(forwarder.await.unwrap(), 2);
    drop(upstream_tx);
}
