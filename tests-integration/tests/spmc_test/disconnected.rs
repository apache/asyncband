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

use std::future::Future;
#[cfg(panic = "unwind")]
use std::panic::AssertUnwindSafe;
#[cfg(panic = "unwind")]
use std::panic::catch_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::thread;

use asyncband::spmc;
use asyncband::spmc::TrySendError;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

trait SpmcSender: Sized + Send + Sync + 'static {
    type Receiver: Clone + Send + 'static;

    fn pair() -> (Self, Self::Receiver);
    fn is_disconnected(&self) -> bool;
    fn disconnected(&self) -> impl Future<Output = ()> + Unpin;
    fn send_now(&mut self, value: usize) -> Result<(), usize>;
    fn recv_now(rx: &Self::Receiver) -> Option<usize>;
}

struct Bounded<const CAP: usize>(spmc::BoundedSender<usize>);

impl<const CAP: usize> SpmcSender for Bounded<CAP> {
    type Receiver = spmc::BoundedReceiver<usize>;

    fn pair() -> (Self, Self::Receiver) {
        let (tx, rx) = spmc::bounded(CAP);
        (Self(tx), rx)
    }

    fn is_disconnected(&self) -> bool {
        self.0.is_disconnected()
    }

    fn disconnected(&self) -> impl Future<Output = ()> + Unpin {
        self.0.disconnected()
    }

    fn send_now(&mut self, value: usize) -> Result<(), usize> {
        self.0.try_send(value).map_err(|err| match err {
            TrySendError::Full(value) | TrySendError::Disconnected(value) => value,
        })
    }

    fn recv_now(rx: &Self::Receiver) -> Option<usize> {
        rx.try_recv().ok()
    }
}

impl SpmcSender for spmc::UnboundedSender<usize> {
    type Receiver = spmc::UnboundedReceiver<usize>;

    fn pair() -> (Self, Self::Receiver) {
        spmc::unbounded()
    }

    fn is_disconnected(&self) -> bool {
        Self::is_disconnected(self)
    }

    fn disconnected(&self) -> impl Future<Output = ()> + Unpin {
        Self::disconnected(self)
    }

    fn send_now(&mut self, value: usize) -> Result<(), usize> {
        self.send(value).map_err(|err| err.into_inner())
    }

    fn recv_now(rx: &Self::Receiver) -> Option<usize> {
        rx.try_recv().ok()
    }
}

fn verify_receiver_drop_and_cancellation<S: SpmcSender>() {
    // 1. Already disconnected completes immediately and remains ready on re-poll.
    let (mut tx, rx) = S::pair();
    drop(rx);
    assert!(tx.is_disconnected());
    {
        let mut wait = tx.disconnected();
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
        assert_eq!(poll_once(pin!(tx.disconnected())), Poll::Ready(()));
    }
    assert_eq!(tx.send_now(1), Err(1));

    // 2. Dropping an unpolled wait releases `&tx` without altering queue state.
    let (mut tx, rx) = S::pair();
    drop(tx.disconnected());
    tx.send_now(10).unwrap();
    assert_eq!(S::recv_now(&rx), Some(10));

    // 3. Dropping a pending wait releases `&tx` so sending continues cleanly.
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let cancelled_baseline = Arc::strong_count(&cancelled_wakes);
    {
        let mut cancelled = tx.disconnected();
        assert!(poll_with(Pin::new(&mut cancelled), &cancelled_waker).is_pending());
    }
    assert_eq!(Arc::strong_count(&cancelled_wakes), cancelled_baseline);
    tx.send_now(20).unwrap();
    assert_eq!(S::recv_now(&rx), Some(20));

    // 4. Multiple concurrent `&self` waits coexist, non-final receiver drop does not wake them,
    //    cancellation and waker replacement release only their own waker, and final receiver drop
    //    wakes every remaining waiter.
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
        let mut wait_b = tx.disconnected();
        let mut wait_c = tx.disconnected();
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

        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_b)), Poll::Ready(()));
        // Dropping a registered wait after close without polling again must succeed cleanly.
        drop(wait_c);
    }
    assert_eq!(tx.send_now(30), Err(30));
}

fn verify_callbacks_outside_locks<S: SpmcSender>() {
    assert_completes_without_deadlock(|| {
        // Wake callback can reenter queue inspection and disconnected wait paths.
        let (tx, rx) = S::pair();
        let tx = Arc::new(tx);
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = waker_on_wake({
            let tx = tx.clone();
            let wakes = wakes.clone();
            move || {
                assert!(tx.is_disconnected());
                assert_eq!(poll_once(pin!(tx.disconnected())), Poll::Ready(()));
                wakes.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
        drop(rx);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));

        // Dropping a replaced waker runs outside the state lock.
        let (tx, rx) = S::pair();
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
        let (tx, rx) = S::pair();
        let cancelled_waker = waker_on_drop(move || drop(rx));
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &cancelled_waker).is_pending());
        drop(cancelled_waker);
        drop(wait);
        assert!(tx.is_disconnected());
    });
}

fn verify_concurrent_drop_linearizes<S: SpmcSender>() {
    let rounds = if cfg!(miri) { 16 } else { 200 };
    for _ in 0..rounds {
        let (mut tx, rx) = S::pair();
        let rx_clone = rx.clone();
        let start = Barrier::new(2);
        let (waker, wakes) = WakeCounter::new();
        {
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
        }
        assert_eq!(tx.send_now(1), Err(1));
    }

    // Cancelling a registered wait concurrently with dropping the last receiver stays sound.
    for _ in 0..rounds {
        let (tx, rx) = S::pair();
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

fn verify_bounded_full_queue(capacity: usize) {
    let (mut tx, rx) = spmc::bounded(capacity);
    let other_rx = rx.clone();
    for value in 0..capacity {
        tx.try_send(value).unwrap();
    }
    assert_eq!(tx.try_reserve().unwrap_err(), TrySendError::Full(()));

    let (waker, wakes) = WakeCounter::new();
    {
        let mut wait = tx.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());

        drop(rx);
        assert_eq!(wakes.count(), 0);

        drop(other_rx);
        assert_eq!(wakes.count(), 1);
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    }
    assert_eq!(tx.try_send(1), Err(TrySendError::Disconnected(1)));
    assert_eq!(
        tx.try_reserve().unwrap_err(),
        TrySendError::Disconnected(())
    );
}

#[test]
fn sender_disconnected_receiver_drop_and_cancellation() {
    verify_receiver_drop_and_cancellation::<Bounded<1>>();
    verify_receiver_drop_and_cancellation::<Bounded<4>>();
    verify_receiver_drop_and_cancellation::<spmc::UnboundedSender<usize>>();
}

#[test]
fn bounded_disconnected_wakes_on_full_queue() {
    verify_bounded_full_queue(1);
    verify_bounded_full_queue(4);
}

#[test]
fn sender_disconnected_callbacks_run_outside_locks() {
    verify_callbacks_outside_locks::<Bounded<1>>();
    verify_callbacks_outside_locks::<Bounded<4>>();
    verify_callbacks_outside_locks::<spmc::UnboundedSender<usize>>();
}

#[test]
fn sender_disconnected_concurrent_drop_linearizes() {
    verify_concurrent_drop_linearizes::<Bounded<1>>();
    verify_concurrent_drop_linearizes::<Bounded<4>>();
    verify_concurrent_drop_linearizes::<spmc::UnboundedSender<usize>>();
}

#[cfg(panic = "unwind")]
#[test]
fn receiver_drop_wakes_disconnected_waiters_before_payload_destructor_panics() {
    struct PanicDrop;
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            panic!("payload destructor panicked");
        }
    }

    fn assert_wakes_before_panic<Rx>(wait: impl Future<Output = ()> + Unpin, rx: Rx) {
        let (waker, wakes) = WakeCounter::new();
        let mut wait = wait;
        assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
        assert!(catch_unwind(AssertUnwindSafe(|| drop(rx))).is_err());
        assert_eq!(wakes.count(), 1);
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    }

    let (mut tx, rx) = spmc::bounded(1);
    tx.try_send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);

    let (mut tx, rx) = spmc::bounded(4);
    tx.try_send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);

    let (mut tx, rx) = spmc::unbounded();
    tx.send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);
}

#[tokio::test]
#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
async fn select_loop_forwards_items_and_stops_when_last_receiver_drops() {
    for capacity in [1, 4] {
        let (mut upstream_tx, upstream_rx) = spmc::unbounded();
        let (mut tx, rx) = spmc::bounded(capacity);
        let other_rx = rx.clone();

        let forwarder = tokio::spawn(async move {
            let mut forwarded = 0usize;
            loop {
                let item = tokio::select! {
                    item = upstream_rx.recv() => match item {
                        Ok(item) => item,
                        Err(_) => break,
                    },
                    _ = tx.disconnected() => break,
                };
                if tx.send(item).await.is_err() {
                    break;
                }
                forwarded += 1;
            }
            forwarded
        });

        upstream_tx.send(1).unwrap();
        assert_eq!(rx.recv().await, Ok(1));
        drop(rx);

        // One receiver still remains, so forwarding continues until the last receiver drops.
        upstream_tx.send(2).unwrap();
        assert_eq!(other_rx.recv().await, Ok(2));

        // Upstream stays alive and idle; dropping the last receiver must wake `disconnected()`.
        drop(other_rx);
        assert_eq!(forwarder.await.unwrap(), 2);
        drop(upstream_tx);
    }

    let (mut upstream_tx, upstream_rx) = spmc::unbounded();
    let (mut tx, rx) = spmc::unbounded();
    let other_rx = rx.clone();

    let forwarder = tokio::spawn(async move {
        let mut forwarded = 0usize;
        loop {
            let item = tokio::select! {
                item = upstream_rx.recv() => match item {
                    Ok(item) => item,
                    Err(_) => break,
                },
                _ = tx.disconnected() => break,
            };
            if tx.send(item).is_err() {
                break;
            }
            forwarded += 1;
        }
        forwarded
    });

    upstream_tx.send(3).unwrap();
    assert_eq!(rx.recv().await, Ok(3));
    drop(rx);
    upstream_tx.send(4).unwrap();
    assert_eq!(other_rx.recv().await, Ok(4));
    drop(other_rx);
    assert_eq!(forwarder.await.unwrap(), 2);
    drop(upstream_tx);
}
