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

use asyncband::mpsc;
use asyncband::mpsc::RecvError;
use asyncband::mpsc::SendError;
use asyncband::mpsc::TrySendError;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

trait MpscSender: Clone + Send + Sync + 'static {
    type Receiver: Send + 'static;

    fn pair() -> (Self, Self::Receiver);
    fn is_disconnected(&self) -> bool;
    fn disconnected(&self) -> impl Future<Output = ()> + Unpin + Send;
    fn send_async(&self, value: usize)
    -> impl Future<Output = Result<(), SendError<usize>>> + Send;
    async fn recv_async(rx: &mut Self::Receiver) -> Result<usize, RecvError>;
    fn send_now(&self, value: usize) -> Result<(), usize>;
    fn recv_now(rx: &mut Self::Receiver) -> Option<usize>;
}

impl MpscSender for mpsc::BoundedSender<usize> {
    type Receiver = mpsc::BoundedReceiver<usize>;

    fn pair() -> (Self, Self::Receiver) {
        mpsc::bounded(1)
    }

    fn is_disconnected(&self) -> bool {
        Self::is_disconnected(self)
    }

    fn disconnected(&self) -> impl Future<Output = ()> + Unpin + Send {
        Self::disconnected(self)
    }

    async fn send_async(&self, value: usize) -> Result<(), SendError<usize>> {
        self.send(value).await
    }

    async fn recv_async(rx: &mut Self::Receiver) -> Result<usize, RecvError> {
        rx.recv().await
    }

    fn send_now(&self, value: usize) -> Result<(), usize> {
        self.try_send(value).map_err(|err| match err {
            TrySendError::Full(value) | TrySendError::Disconnected(value) => value,
        })
    }

    fn recv_now(rx: &mut Self::Receiver) -> Option<usize> {
        rx.try_recv().ok()
    }
}

impl MpscSender for mpsc::UnboundedSender<usize> {
    type Receiver = mpsc::UnboundedReceiver<usize>;

    fn pair() -> (Self, Self::Receiver) {
        mpsc::unbounded()
    }

    fn is_disconnected(&self) -> bool {
        Self::is_disconnected(self)
    }

    fn disconnected(&self) -> impl Future<Output = ()> + Unpin + Send {
        Self::disconnected(self)
    }

    async fn send_async(&self, value: usize) -> Result<(), SendError<usize>> {
        self.send(value)
    }

    async fn recv_async(rx: &mut Self::Receiver) -> Result<usize, RecvError> {
        rx.recv().await
    }

    fn send_now(&self, value: usize) -> Result<(), usize> {
        self.send(value).map_err(|err| err.into_inner())
    }

    fn recv_now(rx: &mut Self::Receiver) -> Option<usize> {
        rx.try_recv().ok()
    }
}

fn verify_receiver_drop_and_cancellation<S: MpscSender>() {
    // 1. Already disconnected completes immediately and remains ready on re-poll.
    let (tx, rx) = S::pair();
    drop(rx);
    assert!(tx.is_disconnected());
    let mut wait = tx.disconnected();
    assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    assert_eq!(poll_once(pin!(tx.disconnected())), Poll::Ready(()));
    assert_eq!(tx.send_now(1), Err(1));

    // 2. Dropping an unpolled wait does not alter channel state.
    let (tx, mut rx) = S::pair();
    drop(tx.disconnected());
    tx.send_now(10).unwrap();
    assert_eq!(S::recv_now(&mut rx), Some(10));

    // 3. Cancellation and waker replacement release only their own waker without affecting other
    //    waiters or channel usability; receiver drop wakes every remaining waiter across clones.
    let other = tx.clone();
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (replacement_waker, replacement_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let (dropped_after_close_waker, dropped_after_close_wakes) = WakeCounter::new();
    let cancelled_baseline = Arc::strong_count(&cancelled_wakes);
    {
        let mut cancelled = tx.disconnected();
        let mut wait_a = tx.disconnected();
        let mut wait_b = other.disconnected();
        let mut wait_c = other.disconnected();
        assert!(poll_with(Pin::new(&mut cancelled), &cancelled_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_a), &first_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_b), &second_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_c), &dropped_after_close_waker).is_pending());

        drop(cancelled);
        assert_eq!(Arc::strong_count(&cancelled_wakes), cancelled_baseline);

        // Cancelling a disconnect wait leaves the live channel usable.
        tx.send_now(20).unwrap();
        assert_eq!(S::recv_now(&mut rx), Some(20));

        let first_baseline = Arc::strong_count(&first_wakes);
        assert!(poll_with(Pin::new(&mut wait_a), &replacement_waker).is_pending());
        assert_eq!(Arc::strong_count(&first_wakes), first_baseline - 1);

        drop(rx);
        assert_eq!(cancelled_wakes.count() + first_wakes.count(), 0);
        assert_eq!(replacement_wakes.count(), 1);
        assert_eq!(second_wakes.count(), 1);
        assert_eq!(dropped_after_close_wakes.count(), 1);
        assert!(tx.is_disconnected());
        assert!(other.is_disconnected());

        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_b)), Poll::Ready(()));
        // Dropping a registered wait after close without polling again must succeed cleanly.
        drop(wait_c);
    }
    assert_eq!(tx.send_now(30), Err(30));
}

fn verify_callbacks_outside_locks<S: MpscSender>() {
    assert_completes_without_deadlock(|| {
        // Wake callback can reenter channel inspection, disconnected wait, and send paths.
        let (tx, rx) = S::pair();
        let tx = Arc::new(tx);
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = waker_on_wake({
            let tx = tx.clone();
            let wakes = wakes.clone();
            move || {
                assert!(tx.is_disconnected());
                assert_eq!(poll_once(pin!(tx.disconnected())), Poll::Ready(()));
                assert_eq!(tx.send_now(1), Err(1));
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

fn verify_concurrent_drop_linearizes<S: MpscSender>() {
    for _ in 0..if cfg!(miri) { 16 } else { 200 } {
        let (tx, rx) = S::pair();
        let start = Barrier::new(2);
        let (waker, wakes) = WakeCounter::new();
        let mut wait = tx.disconnected();
        let poll = thread::scope(|scope| {
            let (start, tx_ref) = (&start, &tx);
            let dropper = scope.spawn(move || {
                start.wait();
                drop(rx);
                assert!(tx_ref.is_disconnected());
            });
            start.wait();
            let poll = poll_with(Pin::new(&mut wait), &waker);
            dropper.join().unwrap();
            poll
        });
        if poll.is_pending() {
            assert!(wakes.count() > 0);
            assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
        }
        assert!(tx.is_disconnected());
        drop(wait);
        assert_eq!(tx.send_now(1), Err(1));
    }
}

#[test]
fn sender_disconnected_receiver_drop_and_cancellation() {
    verify_receiver_drop_and_cancellation::<mpsc::BoundedSender<usize>>();
    verify_receiver_drop_and_cancellation::<mpsc::UnboundedSender<usize>>();
}

#[test]
fn bounded_disconnected_wakes_with_held_permit_and_full_queue() {
    let (tx, rx) = mpsc::bounded(1);
    let permit = tx.try_reserve().unwrap();
    let (waker, wakes) = WakeCounter::new();
    let mut wait = tx.disconnected();
    assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());

    drop(rx);
    assert_eq!(wakes.count(), 1);
    assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));
    assert_eq!(permit.send(1).unwrap_err().into_inner(), 1);
    assert_eq!(tx.try_send(2), Err(TrySendError::Disconnected(2)));
    assert!(matches!(
        tx.try_reserve(),
        Err(TrySendError::Disconnected(()))
    ));
}

#[test]
fn sender_disconnected_callbacks_run_outside_locks() {
    verify_callbacks_outside_locks::<mpsc::BoundedSender<usize>>();
    verify_callbacks_outside_locks::<mpsc::UnboundedSender<usize>>();
}

#[test]
fn sender_disconnected_concurrent_drop_linearizes() {
    verify_concurrent_drop_linearizes::<mpsc::BoundedSender<usize>>();
    verify_concurrent_drop_linearizes::<mpsc::UnboundedSender<usize>>();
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

    let (tx, rx) = mpsc::bounded(1);
    tx.try_send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);

    let (tx, rx) = mpsc::unbounded();
    tx.send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);
}

async fn verify_select_forwarding<S: MpscSender>((tx, mut rx): (S, S::Receiver), items: &[usize]) {
    let (upstream_tx, mut upstream_rx) = mpsc::unbounded();

    let forwarder = tokio::spawn(async move {
        let mut forwarded = 0usize;
        loop {
            tokio::select! {
                item = upstream_rx.recv() => {
                    let Ok(item) = item else { break };
                    if tx.send_async(item).await.is_err() {
                        break;
                    }
                    forwarded += 1;
                }
                _ = tx.disconnected() => break,
            }
        }
        forwarded
    });

    for &item in items {
        upstream_tx.send(item).unwrap();
    }
    for &item in items {
        assert_eq!(S::recv_async(&mut rx).await, Ok(item));
    }

    // Upstream stays alive and idle; dropping the downstream receiver must wake `disconnected()`.
    drop(rx);
    assert_eq!(forwarder.await.unwrap(), items.len());
    drop(upstream_tx);
}

#[tokio::test]
#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
async fn select_loop_forwards_items_and_stops_when_receiver_drops() {
    verify_select_forwarding(mpsc::bounded(2), &[1, 2]).await;
    verify_select_forwarding(mpsc::unbounded(), &[3]).await;
}
