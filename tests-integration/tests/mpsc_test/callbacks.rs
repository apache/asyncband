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

use std::array;
use std::future::Future;
use std::mem;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use asyncband::mpsc;
use asyncband::mpsc::TryRecvError;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

struct HoldSender<S> {
    #[expect(
        dead_code,
        reason = "retains the sender inside the waker to form an ownership cycle"
    )]
    sender: S,
}

// This waker must own the sender so its final drop can break the tested reference cycle.
#[expect(
    clippy::manual_noop_waker,
    reason = "waker must own HoldSender to test cycle release on drop"
)]
impl<S: Send + Sync> Wake for HoldSender<S> {
    fn wake(self: Arc<Self>) {}
}

#[test]
fn bounded_receiver_drop_releases_registered_waker() {
    let (tx, mut rx) = mpsc::bounded::<()>(1);
    let holder = Arc::new(HoldSender { sender: tx });
    let retained = Arc::downgrade(&holder);
    let waker = Waker::from(holder);
    let mut recv = rx.recv();
    assert!(
        Pin::new(&mut recv)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    mem::forget(recv);
    drop(waker);
    assert!(retained.upgrade().is_some());
    drop(rx);
    assert!(retained.upgrade().is_none());
}

#[test]
fn unbounded_receiver_drop_releases_registered_waker() {
    let (tx, mut rx) = mpsc::unbounded::<()>();
    let holder = Arc::new(HoldSender { sender: tx });
    let retained = Arc::downgrade(&holder);
    let waker = Waker::from(holder);
    let mut recv = rx.recv();
    assert!(
        Pin::new(&mut recv)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    mem::forget(recv);
    drop(waker);
    assert!(retained.upgrade().is_some());
    drop(rx);
    assert!(retained.upgrade().is_none());
}

#[test]
fn cancelled_recv_releases_waker_and_avoids_spurious_wake() {
    assert_completes_without_deadlock(|| {
        // Bounded: dropping a pending `recv()` releases an owning waker while `rx` stays alive.
        let (tx, mut rx) = mpsc::bounded::<()>(1);
        let holder = Arc::new(HoldSender { sender: tx });
        let retained = Arc::downgrade(&holder);
        let waker = Waker::from(holder);
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
            drop(waker);
            assert!(retained.upgrade().is_some());
        }
        assert!(retained.upgrade().is_none());
        assert!(rx.is_disconnected());
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));

        // Bounded: cancelling drops the waker outside the control lock and prevents spurious wakes.
        let (tx, mut rx) = mpsc::bounded(1);
        let reenter = waker_on_drop({
            let tx = tx.clone();
            move || {
                tx.try_send(7).unwrap();
                // Polling `reserve` on a now-full channel enters the control lock, deadlocking if
                // cancelling the receiver still held that lock.
                assert!(poll_once(pin!(tx.reserve())).is_pending());
            }
        });
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &reenter).is_pending());
            drop(reenter);
        }
        assert_eq!(rx.try_recv(), Ok(7));

        let (waker, wakes) = WakeCounter::new();
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
        }
        tx.try_send(8).unwrap();
        assert_eq!(wakes.count(), 0);
        assert_eq!(rx.try_recv(), Ok(8));

        // Unbounded: dropping a pending `recv()` releases an owning waker while `rx` stays alive.
        let (tx, mut rx) = mpsc::unbounded::<()>();
        let holder = Arc::new(HoldSender { sender: tx });
        let retained = Arc::downgrade(&holder);
        let waker = Waker::from(holder);
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
            drop(waker);
            assert!(retained.upgrade().is_some());
        }
        assert!(retained.upgrade().is_none());
        assert!(rx.is_disconnected());
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));

        // Unbounded: cancelling drops the waker outside the state lock and prevents spurious wakes.
        let (tx, mut rx) = mpsc::unbounded();
        let reenter = waker_on_drop({
            let tx = tx.clone();
            move || tx.send(7).unwrap()
        });
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &reenter).is_pending());
            drop(reenter);
        }
        assert_eq!(rx.try_recv(), Ok(7));

        let (waker, wakes) = WakeCounter::new();
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
        }
        tx.send(8).unwrap();
        assert_eq!(wakes.count(), 0);
        assert_eq!(rx.try_recv(), Ok(8));
    });
}

#[test]
fn wake_callbacks_can_send_into_the_same_channel() {
    assert_completes_without_deadlock(|| {
        let (tx, mut rx) = mpsc::bounded(2);
        let waker = waker_on_wake({
            let tx = tx.clone();
            move || {
                tx.try_send(2).unwrap();
                // Polling `reserve` on a now-full channel enters the control lock, deadlocking if
                // waking the receiver still held that lock.
                assert!(poll_once(pin!(tx.reserve())).is_pending());
            }
        });
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
            tx.try_send(1).unwrap();
            assert_eq!(poll_once(recv.as_mut()), Poll::Ready(Ok(1)));
        }
        assert_eq!(rx.try_recv(), Ok(2));

        let (tx, mut rx) = mpsc::unbounded();
        let waker = waker_on_wake({
            let tx = tx.clone();
            move || tx.send(2).unwrap()
        });
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
            tx.send(1).unwrap();
            assert_eq!(poll_once(recv.as_mut()), Poll::Ready(Ok(1)));
        }
        assert_eq!(rx.try_recv(), Ok(2));
    });
}

#[test]
fn bounded_waiter_waker_replacement_and_cancellation_can_reenter() {
    assert_completes_without_deadlock(|| {
        for replace in [false, true] {
            let (tx, mut rx) = mpsc::bounded(1);
            tx.try_send(0).unwrap();
            let drops = Arc::new(AtomicUsize::new(0));
            let waker = waker_on_drop({
                let tx = tx.clone();
                let drops = drops.clone();
                move || {
                    // Polling `reserve` on a full channel enters the control lock to register and
                    // cancel a waiter, deadlocking if waker destruction ran under that lock.
                    assert!(poll_once(pin!(tx.reserve())).is_pending());
                    drops.fetch_add(1, Ordering::Relaxed);
                }
            });
            let mut send = Box::pin(tx.send(1));
            assert!(poll_with(send.as_mut(), &waker).is_pending());
            drop(waker);
            assert_eq!(drops.load(Ordering::Relaxed), 0);
            if replace {
                assert!(poll_once(send.as_mut()).is_pending());
                assert_eq!(drops.load(Ordering::Relaxed), 1);
            }
            drop(send);
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            assert_eq!(rx.try_recv(), Ok(0));
            tx.try_send(2).unwrap();
            assert_eq!(rx.try_recv(), Ok(2));
        }
    });
}

#[test]
fn bounded_receiver_waker_replacement_can_send() {
    assert_completes_without_deadlock(|| {
        let (tx, mut rx) = mpsc::bounded(1);
        let waker = waker_on_drop(move || tx.try_send(7).unwrap());
        {
            let mut recv = pin!(rx.recv());
            assert!(poll_with(recv.as_mut(), &waker).is_pending());
            drop(waker);
            let (waker, wakes) = WakeCounter::new();
            let poll = poll_with(recv.as_mut(), &waker);
            if poll.is_pending() {
                assert!(wakes.count() > 0);
                assert_eq!(poll_with(recv.as_mut(), &waker), Poll::Ready(Ok(7)));
            } else {
                assert_eq!(poll, Poll::Ready(Ok(7)));
            }
        }
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    });
}

#[test]
fn unbounded_replaced_and_disconnected_wakers_can_send() {
    assert_completes_without_deadlock(|| {
        for disconnected in [false, true] {
            let (tx, mut rx) = mpsc::unbounded();
            let drops = Arc::new(AtomicUsize::new(0));
            let waker = waker_on_drop({
                let drops = drops.clone();
                move || {
                    assert_eq!(tx.send(7).is_err(), disconnected);
                    drops.fetch_add(1, Ordering::Relaxed);
                }
            });
            if disconnected {
                let mut recv = rx.recv();
                assert!(
                    Pin::new(&mut recv)
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                mem::forget(recv);
                drop(waker);
                drop(rx);
            } else {
                {
                    let mut recv = pin!(rx.recv());
                    assert!(poll_with(recv.as_mut(), &waker).is_pending());
                    drop(waker);
                    // Replacing the waker can enqueue a message during this poll. Either immediate
                    // completion or a notified Pending is valid, but the message must not be lost.
                    let (waker, counter) = WakeCounter::new();
                    let poll = poll_with(recv.as_mut(), &waker);
                    if poll.is_pending() {
                        assert!(counter.count() > 0);
                        assert_eq!(poll_with(recv.as_mut(), &waker), Poll::Ready(Ok(7)));
                    } else {
                        assert_eq!(poll, Poll::Ready(Ok(7)));
                    }
                }
                assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
            }
            assert_eq!(drops.load(Ordering::Relaxed), 1);
        }
    });
}

#[test]
fn unbounded_disconnect_drops_partial_and_queued_batches_outside_lock() {
    struct Value(Option<Arc<dyn Fn() + Send + Sync>>);
    impl Drop for Value {
        fn drop(&mut self) {
            if let Some(callback) = &self.0 {
                callback();
            }
        }
    }

    assert_completes_without_deadlock(|| {
        let (tx, mut rx) = mpsc::unbounded();
        let drops = Arc::new(AtomicUsize::new(0));
        let callback: Arc<dyn Fn() + Send + Sync> = {
            let tx = tx.clone();
            let drops = drops.clone();
            Arc::new(move || {
                // This exercises both a live receiver and disconnection. The marker has no
                // callback, so dropping a rejected value cannot recursively send again.
                let _ = tx.send(Value(None));
                drops.fetch_add(1, Ordering::Relaxed);
            })
        };
        for _ in 0..8192 {
            assert!(tx.send(Value(Some(callback.clone()))).is_ok());
        }
        for _ in 0..17 {
            drop(rx.try_recv().unwrap());
        }
        drop(rx);
        assert_eq!(drops.load(Ordering::Relaxed), 8192);
    });
}

#[cfg(panic = "unwind")]
#[test]
fn bounded_disconnect_finishes_cleanup_when_a_value_destructor_panics() {
    struct Value {
        id: usize,
        drops: Arc<[AtomicUsize; 5]>,
        panic_on_drop: bool,
        #[expect(
            dead_code,
            reason = "retains a sender clone to test cycle cleanup during unwind"
        )]
        sender: Option<mpsc::BoundedSender<Value>>,
    }
    impl Drop for Value {
        fn drop(&mut self) {
            self.drops[self.id].fetch_add(1, Ordering::Relaxed);
            assert!(!self.panic_on_drop, "payload destructor panicked");
        }
    }

    let (tx, rx) = mpsc::bounded(3);
    let drops = Arc::new(array::from_fn(|_| AtomicUsize::new(0)));
    for id in 0..3 {
        assert!(
            tx.try_send(Value {
                id,
                drops: drops.clone(),
                panic_on_drop: id == 0,
                sender: Some(tx.clone()),
            })
            .is_ok()
        );
    }
    let notifications = [WakeCounter::new(), WakeCounter::new()];
    let mut sends = (3..5)
        .map(|id| {
            Box::pin(tx.send(Value {
                id,
                drops: drops.clone(),
                panic_on_drop: false,
                sender: None,
            }))
        })
        .collect::<Vec<_>>();
    for (send, (waker, _)) in sends.iter_mut().zip(&notifications) {
        assert!(poll_with(send.as_mut(), waker).is_pending());
    }
    assert!(catch_unwind(AssertUnwindSafe(|| drop(rx))).is_err());
    for (_, wakes) in &notifications {
        assert_eq!(wakes.count(), 1);
    }
    for count in &drops[..3] {
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }
    for (id, send) in (3..5).zip(&mut sends) {
        assert_eq!(drops[id].load(Ordering::Relaxed), 0);
        let error = match expect_ready(poll_once(send.as_mut())) {
            Err(error) => error,
            Ok(()) => panic!("the receiver is disconnected"),
        };
        assert_eq!(error.into_inner().id, id);
        assert_eq!(drops[id].load(Ordering::Relaxed), 1);
    }
}
