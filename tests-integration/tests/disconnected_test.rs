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
use std::future::IntoFuture;
use std::mem;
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

use asyncband::completion;
use asyncband::mpmc;
use asyncband::mpsc;
use asyncband::oneshot;
use asyncband::spmc;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

trait Endpoint: Send + Sync + 'static {
    type Peer: Send + 'static;

    fn pair() -> (Self, Self::Peer)
    where
        Self: Sized;
    fn is_disconnected(&self) -> bool;
    fn disconnected(&self) -> impl Future<Output = ()> + Unpin;
    fn clone_peer(_peer: &Self::Peer) -> Option<Self::Peer> {
        None
    }
    fn assert_reentry_disconnected(&self) {}
    fn assert_send_fails(self);
}

macro_rules! impl_endpoint {
    ($tx:ty, $rx:ty, $pair:expr, $clone:expr, |$s:ident| $fail:expr $(, |$r:ident| $reentry:expr)?) => {
        impl Endpoint for $tx {
            type Peer = $rx;
            fn pair() -> (Self, Self::Peer) {
                $pair
            }
            fn is_disconnected(&self) -> bool {
                Self::is_disconnected(self)
            }
            fn disconnected(&self) -> impl Future<Output = ()> + Unpin {
                Self::disconnected(self)
            }
            fn clone_peer(peer: &Self::Peer) -> Option<Self::Peer> {
                $clone(peer)
            }
            $(
                fn assert_reentry_disconnected(&self) {
                    let $r = self;
                    $reentry
                }
            )?
            fn assert_send_fails(self) {
                let mut $s = self;
                let _ = &mut $s;
                $fail
            }
        }
    };
}

impl_endpoint!(
    mpsc::BoundedSender<usize>,
    mpsc::BoundedReceiver<usize>,
    mpsc::bounded(1),
    |_| None,
    |s| assert_eq!(s.try_send(1), Err(mpsc::TrySendError::Disconnected(1))),
    |s| assert_eq!(s.try_send(1), Err(mpsc::TrySendError::Disconnected(1)))
);
impl_endpoint!(
    mpsc::UnboundedSender<usize>,
    mpsc::UnboundedReceiver<usize>,
    mpsc::unbounded(),
    |_| None,
    |s| assert_eq!(s.send(1).unwrap_err().into_inner(), 1)
);
impl_endpoint!(
    mpmc::BoundedSender<usize>,
    mpmc::BoundedReceiver<usize>,
    mpmc::bounded(1),
    |p: &mpmc::BoundedReceiver<usize>| Some(p.clone()),
    |s| assert_eq!(s.try_send(1), Err(mpmc::TrySendError::Disconnected(1)))
);
impl_endpoint!(
    mpmc::UnboundedSender<usize>,
    mpmc::UnboundedReceiver<usize>,
    mpmc::unbounded(),
    |p: &mpmc::UnboundedReceiver<usize>| Some(p.clone()),
    |s| assert_eq!(s.send(1).unwrap_err().into_inner(), 1)
);
impl_endpoint!(
    spmc::BoundedSender<usize>,
    spmc::BoundedReceiver<usize>,
    spmc::bounded(1),
    |p: &spmc::BoundedReceiver<usize>| Some(p.clone()),
    |s| assert_eq!(s.try_send(1), Err(spmc::TrySendError::Disconnected(1)))
);
impl_endpoint!(
    spmc::UnboundedSender<usize>,
    spmc::UnboundedReceiver<usize>,
    spmc::unbounded(),
    |p: &spmc::UnboundedReceiver<usize>| Some(p.clone()),
    |s| assert_eq!(s.send(1).unwrap_err().into_inner(), 1)
);
impl_endpoint!(
    oneshot::Sender<usize>,
    oneshot::Receiver<usize>,
    oneshot::channel(),
    |_| None,
    |s| assert_eq!(s.send(1).unwrap_err().into_inner(), 1)
);
impl_endpoint!(
    completion::Completer<usize>,
    completion::Completion<usize>,
    completion::new(),
    |p: &completion::Completion<usize>| Some(p.clone()),
    |s| assert_eq!(s.complete(1), Err(1))
);

fn verify_endpoint<E: Endpoint>() {
    // 1. Already disconnected completes immediately and stays ready.
    let (sender, peer) = E::pair();
    drop(peer);
    assert!(sender.is_disconnected());
    assert_eq!(poll_once(pin!(sender.disconnected())), Poll::Ready(()));
    assert_eq!(poll_once(pin!(sender.disconnected())), Poll::Ready(()));
    sender.assert_send_fails();

    // 2. Multi-waiter wake, non-last peer drop, cancellation, waker replacement, and re-poll.
    let (sender, peer) = E::pair();
    let extra = E::clone_peer(&peer);
    let (cancelled_waker, cancelled_wakes) = WakeCounter::new();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (replacement_waker, replacement_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let cancelled_baseline = Arc::strong_count(&cancelled_wakes);
    {
        let mut cancelled = sender.disconnected();
        let mut wait_a = sender.disconnected();
        let mut wait_b = sender.disconnected();
        assert!(poll_with(Pin::new(&mut cancelled), &cancelled_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_a), &first_waker).is_pending());
        assert!(poll_with(Pin::new(&mut wait_b), &second_waker).is_pending());

        if let Some(extra) = extra {
            drop(extra);
            assert_eq!(first_wakes.count() + second_wakes.count(), 0);
            assert!(!sender.is_disconnected());
        }

        drop(cancelled);
        assert_eq!(Arc::strong_count(&cancelled_wakes), cancelled_baseline);
        let first_baseline = Arc::strong_count(&first_wakes);
        assert!(poll_with(Pin::new(&mut wait_a), &replacement_waker).is_pending());
        assert_eq!(Arc::strong_count(&first_wakes), first_baseline - 1);

        drop(peer);
        assert_eq!(cancelled_wakes.count() + first_wakes.count(), 0);
        assert_eq!(replacement_wakes.count(), 1);
        assert_eq!(second_wakes.count(), 1);
        assert!(sender.is_disconnected());
        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_a)), Poll::Ready(()));
        assert_eq!(poll_once(Pin::new(&mut wait_b)), Poll::Ready(()));
    }
    sender.assert_send_fails();

    // 3. Wake, replaced-waker drop, and cancelled-waker drop callbacks run outside internal locks.
    assert_completes_without_deadlock(|| {
        let (sender, peer) = E::pair();
        let sender = Arc::new(sender);
        let wakes = Arc::new(AtomicUsize::new(0));
        let waker = waker_on_wake({
            let sender = sender.clone();
            let wakes = wakes.clone();
            move || {
                assert!(sender.is_disconnected());
                assert_eq!(poll_once(pin!(sender.disconnected())), Poll::Ready(()));
                sender.assert_reentry_disconnected();
                wakes.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut wait = sender.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
        drop(peer);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));

        let (sender, peer) = E::pair();
        let old_waker = waker_on_drop(move || drop(peer));
        let mut wait = sender.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &old_waker).is_pending());
        drop(old_waker);
        let (replacement, replacement_wakes) = WakeCounter::new();
        assert!(poll_with(Pin::new(&mut wait), &replacement).is_pending());
        assert_eq!(replacement_wakes.count(), 1);
        assert!(sender.is_disconnected());
        assert_eq!(poll_once(Pin::new(&mut wait)), Poll::Ready(()));

        let (sender, peer) = E::pair();
        let cancelled_waker = waker_on_drop(move || drop(peer));
        let mut wait = sender.disconnected();
        assert!(poll_with(Pin::new(&mut wait), &cancelled_waker).is_pending());
        drop(cancelled_waker);
        drop(wait);
        assert!(sender.is_disconnected());
    });

    // 4. Concurrent peer drop and `disconnected()` polling linearize without lost wakeups.
    for _ in 0..if cfg!(miri) { 16 } else { 200 } {
        let (sender, peer) = E::pair();
        let start = Barrier::new(2);
        let (waker, wakes) = WakeCounter::new();
        let mut wait = sender.disconnected();
        let poll = thread::scope(|scope| {
            let (start, sender_ref) = (&start, &sender);
            let dropper = scope.spawn(move || {
                start.wait();
                drop(peer);
                assert!(sender_ref.is_disconnected());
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
        assert!(sender.is_disconnected());
        drop(wait);
        sender.assert_send_fails();
    }
}

#[test]
fn sender_disconnected_contracts() {
    verify_endpoint::<mpsc::BoundedSender<usize>>();
    verify_endpoint::<mpsc::UnboundedSender<usize>>();
    verify_endpoint::<mpmc::BoundedSender<usize>>();
    verify_endpoint::<mpmc::UnboundedSender<usize>>();
    verify_endpoint::<spmc::BoundedSender<usize>>();
    verify_endpoint::<spmc::UnboundedSender<usize>>();
    verify_endpoint::<oneshot::Sender<usize>>();
    verify_endpoint::<completion::Completer<usize>>();
}

#[test]
fn oneshot_polled_recv_drop_wakes_and_cancel_keeps_endpoints_live() {
    let (tx, rx) = oneshot::channel();
    let (waker, _) = WakeCounter::new();
    let mut wait = tx.disconnected();
    assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
    drop(wait);
    tx.send(7).unwrap();
    assert_eq!(rx.try_recv(), Ok(7));

    let (completer, completion) = completion::new();
    let mut wait = completer.disconnected();
    assert!(poll_with(Pin::new(&mut wait), &waker).is_pending());
    drop(wait);
    completer.complete(9).unwrap();
    assert_eq!(completion.get(), Some(Ok(&9)));

    let (completer, completion) = completion::new();
    let (leaked_waker, leaked_wakes) = WakeCounter::new();
    let leaked_baseline = Arc::strong_count(&leaked_wakes);
    let mut wait = completer.disconnected();
    assert!(poll_with(Pin::new(&mut wait), &leaked_waker).is_pending());
    mem::forget(wait);
    completer.complete(11).unwrap();
    assert_eq!(Arc::strong_count(&leaked_wakes), leaked_baseline);
    assert_eq!(completion.get(), Some(Ok(&11)));
    drop(completion);
    assert_eq!(leaked_wakes.count(), 0);

    for _ in 0..if cfg!(miri) { 16 } else { 200 } {
        let (tx, rx) = oneshot::channel::<usize>();
        let mut rx = rx.into_future();
        assert!(poll_once(Pin::new(&mut rx)).is_pending());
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
        assert_eq!(tx.send(1).unwrap_err().into_inner(), 1);
    }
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

    let (tx, rx) = mpmc::bounded(1);
    tx.try_send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);

    let (tx, rx) = mpmc::unbounded();
    tx.send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);

    let (mut tx, rx) = spmc::bounded(1);
    tx.try_send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);

    let (mut tx, rx) = spmc::unbounded();
    tx.send(PanicDrop).unwrap();
    assert_wakes_before_panic(tx.disconnected(), rx);
}
