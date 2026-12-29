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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::rendezvous;
use asyncband::rendezvous::TryRecvError;
use tests_integration::WakeCounter;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;

struct CountDrop(Arc<AtomicUsize>);

impl Drop for CountDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn cancelling_waiting_send_withdraws_and_drops_payload() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = rendezvous::channel();

    let (recv_waker, recv_wakes) = WakeCounter::new();
    let mut recv = pin!(rx.recv());
    assert!(poll_with(recv.as_mut(), &recv_waker).is_pending());

    {
        let mut send = pin!(tx.send(CountDrop(drops.clone())));
        assert!(poll_once(send.as_mut()).is_pending());
        assert_eq!(recv_wakes.count(), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
    }
    // Dropping the pending send drops its payload without delivering it.
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    assert_eq!(rx.try_recv().err(), Some(TryRecvError::Empty));

    // Woken receiver sees no waiting sender and re-registers cleanly.
    assert!(poll_with(recv.as_mut(), &recv_waker).is_pending());
    let mut next_send = pin!(tx.send(CountDrop(drops.clone())));
    assert!(poll_once(next_send.as_mut()).is_pending());
    assert_eq!(recv_wakes.count(), 2);

    let received = expect_ready(poll_with(recv.as_mut(), &recv_waker)).unwrap();
    expect_ready(poll_once(next_send.as_mut())).unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    drop(received);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn cancelling_send_after_delivery_preserves_received_value() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = rendezvous::channel();

    let received = {
        let mut send = pin!(tx.send(CountDrop(drops.clone())));
        assert!(poll_once(send.as_mut()).is_pending());
        rx.try_recv().unwrap()
        // `send` drops here without polling again after delivery.
    };
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(received);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[test]
fn cancelling_notified_recv_forwards_wakeup_and_loses_no_value() {
    let (tx, rx) = rendezvous::channel();
    let (waker1, wakes1) = WakeCounter::new();
    let (waker2, wakes2) = WakeCounter::new();
    let (waker3, wakes3) = WakeCounter::new();

    let mut recv1 = rx.recv();
    let mut recv2 = rx.recv();
    let mut recv3 = rx.recv();

    assert!(poll_with(Pin::new(&mut recv1), &waker1).is_pending());
    assert!(poll_with(Pin::new(&mut recv2), &waker2).is_pending());
    assert!(poll_with(Pin::new(&mut recv3), &waker3).is_pending());

    let mut send = pin!(tx.send(77));
    assert!(poll_once(send.as_mut()).is_pending());
    assert_eq!(wakes1.count(), 1);
    assert_eq!(wakes2.count(), 0);
    assert_eq!(wakes3.count(), 0);

    // Dropping the notified receiver forwards the wakeup to the second waiting receiver.
    drop(recv1);
    assert_eq!(wakes2.count(), 1);
    assert_eq!(wakes3.count(), 0);

    // Dropping the second notified receiver forwards the wakeup to the third.
    drop(recv2);
    assert_eq!(wakes3.count(), 1);

    assert_eq!(
        expect_ready(poll_with(Pin::new(&mut recv3), &waker3)),
        Ok(77)
    );
    assert_eq!(expect_ready(poll_once(send.as_mut())), Ok(()));
}

#[test]
fn cancelling_unnotified_recv_releases_waker_without_waking_others() {
    let (tx, rx) = rendezvous::channel::<usize>();
    let (waker1, wakes1) = WakeCounter::new();
    let (waker2, wakes2) = WakeCounter::new();
    let baseline1 = Arc::strong_count(&wakes1);

    let mut recv2 = pin!(rx.recv());
    {
        let mut recv1 = pin!(rx.recv());
        assert!(poll_with(recv1.as_mut(), &waker1).is_pending());
        assert!(poll_with(recv2.as_mut(), &waker2).is_pending());
    }
    assert_eq!(Arc::strong_count(&wakes1), baseline1);
    assert_eq!(wakes1.count(), 0);
    assert_eq!(wakes2.count(), 0);

    let mut send = pin!(tx.send(5));
    assert!(poll_once(send.as_mut()).is_pending());
    assert_eq!(wakes1.count(), 0);
    assert_eq!(wakes2.count(), 1);
    assert_eq!(expect_ready(poll_with(recv2.as_mut(), &waker2)), Ok(5));
    assert_eq!(expect_ready(poll_once(send.as_mut())), Ok(()));
}

#[test]
fn repolling_with_new_waker_updates_waiter_and_releases_old_waker() {
    let (tx, rx) = rendezvous::channel();

    // Update a pending send's waker.
    let (old_send_waker, old_send_wakes) = WakeCounter::new();
    let (new_send_waker, new_send_wakes) = WakeCounter::new();
    let old_send_baseline = Arc::strong_count(&old_send_wakes);
    let mut send = pin!(tx.send(1));
    assert!(poll_with(send.as_mut(), &old_send_waker).is_pending());
    assert!(poll_with(send.as_mut(), &new_send_waker).is_pending());
    assert_eq!(Arc::strong_count(&old_send_wakes), old_send_baseline);

    assert_eq!(rx.try_recv(), Ok(1));
    assert_eq!(old_send_wakes.count(), 0);
    assert_eq!(new_send_wakes.count(), 1);
    assert_eq!(
        expect_ready(poll_with(send.as_mut(), &new_send_waker)),
        Ok(())
    );

    // Update a pending recv's waker.
    let (old_recv_waker, old_recv_wakes) = WakeCounter::new();
    let (new_recv_waker, new_recv_wakes) = WakeCounter::new();
    let old_recv_baseline = Arc::strong_count(&old_recv_wakes);
    let mut recv = pin!(rx.recv());
    assert!(poll_with(recv.as_mut(), &old_recv_waker).is_pending());
    assert!(poll_with(recv.as_mut(), &new_recv_waker).is_pending());
    assert_eq!(Arc::strong_count(&old_recv_wakes), old_recv_baseline);

    let mut send2 = pin!(tx.send(2));
    assert!(poll_once(send2.as_mut()).is_pending());
    assert_eq!(old_recv_wakes.count(), 0);
    assert_eq!(new_recv_wakes.count(), 1);
    assert_eq!(
        expect_ready(poll_with(recv.as_mut(), &new_recv_waker)),
        Ok(2)
    );
    assert_eq!(expect_ready(poll_once(send2.as_mut())), Ok(()));
}
