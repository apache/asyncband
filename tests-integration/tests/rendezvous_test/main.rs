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

use std::pin::pin;
use std::task::Poll;

use asyncband::rendezvous;
use asyncband::rendezvous::RecvError;
use asyncband::rendezvous::TryRecvError;
use tests_integration::WakeCounter;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;

mod callbacks;
mod cancellation;
mod concurrency;
mod disconnected;

#[test]
fn sender_first_handoff_wakes_sender_only_when_received() {
    let (tx, rx) = rendezvous::channel();
    let (send_waker, send_wakes) = WakeCounter::new();
    let mut send = pin!(tx.send(42));

    assert!(poll_with(send.as_mut(), &send_waker).is_pending());
    assert_eq!(send_wakes.count(), 0);

    assert_eq!(expect_ready(poll_once(pin!(rx.recv()))), Ok(42));
    assert_eq!(send_wakes.count(), 1);
    assert_eq!(expect_ready(poll_with(send.as_mut(), &send_waker)), Ok(()));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn receiver_first_handoff_requires_receiver_to_take_before_sender_completes() {
    let (tx, rx) = rendezvous::channel();
    let (recv_waker, recv_wakes) = WakeCounter::new();
    let (send_waker, send_wakes) = WakeCounter::new();

    let mut recv = pin!(rx.recv());
    assert!(poll_with(recv.as_mut(), &recv_waker).is_pending());

    let mut send = pin!(tx.send("handoff"));
    assert!(poll_with(send.as_mut(), &send_waker).is_pending());
    assert_eq!(recv_wakes.count(), 1);
    assert_eq!(send_wakes.count(), 0);

    // Re-polling the sender before the receiver runs remains pending and does not wake again.
    assert!(poll_with(send.as_mut(), &send_waker).is_pending());
    assert_eq!(recv_wakes.count(), 1);

    assert_eq!(
        expect_ready(poll_with(recv.as_mut(), &recv_waker)),
        Ok("handoff")
    );
    assert_eq!(send_wakes.count(), 1);
    assert_eq!(expect_ready(poll_with(send.as_mut(), &send_waker)), Ok(()));
}

#[test]
fn waiting_senders_hand_off_in_fifo_order() {
    let (tx, rx) = rendezvous::channel();
    let tx2 = tx.clone();
    let rx2 = rx.clone();

    let mut send_a = pin!(tx.send(1));
    let mut send_b = pin!(tx2.send(2));
    let mut send_c = pin!(tx.send(3));

    assert!(poll_once(send_a.as_mut()).is_pending());
    assert!(poll_once(send_b.as_mut()).is_pending());
    assert!(poll_once(send_c.as_mut()).is_pending());

    assert_eq!(rx.try_recv(), Ok(1));
    assert_eq!(expect_ready(poll_once(send_a.as_mut())), Ok(()));
    assert!(poll_once(send_b.as_mut()).is_pending());

    assert_eq!(expect_ready(poll_once(pin!(rx2.recv()))), Ok(2));
    assert_eq!(expect_ready(poll_once(send_b.as_mut())), Ok(()));

    assert_eq!(rx.try_recv(), Ok(3));
    assert_eq!(expect_ready(poll_once(send_c.as_mut())), Ok(()));
    assert_eq!(rx2.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn zero_sized_payloads_synchronize_normally() {
    let (tx, rx) = rendezvous::channel::<()>();
    let mut send = pin!(tx.send(()));
    assert!(poll_once(send.as_mut()).is_pending());
    assert_eq!(rx.try_recv(), Ok(()));
    assert_eq!(expect_ready(poll_once(send.as_mut())), Ok(()));
}

#[test]
fn clone_counts_control_disconnection_and_waking() {
    let (tx, rx) = rendezvous::channel::<usize>();
    let tx2 = tx.clone();
    let rx2 = rx.clone();

    assert!(!tx.is_disconnected());
    assert!(!rx.is_disconnected());

    drop(rx);
    assert!(!tx.is_disconnected());
    assert!(!tx2.is_disconnected());

    drop(tx);
    assert!(!rx2.is_disconnected());
    assert_eq!(rx2.try_recv(), Err(TryRecvError::Empty));

    let (recv_waker, recv_wakes) = WakeCounter::new();
    let mut recv = pin!(rx2.recv());
    assert!(poll_with(recv.as_mut(), &recv_waker).is_pending());

    drop(tx2);
    assert!(rx2.is_disconnected());
    assert_eq!(recv_wakes.count(), 1);
    assert_eq!(
        expect_ready(poll_with(recv.as_mut(), &recv_waker)),
        Err(RecvError::Disconnected)
    );
    assert_eq!(rx2.try_recv(), Err(TryRecvError::Disconnected));
}

#[test]
fn dropping_last_receiver_returns_unsent_values_but_preserves_delivered_sends() {
    let (tx, rx) = rendezvous::channel();
    let (delivered_waker, delivered_wakes) = WakeCounter::new();
    let (waiting_waker, waiting_wakes) = WakeCounter::new();

    let mut delivered_send = pin!(tx.send(10));
    let mut waiting_send = pin!(tx.send(20));

    assert!(poll_with(delivered_send.as_mut(), &delivered_waker).is_pending());
    assert!(poll_with(waiting_send.as_mut(), &waiting_waker).is_pending());

    // Deliver the first value, then drop the only receiver before either send polls again.
    assert_eq!(rx.try_recv(), Ok(10));
    assert_eq!(delivered_wakes.count(), 1);
    assert_eq!(waiting_wakes.count(), 0);

    drop(rx);
    assert!(tx.is_disconnected());
    assert_eq!(delivered_wakes.count(), 1);
    assert_eq!(waiting_wakes.count(), 1);

    assert_eq!(
        expect_ready(poll_with(delivered_send.as_mut(), &delivered_waker)),
        Ok(())
    );
    let err = expect_ready(poll_with(waiting_send.as_mut(), &waiting_waker)).unwrap_err();
    assert_eq!(*err.as_inner(), 20);
    assert_eq!(err.into_inner(), 20);

    // Subsequent sends immediately fail and return their value.
    let err = expect_ready(poll_once(pin!(tx.send(30)))).unwrap_err();
    assert_eq!(err.into_inner(), 30);
}

#[test]
fn unpolled_send_does_not_register_or_wake_receiver() {
    let (tx, rx) = rendezvous::channel();
    let (recv_waker, recv_wakes) = WakeCounter::new();
    let mut recv = pin!(rx.recv());
    assert!(poll_with(recv.as_mut(), &recv_waker).is_pending());

    let send = tx.send(99);
    assert_eq!(recv_wakes.count(), 0);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    drop(send);
    assert_eq!(recv_wakes.count(), 0);
}

#[test]
#[should_panic(expected = "rendezvous send polled after completion")]
fn polling_send_after_completion_panics() {
    let (tx, rx) = rendezvous::channel();
    drop(rx);
    let mut send = pin!(tx.send(1));
    assert!(matches!(poll_once(send.as_mut()), Poll::Ready(Err(_))));
    let _ = poll_once(send.as_mut());
}

#[test]
#[should_panic(expected = "rendezvous recv polled after completion")]
fn polling_recv_after_completion_panics() {
    let (tx, rx) = rendezvous::channel::<i32>();
    drop(tx);
    let mut recv = pin!(rx.recv());
    assert_eq!(
        poll_once(recv.as_mut()),
        Poll::Ready(Err(RecvError::Disconnected))
    );
    let _ = poll_once(recv.as_mut());
}
