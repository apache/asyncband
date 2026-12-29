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

#[cfg(panic = "unwind")]
use std::panic::AssertUnwindSafe;
#[cfg(panic = "unwind")]
use std::panic::catch_unwind;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::rendezvous;
use asyncband::rendezvous::TryRecvError;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tests_integration::waker_on_wake;

#[test]
fn replacing_a_send_waker_allows_its_destructor_to_receive() {
    assert_completes_without_deadlock(|| {
        let (tx, rx) = rendezvous::channel();
        let reentrant = rx.clone();
        let first = waker_on_drop(move || assert_eq!(reentrant.try_recv(), Ok(1)));
        let (second, second_wakes) = WakeCounter::new();
        let mut send = pin!(tx.send(1));

        assert!(poll_with(send.as_mut(), &first).is_pending());
        drop(first);
        // Replacing the stored waker drops `first` outside the lock, which calls `try_recv` and
        // wakes `second`.
        assert!(poll_with(send.as_mut(), &second).is_pending());
        assert_eq!(second_wakes.count(), 1);
        assert_eq!(expect_ready(poll_with(send.as_mut(), &second)), Ok(()));
    });
}

#[test]
fn replacing_a_recv_waker_allows_its_destructor_to_disconnect() {
    assert_completes_without_deadlock(|| {
        let (tx, rx) = rendezvous::channel::<i32>();
        let first = waker_on_drop(move || drop(tx));
        let (second, second_wakes) = WakeCounter::new();
        let mut recv = pin!(rx.recv());

        assert!(poll_with(recv.as_mut(), &first).is_pending());
        drop(first);
        assert!(poll_with(recv.as_mut(), &second).is_pending());
        assert_eq!(second_wakes.count(), 1);
        assert_eq!(
            expect_ready(poll_with(recv.as_mut(), &second)),
            Err(rendezvous::RecvError::Disconnected)
        );
    });
}

#[test]
fn wake_callbacks_run_outside_locks_on_handoff() {
    assert_completes_without_deadlock(|| {
        let (tx, rx) = rendezvous::channel();
        let received = Arc::new(AtomicUsize::new(0));

        // Receiver's wake callback immediately takes the value via `try_recv`.
        let recv_waker = waker_on_wake({
            let rx = rx.clone();
            let received = received.clone();
            move || {
                received.store(rx.try_recv().unwrap(), Ordering::Relaxed);
            }
        });
        let mut recv = pin!(rx.recv());
        assert!(poll_with(recv.as_mut(), &recv_waker).is_pending());

        // Sender's wake callback reenters `tx.is_disconnected()` and `rx.try_recv()`.
        let send_waker_ran = Arc::new(AtomicUsize::new(0));
        let send_waker = waker_on_wake({
            let tx = tx.clone();
            let rx = rx.clone();
            let send_waker_ran = send_waker_ran.clone();
            move || {
                assert!(!tx.is_disconnected());
                assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
                send_waker_ran.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut send = pin!(tx.send(55));
        assert!(poll_with(send.as_mut(), &send_waker).is_pending());
        assert_eq!(received.load(Ordering::Relaxed), 55);
        assert_eq!(send_waker_ran.load(Ordering::Relaxed), 1);
        assert_eq!(expect_ready(poll_with(send.as_mut(), &send_waker)), Ok(()));
    });
}

#[test]
fn cancelling_send_drops_payload_and_waker_outside_lock() {
    assert_completes_without_deadlock(|| {
        struct ReentrantDrop(Option<rendezvous::Receiver<Self>>);
        impl Drop for ReentrantDrop {
            fn drop(&mut self) {
                if let Some(rx) = self.0.take() {
                    assert_eq!(rx.try_recv().err(), Some(TryRecvError::Empty));
                }
            }
        }

        let (tx, rx) = rendezvous::channel();
        let waker = waker_on_drop({
            let tx = tx.clone();
            move || assert!(!tx.is_disconnected())
        });
        {
            let mut send = pin!(tx.send(ReentrantDrop(Some(rx.clone()))));
            assert!(poll_with(send.as_mut(), &waker).is_pending());
            drop(waker);
        }
        assert!(!tx.is_disconnected());
    });
}

#[cfg(panic = "unwind")]
#[test]
fn panicking_payload_drop_does_not_poison_channel_or_drop_on_receiver_close() {
    struct PanicDrop(bool);
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            if self.0 {
                panic!("payload drop panicked");
            }
        }
    }

    // Cancelling a pending send whose payload panics on drop leaves the channel usable.
    let (tx, rx) = rendezvous::channel();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut send = pin!(tx.send(PanicDrop(true)));
        assert!(poll_once(send.as_mut()).is_pending());
    }));
    assert!(result.is_err());

    let mut send = pin!(tx.send(PanicDrop(false)));
    assert!(poll_once(send.as_mut()).is_pending());
    let received = rx.try_recv().unwrap();
    expect_ready(poll_once(send.as_mut())).unwrap();
    drop(received);

    // Dropping the final receiver never drops payloads held by waiting sends.
    let (tx, rx) = rendezvous::channel();
    let mut send = pin!(tx.send(PanicDrop(true)));
    assert!(poll_once(send.as_mut()).is_pending());
    drop(rx);
    let mut returned = expect_ready(poll_once(send.as_mut()))
        .unwrap_err()
        .into_inner();
    returned.0 = false;
}
