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
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;

use asyncband::mpsc;
use asyncband::mpsc::TrySendError;
use tests_integration::WakeCounter;
use tests_integration::expect_ready;
use tests_integration::poll_with;

#[test]
fn close_returns_queued_values_and_rejects_further_sends() {
    let (tx, rx) = mpsc::bounded(3);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();

    let recovered = rx.close();
    assert_eq!(recovered, vec![1, 2]);
    assert!(tx.is_disconnected());
    assert!(matches!(tx.try_send(3), Err(TrySendError::Disconnected(3))));
    assert!(matches!(
        tx.try_reserve(),
        Err(TrySendError::Disconnected(()))
    ));
}

#[test]
fn close_wakes_pending_sends_and_reservations() {
    let (tx, rx) = mpsc::bounded(1);
    tx.try_send(0).unwrap();
    let (waker, wakes) = WakeCounter::new();
    let mut send = pin!(tx.send(1));
    let mut reserve = pin!(tx.reserve());
    assert!(poll_with(send.as_mut(), &waker).is_pending());
    assert!(poll_with(reserve.as_mut(), &waker).is_pending());

    let recovered = rx.close();
    assert_eq!(recovered, vec![0]);
    assert_eq!(wakes.count(), 2);

    let error = expect_ready(poll_with(send.as_mut(), &waker)).unwrap_err();
    assert_eq!(error.into_inner(), 1);
    assert!(expect_ready(poll_with(reserve.as_mut(), &waker)).is_err());
}

#[test]
fn permit_acquired_before_close_returns_its_value() {
    let (tx, rx) = mpsc::bounded(1);
    let permit = tx.try_reserve().unwrap();

    let recovered = rx.close();
    assert!(recovered.is_empty());
    let error = permit.send(7).unwrap_err();
    assert_eq!(error.into_inner(), 7);
}

#[test]
fn close_moves_values_without_dropping_them() {
    struct Tracked(Arc<AtomicUsize>);

    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let dropped = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::bounded(2);
    tx.try_send(Tracked(dropped.clone())).unwrap();

    let recovered = rx.close();
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
    assert_eq!(recovered.len(), 1);
    drop(recovered);
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
}

#[test]
fn close_of_empty_channel_returns_no_values() {
    let (tx, rx) = mpsc::bounded::<u8>(1);
    let recovered = rx.close();
    assert!(recovered.is_empty());
    assert!(tx.is_disconnected());
}

#[test]
fn close_racing_with_permit_send_recovers_each_value_once() {
    let rounds = if cfg!(miri) { 16 } else { 256 };
    for round in 0..rounds {
        let (tx, rx) = mpsc::bounded(2);
        let permit = tx.try_reserve().unwrap();
        let barrier = Barrier::new(2);
        let recovered = thread::scope(|scope| {
            let barrier = &barrier;
            let sender = scope.spawn(move || {
                barrier.wait();
                permit.send(round).err().map(|error| error.into_inner())
            });
            barrier.wait();
            let mut recovered = rx.close();
            if let Some(value) = sender.join().unwrap() {
                recovered.push(value);
            }
            recovered
        });
        assert_eq!(recovered, vec![round]);
    }
}

#[test]
fn close_wakes_pending_disconnected_waits() {
    let (tx, rx) = mpsc::bounded::<u8>(1);
    let (waker, wakes) = WakeCounter::new();
    let mut disconnected = pin!(tx.disconnected());
    assert!(poll_with(disconnected.as_mut(), &waker).is_pending());

    assert!(rx.close().is_empty());
    assert!(wakes.count() > 0);
    expect_ready(poll_with(disconnected.as_mut(), &waker));
    assert!(tx.is_disconnected());
}
