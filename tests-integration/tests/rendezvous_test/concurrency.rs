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
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;

use asyncband::blocking::FutureExt as _;
use asyncband::rendezvous;
use asyncband::rendezvous::RecvError;
use tests_integration::poll_once;

#[test]
fn concurrent_mpmc_handoff_delivers_every_value_once() {
    let producers = if cfg!(miri) { 2 } else { 4 };
    let consumers = if cfg!(miri) { 2 } else { 4 };
    let per_producer = if cfg!(miri) { 16usize } else { 500usize };
    let total = producers * per_producer;
    let expected_sum: usize = (0..total).sum();

    let (tx, rx) = rendezvous::channel();
    let start = Barrier::new(producers + consumers);
    let received_count = AtomicUsize::new(0);
    let received_sum = AtomicUsize::new(0);

    thread::scope(|scope| {
        for producer_idx in 0..producers {
            let tx = tx.clone();
            let start = &start;
            scope.spawn(move || {
                start.wait();
                let base = producer_idx * per_producer;
                for value in base..base + per_producer {
                    tx.send(value).block_on().unwrap();
                }
            });
        }
        drop(tx);

        for _ in 0..consumers {
            let rx = rx.clone();
            let start = &start;
            let received_count = &received_count;
            let received_sum = &received_sum;
            scope.spawn(move || {
                start.wait();
                while let Ok(value) = rx.recv().block_on() {
                    received_count.fetch_add(1, Ordering::Relaxed);
                    received_sum.fetch_add(value, Ordering::Relaxed);
                }
            });
        }
        drop(rx);
    });

    assert_eq!(received_count.load(Ordering::Relaxed), total);
    assert_eq!(received_sum.load(Ordering::Relaxed), expected_sum);
}

#[test]
fn concurrent_send_cancel_and_recv_never_duplicates_or_leaks() {
    struct TrackDrop(Arc<AtomicUsize>);
    impl Drop for TrackDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let rounds = if cfg!(miri) { 16 } else { 300 };
    for _ in 0..rounds {
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = rendezvous::channel();
        let start = Barrier::new(2);

        let received = thread::scope(|scope| {
            let start = &start;
            let rx_ref = &rx;
            let receiver = scope.spawn(move || {
                start.wait();
                rx_ref.try_recv().ok()
            });

            let mut send = tx.send(TrackDrop(drops.clone()));
            assert!(poll_once(Pin::new(&mut send)).is_pending());
            start.wait();
            drop(send);

            receiver.join().unwrap()
        });

        let expected_drops_before = if received.is_some() { 0 } else { 1 };
        assert_eq!(drops.load(Ordering::Relaxed), expected_drops_before);
        drop(received);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
async fn multi_task_handoff_and_recv_cancellation_lose_no_messages() {
    let producers = 4usize;
    let consumers = 4usize;
    let per_producer = 1_000usize;
    let total = producers * per_producer;
    let expected_sum: usize = (0..total).sum();

    let (tx, rx) = rendezvous::channel();
    let received_count = Arc::new(AtomicUsize::new(0));
    let received_sum = Arc::new(AtomicUsize::new(0));

    let mut producer_handles = Vec::with_capacity(producers);
    for producer_idx in 0..producers {
        let tx = tx.clone();
        producer_handles.push(tokio::spawn(async move {
            let base = producer_idx * per_producer;
            for value in base..base + per_producer {
                tx.send(value).await.unwrap();
            }
        }));
    }
    drop(tx);

    let mut consumer_handles = Vec::with_capacity(consumers);
    for _ in 0..consumers {
        let rx = rx.clone();
        let received_count = received_count.clone();
        let received_sum = received_sum.clone();
        consumer_handles.push(tokio::spawn(async move {
            loop {
                // Race `recv` against a yielding branch to constantly drop pending `recv` futures
                // and verify that cancellation never discards a value.
                tokio::select! {
                    biased;
                    _ = tokio::task::yield_now() => {}
                    result = rx.recv() => match result {
                        Ok(value) => {
                            received_count.fetch_add(1, Ordering::Relaxed);
                            received_sum.fetch_add(value, Ordering::Relaxed);
                        }
                        Err(RecvError::Disconnected) => break,
                    }
                }
            }
        }));
    }
    drop(rx);

    for handle in producer_handles {
        handle.await.unwrap();
    }
    for handle in consumer_handles {
        handle.await.unwrap();
    }

    assert_eq!(received_count.load(Ordering::Relaxed), total);
    assert_eq!(received_sum.load(Ordering::Relaxed), expected_sum);
}
