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
use std::hint::black_box;
use std::hint::spin_loop;
use std::pin::pin;
use std::sync::mpsc::TryRecvError;

use asyncband::mpmc;
use asyncband::spmc;
use benchmarks::harness::Bencher;
use benchmarks::harness::Runner;
use benchmarks::implementations;
use benchmarks::poll::bench_context;
use benchmarks::poll::poll_pending;
use benchmarks::poll::poll_pinned_ready;
use benchmarks::poll::poll_ready;
use benchmarks::runtime::BATCH_MESSAGES;
use benchmarks::runtime::BOUNDED_CAPACITY;
use benchmarks::runtime::WORKERS;
use benchmarks::runtime::expected_checksum;
use benchmarks::runtime::multi_thread;
use benchmarks::runtime::run_queue_batch;

const SUSTAINED_MESSAGES: usize = 128 * BATCH_MESSAGES;
const LARGE_CAPACITY: usize = 4096;

trait BoundedPeer {
    type Tx: Send + 'static;
    type Rx: Send + Sync + Clone + 'static;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx);

    /// False means full. Losing all receivers before the last send is a benchmark failure.
    fn try_send(tx: &mut Self::Tx, value: usize) -> bool;

    fn try_recv(rx: &Self::Rx) -> Result<usize, TryRecvError>;

    fn send(tx: &mut Self::Tx, value: usize) -> impl Future<Output = ()> + Send;

    fn recv(rx: &Self::Rx) -> impl Future<Output = Option<usize>> + Send;
}

async fn send_range<M: BoundedPeer>(mut tx: M::Tx, start: usize, end: usize) {
    for value in start..end {
        M::send(&mut tx, value).await;
    }
}

async fn drain_recv<M: BoundedPeer>(rx: M::Rx) -> (usize, usize) {
    let mut count = 0;
    let mut sum = 0usize;
    while let Some(value) = M::recv(&rx).await {
        count += 1;
        sum = sum.wrapping_add(value);
    }
    (count, sum)
}

macro_rules! try_ops {
    ($channel:ident, $closed:ident) => {
        #[inline]
        fn try_send(tx: &mut Self::Tx, value: usize) -> bool {
            match tx.try_send(value) {
                Ok(()) => true,
                Err($channel::TrySendError::Full(_)) => false,
                Err($channel::TrySendError::$closed(_)) => panic!("all receivers dropped"),
            }
        }

        #[inline]
        fn try_recv(rx: &Self::Rx) -> Result<usize, TryRecvError> {
            rx.try_recv().map_err(|err| match err {
                $channel::TryRecvError::Empty => TryRecvError::Empty,
                $channel::TryRecvError::$closed => TryRecvError::Disconnected,
            })
        }
    };
}

trait UnboundedPeer {
    type UnboundedTx: Send + 'static;
    type UnboundedRx: Send + Sync + Clone + 'static;

    fn unbounded() -> (Self::UnboundedTx, Self::UnboundedRx);

    fn send_range_unbounded(
        tx: Self::UnboundedTx,
        start: usize,
        end: usize,
    ) -> impl Future<Output = ()> + Send + 'static;

    fn drain_recv_unbounded(
        rx: Self::UnboundedRx,
    ) -> impl Future<Output = (usize, usize)> + Send + 'static;
}

trait MpmcPeer: UnboundedPeer
where
    Self::UnboundedTx: Clone + Sync,
{
    fn send_unbounded(tx: &Self::UnboundedTx, value: usize);

    fn recv_unbounded(rx: &Self::UnboundedRx) -> impl Future<Output = usize> + Send;
}

struct AsyncbandMpmc;

impl BoundedPeer for AsyncbandMpmc {
    type Tx = mpmc::BoundedSender<usize>;
    type Rx = mpmc::BoundedReceiver<usize>;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx) {
        mpmc::bounded(capacity)
    }

    try_ops!(mpmc, Disconnected);

    async fn send(tx: &mut Self::Tx, value: usize) {
        tx.send(value).await.unwrap();
    }

    async fn recv(rx: &Self::Rx) -> Option<usize> {
        rx.recv().await.ok()
    }
}

impl UnboundedPeer for AsyncbandMpmc {
    type UnboundedTx = asyncband::mpmc::UnboundedSender<usize>;
    type UnboundedRx = asyncband::mpmc::UnboundedReceiver<usize>;

    fn unbounded() -> (Self::UnboundedTx, Self::UnboundedRx) {
        asyncband::mpmc::unbounded()
    }

    async fn send_range_unbounded(tx: Self::UnboundedTx, start: usize, end: usize) {
        for value in start..end {
            tx.send(value).unwrap();
        }
    }

    async fn drain_recv_unbounded(rx: Self::UnboundedRx) -> (usize, usize) {
        let mut count = 0usize;
        let mut sum = 0usize;
        while let Ok(value) = rx.recv().await {
            count += 1;
            sum = sum.wrapping_add(value);
        }
        (count, sum)
    }
}

impl MpmcPeer for AsyncbandMpmc {
    #[inline]
    fn send_unbounded(tx: &Self::UnboundedTx, value: usize) {
        tx.send(value).unwrap();
    }

    #[inline]
    async fn recv_unbounded(rx: &Self::UnboundedRx) -> usize {
        rx.recv().await.unwrap()
    }
}

struct AsyncbandSpmc;

impl BoundedPeer for AsyncbandSpmc {
    type Tx = spmc::BoundedSender<usize>;
    type Rx = spmc::BoundedReceiver<usize>;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx) {
        spmc::bounded(capacity)
    }

    try_ops!(spmc, Disconnected);

    async fn send(tx: &mut Self::Tx, value: usize) {
        tx.send(value).await.unwrap();
    }

    async fn recv(rx: &Self::Rx) -> Option<usize> {
        rx.recv().await.ok()
    }
}

impl UnboundedPeer for AsyncbandSpmc {
    type UnboundedTx = asyncband::spmc::UnboundedSender<usize>;
    type UnboundedRx = asyncband::spmc::UnboundedReceiver<usize>;

    fn unbounded() -> (Self::UnboundedTx, Self::UnboundedRx) {
        asyncband::spmc::unbounded()
    }

    async fn send_range_unbounded(mut tx: Self::UnboundedTx, start: usize, end: usize) {
        for value in start..end {
            tx.send(value).unwrap();
        }
    }

    async fn drain_recv_unbounded(rx: Self::UnboundedRx) -> (usize, usize) {
        let mut count = 0usize;
        let mut sum = 0usize;
        while let Ok(value) = rx.recv().await {
            count += 1;
            sum = sum.wrapping_add(value);
        }
        (count, sum)
    }
}

struct AsyncChannel;

impl BoundedPeer for AsyncChannel {
    type Tx = async_channel::Sender<usize>;
    type Rx = async_channel::Receiver<usize>;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx) {
        async_channel::bounded(capacity)
    }

    try_ops!(async_channel, Closed);

    async fn send(tx: &mut Self::Tx, value: usize) {
        tx.send(value).await.unwrap();
    }

    async fn recv(rx: &Self::Rx) -> Option<usize> {
        rx.recv().await.ok()
    }
}

impl UnboundedPeer for AsyncChannel {
    type UnboundedTx = async_channel::Sender<usize>;
    type UnboundedRx = async_channel::Receiver<usize>;

    fn unbounded() -> (Self::UnboundedTx, Self::UnboundedRx) {
        async_channel::unbounded()
    }

    async fn send_range_unbounded(tx: Self::UnboundedTx, start: usize, end: usize) {
        for value in start..end {
            tx.try_send(value).unwrap();
        }
    }

    async fn drain_recv_unbounded(rx: Self::UnboundedRx) -> (usize, usize) {
        drain_recv::<Self>(rx).await
    }
}

impl MpmcPeer for AsyncChannel {
    #[inline]
    fn send_unbounded(tx: &Self::UnboundedTx, value: usize) {
        tx.try_send(value).unwrap();
    }

    #[inline]
    async fn recv_unbounded(rx: &Self::UnboundedRx) -> usize {
        rx.recv().await.unwrap()
    }
}

struct Flume;

impl BoundedPeer for Flume {
    type Tx = flume::Sender<usize>;
    type Rx = flume::Receiver<usize>;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx) {
        flume::bounded(capacity)
    }

    try_ops!(flume, Disconnected);

    async fn send(tx: &mut Self::Tx, value: usize) {
        tx.send_async(value).await.unwrap();
    }

    async fn recv(rx: &Self::Rx) -> Option<usize> {
        rx.recv_async().await.ok()
    }
}

impl UnboundedPeer for Flume {
    type UnboundedTx = flume::Sender<usize>;
    type UnboundedRx = flume::Receiver<usize>;

    fn unbounded() -> (Self::UnboundedTx, Self::UnboundedRx) {
        flume::unbounded()
    }

    async fn send_range_unbounded(tx: Self::UnboundedTx, start: usize, end: usize) {
        for value in start..end {
            tx.send(value).unwrap();
        }
    }

    async fn drain_recv_unbounded(rx: Self::UnboundedRx) -> (usize, usize) {
        drain_recv::<Self>(rx).await
    }
}

impl MpmcPeer for Flume {
    #[inline]
    fn send_unbounded(tx: &Self::UnboundedTx, value: usize) {
        tx.send(value).unwrap();
    }

    #[inline]
    async fn recv_unbounded(rx: &Self::UnboundedRx) -> usize {
        rx.recv_async().await.unwrap()
    }
}

struct Crossfire;

impl BoundedPeer for Crossfire {
    type Tx = crossfire::MAsyncTx<crossfire::mpmc::Array<usize>>;
    type Rx = crossfire::MAsyncRx<crossfire::mpmc::Array<usize>>;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx) {
        crossfire::mpmc::bounded_async(capacity)
    }

    try_ops!(crossfire, Disconnected);

    async fn send(tx: &mut Self::Tx, value: usize) {
        tx.send(value).await.unwrap();
    }

    async fn recv(rx: &Self::Rx) -> Option<usize> {
        rx.recv().await.ok()
    }
}

struct Kanal;

impl BoundedPeer for Kanal {
    type Tx = kanal::AsyncSender<usize>;
    type Rx = kanal::AsyncReceiver<usize>;

    fn bounded(capacity: usize) -> (Self::Tx, Self::Rx) {
        kanal::bounded_async(capacity)
    }

    #[inline]
    fn try_send(tx: &mut Self::Tx, value: usize) -> bool {
        tx.try_send(value).unwrap()
    }

    #[inline]
    fn try_recv(rx: &Self::Rx) -> Result<usize, TryRecvError> {
        rx.try_recv()
            .map_err(|_| TryRecvError::Disconnected)?
            .ok_or(TryRecvError::Empty)
    }

    async fn send(tx: &mut Self::Tx, value: usize) {
        tx.send(value).await.unwrap();
    }

    async fn recv(rx: &Self::Rx) -> Option<usize> {
        rx.recv().await.ok()
    }
}

fn run_threads<M: BoundedPeer>(bencher: Bencher<'_>, senders: Vec<M::Tx>, rx: M::Rx) {
    enum Worker<S, R> {
        Send(S, usize),
        Recv(R),
    }

    let per_sender = bencher.rounds();
    let total = senders.len() * per_sender;
    let mut workers = Vec::new();
    for (index, tx) in senders.into_iter().enumerate() {
        workers.push(Worker::Send(tx, index * per_sender));
    }
    for receiver in [rx.clone(), rx.clone(), rx.clone(), rx] {
        workers.push(Worker::Recv(receiver));
    }

    // Each worker owns its endpoint. The last producer's drop ends all four receive
    // loops once they have drained the queue, without a shared counter per message.
    let results = bencher.bench_workers(workers.into_iter(), |worker| match worker {
        Worker::Send(mut tx, start) => {
            for value in start..start + per_sender {
                while !M::try_send(&mut tx, value) {
                    spin_loop();
                }
            }
            (0, 0)
        }
        Worker::Recv(rx) => {
            let mut count = 0;
            let mut sum = 0usize;
            loop {
                match M::try_recv(&rx) {
                    Ok(value) => {
                        count += 1;
                        sum = sum.wrapping_add(value);
                    }
                    Err(TryRecvError::Empty) => spin_loop(),
                    Err(TryRecvError::Disconnected) => break,
                }
            }
            (count, sum)
        }
    });

    let mut count = 0;
    let mut checksum = 0usize;
    for (received, sum) in results {
        count += received;
        checksum = checksum.wrapping_add(sum);
    }
    assert_eq!(count, total);
    assert_eq!(checksum, expected_checksum(total));
}

pub fn register(runner: &mut Runner) {
    runner.compare(
        "mpmc/bounded/try-roundtrip",
        25_000_000,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let (mut tx, rx) = M::bounded(BOUNDED_CAPACITY);
            bencher.bench_local(|| {
                assert!(M::try_send(&mut tx, black_box(1usize)));
                M::try_recv(&rx).unwrap()
            });
        }),
    );

    runner.local("mpmc/bounded/ready-roundtrip", 18_000_000, |bencher| {
        let (tx, rx) = mpmc::bounded(BOUNDED_CAPACITY);
        let mut cx = bench_context();
        bencher.bench_local(|| {
            poll_ready(tx.send(black_box(1usize)), &mut cx).unwrap();
            poll_ready(rx.recv(), &mut cx).unwrap()
        });
    });

    runner.compare(
        "mpmc/bounded/backpressure-handoff",
        8_500_000,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let (mut tx, rx) = M::bounded(1);
            assert!(M::try_send(&mut tx, 0usize));
            let mut cx = bench_context();
            bencher.bench_local(|| {
                let mut send = pin!(M::send(&mut tx, black_box(1usize)));
                poll_pending(send.as_mut(), &mut cx);
                let drained = M::try_recv(&rx).unwrap();
                poll_pinned_ready(send.as_mut(), &mut cx);
                drained
            });
        }),
    );

    runner.local("mpmc/bounded/wake-receiver", 10_000_000, |bencher| {
        let (tx, rx) = mpmc::bounded(BOUNDED_CAPACITY);
        let mut cx = bench_context();
        bencher.bench_local(|| {
            let mut recv = pin!(rx.recv());
            poll_pending(recv.as_mut(), &mut cx);
            tx.try_send(black_box(1usize)).unwrap();
            poll_pinned_ready(recv.as_mut(), &mut cx).unwrap()
        });
    });

    runner.local("mpmc/bounded/reserve-handoff", 7_500_000, |bencher| {
        let (tx, rx) = mpmc::bounded(BOUNDED_CAPACITY);
        for value in 0..BOUNDED_CAPACITY {
            tx.try_send(value).unwrap();
        }
        let mut cx = bench_context();
        bencher.bench_local(|| {
            let mut reserve = pin!(tx.reserve());
            poll_pending(reserve.as_mut(), &mut cx);
            let drained = rx.try_recv().unwrap();
            let permit = poll_pinned_ready(reserve.as_mut(), &mut cx).unwrap();
            permit.send(black_box(1usize)).unwrap();
            drained
        });
    });

    runner.compare(
        "mpmc/unbounded/wake-receiver",
        10_000_000,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let (tx, rx) = M::unbounded();
            let mut cx = bench_context();
            bencher.bench_local(|| {
                let mut recv = pin!(M::recv_unbounded(&rx));
                poll_pending(recv.as_mut(), &mut cx);
                M::send_unbounded(&tx, black_box(1usize));
                poll_pinned_ready(recv.as_mut(), &mut cx)
            });
        }),
    );

    runner.compare(
        "mpmc/bounded/tasks-1p1c-cap64",
        850,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let runtime = multi_thread(WORKERS);
            bencher.bench_local(|| {
                let (tx, rx) = M::bounded(BOUNDED_CAPACITY);
                run_queue_batch(
                    &runtime,
                    BATCH_MESSAGES,
                    vec![tx],
                    vec![rx],
                    send_range::<M>,
                    drain_recv::<M>,
                );
            });
        }),
    );

    runner.compare(
        "mpmc/bounded/tasks-4p4c-cap1",
        140,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let runtime = multi_thread(WORKERS);
            bencher.bench_local(|| {
                let (tx, rx) = M::bounded(1);
                let senders = vec![tx.clone(), tx.clone(), tx.clone(), tx];
                let receivers = vec![rx.clone(), rx.clone(), rx.clone(), rx];
                run_queue_batch(
                    &runtime,
                    BATCH_MESSAGES,
                    senders,
                    receivers,
                    send_range::<M>,
                    drain_recv::<M>,
                );
            });
        }),
    );

    for (name, rounds, capacity, messages) in [
        (
            "mpmc/bounded/tasks-4p4c-cap64",
            220,
            BOUNDED_CAPACITY,
            BATCH_MESSAGES,
        ),
        (
            "mpmc/bounded/sustained-4p4c-cap64",
            3,
            BOUNDED_CAPACITY,
            SUSTAINED_MESSAGES,
        ),
        (
            "mpmc/bounded/sustained-4p4c-cap4096",
            4,
            LARGE_CAPACITY,
            SUSTAINED_MESSAGES,
        ),
    ] {
        runner.compare(
            name,
            rounds,
            implementations!(
                [AsyncbandMpmc, AsyncChannel, Flume, Crossfire, Kanal],
                |M, bencher| {
                    let runtime = multi_thread(WORKERS);
                    bencher.bench_local(|| {
                        let (tx, rx) = M::bounded(capacity);
                        run_queue_batch(
                            &runtime,
                            messages,
                            vec![tx.clone(), tx.clone(), tx.clone(), tx],
                            vec![rx.clone(), rx.clone(), rx.clone(), rx],
                            send_range::<M>,
                            drain_recv::<M>,
                        );
                    });
                }
            ),
        );
    }

    runner.compare(
        "mpmc/bounded/threads-4p4c-cap4096",
        2_000_000,
        implementations!(
            [AsyncbandMpmc, AsyncChannel, Flume, Crossfire, Kanal],
            |M, bencher| {
                let (tx, rx) = M::bounded(LARGE_CAPACITY);
                run_threads::<M>(bencher, vec![tx.clone(), tx.clone(), tx.clone(), tx], rx);
            }
        ),
    );

    runner.compare(
        "mpmc/unbounded/tasks-1p1c",
        1_400,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let runtime = multi_thread(WORKERS);
            bencher.bench_local(|| {
                let (tx, rx) = M::unbounded();
                run_queue_batch(
                    &runtime,
                    BATCH_MESSAGES,
                    vec![tx],
                    vec![rx],
                    M::send_range_unbounded,
                    M::drain_recv_unbounded,
                );
            });
        }),
    );

    runner.compare(
        "mpmc/unbounded/tasks-4p4c",
        320,
        implementations!([AsyncbandMpmc, AsyncChannel, Flume], |M, bencher| {
            let runtime = multi_thread(WORKERS);
            bencher.bench_local(|| {
                let (tx, rx) = M::unbounded();
                let senders = vec![tx.clone(), tx.clone(), tx.clone(), tx];
                let receivers = vec![rx.clone(), rx.clone(), rx.clone(), rx];
                run_queue_batch(
                    &runtime,
                    BATCH_MESSAGES,
                    senders,
                    receivers,
                    M::send_range_unbounded,
                    M::drain_recv_unbounded,
                );
            });
        }),
    );

    runner.compare(
        "spmc/bounded/try-roundtrip",
        28_000_000,
        implementations!(
            [AsyncbandSpmc, AsyncbandMpmc, AsyncChannel, Flume],
            |M, bencher| {
                let (mut tx, rx) = M::bounded(BOUNDED_CAPACITY);
                bencher.bench_local(|| {
                    assert!(M::try_send(&mut tx, black_box(1usize)));
                    M::try_recv(&rx).unwrap()
                });
            }
        ),
    );

    runner.local("spmc/bounded/ready-roundtrip", 25_000_000, |bencher| {
        let (mut tx, rx) = spmc::bounded(BOUNDED_CAPACITY);
        let mut cx = bench_context();
        bencher.bench_local(|| {
            poll_ready(tx.send(black_box(1usize)), &mut cx).unwrap();
            poll_ready(rx.recv(), &mut cx).unwrap()
        });
    });

    for (name, rounds, capacity, messages) in [
        (
            "spmc/bounded/tasks-1p4c-cap64",
            350,
            BOUNDED_CAPACITY,
            BATCH_MESSAGES,
        ),
        (
            "spmc/bounded/sustained-1p4c-cap64",
            4,
            BOUNDED_CAPACITY,
            SUSTAINED_MESSAGES,
        ),
        (
            "spmc/bounded/sustained-1p4c-cap4096",
            4,
            LARGE_CAPACITY,
            SUSTAINED_MESSAGES,
        ),
    ] {
        runner.compare(
            name,
            rounds,
            implementations!(
                [
                    AsyncbandSpmc,
                    AsyncbandMpmc,
                    AsyncChannel,
                    Flume,
                    Crossfire,
                    Kanal
                ],
                |M, bencher| {
                    let runtime = multi_thread(WORKERS);
                    bencher.bench_local(|| {
                        let (tx, rx) = M::bounded(capacity);
                        run_queue_batch(
                            &runtime,
                            messages,
                            vec![tx],
                            vec![rx.clone(), rx.clone(), rx.clone(), rx],
                            send_range::<M>,
                            drain_recv::<M>,
                        );
                    });
                }
            ),
        );
    }

    runner.compare(
        "spmc/bounded/threads-1p4c-cap4096",
        1_600_000,
        implementations!(
            [
                AsyncbandSpmc,
                AsyncbandMpmc,
                AsyncChannel,
                Flume,
                Crossfire,
                Kanal
            ],
            |M, bencher| {
                let (tx, rx) = M::bounded(LARGE_CAPACITY);
                run_threads::<M>(bencher, vec![tx], rx);
            }
        ),
    );

    runner.compare(
        "spmc/unbounded/tasks-1p4c",
        380,
        implementations!(
            [AsyncbandSpmc, AsyncbandMpmc, AsyncChannel, Flume],
            |M, bencher| {
                let runtime = multi_thread(WORKERS);
                bencher.bench_local(|| {
                    let (tx, rx) = M::unbounded();
                    let receivers = vec![rx.clone(), rx.clone(), rx.clone(), rx];
                    run_queue_batch(
                        &runtime,
                        BATCH_MESSAGES,
                        vec![tx],
                        receivers,
                        M::send_range_unbounded,
                        M::drain_recv_unbounded,
                    );
                });
            }
        ),
    );
}
