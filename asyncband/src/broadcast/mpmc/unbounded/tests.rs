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

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Wake;
use std::task::Waker;
use std::thread;
#[cfg(not(miri))]
use std::time::Duration;

use super::*;
use crate::broadcast::mpmc::unbounded::queue::SEG_CAP;
use crate::test_support::WakeCounter;

#[test]
#[should_panic(expected = "broadcast channel version counter overflowed")]
fn send_panics_on_version_overflow() {
    let (tx, rx) = unbounded();
    drop(rx);
    tx.shared.set_tail(u64::MAX);
    tx.send(());
}

#[test]
fn concurrent_version_overflow_saturates_without_wrapping() {
    let (tx, initial_rx) = unbounded::<usize>();
    drop(initial_rx);
    tx.shared.set_tail(u64::MAX - 2);
    let mut rx = tx.subscribe();

    let workers: Vec<_> = (0..6)
        .map(|i| {
            let tx = tx.clone();
            thread::spawn(move || catch_unwind(AssertUnwindSafe(|| tx.send(i))).is_ok())
        })
        .collect();

    let succeeded = workers
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|&ok| ok)
        .count();
    assert_eq!(succeeded, 2);
    assert!(rx.try_recv().is_ok());
    assert!(rx.try_recv().is_ok());
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn overflow_drops_payload_outside_the_channel_lock() {
    for has_receiver in [false, true] {
        let (tx, rx) = unbounded();
        drop(rx);
        tx.shared.set_tail(u64::MAX);
        let _receiver = has_receiver.then(|| tx.subscribe());
        let tx_inspect = tx.clone();
        common::tests::assert_overflow_drops_unlocked(
            move || {
                tx_inspect
                    .shared
                    .is_unlocked_for_test()
                    .then(|| tx_inspect.retained_message_count())
            },
            |value| tx.send(value),
        );
    }
}

#[test]
fn partial_and_full_drain_reclaims_burst_segments_without_waiting_for_idle() {
    let (tx, mut rx) = unbounded();

    let burst = SEG_CAP * 8;
    for i in 0..burst {
        tx.send(i);
    }
    let peak_capacity = tx.shared.buffer_capacity();
    assert_eq!(peak_capacity, burst);

    // Draining half the segments reclaims retired prefix segments immediately even while the
    // backlog remains non-empty.
    let first_half = SEG_CAP * 4;
    for i in 0..first_half {
        assert_eq!(rx.try_recv().as_deref(), Ok(&i));
    }
    assert_eq!(tx.retained_message_count(), burst - first_half);
    assert!(tx.shared.buffer_capacity() <= peak_capacity * 3 / 4);

    // Draining the rest leaves at most the active tail segment and the next linked segment.
    for i in first_half..burst {
        assert_eq!(rx.try_recv().as_deref(), Ok(&i));
    }
    assert_eq!(tx.retained_message_count(), 0);
    assert!(tx.shared.buffer_capacity() <= 2 * SEG_CAP);
}

#[test]
fn multi_segment_bursts_bound_retained_segments_and_release_on_disconnect() {
    let (tx, mut rx) = unbounded();

    for round in 0..4 {
        let burst = (round * 2 * SEG_CAP)..((round + 1) * 2 * SEG_CAP);
        for i in burst.clone() {
            tx.send(i);
        }
        for i in burst {
            assert_eq!(rx.try_recv().as_deref(), Ok(&i));
        }
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        assert!(tx.shared.buffer_capacity() <= 2 * SEG_CAP);
    }

    // A subscription created exactly at a recycled boundary must join the original receiver.
    let mut late = tx.subscribe();
    tx.send(8 * SEG_CAP);
    assert_eq!(rx.try_recv().as_deref(), Ok(&(8 * SEG_CAP)));
    assert_eq!(late.try_recv().as_deref(), Ok(&(8 * SEG_CAP)));
    drop(late);

    // Disconnecting after an already-drained burst releases the tail segment immediately.
    drop(tx);
    assert!(rx.shared.buffer_capacity() <= SEG_CAP);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    assert_eq!(rx.shared.buffer_capacity(), 0);
}

#[test]
fn dropping_lagging_receiver_releases_segments_during_reentrant_payload_drops() {
    struct Message<'a> {
        index: usize,
        tx: Option<UnboundedSender<Self>>,
        capacities: &'a Mutex<Vec<usize>>,
    }

    impl Drop for Message<'_> {
        fn drop(&mut self) {
            let Some(tx) = &self.tx else {
                return;
            };
            let capacity = tx.shared.buffer_capacity();
            self.capacities.lock().unwrap().push(capacity);
            let mut sub = tx.subscribe();
            tx.send(Message {
                index: self.index,
                tx: None,
                capacities: self.capacities,
            });
            assert_eq!(sub.try_recv().unwrap().index, self.index);
            drop(sub);
        }
    }

    let capacities = Mutex::new(Vec::new());
    let (tx, rx) = unbounded();
    let burst = SEG_CAP * 2 + 8;
    let probes = [0, 8, SEG_CAP, SEG_CAP * 2, burst - 1];
    for index in 0..burst {
        tx.send(Message {
            index,
            tx: probes.contains(&index).then(|| tx.clone()),
            capacities: &capacities,
        });
    }
    drop(rx);

    let capacities = capacities.lock().unwrap();
    assert_eq!(capacities.len(), probes.len());
    let before_last = &capacities[..capacities.len() - 1];
    assert!(before_last.windows(2).any(|pair| pair[0] > pair[1]));
    assert_eq!(tx.shared.buffer_capacity(), 0);
    let fresh = tx.subscribe();
    assert_eq!(tx.retained_message_count(), 0);
    drop(fresh);
    assert_eq!(tx.shared.buffer_capacity(), 0);
}

#[test]
fn lagging_receiver_unwind_preserves_live_receiver_and_reclaimed_count() {
    #[derive(Debug)]
    struct Bomb {
        index: usize,
        panic: bool,
    }

    impl Drop for Bomb {
        fn drop(&mut self) {
            if self.panic {
                panic!("payload destructor unwind while another receiver stays live");
            }
        }
    }

    for (burst, fast_read) in [(20, 12), (SEG_CAP + 8, 12)] {
        let (tx, mut rx_fast) = unbounded();
        let rx_slow = tx.subscribe();
        for index in 0..burst {
            tx.send(Bomb {
                index,
                panic: index == fast_read - 1,
            });
        }
        for index in 0..fast_read {
            assert_eq!(rx_fast.try_recv().unwrap().index, index);
        }

        // `rx_slow` panics on the last exclusive slot; every trailing slot is still shared with
        // `rx_fast` (`reclaim_unread` returns `None`).
        let unwind = catch_unwind(AssertUnwindSafe(|| drop(rx_slow)));
        assert!(unwind.is_err());

        assert_eq!(tx.retained_message_count(), burst - fast_read);
        for index in fast_read..burst {
            assert_eq!(rx_fast.try_recv().unwrap().index, index);
        }
        assert_eq!(rx_fast.try_recv().unwrap_err(), TryRecvError::Empty);
        assert_eq!(tx.retained_message_count(), 0);

        tx.send(Bomb {
            index: burst,
            panic: false,
        });
        assert_eq!(tx.retained_message_count(), 1);
        assert_eq!(rx_fast.try_recv().unwrap().index, burst);
        assert_eq!(tx.retained_message_count(), 0);

        drop(rx_fast);
        assert_eq!(tx.shared.buffer_capacity(), 0);
    }
}

#[test]
fn dropping_all_receivers_reclaims_all_segments_even_across_unwind() {
    struct Bomb(bool);

    impl Drop for Bomb {
        fn drop(&mut self) {
            if self.0 {
                panic!("payload destructor unwind during half-closed drop");
            }
        }
    }

    for (burst, panic_at) in [
        (1, 0),
        (8, 7),
        (9, 0),
        (SEG_CAP * 2, SEG_CAP - 1),
        (SEG_CAP * 4, SEG_CAP * 2),
        (9, 8),
    ] {
        let (tx, rx) = unbounded();
        for i in 0..burst {
            tx.send(Bomb(i == panic_at));
        }
        assert!(tx.shared.buffer_capacity() >= burst);

        let unwind = catch_unwind(AssertUnwindSafe(|| drop(rx)));
        assert!(unwind.is_err());

        // Idle senders retain zero segment allocations once all receivers have closed.
        assert_eq!(tx.retained_message_count(), 0);
        assert_eq!(tx.shared.buffer_capacity(), 0);

        let mut fresh = tx.subscribe();
        for _ in 0..8 {
            tx.send(Bomb(false));
            assert_eq!(tx.retained_message_count(), 1);
            assert!(!fresh.try_recv().unwrap().0);
        }
        drop(fresh);
        assert_eq!(tx.shared.buffer_capacity(), 0);

        let fresh = tx.subscribe();
        for _ in 0..8 {
            tx.send(Bomb(false));
        }
        drop(fresh);
        assert_eq!(tx.shared.buffer_capacity(), 0);
    }
}

#[test]
fn draining_after_sender_disconnect_reclaims_all_segments_immediately() {
    for burst in [8, SEG_CAP, SEG_CAP + 8, SEG_CAP * 4, SEG_CAP * 4 + 8] {
        let (tx, mut rx) = unbounded();
        for i in 0..burst {
            tx.send(i);
        }
        assert!(rx.shared.buffer_capacity() >= burst);

        drop(tx);
        for i in 0..burst {
            assert_eq!(rx.try_recv().as_deref(), Ok(&i));
        }
        assert_eq!(rx.shared.buffer_capacity(), 0);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(rx.shared.buffer_capacity(), 0);
    }

    // Draining exactly the 8 inline slots before disconnect allocates `first_next` speculatively;
    // dropping the last sender must still reclaim it without leaving a retained heap segment.
    let (tx, mut rx) = unbounded();
    for i in 0..8 {
        tx.send(i);
        assert_eq!(rx.try_recv().as_deref(), Ok(&i));
    }
    drop(tx);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    assert_eq!(rx.shared.buffer_capacity(), 0);
}

#[test]
fn poll_recv_never_blocks_when_publisher_is_preempted_mid_slot() {
    let (tx, mut rx) = unbounded();
    let (version, live_rcvs) = tx.shared.begin_inflight_publish_for_test();

    let (waker1, wake1) = WakeCounter::new();
    let mut cx1 = Context::from_waker(&waker1);

    let (waker2, wake2) = WakeCounter::new();
    let mut cx2 = Context::from_waker(&waker2);

    let mut fut = pin!(rx.recv());
    assert!(fut.as_mut().poll(&mut cx1).is_pending());
    assert!(fut.as_mut().poll(&mut cx2).is_pending());
    assert_eq!(wake1.count(), 0);
    assert_eq!(wake2.count(), 0);

    tx.shared
        .finish_inflight_publish_for_test(version, live_rcvs, 42usize);
    assert_eq!(wake1.count(), 0);
    assert_eq!(wake2.count(), 1);
    assert_eq!(
        fut.as_mut().poll(&mut cx2).map(|res| res.map(|v| *v)),
        Poll::Ready(Ok(42))
    );
}

#[test]
fn try_recv_parks_without_consuming_caller_thread_token() {
    let (tx, mut rx) = unbounded();
    let (version, live_rcvs) = tx.shared.begin_inflight_publish_for_test();
    assert!(!rx.is_empty());

    let shared_producer = tx.shared.clone();
    let publisher = thread::spawn(move || {
        while !shared_producer.wake.has_waiters() {
            thread::yield_now();
        }
        shared_producer.finish_inflight_publish_for_test(version, live_rcvs, 77usize);
    });

    let (done_tx, done_rx) = mpsc::channel();
    let consumer = thread::spawn(move || {
        thread::current().unpark();
        assert_eq!(rx.try_recv().as_deref(), Ok(&77));
        thread::park();
        done_tx.send(()).unwrap();
        rx
    });

    #[cfg(not(miri))]
    if done_rx.recv_timeout(Duration::from_secs(5)).is_err() {
        consumer.thread().unpark();
        let _ = consumer.join();
        panic!("try_recv consumed the caller thread's unpark token");
    }
    #[cfg(miri)]
    done_rx.recv().unwrap();

    let rx = consumer.join().unwrap();
    publisher.join().unwrap();
    drop((tx, rx));
}

#[test]
fn sync_inflight_waiters_finish_before_async_waker_callbacks() {
    struct LockingWake {
        try_shared_lock: Arc<Mutex<()>>,
        try_cloned_lock: Arc<Mutex<()>>,
        woke: AtomicUsize,
    }

    impl Wake for LockingWake {
        fn wake(self: Arc<Self>) {
            drop(self.try_shared_lock.lock().unwrap());
            drop(self.try_cloned_lock.lock().unwrap());
            self.woke.fetch_add(1, Ordering::SeqCst);
        }
    }

    let (tx, mut rx_async) = unbounded();
    let mut rx_try_shared = tx.subscribe();
    let mut rx_try_cloned = tx.subscribe();
    let mut rx_probe = tx.subscribe();

    let (version, live_rcvs) = tx.shared.begin_inflight_publish_for_test();

    let try_shared_lock = Arc::new(Mutex::new(()));
    let try_cloned_lock = Arc::new(Mutex::new(()));
    let wake_state = Arc::new(LockingWake {
        try_shared_lock: try_shared_lock.clone(),
        try_cloned_lock: try_cloned_lock.clone(),
        woke: AtomicUsize::new(0),
    });
    let waker = Waker::from(wake_state.clone());
    let mut cx = Context::from_waker(&waker);

    let mut fut = rx_async.recv();
    assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());

    let shared_lock_for_thread = try_shared_lock.clone();
    let try_shared_handle = thread::spawn(move || {
        let _guard = shared_lock_for_thread.lock().unwrap();
        assert_eq!(rx_try_shared.try_recv().as_deref(), Ok(&91usize));
        rx_try_shared
    });

    let cloned_lock_for_thread = try_cloned_lock.clone();
    let try_cloned_handle = thread::spawn(move || {
        let _guard = cloned_lock_for_thread.lock().unwrap();
        assert_eq!(rx_try_cloned.try_recv_cloned(), Ok(91usize));
        rx_try_cloned
    });

    while tx.shared.wake.sync_waiter_count() < 2 {
        thread::yield_now();
    }

    tx.shared
        .finish_inflight_publish_for_test(version, live_rcvs, 91usize);

    assert_eq!(wake_state.woke.load(Ordering::SeqCst), 1);
    assert_eq!(rx_probe.try_recv().as_deref(), Ok(&91));
    let rx_try_shared = try_shared_handle.join().unwrap();
    let rx_try_cloned = try_cloned_handle.join().unwrap();
    assert_eq!(
        Pin::new(&mut fut).poll(&mut cx).map(|res| res.map(|v| *v)),
        Poll::Ready(Ok(91))
    );
    drop(fut);
    assert_eq!(tx.retained_message_count(), 0);
    drop((tx, rx_async, rx_try_shared, rx_try_cloned, rx_probe));
}

#[test]
fn mixed_fast_and_slow_receiver_drops_reclaim_all_live_receivers() {
    // Inline fast-path drop followed by lagging slow-path drop.
    let (tx, mut rx1) = unbounded();
    let rx2 = tx.subscribe();
    let shared = tx.shared.clone();
    tx.send(1usize);
    drop(tx);

    assert_eq!(*rx1.try_recv().unwrap(), 1);
    drop(rx1);
    drop(rx2);

    assert_eq!(shared.retained_message_count(), 0);
    assert_eq!(shared.buffer_capacity(), 0);
    // `set_tail` asserts zero live receivers remain.
    shared.set_tail(1);

    // Detached disconnected receive followed by lagging slow-path drop across heap segments.
    let (tx, mut rx1) = unbounded();
    let rx2 = tx.subscribe();
    let shared = tx.shared.clone();
    for i in 0..(SEG_CAP + 8) {
        tx.send(i);
    }
    drop(tx);

    for i in 0..(SEG_CAP + 8) {
        assert_eq!(*rx1.try_recv().unwrap(), i);
    }
    assert_eq!(rx1.try_recv(), Err(TryRecvError::Disconnected));
    drop(rx2);

    assert_eq!(shared.retained_message_count(), 0);
    assert_eq!(shared.buffer_capacity(), 0);
    shared.set_tail((SEG_CAP + 8) as u64);

    // Concurrent caught-up fast-path drop and lagging slow-path drop after disconnect.
    let (tx, mut rx_fast) = unbounded();
    let rx_slow = tx.subscribe();
    let shared = tx.shared.clone();
    for i in 0..16 {
        tx.send(i);
    }
    for i in 0..16 {
        assert_eq!(*rx_fast.try_recv().unwrap(), i);
    }
    drop(tx);

    thread::scope(|scope| {
        let fast = scope.spawn(move || drop(rx_fast));
        let slow = scope.spawn(move || drop(rx_slow));
        fast.join().unwrap();
        slow.join().unwrap();
    });

    assert_eq!(shared.retained_message_count(), 0);
    assert_eq!(shared.buffer_capacity(), 0);
    shared.set_tail(16);
}

#[test]
fn reentrant_subscription_at_first_segment_boundary_preserves_chain() {
    struct SendAndSubscribeWake {
        tx: UnboundedSender<usize>,
        late_rx: Mutex<Option<UnboundedReceiver<usize>>>,
        fired: AtomicBool,
    }

    impl Wake for SendAndSubscribeWake {
        fn wake(self: Arc<Self>) {
            if self.fired.swap(true, Ordering::AcqRel) {
                return;
            }
            // Stop before the next boundary publisher can install the anchor.
            for i in 9..SEG_CAP {
                self.tx.send(i);
            }
            let late = self.tx.subscribe();
            self.tx.send(SEG_CAP);
            *self.late_rx.lock().unwrap() = Some(late);
        }
    }

    let (tx, mut rx_async) = unbounded();
    let mut rx_inline = tx.subscribe();
    for i in 0..8 {
        tx.send(i);
        assert_eq!(*rx_async.try_recv().unwrap(), i);
    }

    let wake_state = Arc::new(SendAndSubscribeWake {
        tx: tx.clone(),
        late_rx: Mutex::new(None),
        fired: AtomicBool::new(false),
    });
    let waker = Waker::from(wake_state.clone());
    let mut cx = Context::from_waker(&waker);

    // Park `rx_async` at version 8 before `anchor_seg` is installed; sending version 8 wakes it
    // while `anchor_seg` is still `None`. The new subscription must link the next segment to the
    // existing chain even though its first message belongs to a different segment.
    {
        let mut fut = pin!(rx_async.recv());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        tx.send(8);
        assert!(wake_state.fired.load(Ordering::Acquire));

        assert_eq!(
            fut.as_mut().poll(&mut cx).map(|res| res.map(|v| *v)),
            Poll::Ready(Ok(8))
        );
    }

    let mut rx_late = wake_state.late_rx.lock().unwrap().take().unwrap();
    for i in 9..=SEG_CAP {
        assert_eq!(*rx_async.try_recv().unwrap(), i);
    }
    for i in 0..=SEG_CAP {
        assert_eq!(*rx_inline.try_recv().unwrap(), i);
    }
    assert_eq!(*rx_late.try_recv().unwrap(), SEG_CAP);
    assert_eq!(rx_async.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx_inline.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(rx_late.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(tx.retained_message_count(), 0);
}

#[test]
fn disconnected_drop_receiver_racing_advance_past_inline_never_panics_or_leaks() {
    let rounds = if cfg!(miri) { 4 } else { 128 };
    for _ in 0..rounds {
        let (tx, rx_drop) = unbounded();
        let mut rx_advance = tx.subscribe();
        let shared = tx.shared.clone();
        for i in 0..12 {
            tx.send(i);
        }
        drop(tx);

        for i in 0..7 {
            assert_eq!(*rx_advance.try_recv().unwrap(), i);
        }

        let start = Barrier::new(2);
        thread::scope(|scope| {
            let t1 = scope.spawn(|| {
                start.wait();
                drop(rx_drop);
            });
            let t2 = scope.spawn(|| {
                start.wait();
                for i in 7..12 {
                    assert_eq!(*rx_advance.try_recv().unwrap(), i);
                }
                assert_eq!(rx_advance.try_recv(), Err(TryRecvError::Disconnected));
            });
            t1.join().unwrap();
            t2.join().unwrap();
        });

        assert_eq!(shared.retained_message_count(), 0);
        assert_eq!(shared.buffer_capacity(), 0);
        shared.set_tail(12);
    }
}

#[test]
fn resubscribe_racing_last_sender_drop_reclaims_heap_segments() {
    let rounds = if cfg!(miri) { 4 } else { 128 };
    for _ in 0..rounds {
        let (tx, mut rx_inline) = unbounded();
        let shared = tx.shared.clone();
        for i in 0..8 {
            tx.send(i);
        }

        let start = Barrier::new(2);
        let mut rx_late = thread::scope(|scope| {
            let dropper = scope.spawn(|| {
                start.wait();
                drop(tx);
            });
            let sub = scope.spawn(|| {
                start.wait();
                rx_inline.resubscribe()
            });
            dropper.join().unwrap();
            sub.join().unwrap()
        });

        for i in 0..8 {
            assert_eq!(*rx_inline.try_recv().unwrap(), i);
        }
        assert_eq!(rx_inline.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(rx_late.try_recv(), Err(TryRecvError::Disconnected));
        // Both disconnected receiver handles are still alive; no heap segment may remain retained.
        assert_eq!(shared.buffer_capacity(), 0);
    }
}

#[test]
fn subscribing_at_a_boundary_shares_segments_with_an_inline_receiver() {
    for sent in [8, SEG_CAP] {
        let (tx, mut rx_inline) = unbounded();
        for i in 0..sent {
            tx.send(i);
        }
        let mut late = tx.subscribe();
        for i in 0..sent {
            assert_eq!(*rx_inline.try_recv().unwrap(), i);
        }
        // Separate chains would retain a segment each.
        assert!(tx.shared.buffer_capacity() <= SEG_CAP);

        tx.send(sent);
        assert_eq!(*rx_inline.try_recv().unwrap(), sent);
        assert_eq!(*late.try_recv().unwrap(), sent);
    }
}

#[test]
fn subscribing_after_every_receiver_left_retains_only_the_tail_segment() {
    // Publishers pin their first segment with the ninth message.
    for sent in [8, 9] {
        let (tx, rx) = unbounded();
        for i in 0..sent {
            tx.send(i);
        }
        drop(rx);

        let mut rx = tx.subscribe();
        for i in 0..SEG_CAP * 3 {
            tx.send(i);
            assert_eq!(*rx.try_recv().unwrap(), i);
        }
        assert_eq!(tx.shared.buffer_capacity(), SEG_CAP);
    }
}

#[test]
fn last_inline_receiver_drop_reclaims_first_segment() {
    let (tx, mut rx_advance) = unbounded();
    let rx_inline = tx.subscribe();
    for i in 0..8 {
        tx.send(i);
        assert_eq!(*rx_advance.try_recv().unwrap(), i);
    }
    // Reading the last inline slot allocated the first heap segment.
    assert_eq!(tx.shared.buffer_capacity(), SEG_CAP);

    drop(rx_advance);
    drop(rx_inline);
    assert_eq!(tx.shared.buffer_capacity(), 0);
}

#[test]
fn last_sender_drop_racing_first_segment_allocation_reclaims_it() {
    let rounds = if cfg!(miri) { 16 } else { 128 };
    for _ in 0..rounds {
        let (tx, mut rx_advance) = unbounded();
        let rx_inline = tx.subscribe();
        for i in 0..8 {
            tx.send(i);
        }
        for i in 0..7 {
            assert_eq!(*rx_advance.try_recv().unwrap(), i);
        }

        let start = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                // Reading the last inline slot allocates the first heap segment. Dropping the last
                // inline receiver then races the last sender to release it.
                assert_eq!(*rx_advance.try_recv().unwrap(), 7);
                drop(rx_inline);
            });
            start.wait();
            drop(tx);
        });

        // The disconnected receiver handle is still alive; no heap segment may remain retained.
        assert_eq!(rx_advance.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(rx_advance.shared.buffer_capacity(), 0);
    }
}
