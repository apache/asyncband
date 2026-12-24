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

use asyncband::blocking::FutureExt;
use asyncband::cancellation::CancellationSource;
use asyncband::cancellation::CancellationToken;
use tests_integration::TestTask;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;

#[test]
fn cancel_wakes_each_wait_once_and_completes_later_waits() {
    let source = CancellationSource::new();
    let token = source.token();
    let clone = token.clone();
    let (borrowed_waker, borrowed_wakes) = WakeCounter::new();
    let (owned_waker, owned_wakes) = WakeCounter::new();
    let mut borrowed = pin!(token.cancelled());
    let mut owned = pin!(clone.cancelled_owned());
    assert!(poll_with(borrowed.as_mut(), &borrowed_waker).is_pending());
    assert!(poll_with(owned.as_mut(), &owned_waker).is_pending());

    source.cancel();
    source.cancel();
    assert_eq!(borrowed_wakes.count(), 1);
    assert_eq!(owned_wakes.count(), 1);
    assert!(source.is_cancelled());
    assert!(token.is_cancelled());
    assert!(clone.is_cancelled());
    assert!(poll_with(borrowed.as_mut(), &borrowed_waker).is_ready());
    assert!(poll_with(borrowed.as_mut(), &borrowed_waker).is_ready());
    assert!(poll_with(owned.as_mut(), &owned_waker).is_ready());
    assert!(poll_once(pin!(token.cancelled())).is_ready());
    assert!(poll_once(pin!(source.token().cancelled_owned())).is_ready());
}

#[test]
fn cancellation_publishes_prior_writes_to_observers() {
    let source = CancellationSource::new();
    let token = source.token();
    let data = Arc::new(AtomicUsize::new(0));
    let observer = thread::spawn({
        let data = data.clone();
        move || {
            FutureExt::block_on(token.cancelled());
            data.load(Ordering::Relaxed)
        }
    });

    data.store(42, Ordering::Relaxed);
    source.cancel();
    assert_eq!(observer.join().unwrap(), 42);
}

#[test]
fn dropping_an_uncancelled_source_neither_cancels_nor_wakes() {
    let root = CancellationSource::new();
    let token = root.token();
    let (waker, wakes) = WakeCounter::new();
    let mut wait = pin!(token.cancelled());
    assert!(poll_with(wait.as_mut(), &waker).is_pending());

    drop(root);
    assert!(!token.is_cancelled());
    assert_eq!(wakes.count(), 0);
    assert!(poll_with(wait.as_mut(), &waker).is_pending());
}

#[test]
fn dropping_or_repolling_a_wait_releases_only_its_old_waker() {
    let source = CancellationSource::new();
    let token = source.token();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let (kept_waker, kept_wakes) = WakeCounter::new();
    let mut wait = Box::pin(token.cancelled());
    let mut kept = pin!(token.cancelled_owned());
    assert!(poll_with(kept.as_mut(), &kept_waker).is_pending());

    assert!(poll_with(wait.as_mut(), &first_waker).is_pending());
    assert_eq!(WakeCounter::live_wakers(&first_wakes), 2);
    assert!(poll_with(wait.as_mut(), &second_waker).is_pending());
    assert_eq!(WakeCounter::live_wakers(&first_wakes), 1);
    assert_eq!(WakeCounter::live_wakers(&second_wakes), 2);

    drop(wait);
    assert_eq!(WakeCounter::live_wakers(&second_wakes), 1);
    assert_eq!(WakeCounter::live_wakers(&kept_wakes), 2);

    source.cancel();
    assert_eq!(first_wakes.count(), 0);
    assert_eq!(second_wakes.count(), 0);
    assert_eq!(kept_wakes.count(), 1);
    assert!(poll_with(kept.as_mut(), &kept_waker).is_ready());
}

#[test]
fn owned_wait_alone_keeps_its_scope_linked_to_the_parent() {
    let parent = CancellationSource::new();
    let child = CancellationSource::with_parent(&parent.token());
    let token = child.token();
    let mut wait = TestTask::new(token.cancelled_owned());
    drop(token);
    drop(child);
    assert!(wait.poll().is_pending());

    parent.cancel();
    assert!(wait.is_woken());
    assert!(wait.poll().is_ready());
}

#[test]
fn cancellation_cascades_only_to_descendants() {
    let root = CancellationSource::new();
    let left = CancellationSource::with_parent(&root.token());
    let left_child = CancellationSource::with_parent(&left.token());
    let right = CancellationSource::with_parent(&root.token());
    let mut left_child_wait = TestTask::new(left_child.token().cancelled_owned());
    let mut right_wait = TestTask::new(right.token().cancelled_owned());
    assert!(left_child_wait.poll().is_pending());
    assert!(right_wait.poll().is_pending());

    left.cancel();
    assert!(left_child.is_cancelled());
    assert!(!root.is_cancelled());
    assert!(!right.is_cancelled());
    assert!(left_child_wait.is_woken());
    assert!(left_child_wait.poll().is_ready());
    assert!(!right_wait.is_woken());

    root.cancel();
    assert!(right.is_cancelled());
    assert!(right_wait.is_woken());
    assert!(right_wait.poll().is_ready());

    let late = CancellationSource::with_parent(&root.token());
    assert!(late.is_cancelled());
    assert!(CancellationSource::with_parent(&late.token()).is_cancelled());
    assert!(poll_once(pin!(late.token().cancelled())).is_ready());
}

#[test]
fn concurrent_cancel_reaches_scopes_created_and_awaited_during_it() {
    const ROUNDS: usize = if cfg!(miri) { 8 } else { 256 };

    for _ in 0..ROUNDS {
        let root = CancellationSource::new();
        let root_token = root.token();
        let start = Barrier::new(2);
        let (token, mut wait, waker, wakes, pending) = thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                root.cancel();
            });
            start.wait();
            let child = CancellationSource::with_parent(&root_token);
            drop(CancellationSource::with_parent(&child.token()));
            let token = CancellationSource::with_parent(&child.token()).token();
            let (waker, wakes) = WakeCounter::new();
            let mut wait = Box::pin(token.cancelled_owned());
            let pending = poll_with(wait.as_mut(), &waker).is_pending();
            (token, wait, waker, wakes, pending)
        });

        assert!(token.is_cancelled());
        if pending {
            assert_eq!(wakes.count(), 1);
        }
        assert!(poll_with(wait.as_mut(), &waker).is_ready());
    }
}

#[test]
fn deep_chains_cancel_and_drop_without_recursion() {
    const DEPTH: usize = if cfg!(miri) { 64 } else { 100_000 };

    fn chain(root: &CancellationToken) -> CancellationToken {
        let mut leaf = root.clone();
        for _ in 0..DEPTH {
            leaf = CancellationSource::with_parent(&leaf).token();
        }
        leaf
    }

    let root = CancellationSource::new();
    drop(chain(&root.token()));

    let leaf = chain(&root.token());
    root.cancel();
    assert!(leaf.is_cancelled());
    drop(leaf);
}

#[test]
fn dropping_a_registered_waker_can_reenter_cancellation() {
    assert_completes_without_deadlock(|| {
        let root = CancellationSource::new();
        let token = root.token();
        let callbacks = Arc::new(AtomicUsize::new(0));

        let drop_waker = waker_on_drop({
            let token = token.clone();
            let callbacks = callbacks.clone();
            move || {
                assert!(poll_once(pin!(token.cancelled())).is_pending());
                drop(CancellationSource::with_parent(&token));
                callbacks.fetch_add(1, Ordering::Relaxed);
            }
        });
        let mut wait = Box::pin(token.cancelled());
        assert!(poll_with(wait.as_mut(), &drop_waker).is_pending());
        drop(drop_waker);
        drop(wait);
        assert_eq!(callbacks.load(Ordering::Relaxed), 1);
    });
}
