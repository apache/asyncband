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
use asyncband::cancellation;
use asyncband::cancellation::CancellationSource;
use asyncband::cancellation::CancellationToken;
use tests_integration::TestTask;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_clone;
use tests_integration::waker_on_drop;

#[test]
fn cancel_wakes_each_wait_once_and_completes_later_waits() {
    let (source, token) = cancellation::new();
    let clone = token.clone();
    let (borrowed_waker, borrowed_wakes) = WakeCounter::new();
    let (owned_waker, owned_wakes) = WakeCounter::new();
    let mut borrowed = pin!(token.cancelled());
    let mut owned = pin!(clone.clone().cancelled_owned());
    assert!(poll_with(borrowed.as_mut(), &borrowed_waker).is_pending());
    assert!(poll_with(owned.as_mut(), &owned_waker).is_pending());

    source.clone().cancel();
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
    assert!(poll_once(pin!(clone.cancelled_owned())).is_ready());
}

#[test]
fn never_token_stays_pending_without_cloning_the_waker() {
    const NEVER: CancellationToken = CancellationToken::never();

    let clones = Arc::new(AtomicUsize::new(0));
    let on_clone = clones.clone();
    let waker = waker_on_clone(move || {
        on_clone.fetch_add(1, Ordering::Relaxed);
    });
    for token in [NEVER, CancellationToken::default()] {
        assert!(!token.is_cancelled());
        let mut borrowed = pin!(token.cancelled());
        let mut owned = pin!(token.clone().cancelled_owned());
        for _ in 0..2 {
            assert!(poll_with(borrowed.as_mut(), &waker).is_pending());
            assert!(poll_with(owned.as_mut(), &waker).is_pending());
        }
    }
    assert_eq!(clones.load(Ordering::Relaxed), 0);

    let (source, token) = NEVER.child();
    source.cancel();
    assert!(token.is_cancelled());
    assert!(!NEVER.is_cancelled());
}

#[test]
fn cancellation_publishes_prior_writes_to_observers() {
    let (source, token) = cancellation::new();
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
fn dropping_the_last_source_neither_cancels_nor_wakes() {
    let (source, token) = cancellation::new();
    let (waker, wakes) = WakeCounter::new();
    let mut wait = pin!(token.cancelled());
    assert!(poll_with(wait.as_mut(), &waker).is_pending());

    drop(source.clone());
    drop(source);
    assert!(!token.is_cancelled());
    assert_eq!(wakes.count(), 0);
    assert!(poll_with(wait.as_mut(), &waker).is_pending());
}

#[test]
fn dropping_or_repolling_a_wait_releases_only_its_old_waker() {
    let (source, token) = cancellation::new();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();
    let (kept_waker, kept_wakes) = WakeCounter::new();
    let mut wait = Box::pin(token.cancelled());
    let mut kept = pin!(token.clone().cancelled_owned());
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
    let (parent, token) = cancellation::new();
    let (child, child_token) = token.child();
    let mut wait = TestTask::new(child_token.cancelled_owned());
    drop(child);
    assert!(wait.poll().is_pending());

    parent.cancel();
    assert!(wait.is_woken());
    assert!(wait.poll().is_ready());
}

#[test]
fn cancellation_cascades_only_to_descendants() {
    let (root, root_token) = cancellation::new();
    let (left, left_token) = root_token.child();
    let (left_child, left_child_token) = left_token.child();
    let (right, right_token) = root_token.child();
    let mut left_child_wait = TestTask::new(left_child_token.cancelled_owned());
    let mut right_wait = TestTask::new(right_token.cancelled_owned());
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

    let (late, late_token) = root_token.child();
    assert!(late.is_cancelled());
    assert!(late_token.child().0.is_cancelled());
    assert!(poll_once(pin!(late_token.cancelled())).is_ready());
}

#[test]
fn concurrent_cancel_reaches_scopes_created_and_awaited_during_it() {
    const ROUNDS: usize = if cfg!(miri) { 8 } else { 256 };

    for _ in 0..ROUNDS {
        let (root, root_token) = cancellation::new();
        let start = Barrier::new(2);
        let (token, mut wait, waker, wakes, pending) = thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                root.cancel();
            });
            start.wait();
            let (_child, child_token) = root_token.child();
            drop(child_token.child());
            let token = child_token.child().1;
            let (waker, wakes) = WakeCounter::new();
            let mut wait = Box::pin(token.clone().cancelled_owned());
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
fn concurrent_cancels_return_after_their_subtrees_are_cancelled() {
    const ROUNDS: usize = if cfg!(miri) { 4 } else { 64 };
    const CHILDREN: usize = if cfg!(miri) { 8 } else { 100 };

    for _ in 0..ROUNDS {
        let (root, root_token) = cancellation::new();
        let (_parent, parent_token) = root_token.child();
        let (child, child_token) = parent_token.child();
        let scopes: Vec<_> = (0..CHILDREN).map(|_| child_token.child().0).collect();
        let start = Barrier::new(3);
        thread::scope(|scope| {
            for _ in 0..2 {
                let root = root.clone();
                let (scopes, start) = (&scopes, &start);
                scope.spawn(move || {
                    start.wait();
                    root.cancel();
                    assert!(scopes.iter().all(CancellationSource::is_cancelled));
                });
            }
            start.wait();
            child.cancel();
            assert!(scopes.iter().all(CancellationSource::is_cancelled));
        });
    }
}

#[test]
fn deep_chains_cancel_and_drop_without_recursion() {
    const DEPTH: usize = if cfg!(miri) { 64 } else { 100_000 };

    fn chain(root: &CancellationToken) -> CancellationToken {
        let mut leaf = root.clone();
        for _ in 0..DEPTH {
            leaf = leaf.child().1;
        }
        leaf
    }

    let (root, root_token) = cancellation::new();
    drop(chain(&root_token));

    let leaf = chain(&root_token);
    root.cancel();
    assert!(leaf.is_cancelled());
    drop(leaf);
}

#[test]
fn dropping_a_registered_waker_can_reenter_cancellation() {
    assert_completes_without_deadlock(|| {
        let (_root, token) = cancellation::new();
        let callbacks = Arc::new(AtomicUsize::new(0));

        let drop_waker = waker_on_drop({
            let token = token.clone();
            let callbacks = callbacks.clone();
            move || {
                assert!(poll_once(pin!(token.cancelled())).is_pending());
                drop(token.child());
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
