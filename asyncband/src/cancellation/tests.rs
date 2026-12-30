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

use std::sync::atomic::AtomicUsize;
use std::task::Wake;
use std::task::Waker;

use super::*;

fn live_children(source: &CancellationSource) -> usize {
    source.node.inner.lock().children.len()
}

#[test]
fn never_token_uses_the_arc_niche() {
    assert_eq!(
        size_of::<CancellationToken>(),
        size_of::<CancellationSource>()
    );
}

#[test]
fn dropped_children_detach_from_their_parent() {
    let (parent, token) = new();
    let (first, _) = token.child();
    let (second, _) = token.child();
    let (third, third_token) = token.child();
    assert_eq!(live_children(&parent), 3);

    // A child stays attached while any of its tokens is alive.
    drop(first);
    drop(third);
    assert_eq!(live_children(&parent), 2);

    parent.cancel();
    assert!(second.is_cancelled());
    assert!(third_token.is_cancelled());
    assert_eq!(live_children(&parent), 0);

    // Children dropped after cancellation must not touch the arena that replaced theirs.
    drop(second);
    drop(third_token);
    assert_eq!(live_children(&parent), 0);
}

#[test]
fn dropping_a_chain_leaf_detaches_every_ancestor() {
    let (root, mut leaf) = new();
    for _ in 0..3 {
        leaf = leaf.child().1;
    }
    assert_eq!(live_children(&root), 1);

    drop(leaf);
    assert_eq!(live_children(&root), 0);
}

#[test]
fn uncontended_cancel_marks_the_subtree_before_waking_outside_locks() {
    struct Probe {
        scopes: Vec<CancellationToken>,
        wakes: AtomicUsize,
        marked_and_unlocked: AtomicUsize,
    }

    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            // Record the result without panicking inside the callback.
            let observed = self.scopes.iter().all(|scope| {
                let node = scope.node.as_deref();
                node.is_some_and(|node| node.is_cancelled() && node.inner.try_lock().is_some())
            });
            self.wakes.fetch_add(1, Ordering::Relaxed);
            if observed {
                self.marked_and_unlocked.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let (root, root_token) = new();
    let (_child, child_token) = root_token.child();
    let (_grandchild, grandchild_token) = child_token.child();
    let probe = Arc::new(Probe {
        scopes: vec![root_token.clone(), child_token, grandchild_token.clone()],
        wakes: AtomicUsize::new(0),
        marked_and_unlocked: AtomicUsize::new(0),
    });
    let waker = Waker::from(probe.clone());
    let mut cx = Context::from_waker(&waker);
    let mut root_wait = root_token.cancelled();
    let mut grandchild_wait = grandchild_token.cancelled();
    assert!(Pin::new(&mut root_wait).poll(&mut cx).is_pending());
    assert!(Pin::new(&mut grandchild_wait).poll(&mut cx).is_pending());
    drop(waker);

    root.cancel();
    assert_eq!(probe.wakes.load(Ordering::Relaxed), 2);
    assert_eq!(probe.marked_and_unlocked.load(Ordering::Relaxed), 2);
}
