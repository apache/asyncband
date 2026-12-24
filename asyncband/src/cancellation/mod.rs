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

//! Cooperative cancellation that propagates from parent scopes to child scopes.
//!
//! * [`CancellationSource`] requests cancellation for one scope.
//! * [`CancellationToken`] observes that request. Tokens are cloneable and read-only, so work can
//!   react to cancellation without gaining the authority to cancel anything.
//!
//! [`CancellationSource::with_parent`] creates a child scope under a token. Cancelling a scope also
//! cancels every live scope derived from it, while cancelling a child leaves its parent and
//! siblings untouched.
//!
//! Cancellation is a sticky request. It does not stop tasks, drop futures, or wait for work to
//! finish; tasks observe it with [`CancellationToken::is_cancelled`] or by awaiting
//! [`CancellationToken::cancelled`], typically in `select!` beside their own work. Dropping a
//! source does not cancel its scope. Use [`shutdown`](crate::shutdown) when the requester also
//! needs to wait until workers have finished.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use std::future::pending;
//!
//! use asyncband::cancellation::CancellationSource;
//!
//! let server = CancellationSource::new();
//! let request = CancellationSource::with_parent(&server.token());
//! let token = request.token();
//!
//! let handler = tokio::spawn(async move {
//!     tokio::select! {
//!         _ = token.cancelled() => "cancelled",
//!         _ = pending::<()>() => "finished",
//!     }
//! });
//!
//! // Cancelling the server also cancels every request scope derived from it.
//! server.cancel();
//! assert!(request.is_cancelled());
//! assert_eq!(handler.await.unwrap(), "cancelled");
//! # }
//! ```

use std::fmt;
use std::mem;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;

use crate::internal::arena::Arena;
use crate::internal::arena::SlotId;
use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

/// Requests cancellation for one scope and every live scope derived from it.
///
/// A source is not cloneable; share it behind an [`Arc`] when several owners must be able to cancel
/// the same scope. Dropping a source does not cancel its scope, so its tokens stay uncancelled
/// unless a parent scope is cancelled.
///
/// See the [module level documentation](self) for more.
pub struct CancellationSource {
    node: Arc<Node>,
}

impl fmt::Debug for CancellationSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationSource")
            .field("cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Default for CancellationSource {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationSource {
    /// Creates a root cancellation scope.
    pub fn new() -> Self {
        Self {
            node: Arc::new(Node::new()),
        }
    }

    /// Creates a child scope that is cancelled when the scope observed by `parent` is cancelled.
    ///
    /// Cancelling the child does not affect the parent or its other children, and a child created
    /// under a cancelled parent starts cancelled. The child keeps the parent alive until its
    /// source, tokens, waits, and attached children are all dropped.
    ///
    /// A parent keeps storage for its peak number of attached children until it is cancelled or
    /// dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::cancellation::CancellationSource;
    ///
    /// let parent = CancellationSource::new();
    /// let first = CancellationSource::with_parent(&parent.token());
    /// let second = CancellationSource::with_parent(&parent.token());
    ///
    /// first.cancel();
    /// assert!(!parent.is_cancelled());
    /// assert!(!second.is_cancelled());
    ///
    /// parent.cancel();
    /// assert!(second.is_cancelled());
    /// ```
    pub fn with_parent(parent: &CancellationToken) -> Self {
        Self {
            node: Node::new_child(&parent.node),
        }
    }

    /// Returns a read-only token that observes this scope.
    pub fn token(&self) -> CancellationToken {
        CancellationToken {
            node: self.node.clone(),
        }
    }

    /// Requests cancellation of this scope and every live scope derived from it.
    ///
    /// The request is sticky and this method is idempotent. Cancellation propagates to live
    /// descendants on the calling thread, so the cost of this call grows with their number. Writes
    /// made before this call are visible to tasks that observe a cancellation made by this call.
    ///
    /// Propagation is not atomic with respect to concurrent calls. If another call is already
    /// cancelling a descendant, this call skips that descendant's subtree and may return before
    /// the other call has finished cancelling it.
    pub fn cancel(&self) {
        self.node.cancel();
    }

    /// Returns whether this scope has been cancelled, either directly or through a parent.
    pub fn is_cancelled(&self) -> bool {
        self.node.is_cancelled()
    }
}

/// Observes cancellation of one scope without the authority to request it.
///
/// Cloning or dropping a token does not affect the scope. Pass a token to code that should stop
/// when the scope is cancelled, or to [`CancellationSource::with_parent`] to derive a child scope.
///
/// See the [module level documentation](self) for more.
#[derive(Clone)]
pub struct CancellationToken {
    node: Arc<Node>,
}

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl CancellationToken {
    /// Returns whether the scope has been cancelled.
    ///
    /// Once this returns `true`, it always returns `true`.
    pub fn is_cancelled(&self) -> bool {
        self.node.is_cancelled()
    }

    /// Waits until the scope is cancelled.
    ///
    /// The future completes immediately if the scope is already cancelled. Once it returns
    /// [`Poll::Ready`], polling it again continues to return `Poll::Ready(())`.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait. It does not cancel the scope or affect
    /// other waits.
    pub fn cancelled(&self) -> impl Future<Output = ()> {
        Cancelled {
            node: &*self.node,
            token: None,
        }
    }

    /// Waits until the scope is cancelled without borrowing this token.
    ///
    /// The future keeps the scope alive like a token clone, so it can be moved into another task or
    /// held alongside a mutable borrow of the token's owner.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait and releases its hold on the scope. It
    /// does not cancel the scope or affect other waits.
    pub fn cancelled_owned(&self) -> impl Future<Output = ()> + 'static + use<> {
        Cancelled {
            node: self.node.clone(),
            token: None,
        }
    }

    // Used by `crate::shutdown` so `Shutdown` stays `Clone` without `Arc<CancellationSource>`.
    #[cfg(feature = "shutdown")]
    pub(crate) fn cancel(&self) {
        self.node.cancel();
    }
}

/// Shared state of one cancellation scope.
///
/// Every path holds at most one node lock at a time and never wakes or drops a waker, or drops an
/// `Arc<Node>`, while holding it.
struct Node {
    /// Changes from `false` to `true` only while `inner` is locked, after its contents are taken.
    cancelled: AtomicBool,
    inner: Mutex<Inner>,
    /// `None` for roots and for children created under an already-cancelled parent.
    parent: Option<ParentLink>,
}

struct Inner {
    waiters: WakerSet,
    children: Arena<Weak<Node>>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            waiters: WakerSet::new(),
            children: Arena::new(),
        }
    }
}

struct ParentLink {
    parent: Arc<Node>,
    /// Removed from the parent only by `Node::drop`, and only while the parent is not cancelled.
    slot: SlotId,
}

impl Node {
    fn new() -> Self {
        Self::from_parts(false, None)
    }

    fn from_parts(cancelled: bool, parent: Option<ParentLink>) -> Self {
        Self {
            cancelled: AtomicBool::new(cancelled),
            inner: Mutex::new(Inner::default()),
            parent,
        }
    }

    fn new_child(parent: &Arc<Node>) -> Arc<Node> {
        if parent.is_cancelled() {
            return Arc::new(Node::from_parts(true, None));
        }

        let mut inner = parent.inner.lock();
        if parent.cancelled.load(Ordering::Relaxed) {
            return Arc::new(Node::from_parts(true, None));
        }
        Arc::new_cyclic(|child| {
            let slot = inner.children.insert(child.clone());
            let parent = parent.clone();
            Node::from_parts(false, Some(ParentLink { parent, slot }))
        })
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        let Some(Inner { waiters, children }) = self.mark_cancelled() else {
            return;
        };
        if children.is_empty() {
            waiters.wake_all();
            return;
        }

        // Mark the subtree before waking anyone, so without a concurrent cancellation inside it a
        // woken task observes every descendant as cancelled. Subtrees already claimed by another
        // call are left to that call. Propagate iteratively to keep deep trees off the call stack.
        let mut wake = vec![waiters];
        let mut pending: Vec<Arc<Node>> = children
            .into_iter()
            .filter_map(|child| child.upgrade())
            .collect();
        while let Some(node) = pending.pop() {
            if let Some(Inner { waiters, children }) = node.mark_cancelled() {
                if !waiters.is_empty() {
                    wake.push(waiters);
                }
                pending.extend(children.into_iter().filter_map(|child| child.upgrade()));
            }
        }
        for waiters in wake {
            waiters.wake_all();
        }
    }

    /// Marks this node cancelled and detaches its waiters and children for unlocked processing.
    fn mark_cancelled(&self) -> Option<Inner> {
        if self.is_cancelled() {
            return None;
        }
        let mut inner = self.inner.lock();
        if self.cancelled.load(Ordering::Relaxed) {
            return None;
        }
        let detached = mem::take(&mut *inner);
        self.cancelled.store(true, Ordering::Release);
        Some(detached)
    }

    fn poll_wait(&self, token: &mut Option<WakerToken>, cx: &mut Context<'_>) -> Poll<()> {
        if self.is_cancelled() {
            // Cancellation detached every registration.
            *token = None;
            return Poll::Ready(());
        }

        let mut inner = self.inner.lock();
        if self.cancelled.load(Ordering::Relaxed) {
            *token = None;
            return Poll::Ready(());
        }
        let retired_waker = inner.waiters.register(token, cx.waker());
        drop(inner);
        drop(retired_waker);
        Poll::Pending
    }

    fn unregister_waiter(&self, token: &mut Option<WakerToken>) {
        if self.is_cancelled() {
            return;
        }
        let mut inner = self.inner.lock();
        if self.cancelled.load(Ordering::Relaxed) {
            // Cancellation has already detached this registration.
            return;
        }
        let removed_waker = inner.waiters.unregister(token);
        drop(inner);
        drop(removed_waker);
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Detach from each parent and release it, walking up the chain iteratively so dropping the
        // last handle of a deep chain does not recurse.
        let mut link = self.parent.take();
        while let Some(ParentLink { parent, slot }) = link {
            if !parent.is_cancelled() {
                let mut inner = parent.inner.lock();
                // A cancelled parent has already taken the arena holding this slot. Dropping the
                // removed `Weak` under the lock never runs `Node::drop`.
                if !parent.cancelled.load(Ordering::Relaxed) {
                    inner.children.remove(slot);
                }
            }
            link = Arc::into_inner(parent).and_then(|mut parent| parent.parent.take());
        }
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
struct Cancelled<N: Deref<Target = Node>> {
    node: N,
    token: Option<WakerToken>,
}

impl<N: Deref<Target = Node> + Unpin> Future for Cancelled<N> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        this.node.poll_wait(&mut this.token, cx)
    }
}

impl<N: Deref<Target = Node>> Drop for Cancelled<N> {
    fn drop(&mut self) {
        if self.token.is_some() {
            self.node.unregister_waiter(&mut self.token);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;
    use std::task::Waker;

    use super::*;

    fn live_children(source: &CancellationSource) -> usize {
        source.node.inner.lock().children.len()
    }

    fn slot(source: &CancellationSource) -> SlotId {
        let link = source.node.parent.as_ref();
        link.expect("child must be attached").slot
    }

    #[test]
    fn dropped_children_detach_and_free_their_slots() {
        let parent = CancellationSource::new();
        let first = CancellationSource::with_parent(&parent.token());
        let second = CancellationSource::with_parent(&parent.token());
        let third = CancellationSource::with_parent(&parent.token());
        assert_eq!(live_children(&parent), 3);

        let freed = slot(&second);
        drop(second);
        assert_eq!(live_children(&parent), 2);
        let reused = CancellationSource::with_parent(&parent.token());
        assert_eq!(slot(&reused), freed);

        // A child stays attached while any of its tokens is alive.
        drop(first);
        let third_token = third.token();
        drop(third);
        assert_eq!(live_children(&parent), 2);

        parent.cancel();
        assert!(third_token.is_cancelled());
        assert!(reused.is_cancelled());
        assert_eq!(live_children(&parent), 0);

        // Children dropped after cancellation must not touch the arena that replaced theirs.
        drop(third_token);
        drop(reused);
        assert_eq!(live_children(&parent), 0);
    }

    #[test]
    fn dropping_a_chain_leaf_detaches_every_ancestor() {
        let root = CancellationSource::new();
        let mut leaf = root.token();
        for _ in 0..3 {
            leaf = CancellationSource::with_parent(&leaf).token();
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
        }

        impl Wake for Probe {
            fn wake(self: Arc<Self>) {
                for scope in &self.scopes {
                    assert!(scope.is_cancelled());
                    assert!(scope.node.inner.try_lock().is_some());
                }
                self.wakes.fetch_add(1, Ordering::Relaxed);
            }
        }

        let root = CancellationSource::new();
        let child = CancellationSource::with_parent(&root.token());
        let grandchild = CancellationSource::with_parent(&child.token());
        let probe = Arc::new(Probe {
            scopes: vec![root.token(), child.token(), grandchild.token()],
            wakes: AtomicUsize::new(0),
        });
        let waker = Waker::from(probe.clone());
        let mut cx = Context::from_waker(&waker);
        let root_token = root.token();
        let grandchild_token = grandchild.token();
        let mut root_wait = root_token.cancelled();
        let mut grandchild_wait = grandchild_token.cancelled();
        assert!(Pin::new(&mut root_wait).poll(&mut cx).is_pending());
        assert!(Pin::new(&mut grandchild_wait).poll(&mut cx).is_pending());
        drop(waker);

        root.cancel();
        assert_eq!(probe.wakes.load(Ordering::Relaxed), 2);
    }
}
