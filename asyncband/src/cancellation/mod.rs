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

//! Cooperative cancellation scopes that propagate from parents to children.
//!
//! [`new`] creates a root scope and returns its [`CancellationSource`] and [`CancellationToken`].
//! A source requests cancellation, and a token observes it or derives a child scope with
//! [`CancellationToken::child`]. Both handles are cloneable. Tokens cannot cancel their scope, so
//! work can receive a token without gaining that authority.
//!
//! Cancelling a scope also cancels every live scope derived from it, while cancelling a child
//! leaves its parent and siblings untouched.
//!
//! Cancellation is a sticky request. It does not stop tasks, drop futures, or wait for work to
//! finish; tasks observe it with [`CancellationToken::is_cancelled`] or by awaiting
//! [`CancellationToken::cancelled`], typically in `select!` beside their own work. Waiting until
//! that work has finished is a separate step, such as joining its tasks or awaiting a
//! [`WaitGroup`](crate::waitgroup::WaitGroup).
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() {
//! use std::future::pending;
//!
//! use asyncband::cancellation;
//!
//! let (service, service_token) = cancellation::new();
//! let (request, request_token) = service_token.child();
//!
//! let handler = tokio::spawn(async move {
//!     tokio::select! {
//!         _ = request_token.cancelled() => "cancelled",
//!         _ = pending::<()>() => "finished",
//!     }
//! });
//!
//! // Cancelling the service also cancels every request scope derived from it.
//! service.cancel();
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

#[cfg(test)]
mod tests;

/// Creates a root cancellation scope and returns its source and token.
///
/// This is equivalent to calling [`CancellationToken::child`] on [`CancellationToken::never`].
pub fn new() -> (CancellationSource, CancellationToken) {
    CancellationToken::never().child()
}

/// Requests cancellation of one scope and every live scope derived from it.
///
/// Clones share the authority to cancel the same scope. Dropping the last source does not cancel
/// the scope, so its tokens stay uncancelled unless an ancestor is cancelled.
///
/// See the [module level documentation](self) for more.
#[derive(Clone)]
pub struct CancellationSource {
    node: Arc<Node>,
}

impl fmt::Debug for CancellationSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationSource")
            .field("is_cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl CancellationSource {
    /// Requests cancellation of this scope and every live scope derived from it.
    ///
    /// The request is sticky and this method is idempotent. When it returns, this scope and every
    /// live descendant are cancelled, even if other calls cancel them concurrently. Cancellation
    /// propagates on the calling thread, and writes made before this call are visible to tasks that
    /// observe a cancellation made by this call.
    pub fn cancel(&self) {
        self.node.cancel();
    }

    /// Returns whether this scope has been cancelled, either directly or through an ancestor.
    pub fn is_cancelled(&self) -> bool {
        self.node.is_cancelled()
    }
}

/// Observes cancellation of one scope without the authority to request it.
///
/// Cloning or dropping a token does not affect the scope. Pass a token to code that should stop
/// when the scope is cancelled, or call [`child`](Self::child) to derive a scope that can also be
/// cancelled on its own. The default token is [`never`](Self::never) cancelled.
///
/// See the [module level documentation](self) for more.
#[derive(Clone)]
pub struct CancellationToken {
    /// `None` for [`CancellationToken::never`].
    node: Option<Arc<Node>>,
}

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("is_cancelled", &self.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::never()
    }
}

impl CancellationToken {
    /// Returns a token that is never cancelled.
    ///
    /// The token allocates nothing, so it can be created in `const` and `static` contexts. Its
    /// [`is_cancelled`](Self::is_cancelled) always returns `false`, and its waits stay pending
    /// without registering a waker.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::cancellation::CancellationToken;
    ///
    /// static BACKGROUND: CancellationToken = CancellationToken::never();
    ///
    /// assert!(!BACKGROUND.is_cancelled());
    ///
    /// let (source, token) = BACKGROUND.child();
    /// source.cancel();
    /// assert!(token.is_cancelled());
    /// assert!(!BACKGROUND.is_cancelled());
    /// ```
    pub const fn never() -> Self {
        Self { node: None }
    }

    /// Creates a child scope and returns its source and token.
    ///
    /// The child is cancelled when this token's scope is cancelled, while cancelling the child does
    /// not affect this scope or its other children. A child created after this scope is cancelled
    /// starts cancelled. A live child keeps observing its ancestors' cancellation after the
    /// intermediate sources and tokens are dropped, and detaches from its parent once its own
    /// sources, tokens, waits, and attached children are all dropped.
    ///
    /// A parent keeps storage for its peak number of attached children until it is cancelled or
    /// dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use asyncband::cancellation;
    ///
    /// let (parent, token) = cancellation::new();
    /// let (first, _) = token.child();
    /// let (second, _) = token.child();
    ///
    /// first.cancel();
    /// assert!(!parent.is_cancelled());
    /// assert!(!second.is_cancelled());
    ///
    /// parent.cancel();
    /// assert!(second.is_cancelled());
    /// ```
    pub fn child(&self) -> (CancellationSource, Self) {
        let node = match &self.node {
            Some(parent) => Node::new_child(parent),
            None => Arc::new(Node::new(false, None)),
        };
        let source = CancellationSource { node: node.clone() };
        (source, Self { node: Some(node) })
    }

    /// Returns whether the scope has been cancelled.
    ///
    /// Once this returns `true`, it always returns `true`.
    pub fn is_cancelled(&self) -> bool {
        self.node.as_ref().is_some_and(|node| node.is_cancelled())
    }

    /// Waits until the scope is cancelled.
    ///
    /// The future completes immediately if the scope is already cancelled, and never completes for
    /// a [`never`](Self::never) token. Once it returns [`Poll::Ready`], polling it again continues to
    /// return `Poll::Ready(())`.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait. It does not cancel the scope or affect
    /// other waits, and calling `cancelled` again starts a new wait on the same sticky state.
    pub fn cancelled(&self) -> impl Future<Output = ()> {
        Cancelled {
            node: self.node.as_deref(),
            token: None,
        }
    }

    /// Waits until the scope is cancelled, consuming this token.
    ///
    /// The future takes over the token's hold on the scope, so it can be moved into another task.
    /// Like [`cancelled`](Self::cancelled), it never completes for a [`never`](Self::never) token.
    ///
    /// # Cancellation
    ///
    /// Dropping a pending future unregisters only this wait and releases its hold on the scope. It
    /// does not cancel the scope or affect other waits, and another clone of the token can start a
    /// new wait on the same sticky state.
    pub fn cancelled_owned(self) -> impl Future<Output = ()> + 'static {
        Cancelled {
            node: self.node,
            token: None,
        }
    }
}

/// Shared state of one cancellation scope.
///
/// Only `cancel` holds two node locks: its own scope's, then one descendant's at a time. No path
/// wakes or drops a waker, or drops an `Arc<Node>` whose parent is uncancelled, while holding a
/// lock.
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
    fn new(cancelled: bool, parent: Option<ParentLink>) -> Self {
        Self {
            cancelled: AtomicBool::new(cancelled),
            inner: Mutex::new(Inner::default()),
            parent,
        }
    }

    fn new_child(parent: &Arc<Node>) -> Arc<Node> {
        if parent.is_cancelled() {
            return Arc::new(Node::new(true, None));
        }

        let mut inner = parent.inner.lock();
        if parent.cancelled.load(Ordering::Relaxed) {
            drop(inner);
            return Arc::new(Node::new(true, None));
        }
        Arc::new_cyclic(|child| {
            let slot = inner.children.insert(child.clone());
            let parent = parent.clone();
            Node::new(false, Some(ParentLink { parent, slot }))
        })
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        let mut wake = Vec::new();
        let mut inner = self.inner.lock();
        if self.cancelled.load(Ordering::Relaxed) {
            drop(inner);
            // An ancestor's cancellation may still be propagating through this scope. That call
            // holds its own lock until its subtree is marked, so wait on each cancelled ancestor.
            let mut link = self.parent.as_ref();
            while let Some(ParentLink { parent, .. }) = link {
                if !parent.is_cancelled() {
                    break;
                }
                drop(parent.inner.lock());
                link = parent.parent.as_ref();
            }
            return;
        }
        let Inner { waiters, children } = mem::take(&mut *inner);
        self.cancelled.store(true, Ordering::Release);
        if children.is_empty() {
            drop(inner);
            waiters.wake_all();
            return;
        }

        // Hold this scope's lock until the subtree is marked so concurrent calls return after it.
        if !waiters.is_empty() {
            wake.push(waiters);
        }
        let mut pending: Vec<Arc<Node>> = children
            .into_iter()
            .filter_map(|child| child.upgrade())
            .collect();
        while let Some(node) = pending.pop() {
            if let Some(Inner { waiters, children }) = node.mark_cancelled() {
                if !waiters.is_empty() {
                    wake.push(waiters);
                }
                if !children.is_empty() {
                    pending.reserve(children.len());
                    pending.extend(children.into_iter().filter_map(|child| child.upgrade()));
                }
            }
        }
        drop(inner);
        for waiters in wake {
            waiters.wake_all();
        }
    }

    /// Marks a descendant cancelled and detaches its waiters and children.
    ///
    /// Locks even an already-cancelled node, waiting out any call still propagating from it.
    fn mark_cancelled(&self) -> Option<Inner> {
        let mut inner = self.inner.lock();
        if self.cancelled.load(Ordering::Relaxed) {
            return None;
        }
        let detached = mem::take(&mut *inner);
        self.cancelled.store(true, Ordering::Release);
        Some(detached)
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
    /// `None` for a wait on [`CancellationToken::never`], which stays pending.
    node: Option<N>,
    token: Option<WakerToken>,
}

impl<N: Deref<Target = Node> + Unpin> Future for Cancelled<N> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self { node, token } = self.get_mut();
        let Some(node) = node.as_deref() else {
            return Poll::Pending;
        };
        if node.is_cancelled() {
            // Cancellation detached every registration.
            *token = None;
            return Poll::Ready(());
        }

        let mut inner = node.inner.lock();
        if node.cancelled.load(Ordering::Relaxed) {
            *token = None;
            return Poll::Ready(());
        }
        let retired_waker = inner.waiters.register(token, cx.waker());
        drop(inner);
        drop(retired_waker);
        Poll::Pending
    }
}

impl<N: Deref<Target = Node>> Drop for Cancelled<N> {
    fn drop(&mut self) {
        let Some(node) = self.node.as_deref() else {
            return;
        };
        if self.token.is_some() && !node.is_cancelled() {
            let mut inner = node.inner.lock();
            if node.cancelled.load(Ordering::Relaxed) {
                return;
            }
            let removed_waker = inner.waiters.unregister(&mut self.token);
            drop(inner);
            drop(removed_waker);
        }
    }
}
