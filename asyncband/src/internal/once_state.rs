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

//! Shared synchronization state for retryable one-time initialization.
//!
//! Unlike a fixed-permit semaphore, this state machine separates exclusive initializer selection
//! from completion notification: an aborted attempt hands leadership to at most one queued
//! candidate in FIFO order, while completion or poisoning broadcasts to every waiting candidate and
//! observer at once.

use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::task::ready;

use crate::internal::mutex::Mutex;
use crate::internal::update_waker;
use crate::internal::waitlist::WaitList;
use crate::internal::waitlist::WaiterId;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

const UNINIT: u8 = 0;
const RUNNING: u8 = 1 << 0;
const HAS_WAITERS: u8 = 1 << 1;
const COMPLETE: u8 = 1 << 2;
const POISONED: u8 = 1 << 3;
const MAX_RETAINED_OVERFLOW_CAPACITY: usize = 8;

#[inline]
fn is_terminal(state: u8) -> bool {
    state & (COMPLETE | POISONED) != 0
}

enum TryBegin {
    Terminal,
    Leading,
    Contended,
}

#[derive(Default)]
enum InlineSlot {
    #[default]
    Empty,
    Observer(Waker),
    Initializer(InitWaiter),
}

enum InitWaiter {
    Waiting(Waker),
    Granted,
}

impl InitWaiter {
    fn grant(&mut self) -> Waker {
        let Self::Waiting(waker) = mem::replace(self, Self::Granted) else {
            unreachable!("only waiting initializers can be granted leadership");
        };
        waker
    }
}

struct OverflowWaiters {
    initializers: WaitList<InitWaiter>,
    observers: WakerSet,
}

impl Default for OverflowWaiters {
    fn default() -> Self {
        Self {
            initializers: WaitList::new(),
            observers: WakerSet::new(),
        }
    }
}

#[derive(Default)]
struct Waiters {
    // Handles the common single-waiter contention case without allocating an arena or box.
    // An initializer uses `inline` only when `overflow` holds no queued initializers, preserving
    // strict FIFO handoff across cancellations and new arrivals.
    inline: InlineSlot,
    overflow: Option<Box<OverflowWaiters>>,
}

impl Waiters {
    const fn new() -> Self {
        Self {
            inline: InlineSlot::Empty,
            overflow: None,
        }
    }

    /// Returns `(has_no_waiters, retired_overflow)`.
    ///
    /// When the inline slot is also empty, any overflow allocation is reclaimed immediately so
    /// idle or completed cells retain zero heap storage. While an inline waiter remains, small
    /// empty overflow allocations are retained for reuse across repeated cancellations, while
    /// burst allocations above `MAX_RETAINED_OVERFLOW_CAPACITY` are dropped immediately.
    #[must_use = "drop any retired overflow storage after releasing the waiter lock"]
    fn reclaim_unused(&mut self) -> (bool, Option<Box<OverflowWaiters>>) {
        let inline_empty = matches!(self.inline, InlineSlot::Empty);
        let Some(overflow) = self.overflow.as_ref() else {
            return (inline_empty, None);
        };
        if overflow.initializers.has_occupied_slots() || !overflow.observers.is_empty() {
            return (false, None);
        }

        let retired = if inline_empty
            || overflow.initializers.capacity() > MAX_RETAINED_OVERFLOW_CAPACITY
            || overflow.observers.capacity() > MAX_RETAINED_OVERFLOW_CAPACITY
        {
            self.overflow.take()
        } else {
            None
        };
        (inline_empty, retired)
    }

    fn register_initializer(&mut self, waker: &Waker) -> WaiterKey<WaiterId> {
        let waiter = InitWaiter::Waiting(waker.clone());
        if matches!(self.inline, InlineSlot::Empty)
            && self
                .overflow
                .as_ref()
                .is_none_or(|overflow| overflow.initializers.is_empty())
        {
            self.inline = InlineSlot::Initializer(waiter);
            WaiterKey::Inline
        } else {
            let id = self.overflow_or_init().initializers.push_back(waiter);
            WaiterKey::Overflow(id)
        }
    }

    fn initializer_mut(&mut self, key: WaiterKey<WaiterId>) -> &mut InitWaiter {
        match key {
            WaiterKey::Inline => match &mut self.inline {
                InlineSlot::Initializer(waiter) => waiter,
                _ => unreachable!("inline initializer must occupy the inline slot"),
            },
            WaiterKey::Overflow(id) => self.overflow_mut().initializers.waiter_mut(id),
        }
    }

    fn grant_next_initializer(&mut self) -> Option<Waker> {
        if let InlineSlot::Initializer(waiter) = &mut self.inline {
            return Some(waiter.grant());
        }

        let overflow = self.overflow.as_mut()?;
        let (_, waiter) = overflow.initializers.unlink_first_waiter()?;
        Some(waiter.grant())
    }

    fn claim_grant(&mut self, key: WaiterKey<WaiterId>) {
        // Handoff already unlinked the grantee. Only cancellation can remove a queued waiter.
        match key {
            WaiterKey::Inline => self.inline = InlineSlot::Empty,
            WaiterKey::Overflow(id) => {
                self.overflow_mut().initializers.remove_unlinked_waiter(id);
            }
        }
    }

    fn cancel_initializer(&mut self, key: WaiterKey<WaiterId>) -> InitWaiter {
        match key {
            WaiterKey::Inline => match mem::take(&mut self.inline) {
                InlineSlot::Initializer(waiter) => waiter,
                _ => unreachable!("inline initializer must occupy the inline slot"),
            },
            WaiterKey::Overflow(id) => self.overflow_mut().initializers.remove(id),
        }
    }

    fn register_observer(&mut self, waker: &Waker) -> WaiterKey<WakerToken> {
        if matches!(self.inline, InlineSlot::Empty) {
            self.inline = InlineSlot::Observer(waker.clone());
            WaiterKey::Inline
        } else {
            let token = self.overflow_or_init().observers.insert(waker);
            WaiterKey::Overflow(token)
        }
    }

    fn update_observer(&mut self, key: &WaiterKey<WakerToken>, waker: &Waker) -> Option<Waker> {
        match key {
            WaiterKey::Inline => match &mut self.inline {
                InlineSlot::Observer(current) => update_waker(current, waker),
                _ => unreachable!("inline observer registration must occupy the inline slot"),
            },
            WaiterKey::Overflow(token) => self.overflow_mut().observers.update(token, waker),
        }
    }

    fn remove_observer(&mut self, key: WaiterKey<WakerToken>) -> Waker {
        match key {
            WaiterKey::Inline => match mem::take(&mut self.inline) {
                InlineSlot::Observer(waker) => waker,
                _ => unreachable!("inline observer registration must occupy the inline slot"),
            },
            WaiterKey::Overflow(token) => self.overflow_mut().observers.remove(token),
        }
    }

    fn overflow_or_init(&mut self) -> &mut OverflowWaiters {
        self.overflow.get_or_insert_default()
    }

    fn overflow_mut(&mut self) -> &mut OverflowWaiters {
        self.overflow
            .as_mut()
            .expect("overflow registration must have allocated waiter storage")
    }

    fn wake_all(self) {
        match self.inline {
            InlineSlot::Observer(waker) | InlineSlot::Initializer(InitWaiter::Waiting(waker)) => {
                waker.wake();
            }
            InlineSlot::Empty | InlineSlot::Initializer(InitWaiter::Granted) => {}
        }
        if let Some(overflow) = self.overflow {
            for waiter in overflow.initializers.into_values() {
                if let InitWaiter::Waiting(waker) = waiter {
                    waker.wake();
                }
            }
            overflow.observers.wake_all();
        }
    }
}

pub struct OnceState {
    state: AtomicU8,
    waiters: Mutex<Waiters>,
}

impl OnceState {
    pub const fn new(completed: bool) -> Self {
        Self {
            state: AtomicU8::new(if completed { COMPLETE } else { UNINIT }),
            waiters: Mutex::new(Waiters::new()),
        }
    }

    #[inline]
    pub fn is_completed(&self) -> bool {
        self.state.load(Ordering::Acquire) == COMPLETE
    }

    #[inline]
    pub fn is_completed_mut(&mut self) -> bool {
        *self.state.get_mut() == COMPLETE
    }

    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self.state.load(Ordering::Acquire) == POISONED
    }

    #[inline]
    pub fn is_poisoned_mut(&mut self) -> bool {
        *self.state.get_mut() == POISONED
    }

    #[inline]
    fn is_terminal(&self) -> bool {
        is_terminal(self.state.load(Ordering::Acquire))
    }

    #[inline]
    pub fn complete_mut(&mut self) {
        debug_assert_eq!(
            *self.state.get_mut() & HAS_WAITERS,
            0,
            "exclusive initialization must reset queued waiters before completing"
        );
        *self.state.get_mut() = COMPLETE;
    }

    #[inline]
    pub fn poison_mut(&mut self) {
        debug_assert_eq!(
            *self.state.get_mut() & HAS_WAITERS,
            0,
            "exclusive initialization must reset queued waiters before poisoning"
        );
        *self.state.get_mut() = POISONED;
    }

    #[inline]
    pub fn reset_mut(&mut self) {
        let prev = mem::replace(self.state.get_mut(), UNINIT);
        if prev & HAS_WAITERS != 0 {
            drop(mem::take(self.waiters.get_mut()));
        }
    }

    pub fn acquire_init(&self) -> impl Future<Output = Option<InitGuard<'_>>> + '_ {
        AcquireInit {
            once: self,
            phase: AcquirePhase::New,
        }
    }

    pub fn wait(&self) -> impl Future<Output = ()> + '_ {
        OnceWait {
            once: self,
            key: None,
        }
    }

    #[inline]
    fn try_begin_init(&self) -> TryBegin {
        let mut s = self.state.load(Ordering::Acquire);
        loop {
            if is_terminal(s) {
                return TryBegin::Terminal;
            }
            if s & RUNNING != 0 {
                return TryBegin::Contended;
            }
            match self.state.compare_exchange_weak(
                s,
                s | RUNNING,
                Ordering::Acquire,
                Ordering::Acquire,
            ) {
                Ok(_) => return TryBegin::Leading,
                Err(actual) => s = actual,
            }
        }
    }

    #[inline]
    fn finish_init(&self, terminal: u8) {
        debug_assert!(is_terminal(terminal));
        if self
            .state
            .compare_exchange(RUNNING, terminal, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            return;
        }

        self.finish_init_slow(terminal);
    }

    #[cold]
    fn finish_init_slow(&self, terminal: u8) {
        let mut waiters = self.waiters.lock();
        let drained = mem::take(&mut *waiters);
        self.state.store(terminal, Ordering::Release);
        drop(waiters);
        drained.wake_all();
    }

    #[inline]
    fn abort_init(&self) {
        if self
            .state
            .compare_exchange(RUNNING, UNINIT, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            return;
        }

        self.abort_init_slow();
    }

    #[cold]
    fn abort_init_slow(&self) {
        let mut waiters = self.waiters.lock();
        let (next_waker, retired_overflow) = self.pass_or_release_leadership(&mut waiters);
        drop(waiters);
        drop(retired_overflow);
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }

    fn pass_or_release_leadership(
        &self,
        waiters: &mut Waiters,
    ) -> (Option<Waker>, Option<Box<OverflowWaiters>>) {
        let next_waker = waiters.grant_next_initializer();
        let (all_empty, retired_overflow) = waiters.reclaim_unused();
        if next_waker.is_none() {
            let state = if all_empty { UNINIT } else { HAS_WAITERS };
            self.state.store(state, Ordering::Release);
        }
        (next_waker, retired_overflow)
    }

    #[must_use = "drop any retired overflow storage after releasing the waiter lock"]
    fn reclaim_if_unused(&self, waiters: &mut Waiters) -> Option<Box<OverflowWaiters>> {
        let (all_empty, retired_overflow) = waiters.reclaim_unused();
        if all_empty {
            // Terminal states never set HAS_WAITERS. While the bit is set, finish_init and
            // abort_init need this lock to reach a terminal state or UNINIT. A relaxed RMW
            // preserves any concurrent acquisition of RUNNING.
            self.state.fetch_and(!HAS_WAITERS, Ordering::Relaxed);
        }
        retired_overflow
    }
}

pub struct InitGuard<'a> {
    once: &'a OnceState,
}

impl InitGuard<'_> {
    #[inline]
    pub fn complete(self) {
        let once = self.once;
        mem::forget(self);
        once.finish_init(COMPLETE);
    }

    #[inline]
    pub fn poison(self) {
        let once = self.once;
        mem::forget(self);
        once.finish_init(POISONED);
    }
}

impl Drop for InitGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.once.abort_init();
    }
}

#[derive(Clone, Copy)]
enum WaiterKey<K> {
    Inline,
    Overflow(K),
}

enum AcquirePhase {
    New,
    Registered(WaiterKey<WaiterId>),
    Done,
}

struct AcquireInit<'a> {
    once: &'a OnceState,
    phase: AcquirePhase,
}

impl<'a> Future for AcquireInit<'a> {
    type Output = Option<InitGuard<'a>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let once = this.once;
        let guard = match this.phase {
            AcquirePhase::New => match once.try_begin_init() {
                TryBegin::Terminal => None,
                TryBegin::Leading => Some(InitGuard { once }),
                TryBegin::Contended => ready!(this.poll_contended(cx)),
            },
            AcquirePhase::Registered(_) if once.is_terminal() => None,
            AcquirePhase::Registered(key) => ready!(this.poll_registered(key, cx)),
            AcquirePhase::Done => panic!("Once initialization polled after completion"),
        };
        this.phase = AcquirePhase::Done;
        Poll::Ready(guard)
    }
}

impl<'a> AcquireInit<'a> {
    #[cold]
    fn poll_contended(&mut self, cx: &mut Context<'_>) -> Poll<Option<InitGuard<'a>>> {
        let once = self.once;
        let mut waiters = once.waiters.lock();
        let mut s = once.state.load(Ordering::Acquire);
        loop {
            if is_terminal(s) {
                return Poll::Ready(None);
            }
            if s & RUNNING == 0 {
                match once.state.compare_exchange_weak(
                    s,
                    s | RUNNING,
                    Ordering::Acquire,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return Poll::Ready(Some(InitGuard { once })),
                    Err(actual) => {
                        s = actual;
                        continue;
                    }
                }
            }
            if s & HAS_WAITERS != 0 {
                break;
            }
            match once.state.compare_exchange_weak(
                s,
                s | HAS_WAITERS,
                Ordering::Acquire,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => s = actual,
            }
        }

        self.phase = AcquirePhase::Registered(waiters.register_initializer(cx.waker()));
        drop(waiters);
        Poll::Pending
    }

    #[cold]
    fn poll_registered(
        &self,
        key: WaiterKey<WaiterId>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<InitGuard<'a>>> {
        let once = self.once;
        let mut waiters = once.waiters.lock();
        if once.is_terminal() {
            return Poll::Ready(None);
        }

        match waiters.initializer_mut(key) {
            InitWaiter::Waiting(current) => {
                let retired = update_waker(current, cx.waker());
                drop(waiters);
                drop(retired);
                Poll::Pending
            }
            InitWaiter::Granted => {
                waiters.claim_grant(key);
                let retired_overflow = once.reclaim_if_unused(&mut waiters);
                drop(waiters);
                drop(retired_overflow);
                Poll::Ready(Some(InitGuard { once }))
            }
        }
    }

    #[cold]
    fn drop_registered(&self, key: WaiterKey<WaiterId>) {
        let once = self.once;
        let mut waiters = once.waiters.lock();
        if once.is_terminal() {
            return;
        }

        let removed = waiters.cancel_initializer(key);
        let (next_waker, retired_overflow) = match removed {
            InitWaiter::Waiting(_) => (None, once.reclaim_if_unused(&mut waiters)),
            InitWaiter::Granted => once.pass_or_release_leadership(&mut waiters),
        };
        drop(waiters);
        drop(removed);
        drop(retired_overflow);
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

impl Drop for AcquireInit<'_> {
    #[inline]
    fn drop(&mut self) {
        let AcquirePhase::Registered(key) = self.phase else {
            return;
        };
        if !self.once.is_terminal() {
            self.drop_registered(key);
        }
    }
}

struct OnceWait<'a> {
    once: &'a OnceState,
    key: Option<WaiterKey<WakerToken>>,
}

impl Future for OnceWait<'_> {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.once.is_terminal() {
            this.key = None;
            return Poll::Ready(());
        }
        this.poll_slow(cx)
    }
}

impl OnceWait<'_> {
    #[cold]
    fn poll_slow(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Self { once, key } = self;
        let mut waiters = once.waiters.lock();
        if let Some(k) = key {
            if once.is_terminal() {
                *key = None;
                return Poll::Ready(());
            }

            let retired_waker = waiters.update_observer(k, cx.waker());
            drop(waiters);
            drop(retired_waker);
            return Poll::Pending;
        }

        let mut s = once.state.load(Ordering::Acquire);
        while s & HAS_WAITERS == 0 {
            if is_terminal(s) {
                return Poll::Ready(());
            }
            match once.state.compare_exchange_weak(
                s,
                s | HAS_WAITERS,
                Ordering::Acquire,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => s = actual,
            }
        }

        *key = Some(waiters.register_observer(cx.waker()));
        drop(waiters);
        Poll::Pending
    }

    #[cold]
    fn drop_registered(&self, key: WaiterKey<WakerToken>) {
        let once = self.once;
        let mut waiters = once.waiters.lock();
        if once.is_terminal() {
            return;
        }

        let removed_waker = waiters.remove_observer(key);
        let retired_overflow = once.reclaim_if_unused(&mut waiters);
        drop(waiters);
        drop(removed_waker);
        drop(retired_overflow);
    }
}

impl Drop for OnceWait<'_> {
    #[inline]
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        if !self.once.is_terminal() {
            self.drop_registered(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use super::*;
    use crate::test_support::poll_once;

    #[test]
    fn reclaims_overflow_storage_when_all_waiters_leave() {
        let once = OnceState::new(false);

        // Burst overflow waiters cancelling while the inline waiter stays pending must release
        // large overflow storage immediately while retaining `HAS_WAITERS` for the inline waiter.
        let mut observers = (0..16).map(|_| Box::pin(once.wait())).collect::<Vec<_>>();
        for observer in &mut observers {
            assert!(poll_once(observer.as_mut()).is_pending());
        }
        assert!(once.waiters.lock().overflow.is_some());
        observers.truncate(1);
        assert_eq!(once.state.load(Ordering::Acquire), HAS_WAITERS);
        assert!(once.waiters.lock().overflow.is_none());

        // Small overflow churn retains bounded capacity while the inline waiter remains, then
        // releases all storage once the last waiter leaves.
        let mut small_overflow = (0..2).map(|_| Box::pin(once.wait())).collect::<Vec<_>>();
        for observer in &mut small_overflow {
            assert!(poll_once(observer.as_mut()).is_pending());
        }
        drop(small_overflow);
        assert!(once.waiters.lock().overflow.is_some());
        drop(observers);
        assert_eq!(once.state.load(Ordering::Acquire), UNINIT);
        assert!(once.waiters.lock().overflow.is_none());

        // Overflow candidate claiming a grant as the last waiter must also release overflow storage
        // before completion takes the lock-free fast path.
        let Poll::Ready(Some(first_guard)) = poll_once(pin!(once.acquire_init())) else {
            panic!("first caller should acquire leadership");
        };
        let mut inline_candidate = Box::pin(once.acquire_init());
        let mut overflow_candidate = pin!(once.acquire_init());
        assert!(poll_once(inline_candidate.as_mut()).is_pending());
        assert!(poll_once(overflow_candidate.as_mut()).is_pending());
        assert!(once.waiters.lock().overflow.is_some());

        drop(inline_candidate);
        drop(first_guard);
        let Poll::Ready(Some(second_guard)) = poll_once(overflow_candidate.as_mut()) else {
            panic!("remaining candidate should receive leadership");
        };
        assert_eq!(once.state.load(Ordering::Acquire), RUNNING);
        assert!(once.waiters.lock().overflow.is_none());

        second_guard.complete();
        assert!(once.is_completed());
        assert!(once.waiters.lock().overflow.is_none());
    }
}
