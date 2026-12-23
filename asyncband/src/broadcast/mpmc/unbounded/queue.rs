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

//! Segment-backed MPMC unbounded broadcast engine.
//!
//! Versions `[0, 8)` live inline in [`Shared`] so short-lived or idle channels allocate zero heap
//! segments. Versions `>= 8` live in uniform `Arc`-owned [`Segment`] blocks of [`SEG_CAP`] slots
//! (`[8, 256)` in the `base = 0` segment, then `[256 * k, 256 * (k + 1))`). Publishers take a
//! 4-shard reader guard (`ShardedRwLock`) that pins `anchor_seg` while advancing the hot-path
//! `tail_ptr` lock-free across segment boundaries; subscription updates and anchor reclamation
//! take exclusive write access so retired segments drop immediately without epoch garbage
//! collection.

use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::ops::DerefMut;
use std::panic::RefUnwindSafe;
use std::panic::UnwindSafe;
use std::process;
use std::ptr;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicPtr;
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;

use crate::broadcast::mpmc::common::Received;
use crate::broadcast::mpmc::error::RecvError;
use crate::broadcast::mpmc::error::TryRecvError;
use crate::broadcast::mpmc::unbounded::waiters::BroadcastWake;
use crate::broadcast::mpmc::unbounded::waiters::WakeToken;
use crate::internal::mutex::Mutex;

const INLINE_CAP: usize = 8;
pub const SEG_CAP: usize = 256;
const SEG_MASK: usize = SEG_CAP - 1;
const SHARDS: usize = 4;
const CACHE_LINE: usize = 128;
// Under continuous multi-producer saturation `try_write()` cannot catch an idle window, so
// fall back to a blocking `write()` once `tail_ptr` moves this many versions past `anchor_seg`.
const ANCHOR_LAG_LIMIT: u64 = (256 * SEG_CAP) as u64;

#[cfg(target_has_atomic = "64")]
pub struct CounterU64(AtomicU64);

#[cfg(target_has_atomic = "64")]
impl CounterU64 {
    const FAST_LIMIT: u64 = u64::MAX - (1 << 32);

    pub const fn new(val: u64) -> Self {
        Self(AtomicU64::new(val))
    }

    #[inline(always)]
    pub fn load(&self, ordering: Ordering) -> u64 {
        self.0.load(ordering)
    }

    #[inline(always)]
    pub fn store(&self, val: u64, ordering: Ordering) {
        self.0.store(val, ordering);
    }

    #[inline(always)]
    pub fn fetch_add(&self, delta: u64, ordering: Ordering) {
        self.0.fetch_add(delta, ordering);
    }

    #[inline(always)]
    pub fn claim_next(&self) -> Option<u64> {
        let claimed = if self.0.load(Ordering::Relaxed) < Self::FAST_LIMIT {
            let prev = self.0.fetch_add(1, Ordering::SeqCst);
            if prev == u64::MAX {
                process::abort();
            }
            prev
        } else {
            self.claim_next_slow()
        };
        (claimed != u64::MAX).then_some(claimed)
    }

    #[cold]
    #[inline(never)]
    fn claim_next_slow(&self) -> u64 {
        let mut cur = self.0.load(Ordering::Relaxed);
        loop {
            let Some(next) = cur.checked_add(1) else {
                return u64::MAX;
            };
            match self
                .0
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::Relaxed)
            {
                Ok(_) => return cur,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[cfg(not(target_has_atomic = "64"))]
pub struct CounterU64(Mutex<u64>);

#[cfg(not(target_has_atomic = "64"))]
impl CounterU64 {
    pub const fn new(val: u64) -> Self {
        Self(Mutex::new(val))
    }

    #[inline]
    pub fn load(&self, _ordering: Ordering) -> u64 {
        *self.0.lock()
    }

    #[inline]
    pub fn store(&self, val: u64, _ordering: Ordering) {
        *self.0.lock() = val;
    }

    #[inline]
    pub fn fetch_add(&self, delta: u64, _ordering: Ordering) {
        let mut guard = self.0.lock();
        *guard = guard.wrapping_add(delta);
    }

    #[inline]
    pub fn claim_next(&self) -> Option<u64> {
        let mut guard = self.0.lock();
        let prev = *guard;
        *guard = prev.checked_add(1)?;
        Some(prev)
    }
}

#[repr(C)]
pub struct MsgSlot<T> {
    pub state: AtomicUsize,
    pub msg: UnsafeCell<MaybeUninit<Arc<T>>>,
}

impl<T> MsgSlot<T> {
    const fn empty() -> Self {
        Self {
            state: AtomicUsize::new(0),
            msg: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    /// Reclaims one unread receiver's share of an initialized slot, returning the payload if this
    /// caller decrements the remaining reader count to zero.
    ///
    /// # Safety
    ///
    /// `state` must be a non-zero value loaded with `Ordering::Acquire` from `self.state`, and the
    /// caller must own one unread reference counted in `self.state`.
    #[inline]
    unsafe fn reclaim_unread(&self, state: usize) -> Option<Arc<T>> {
        if state == 1 {
            // SAFETY: `state == 1` loaded with `Acquire` proves this caller is the last reader
            // and synchronizes with the publisher's write and all prior readers' clones.
            let msg = unsafe { (*self.msg.get()).assume_init_read() };
            self.state.store(0, Ordering::Relaxed);
            Some(msg)
        } else if self.state.fetch_sub(1, Ordering::AcqRel) == 1 {
            // SAFETY: `AcqRel` decrement to 0 synchronizes with every prior reader's clone, so
            // this caller now has exclusive ownership of the initialized `Arc<T>`.
            Some(unsafe { (*self.msg.get()).assume_init_read() })
        } else {
            None
        }
    }
}

struct Segment<T> {
    base: u64,
    next: OnceLock<Arc<Segment<T>>>,
    slots: [MsgSlot<T>; SEG_CAP],
    #[cfg(test)]
    live_slots: Arc<AtomicUsize>,
}

impl<T> Segment<T> {
    #[inline(always)]
    fn slot_ptr(seg: &Arc<Self>, offset: usize) -> NonNull<MsgSlot<T>> {
        debug_assert!(offset < SEG_CAP);
        // SAFETY: `Arc::as_ptr` preserves provenance over `slots`, and `offset < SEG_CAP`.
        unsafe {
            let slots = (&raw const (*Arc::as_ptr(seg)).slots).cast::<MsgSlot<T>>();
            NonNull::new_unchecked(slots.add(offset).cast_mut())
        }
    }

    #[inline]
    fn next_or_init(&self, shared: &Shared<T>) -> Arc<Self> {
        if let Some(next) = self.next.get() {
            return next.clone();
        }
        // Serialize cold segment allocation through `first_next` so concurrent boundary publishers
        // avoid contended `OnceLock` broadcast wakeups while keeping `next.get()` lock-free.
        let _guard = shared.first_next.lock();
        self.next
            .get_or_init(|| shared.alloc_segment(self.base + SEG_CAP as u64))
            .clone()
    }
}

impl<T> Drop for Segment<T> {
    fn drop(&mut self) {
        #[cfg(test)]
        self.live_slots.fetch_sub(
            if self.base == 0 {
                SEG_CAP - INLINE_CAP
            } else {
                SEG_CAP
            },
            Ordering::AcqRel,
        );
        // Unlink iteratively so dropping a long lagging chain cannot overflow the stack.
        let mut cur = self.next.take();
        while let Some(seg) = cur {
            match Arc::try_unwrap(seg) {
                Ok(mut owned) => cur = owned.next.take(),
                Err(_) => break,
            }
        }
    }
}

#[repr(C)]
struct Shard {
    readers: AtomicUsize,
    pad: MaybeUninit<[u8; CACHE_LINE.saturating_sub(size_of::<AtomicUsize>())]>,
}

impl Shard {
    // Mark the shard being drained in the same word as its reader count. The last reader
    // can then decide whether to signal the writer from the decrement alone.
    const DRAINING: usize = 1;
    const READER: usize = 2;

    const fn new() -> Self {
        Self {
            readers: AtomicUsize::new(0),
            pad: MaybeUninit::uninit(),
        }
    }

    #[inline(always)]
    fn enter(&self) {
        if self.readers.fetch_add(Self::READER, Ordering::SeqCst) > isize::MAX as usize {
            process::abort();
        }
    }
}

/// Sharded reader-writer lock that avoids reader cache-line contention across concurrent
/// publishers while blocking new fast-path readers once a writer starts draining.
#[repr(C)]
struct ShardedRwLock<T> {
    writer: Mutex<()>,
    drain: Mutex<()>,
    drained: Condvar,
    writing: AtomicBool,
    next_shard: AtomicUsize,
    data: UnsafeCell<T>,
    pad_header: MaybeUninit<[u8; CACHE_LINE]>,
    shards: [Shard; SHARDS],
}

// SAFETY: `ShardedRwLock<T>` owns `T` and enforces shared `&T` access for concurrent readers and
// exclusive `&mut T` access for writers via `writer`, `writing`, and per-shard counters.
unsafe impl<T: Send> Send for ShardedRwLock<T> {}
unsafe impl<T: Send + Sync> Sync for ShardedRwLock<T> {}

impl<T> ShardedRwLock<T> {
    const fn new(value: T) -> Self {
        Self {
            writer: Mutex::new(()),
            drain: Mutex::new(()),
            drained: Condvar::new(),
            writing: AtomicBool::new(false),
            next_shard: AtomicUsize::new(1),
            data: UnsafeCell::new(value),
            pad_header: MaybeUninit::uninit(),
            shards: [const { Shard::new() }; SHARDS],
        }
    }

    #[inline]
    fn assign_shard(&self) -> usize {
        self.next_shard.fetch_add(1, Ordering::Relaxed) & (SHARDS - 1)
    }

    #[inline(always)]
    fn read(&self, shard_idx: usize) -> ReadGuard<'_, T> {
        let shard = &self.shards[shard_idx];
        // Pair this increment and recheck with the writer's SeqCst store and shard scan.
        shard.enter();
        if !self.writing.load(Ordering::SeqCst) {
            return ReadGuard { lock: self, shard };
        }
        self.release_read(shard);
        self.read_slow(shard)
    }

    #[inline(always)]
    fn release_read(&self, shard: &Shard) {
        let prev = shard.readers.fetch_sub(Shard::READER, Ordering::Release);
        if prev == (Shard::READER | Shard::DRAINING) {
            self.notify_writer();
        }
    }

    #[cold]
    #[inline(never)]
    fn notify_writer(&self) {
        // Synchronize with the writer's check before signaling so it cannot miss the wakeup.
        drop(self.drain.lock());
        self.drained.notify_one();
    }

    #[cold]
    #[inline(never)]
    fn read_slow<'a>(&'a self, shard: &'a Shard) -> ReadGuard<'a, T> {
        let _writer = self.writer.lock();
        shard.enter();
        ReadGuard { lock: self, shard }
    }

    fn write(&self) -> WriteGuard<'_, T> {
        let writer = self.writer.lock();
        self.writing.store(true, Ordering::SeqCst);
        for shard in &self.shards {
            if shard.readers.load(Ordering::SeqCst) != 0 {
                self.drain_shard(shard);
            }
        }
        WriteGuard { lock: self, writer }
    }

    #[cold]
    fn drain_shard(&self, shard: &Shard) {
        // Only the writer holding the writer mutex can wait here. Mark before rechecking so a
        // racing last reader either sees the bit or leaves before the acquire load.
        let mut guard = self.drain.lock();
        shard.readers.fetch_or(Shard::DRAINING, Ordering::Relaxed);
        while shard.readers.load(Ordering::Acquire) != Shard::DRAINING {
            guard = self
                .drained
                .wait(guard)
                .unwrap_or_else(PoisonError::into_inner);
        }
        shard.readers.fetch_and(!Shard::DRAINING, Ordering::Relaxed);
    }

    fn try_write(&self) -> Option<WriteGuard<'_, T>> {
        if self.writing.load(Ordering::Relaxed)
            || self
                .shards
                .iter()
                .any(|s| s.readers.load(Ordering::Relaxed) != 0)
        {
            return None;
        }
        let writer = self.writer.try_lock()?;
        self.writing.store(true, Ordering::SeqCst);
        if self
            .shards
            .iter()
            .any(|s| s.readers.load(Ordering::SeqCst) != 0)
        {
            self.writing.store(false, Ordering::Release);
            return None;
        }
        Some(WriteGuard { lock: self, writer })
    }

    #[cfg(test)]
    fn is_unlocked(&self) -> bool {
        self.try_write().is_some()
    }
}

struct ReadGuard<'a, T> {
    lock: &'a ShardedRwLock<T>,
    shard: &'a Shard,
}

impl<T> Deref for ReadGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding a non-zero shard reader count prevents any active `WriteGuard`.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> Drop for ReadGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.release_read(self.shard);
    }
}

struct WriteGuard<'a, T> {
    lock: &'a ShardedRwLock<T>,
    #[expect(
        dead_code,
        reason = "exclude writers and slow readers until the guard drops"
    )]
    writer: MutexGuard<'a, ()>,
}

impl<T> Deref for WriteGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Exclusive writer ownership with all shard reader counts drained to zero.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> DerefMut for WriteGuard<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Exclusive writer ownership with all shard reader counts drained to zero.
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T> Drop for WriteGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.writing.store(false, Ordering::Release);
    }
}

struct State<T> {
    /// Oldest heap segment still reachable from `tail_ptr` by concurrent publishers holding a
    /// `ReadGuard`. Kept pinned until a `WriteGuard` advances it to `tail_ptr`.
    anchor_seg: Option<Arc<Segment<T>>>,
}

pub struct Subscription<T> {
    pub cursor: u64,
    seg: Option<Arc<Segment<T>>>,
    slot_ptr: NonNull<MsgSlot<T>>,
    wait_token: Option<WakeToken>,
}

impl<T> UnwindSafe for Subscription<T> {}
impl<T> RefUnwindSafe for Subscription<T> {}

struct DrainGuard<'a, T> {
    shared: &'a Shared<T>,
    cursor: u64,
    end: u64,
    seg: Option<Arc<Segment<T>>>,
    reclaimed: u64,
}

impl<T> DrainGuard<'_, T> {
    fn flush_reclaimed(&mut self) {
        let reclaimed = self.reclaimed;
        if reclaimed != 0 {
            self.reclaimed = 0;
            self.shared
                .reclaimed
                .fetch_add(reclaimed, Ordering::Release);
        }
    }

    #[inline(always)]
    fn reclaim_slot(shared: &Shared<T>, slot: &MsgSlot<T>) -> Option<Arc<T>> {
        let mut slot_state = slot.state.load(Ordering::Acquire);
        if slot_state == 0 {
            slot_state = shared.wait_for_inflight_slot(slot);
        }
        // SAFETY: `slot_state` is non-zero and loaded with `Acquire`, and this dropped
        // receiver owned one unread share of `slot`.
        unsafe { slot.reclaim_unread(slot_state) }
    }

    fn drain(&mut self) {
        let shared = self.shared;
        let inline_end = self.end.min(INLINE_CAP as u64);
        if self.cursor < inline_end {
            let start = self.cursor as usize;
            let stop = inline_end as usize;
            for slot in &shared.first_slots[start..stop] {
                let msg = Self::reclaim_slot(shared, slot);
                // Advance before dropping the payload so unwinding resumes at the next unread slot.
                self.cursor += 1;
                if let Some(msg) = msg {
                    self.reclaimed += 1;
                    if self.cursor == self.end {
                        self.flush_reclaimed();
                    }
                    drop(msg);
                }
            }
            if self.cursor == self.end {
                self.flush_reclaimed();
                return;
            }
        }

        while self.cursor < self.end {
            let last_msg = {
                let seg = self
                    .seg
                    .as_deref()
                    .expect("backlog past inline segment requires allocated heap segment");
                let start = (self.cursor - seg.base) as usize;
                let stop = (self.end - seg.base).min(SEG_CAP as u64) as usize;
                let (last, prefix) = seg.slots[start..stop]
                    .split_last()
                    .expect("active drain segment must contain at least one unread slot");
                let mut cursor = self.cursor;
                let mut reclaimed = self.reclaimed;
                for slot in prefix {
                    let msg = Self::reclaim_slot(shared, slot);
                    cursor += 1;
                    if let Some(msg) = msg {
                        reclaimed += 1;
                        self.cursor = cursor;
                        self.reclaimed = reclaimed;
                        drop(msg);
                    }
                }
                let last_msg = Self::reclaim_slot(shared, last);
                cursor += 1;
                if last_msg.is_some() {
                    reclaimed += 1;
                }
                self.cursor = cursor;
                self.reclaimed = reclaimed;
                last_msg
            };

            if self.cursor == self.end {
                self.seg = None;
            } else {
                self.seg = self.seg.take().map(|s| s.next_or_init(shared));
            }
            self.flush_reclaimed();
            drop(last_msg);
        }
    }
}

impl<T> Drop for DrainGuard<'_, T> {
    fn drop(&mut self) {
        self.drain();
    }
}

#[repr(C)]
pub struct Shared<T> {
    live_receivers: AtomicUsize,
    inline_subs: AtomicUsize,
    senders: AtomicUsize,
    has_heap_segs: AtomicBool,
    detached_slot: MsgSlot<T>,
    first_next: Mutex<Option<Arc<Segment<T>>>>,
    #[cfg(test)]
    live_slots: Arc<AtomicUsize>,
    marker: PhantomData<Arc<T>>,

    // Inline `[0, 8)` slots (`128 B`) are cold once heap segments start, isolating read-mostly
    // metadata from `tail_ptr` and `tail`.
    first_slots: [MsgSlot<T>; INLINE_CAP],

    tail_ptr: AtomicPtr<Segment<T>>,
    pad_tail_ptr: MaybeUninit<[u8; CACHE_LINE.saturating_sub(size_of::<AtomicPtr<()>>())]>,

    tail: CounterU64,
    pad_tail: MaybeUninit<[u8; CACHE_LINE.saturating_sub(size_of::<CounterU64>())]>,

    // `shards[SHARDS - 1].pad` separates the last shard from `reclaimed`.
    state: ShardedRwLock<State<T>>,

    reclaimed: CounterU64,
    pad_reclaimed: MaybeUninit<[u8; CACHE_LINE.saturating_sub(size_of::<CounterU64>())]>,

    // Isolated on its own cache line so waiter parking/notification does not invalidate
    // `live_receivers` or `reclaimed`.
    pub wake: BroadcastWake,
}

// SAFETY: `Shared<T>` distributes `Arc<T>` clones to receivers and reclaims unread `Arc<T>` slots
// on drop. `T: Send + Sync` ensures `Arc<T>` is `Send + Sync`, and slot reads/writes synchronize
// via per-slot `AtomicUsize` state transitions and `ShardedRwLock`.
unsafe impl<T: Send + Sync> Send for Shared<T> {}
unsafe impl<T: Send + Sync> Sync for Shared<T> {}
impl<T> UnwindSafe for Shared<T> {}
impl<T> RefUnwindSafe for Shared<T> {}

impl<T> Shared<T> {
    pub fn channel() -> (Arc<Self>, Subscription<T>) {
        let shared = Arc::new(Self {
            live_receivers: AtomicUsize::new(1),
            inline_subs: AtomicUsize::new(1),
            senders: AtomicUsize::new(1),
            has_heap_segs: AtomicBool::new(false),
            detached_slot: MsgSlot::empty(),
            first_next: Mutex::new(None),
            #[cfg(test)]
            live_slots: Arc::new(AtomicUsize::new(0)),
            marker: PhantomData,
            first_slots: [const { MsgSlot::empty() }; INLINE_CAP],
            tail_ptr: AtomicPtr::new(ptr::null_mut()),
            pad_tail_ptr: MaybeUninit::uninit(),
            tail: CounterU64::new(0),
            pad_tail: MaybeUninit::uninit(),
            state: ShardedRwLock::new(State { anchor_seg: None }),
            reclaimed: CounterU64::new(0),
            pad_reclaimed: MaybeUninit::uninit(),
            wake: BroadcastWake::new(),
        });
        let sub = Subscription {
            cursor: 0,
            seg: None,
            slot_ptr: shared.first_slot_ptr(0),
            wait_token: None,
        };
        (shared, sub)
    }

    #[inline(always)]
    fn first_slot_ptr(&self, offset: usize) -> NonNull<MsgSlot<T>> {
        debug_assert!(offset < INLINE_CAP);
        // SAFETY: `self.first_slots.as_ptr()` carries provenance over all `INLINE_CAP` slots.
        unsafe { NonNull::new_unchecked(self.first_slots.as_ptr().add(offset).cast_mut()) }
    }

    #[inline(always)]
    fn is_detached(&self, sub: &Subscription<T>) -> bool {
        ptr::eq(sub.slot_ptr.as_ptr(), &self.detached_slot)
    }

    #[inline]
    fn alloc_segment(&self, base: u64) -> Arc<Segment<T>> {
        #[cfg(test)]
        self.live_slots.fetch_add(
            if base == 0 {
                SEG_CAP - INLINE_CAP
            } else {
                SEG_CAP
            },
            Ordering::AcqRel,
        );
        Arc::new(Segment {
            base,
            next: OnceLock::new(),
            slots: [const { MsgSlot::empty() }; SEG_CAP],
            #[cfg(test)]
            live_slots: self.live_slots.clone(),
        })
    }

    #[inline]
    fn first_heap_or_init(&self) -> Arc<Segment<T>> {
        let mut guard = self.first_next.lock();
        let seg = guard.get_or_insert_with(|| self.alloc_segment(0)).clone();
        self.has_heap_segs.store(true, Ordering::SeqCst);
        seg
    }

    #[inline]
    pub fn clone_sender(&self) -> usize {
        self.senders.fetch_add(1, Ordering::Relaxed);
        self.state.assign_shard()
    }

    #[inline]
    pub fn drop_sender(&self) {
        if self.senders.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.wake.notify_if_waiting();
            if self.has_heap_segs.load(Ordering::SeqCst) {
                self.release_tail_on_disconnect();
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn release_tail_on_disconnect(&self) {
        let (old_anchor, old_first) = {
            let mut state = self.state.write();
            self.tail_ptr.store(ptr::null_mut(), Ordering::Release);
            let old_anchor = state.anchor_seg.take();
            let mut first_guard = self.first_next.lock();
            let old_first = if self.inline_subs.load(Ordering::SeqCst) == 0 {
                first_guard.take()
            } else {
                None
            };
            let has_first = first_guard.is_some();
            drop(first_guard);
            self.has_heap_segs.store(has_first, Ordering::Release);
            (old_anchor, old_first)
        };
        drop((old_anchor, old_first));
    }

    #[inline]
    pub fn is_disconnected(&self) -> bool {
        self.senders.load(Ordering::Acquire) == 0
    }

    #[inline]
    pub fn unread_from(&self, cursor: u64) -> usize {
        usize::try_from(self.tail.load(Ordering::Acquire).saturating_sub(cursor))
            .unwrap_or(usize::MAX)
    }

    pub fn retained_message_count(&self) -> usize {
        if self.live_receivers.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let reclaimed = self.reclaimed.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);
        usize::try_from(tail.saturating_sub(reclaimed)).unwrap_or(usize::MAX)
    }

    #[inline(always)]
    pub fn send(&self, shard: usize, msg: T) {
        if self.live_receivers.load(Ordering::Relaxed) == 0 {
            self.send_zero_receivers_cold(shard, msg);
            return;
        }
        self.send_arc(shard, Arc::new(msg));
    }

    #[inline(always)]
    fn detached_subscription(&self, cursor: u64) -> Subscription<T> {
        Subscription {
            cursor,
            seg: None,
            slot_ptr: NonNull::from(&self.detached_slot),
            wait_token: None,
        }
    }

    /// Initializes an empty message slot and publishes it to `live_rcvs` receivers.
    ///
    /// # Safety
    ///
    /// The caller must hold exclusive write ownership of `slot` (its version was uniquely claimed
    /// and any earlier value fully reclaimed) and `live_rcvs` must be non-zero.
    #[inline(always)]
    unsafe fn write_slot(slot: &MsgSlot<T>, live_rcvs: usize, arc_msg: Arc<T>) {
        // SAFETY: Caller guarantees exclusive access to an empty slot for this version.
        unsafe { (*slot.msg.get()).write(arc_msg) };
        slot.state.store(live_rcvs, Ordering::SeqCst);
    }

    #[inline(always)]
    fn send_arc(&self, shard: usize, arc_msg: Arc<T>) {
        let state = self.state.read(shard);
        // `ReadGuard` synchronizes with prior `WriteGuard` updates, and an active sender excludes
        // lock-free disconnected receiver drops, so `live_receivers` is stable while `state` lives.
        let live_rcvs = self.live_receivers.load(Ordering::Relaxed);
        if live_rcvs == 0 {
            self.finish_discard(state, arc_msg);
            return;
        }
        let Some(version) = self.tail.claim_next() else {
            drop(state);
            Self::drop_and_panic_overflow(arc_msg);
        };

        let ptr = self.tail_ptr.load(Ordering::Acquire);
        if !ptr.is_null() {
            // SAFETY: While `state` (`ReadGuard`) is held, `state.anchor_seg` keeps every segment
            // from `anchor_seg` through `tail_ptr` alive and immovable.
            let seg = unsafe { &*ptr };
            let offset = version.wrapping_sub(seg.base);
            if offset < SEG_CAP as u64 {
                // SAFETY: `version` was uniquely claimed and maps to `seg.slots[offset]`.
                unsafe { Self::write_slot(&seg.slots[offset as usize], live_rcvs, arc_msg) };
                drop(state);
                self.wake.notify_if_waiting();
                return;
            }
        } else if version < INLINE_CAP as u64 {
            // SAFETY: `version < INLINE_CAP` was uniquely claimed and maps to
            // `first_slots[version]`.
            unsafe { Self::write_slot(&self.first_slots[version as usize], live_rcvs, arc_msg) };
            drop(state);
            self.wake.notify_if_waiting();
            return;
        }

        let lag = self.publish_slow(&state, ptr, version, live_rcvs, arc_msg);
        drop(state);
        self.wake.notify_if_waiting();
        if let Some(lag) = lag {
            self.maybe_advance_anchor(lag);
        }
    }

    #[inline(always)]
    fn claim_discarded<V>(&self, state: ReadGuard<'_, State<T>>, val: V) {
        let ok = self.tail.claim_next().is_some();
        if ok {
            self.reclaimed.fetch_add(1, Ordering::Relaxed);
        }
        drop(state);
        drop(val);
        assert!(ok, "broadcast channel version counter overflowed");
    }

    #[cold]
    #[inline(never)]
    fn send_zero_receivers_cold(&self, shard: usize, msg: T) {
        let state = self.state.read(shard);
        if self.live_receivers.load(Ordering::Acquire) == 0 {
            self.claim_discarded(state, msg);
            return;
        }
        drop(state);
        self.send_arc(shard, Arc::new(msg));
    }

    #[cold]
    #[inline(never)]
    fn finish_discard(&self, state: ReadGuard<'_, State<T>>, arc_msg: Arc<T>) {
        self.claim_discarded(state, arc_msg);
    }

    #[cold]
    #[inline(never)]
    fn drop_and_panic_overflow<V>(value: V) -> ! {
        drop(value);
        panic!("broadcast channel version counter overflowed");
    }

    #[cold]
    #[inline(never)]
    fn publish_slow(
        &self,
        state: &State<T>,
        ptr: *mut Segment<T>,
        version: u64,
        live_rcvs: usize,
        arc_msg: Arc<T>,
    ) -> Option<u64> {
        let mut cur = if ptr.is_null() {
            self.first_heap_or_init()
        } else {
            // SAFETY: `state` (`ReadGuard`) keeps `anchor_seg -> ... -> ptr` alive.
            let seg = unsafe { &*ptr };
            if version < seg.base {
                // Another publisher advanced `tail_ptr` ahead of `version`; walk from `anchor_seg`,
                // which cannot advance past an active `ReadGuard`'s claimed version.
                let mut back = state
                    .anchor_seg
                    .as_deref()
                    .expect("anchor_seg must exist while tail_ptr is non-null");
                while version - back.base >= SEG_CAP as u64 {
                    back = back
                        .next
                        .get()
                        .expect("segments between anchor_seg and tail_ptr must be linked");
                }
                // SAFETY: `version` was uniquely claimed and belongs to `back`.
                unsafe {
                    Self::write_slot(
                        &back.slots[(version - back.base) as usize],
                        live_rcvs,
                        arc_msg,
                    );
                }
                return None;
            }
            seg.next_or_init(self)
        };

        while version - cur.base >= SEG_CAP as u64 {
            cur = cur.next_or_init(self);
        }
        let target_base = cur.base;
        let mut advanced_tail = false;
        if !ptr.is_null() {
            let target_ptr = Arc::as_ptr(&cur).cast_mut();
            let mut tip = ptr;
            // SAFETY: While `ReadGuard` is held, `tail_ptr` is never cleared to null and every
            // observed segment remains alive via `state.anchor_seg`.
            while !tip.is_null() && unsafe { (*tip).base } < target_base {
                match self.tail_ptr.compare_exchange_weak(
                    tip,
                    target_ptr,
                    Ordering::Release,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        advanced_tail = true;
                        break;
                    }
                    Err(actual) => tip = actual,
                }
            }
        }
        // SAFETY: `version` was uniquely claimed and belongs to `cur`.
        unsafe {
            Self::write_slot(
                &cur.slots[(version - cur.base) as usize],
                live_rcvs,
                arc_msg,
            );
        }

        if ptr.is_null() {
            return (version == INLINE_CAP as u64 || (version as usize & SEG_MASK) == 0)
                .then_some(u64::MAX);
        }
        // Trigger anchor advancement from the publisher that won the `tail_ptr` CAS so a preempted
        // boundary-0 publisher taking the fast path later cannot silently drop the trigger.
        advanced_tail.then(|| {
            let anchor_base = state.anchor_seg.as_ref().map_or(0, |a| a.base);
            target_base.saturating_sub(anchor_base)
        })
    }

    #[cold]
    #[inline(never)]
    fn maybe_advance_anchor(&self, lag: u64) {
        let mut state = match self.state.try_write() {
            Some(guard) => guard,
            None if lag >= ANCHOR_LAG_LIMIT => self.state.write(),
            None => return,
        };
        if let Some(anchor) = &state.anchor_seg {
            // The write guard pins the tail on this chain. Only the initial anchor needs to
            // publish the tail and coordinate with inline receivers through `first_next`.
            let tip = self.tail_ptr.load(Ordering::Relaxed);
            if ptr::eq(Arc::as_ptr(anchor), tip) {
                return;
            }
            let mut next = anchor;
            while !ptr::eq(Arc::as_ptr(next), tip) {
                next = next
                    .next
                    .get()
                    .expect("tail_ptr must be reachable from anchor_seg");
            }
            let next = next.clone();
            let old = state.anchor_seg.replace(next);
            drop(state);
            drop(old);
            return;
        }

        // Only a publisher installs the initial anchor. A receiver retry may have raced the
        // last sender releasing it.
        if self.is_disconnected() || self.live_receivers.load(Ordering::Acquire) == 0 {
            return;
        }
        let Some(first) = self.first_next.lock().clone() else {
            return;
        };
        let mut walked = &first;
        while let Some(next) = walked.next.get() {
            walked = next;
        }
        let new_anchor = walked.clone();

        // Publish non-null `tail_ptr` (`SeqCst`) before checking `inline_subs` (`SeqCst`) so a
        // concurrent `advance_receiver_seg` clearing the last inline subscriber cannot miss both
        // `tail_ptr != null` and our `first_next` cleanup.
        self.tail_ptr
            .store(Arc::as_ptr(&new_anchor).cast_mut(), Ordering::SeqCst);
        state.anchor_seg = Some(new_anchor);
        self.has_heap_segs.store(true, Ordering::SeqCst);
        let old_first = if self.inline_subs.load(Ordering::SeqCst) == 0 {
            self.first_next.lock().take()
        } else {
            None
        };
        drop(state);
        drop(old_first);
    }

    pub fn subscribe(&self) -> Subscription<T> {
        let mut state = self.state.write();
        let start = self.tail.load(Ordering::Relaxed);
        if start >= INLINE_CAP as u64 {
            // Publish `has_heap_segs = true` (`SeqCst`) before reading `senders` so a racing
            // last-sender `drop_sender` cannot skip `release_tail_on_disconnect`.
            self.has_heap_segs.store(true, Ordering::SeqCst);
        }
        if self.senders.load(Ordering::SeqCst) == 0 {
            if state.anchor_seg.is_none() && self.first_next.lock().is_none() {
                self.has_heap_segs.store(false, Ordering::Release);
            }
            return self.detached_subscription(start);
        }

        let (seg, slot_ptr, old_anchor, old_first) = if start < INLINE_CAP as u64 {
            self.inline_subs.fetch_add(1, Ordering::AcqRel);
            (None, self.first_slot_ptr(start as usize), None, None)
        } else {
            let target_base = start & !(SEG_MASK as u64);
            let mut cur = if let Some(anchor) = state.anchor_seg.as_ref() {
                anchor.clone()
            } else {
                // `anchor_seg` is not installed yet: always attach to `first_next` when present
                // (even if `target_base > 0`) so existing receivers stay on one connected chain.
                let mut first_guard = self.first_next.lock();
                if let Some(first) = first_guard.as_ref() {
                    if self.inline_subs.load(Ordering::Acquire) > 0 {
                        first.clone()
                    } else {
                        first_guard.take().expect("checked Some above")
                    }
                } else if self.inline_subs.load(Ordering::Acquire) > 0 {
                    first_guard.insert(self.alloc_segment(0)).clone()
                } else {
                    self.alloc_segment(target_base)
                }
            };
            while cur.base < target_base {
                cur = cur.next_or_init(self);
            }

            let (old_anchor, old_first) = if state
                .anchor_seg
                .as_ref()
                .is_none_or(|existing| cur.base > existing.base)
            {
                // Pair `SeqCst` publication of `tail_ptr` with `inline_subs` load so a concurrent
                // `advance_receiver_seg` dropping the last inline subscriber always cleans up
                // `first_next` if we observe `inline_subs > 0`.
                self.tail_ptr
                    .store(Arc::as_ptr(&cur).cast_mut(), Ordering::SeqCst);
                let old_anchor = state.anchor_seg.replace(cur.clone());
                let old_first = if self.inline_subs.load(Ordering::SeqCst) == 0 {
                    self.first_next.lock().take()
                } else {
                    None
                };
                (old_anchor, old_first)
            } else {
                (None, None)
            };
            let slot_ptr = Segment::slot_ptr(&cur, (start - target_base) as usize);
            (Some(cur), slot_ptr, old_anchor, old_first)
        };

        self.live_receivers.fetch_add(1, Ordering::AcqRel);
        drop(state);
        drop((old_anchor, old_first));

        Subscription {
            cursor: start,
            seg,
            slot_ptr,
            wait_token: None,
        }
    }

    pub fn cancel_recv(&self, sub: &mut Subscription<T>) {
        self.wake.clear_async(&mut sub.wait_token);
    }

    pub fn drop_receiver(&self, sub: &mut Subscription<T>) {
        self.wake.clear_async(&mut sub.wait_token);
        if self.is_detached(sub) {
            return;
        }
        // Fast path: disconnected and already caught up (e.g. `cancel_pending`, fanout drop).
        if self.is_disconnected()
            && self.tail.load(Ordering::Acquire) == sub.cursor
            && (sub.seg.is_some() || !self.has_heap_segs.load(Ordering::Acquire))
        {
            sub.slot_ptr = NonNull::from(&self.detached_slot);
            let seg = sub.seg.take();
            if seg.is_none() {
                self.inline_subs.fetch_sub(1, Ordering::AcqRel);
            }
            self.live_receivers.fetch_sub(1, Ordering::AcqRel);
            drop(seg);
            return;
        }

        sub.slot_ptr = NonNull::from(&self.detached_slot);
        let was_inline = sub.seg.is_none();
        let mut cur_seg = sub.seg.take();
        let (end, old_anchor, old_first) = {
            let mut state = self.state.write();
            let end = self.tail.load(Ordering::Relaxed);
            if was_inline && end > INLINE_CAP as u64 {
                // Clone `first_next` before decrementing `inline_subs` so a concurrent
                // disconnected `advance_receiver_seg` cannot observe `inline_subs == 0` and take
                // `first_next` out from under this drop.
                cur_seg = self.first_next.lock().clone();
            }
            let prev_live = self.live_receivers.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(prev_live > 0, "a live receiver must own one receiver count");
            let remaining_live = prev_live - 1;
            let inline_after = if was_inline {
                self.inline_subs.fetch_sub(1, Ordering::AcqRel) - 1
            } else {
                self.inline_subs.load(Ordering::Acquire)
            };
            let mut old_anchor = None;
            let mut old_first = None;
            if remaining_live == 0 && self.has_heap_segs.load(Ordering::Acquire) {
                self.tail_ptr.store(ptr::null_mut(), Ordering::Release);
                old_anchor = state.anchor_seg.take();
                old_first = self.first_next.lock().take();
                self.has_heap_segs.store(false, Ordering::Release);
            } else if remaining_live != 0
                && was_inline
                && inline_after == 0
                && (state.anchor_seg.is_some() || self.is_disconnected())
            {
                old_first = self.first_next.lock().take();
                if state.anchor_seg.is_none() {
                    self.has_heap_segs.store(false, Ordering::Release);
                }
            }
            (end, old_anchor, old_first)
        };
        drop((old_anchor, old_first));

        if sub.cursor < end {
            let cursor = sub.cursor;
            sub.cursor = end;
            let mut guard = DrainGuard {
                shared: self,
                cursor,
                end,
                seg: cur_seg,
                reclaimed: 0,
            };
            guard.drain();
        } else {
            drop(cur_seg);
        }
    }

    #[inline(always)]
    pub fn try_recv(&self, sub: &mut Subscription<T>) -> Result<Received<T>, TryRecvError> {
        let cur_ver = sub.cursor;
        // SAFETY: `sub.slot_ptr` points into `self.first_slots`, `self.detached_slot`, or the
        // `Arc<Segment<T>>` kept alive in `sub.seg`.
        let slot = unsafe { sub.slot_ptr.as_ref() };
        let mut state = slot.state.load(Ordering::Acquire);
        if state == 0 {
            if self.tail.load(Ordering::Acquire) <= cur_ver && !self.is_disconnected() {
                return Err(TryRecvError::Empty);
            }
            state = self.try_recv_slow(sub, cur_ver, slot)?;
        }
        Ok(self.consume_ready_slot(sub, cur_ver, slot, state))
    }

    #[cold]
    #[inline(never)]
    fn try_recv_slow(
        &self,
        sub: &mut Subscription<T>,
        cur_ver: u64,
        slot: &MsgSlot<T>,
    ) -> Result<usize, TryRecvError> {
        if self.is_detached(sub) {
            return Err(TryRecvError::Disconnected);
        }
        if self.tail.load(Ordering::Acquire) <= cur_ver {
            if !self.is_disconnected() {
                return Err(TryRecvError::Empty);
            }
            if self.tail.load(Ordering::Acquire) <= cur_ver {
                self.detach_disconnected_sub(sub);
                return Err(TryRecvError::Disconnected);
            }
        }
        Ok(self.wait_for_inflight_slot(slot))
    }

    #[inline]
    pub fn poll_recv(
        &self,
        sub: &mut Subscription<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Received<T>, RecvError>> {
        loop {
            let cur_ver = sub.cursor;
            // SAFETY: `sub.slot_ptr` points into `self.first_slots`, `self.detached_slot`, or the
            // `Arc<Segment<T>>` kept alive in `sub.seg`.
            let slot = unsafe { sub.slot_ptr.as_ref() };
            let state = slot.state.load(Ordering::Acquire);
            if state != 0 {
                let received = self.consume_ready_slot(sub, cur_ver, slot, state);
                self.wake.clear_async(&mut sub.wait_token);
                return Poll::Ready(Ok(received));
            }
            if self.is_detached(sub) {
                return Poll::Ready(Err(RecvError::Disconnected));
            }
            if self.is_disconnected() && self.tail.load(Ordering::Acquire) <= cur_ver {
                self.wake.clear_async(&mut sub.wait_token);
                self.detach_disconnected_sub(sub);
                return Poll::Ready(Err(RecvError::Disconnected));
            }
            if !self.wake.park_async(&mut sub.wait_token, cx, || {
                slot.state.load(Ordering::SeqCst) != 0
                    || (self.senders.load(Ordering::SeqCst) == 0
                        && self.tail.load(Ordering::SeqCst) <= cur_ver)
            }) {
                return Poll::Pending;
            }
        }
    }

    #[inline(always)]
    fn consume_ready_slot(
        &self,
        sub: &mut Subscription<T>,
        cur_ver: u64,
        slot: &MsgSlot<T>,
        state: usize,
    ) -> Received<T> {
        let (msg, reclaimed) = if state == 1 {
            // SAFETY: `state == 1` loaded with `Acquire` proves this receiver is the sole
            // remaining reader of `slot` and synchronizes with the publisher's write and all prior
            // readers' clones.
            let msg = unsafe { ManuallyDrop::new((*slot.msg.get()).assume_init_read()) };
            slot.state.store(0, Ordering::Relaxed);
            (msg, true)
        } else {
            // SAFETY: `state > 1` loaded with `Acquire` guarantees the slot is initialized and
            // remains live until this receiver decrements `slot.state`.
            let msg = unsafe { ManuallyDrop::new((*slot.msg.get()).assume_init_ref().clone()) };
            if slot.state.fetch_sub(1, Ordering::AcqRel) == 1 {
                // SAFETY: `AcqRel` decrement to 0 synchronizes with every prior reader's clone,
                // granting exclusive ownership to drop the slot's stored `Arc<T>`.
                unsafe { (*slot.msg.get()).assume_init_drop() };
                (msg, true)
            } else {
                (msg, false)
            }
        };

        let next_ver = cur_ver + 1;
        sub.cursor = next_ver;
        if reclaimed {
            self.reclaimed.fetch_add(1, Ordering::Relaxed);
        }

        if (next_ver as usize & SEG_MASK) != 0 && next_ver != INLINE_CAP as u64 {
            // SAFETY: `next_ver` stays within the same inline or heap segment array.
            sub.slot_ptr = unsafe { sub.slot_ptr.add(1) };
            if reclaimed && self.senders.load(Ordering::Relaxed) == 0 {
                self.maybe_detach_drained_disconnected(sub, next_ver);
            }
        } else {
            self.advance_receiver_seg(sub, next_ver);
        }

        Received {
            msg: ManuallyDrop::into_inner(msg),
            reclaimed,
        }
    }

    #[cold]
    #[inline(never)]
    fn wait_for_inflight_slot(&self, slot: &MsgSlot<T>) -> usize {
        let state = slot.state.load(Ordering::Acquire);
        if state != 0 {
            return state;
        }
        self.wake.park_sync(|| {
            let ready = slot.state.load(Ordering::SeqCst);
            (ready != 0).then_some(ready)
        })
    }

    #[cold]
    #[inline(never)]
    fn maybe_detach_drained_disconnected(&self, sub: &mut Subscription<T>, next_ver: u64) {
        if self.is_disconnected() && self.tail.load(Ordering::Acquire) == next_ver {
            self.detach_disconnected_sub(sub);
        }
    }

    #[cold]
    #[inline(never)]
    fn detach_disconnected_sub(&self, sub: &mut Subscription<T>) {
        if self.is_detached(sub) {
            return;
        }
        let prev_seg = sub.seg.take();
        sub.slot_ptr = NonNull::from(&self.detached_slot);
        self.live_receivers.fetch_sub(1, Ordering::AcqRel);
        let old_first =
            if prev_seg.is_none() && self.inline_subs.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.first_next.lock().take()
            } else {
                None
            };
        drop((prev_seg, old_first));
    }

    fn reuse_drained_tail(&self, seg: &mut Arc<Segment<T>>, next_ver: u64) -> bool {
        // Leave the partial first segment and linked segments on the normal handoff path.
        if seg.base == 0
            || seg.next.get().is_some()
            || self.live_receivers.load(Ordering::Relaxed) != 1
        {
            return false;
        }
        let Some(mut state) = self.state.try_write() else {
            return false;
        };
        if self.tail.load(Ordering::Relaxed) != next_ver
            || !state
                .anchor_seg
                .as_ref()
                .is_some_and(|anchor| Arc::ptr_eq(anchor, seg))
        {
            return false;
        }

        // The write guard excludes publishers using the raw tail. Release the anchor's pin so
        // get_mut can rule out lagging receivers, including those finishing a concurrent drop.
        state.anchor_seg = None;
        let reused = if let Some(owned) = Arc::get_mut(seg).filter(|s| s.next.get().is_none()) {
            // All slots have been reclaimed. Their final readers already cleared the counts.
            owned.base = next_ver;
            true
        } else {
            false
        };
        state.anchor_seg = Some(seg.clone());
        // Refresh the raw pointer after the exclusive borrow, before admitting publishers.
        self.tail_ptr
            .store(Arc::as_ptr(seg).cast_mut(), Ordering::Release);
        reused
    }

    #[cold]
    #[inline(never)]
    fn advance_receiver_seg(&self, sub: &mut Subscription<T>, next_ver: u64) {
        if self.is_disconnected() && self.tail.load(Ordering::Acquire) == next_ver {
            self.detach_disconnected_sub(sub);
            return;
        }
        if let Some(prev) = &mut sub.seg {
            if self.reuse_drained_tail(prev, next_ver) {
                sub.slot_ptr = Segment::slot_ptr(prev, 0);
                return;
            }
            let next = prev.next_or_init(self);
            // The publisher that advanced the tail may have lost its try_write to another
            // publisher. Retry once on reaching that tail, even if no more messages arrive.
            if ptr::eq(self.tail_ptr.load(Ordering::Relaxed), Arc::as_ptr(&next)) {
                self.maybe_advance_anchor(0);
            }
            sub.slot_ptr = Segment::slot_ptr(&next, 0);
            sub.seg = Some(next);
            return;
        }

        // Transitioning out of inline `[0, 8)` onto the `base = 0` heap segment at offset 8.
        let next = self.first_heap_or_init();
        sub.slot_ptr = Segment::slot_ptr(&next, INLINE_CAP);
        sub.seg = Some(next);

        if self.inline_subs.fetch_sub(1, Ordering::SeqCst) == 1 {
            // Never block inside `poll_recv`. Once all senders are gone or `tail_ptr` is non-null
            // (published under `WriteGuard` after draining any publisher that observed a null
            // `tail_ptr`), no publisher or subscriber reads `first_next` again. Pairing `SeqCst`
            // here with `tail_ptr.store(SeqCst)` + `inline_subs.load(SeqCst)` in
            // `maybe_advance_anchor` and `subscribe` guarantees `first_next` is always cleared.
            let old_first = if self.senders.load(Ordering::SeqCst) == 0
                || !self.tail_ptr.load(Ordering::SeqCst).is_null()
            {
                self.first_next.lock().take()
            } else {
                None
            };
            drop(old_first);
        }
    }

    #[cfg(test)]
    pub fn set_tail(&self, tail: u64) {
        let _state = self.state.write();
        assert_eq!(self.live_receivers.load(Ordering::Acquire), 0);
        self.tail.store(tail, Ordering::SeqCst);
        self.reclaimed.store(tail, Ordering::Release);
    }

    #[cfg(test)]
    pub fn is_unlocked_for_test(&self) -> bool {
        self.state.is_unlocked()
    }

    #[cfg(test)]
    pub fn buffer_capacity(&self) -> usize {
        let inline_active = self.inline_subs.load(Ordering::Acquire) > 0
            && self.live_receivers.load(Ordering::Acquire) > 0;
        usize::from(inline_active) * INLINE_CAP + self.live_slots.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn begin_inflight_publish_for_test(&self) -> (u64, usize) {
        let _state = self.state.read(0);
        let live_rcvs = self.live_receivers.load(Ordering::Acquire);
        let version = self.tail.claim_next().expect("version overflow in test");
        (version, live_rcvs)
    }

    #[cfg(test)]
    pub fn finish_inflight_publish_for_test(&self, version: u64, live_rcvs: usize, msg: T) {
        let state = self.state.read(0);
        let slot = if version < INLINE_CAP as u64 {
            &self.first_slots[version as usize]
        } else {
            let ptr = self.tail_ptr.load(Ordering::Acquire);
            let seg = if !ptr.is_null() {
                // SAFETY: `state` (`ReadGuard`) keeps `anchor_seg -> ... -> ptr` alive.
                unsafe { &*ptr }
            } else {
                state
                    .anchor_seg
                    .as_deref()
                    .expect("anchor segment must exist for heap version")
            };
            &seg.slots[(version - seg.base) as usize]
        };
        // SAFETY: `version` was uniquely claimed by `begin_inflight_publish_for_test`.
        unsafe { Self::write_slot(slot, live_rcvs, Arc::new(msg)) };
        drop(state);
        self.wake.notify_if_waiting();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    use std::thread;

    use super::*;

    #[test]
    fn sharded_rwlock_scans_all_shards_after_next_shard_wraps() {
        let lock = ShardedRwLock::new(0usize);
        lock.next_shard.store(usize::MAX, Ordering::Relaxed);
        assert_eq!(lock.assign_shard(), SHARDS - 1);
        assert_eq!(lock.assign_shard(), 0);

        let reader = lock.read(SHARDS - 1);
        assert!(lock.try_write().is_none());

        let writer_done = AtomicBool::new(false);
        thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut guard = lock.write();
                *guard += 1;
                writer_done.store(true, Ordering::Release);
            });
            while lock.shards[SHARDS - 1].readers.load(Ordering::Acquire) & Shard::DRAINING == 0 {
                assert!(!writer_done.load(Ordering::Acquire));
                thread::yield_now();
            }
            assert!(!writer_done.load(Ordering::Acquire));
            drop(reader);
            writer.join().unwrap();
        });

        assert!(writer_done.load(Ordering::Acquire));
        assert_eq!(*lock.read(0), 1);
    }

    #[test]
    fn sharded_rwlock_concurrent_readers_and_writers_preserve_mutual_exclusion() {
        let lock = ShardedRwLock::new(0usize);
        let rounds = if cfg!(miri) { 12 } else { 256 };
        let start = Barrier::new(SHARDS + 2);

        thread::scope(|scope| {
            for shard in 0..SHARDS {
                let lock = &lock;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    let mut last = 0;
                    for _ in 0..rounds {
                        let val = *lock.read(shard);
                        assert!(val >= last);
                        last = val;
                    }
                });
            }
            for writer_idx in 0..2 {
                let lock = &lock;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for step in 0..rounds {
                        if writer_idx == 1 && step % 3 == 0 {
                            if let Some(mut guard) = lock.try_write() {
                                *guard += 1;
                                continue;
                            }
                        }
                        let mut guard = lock.write();
                        *guard += 1;
                    }
                });
            }
        });

        assert_eq!(*lock.read(0), 2 * rounds);
    }

    #[test]
    fn draining_after_a_contended_segment_boundary_releases_the_old_anchor() {
        let (shared, mut sub) = Shared::<usize>::channel();
        for i in 0..SEG_CAP {
            shared.send(0, i);
        }
        assert_eq!(shared.state.read(0).anchor_seg.as_ref().unwrap().base, 0);

        // A preempted publisher holds its read guard from the claim through the slot write.
        // Its peer can advance the tail, but cannot acquire the write lock to move the anchor.
        let publisher = shared.state.read(0);
        let (boundary_ver, live_rcvs) = shared.begin_inflight_publish_for_test();
        shared.send(1, SEG_CAP + 1);
        shared.finish_inflight_publish_for_test(boundary_ver, live_rcvs, SEG_CAP);
        drop(publisher);

        for expected in 0..=(SEG_CAP + 1) {
            assert_eq!(*shared.try_recv(&mut sub).unwrap().msg, expected);
        }
        assert_eq!(shared.retained_message_count(), 0);
        assert_eq!(
            shared.state.read(0).anchor_seg.as_ref().unwrap().base,
            SEG_CAP as u64
        );
        assert_eq!(shared.buffer_capacity(), SEG_CAP);
        shared.drop_receiver(&mut sub);
        shared.drop_sender();
    }

    #[test]
    fn advancing_last_inline_receiver_under_active_reader_still_clears_first_next() {
        let (shared, mut sub) = Shared::<usize>::channel();
        let total = SEG_CAP * 2 + 1;
        for i in 0..total {
            shared.send(0, i);
        }
        for i in 0..(INLINE_CAP - 1) {
            assert_eq!(*shared.try_recv(&mut sub).unwrap().msg, i);
        }

        // Hold a publisher `ReadGuard` while the sole inline receiver steps past slot 7 so
        // `state.try_write()` would fail; `first_next` must still be cleared via `tail_ptr`.
        let publisher_read = shared.state.read(0);
        assert_eq!(*shared.try_recv(&mut sub).unwrap().msg, INLINE_CAP - 1);
        assert!(shared.first_next.lock().is_none());
        drop(publisher_read);

        for i in INLINE_CAP..total {
            assert_eq!(*shared.try_recv(&mut sub).unwrap().msg, i);
        }
        assert_eq!(shared.retained_message_count(), 0);
        assert_eq!(shared.buffer_capacity(), SEG_CAP);
        shared.drop_receiver(&mut sub);
        shared.drop_sender();
    }
}
