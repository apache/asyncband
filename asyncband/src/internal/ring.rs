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

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::ptr;

/// Pads and aligns hot synchronization fields to reduce false sharing across cache lines.
#[repr(align(128))]
pub struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    pub const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

/// Preallocated ring buffer storage addressed by cursors that wrap at `2 * capacity`.
pub struct RingSlots<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
}

impl<T> RingSlots<T> {
    pub fn supports(capacity: usize) -> bool {
        // A single slot cannot overlap publication with consumption of a different slot.
        capacity > 1
            && capacity <= 4096
            && size_of::<T>()
                .checked_mul(capacity)
                .is_some_and(|bytes| bytes <= 64 * 1024)
    }

    pub fn new(capacity: usize) -> Self {
        assert!(Self::supports(capacity));
        Self {
            slots: (0..capacity)
                .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
                .collect(),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    pub fn advance(&self, cursor: usize) -> usize {
        if cursor + 1 == 2 * self.slots.len() {
            0
        } else {
            cursor + 1
        }
    }

    #[inline]
    fn index(&self, cursor: usize) -> usize {
        if cursor >= self.slots.len() {
            cursor - self.slots.len()
        } else {
            cursor
        }
    }

    #[inline]
    pub fn len_between(&self, head: usize, tail: usize) -> usize {
        if tail >= head {
            tail - head
        } else {
            tail + 2 * self.slots.len() - head
        }
    }

    #[inline]
    pub fn opposite(&self, cursor: usize) -> usize {
        if cursor < self.slots.len() {
            cursor + self.slots.len()
        } else {
            cursor - self.slots.len()
        }
    }

    /// Writes `value` into the slot addressed by `cursor`.
    ///
    /// # Safety
    ///
    /// The caller must exclusively own the uninitialized slot at `cursor`.
    #[inline]
    pub unsafe fn write(&self, cursor: usize, value: T) {
        let slot = &self.slots[self.index(cursor)];
        // SAFETY: The caller guarantees exclusive access to this uninitialized slot.
        unsafe { (*slot.get()).write(value) };
    }

    /// Reads and moves out the value from the slot addressed by `cursor`.
    ///
    /// # Safety
    ///
    /// The caller must exclusively own the initialized slot at `cursor`.
    #[inline]
    pub unsafe fn read(&self, cursor: usize) -> T {
        let slot = &self.slots[self.index(cursor)];
        // SAFETY: The caller guarantees exclusive access to this initialized slot.
        unsafe { (*slot.get()).assume_init_read() }
    }

    /// Drops the values between two ring cursors in place. Cursors wrap at twice the slot count.
    ///
    /// As in `VecDeque`, the wrapped part is still dropped if a destructor in the first part
    /// unwinds.
    ///
    /// # Safety
    ///
    /// The range must hold initialized values that nothing else accesses during the call. Its
    /// slots are uninitialized afterwards.
    pub unsafe fn drop_range(&self, head: usize, tail: usize) {
        struct Dropper<T>(*mut [T]);

        impl<T> Drop for Dropper<T> {
            fn drop(&mut self) {
                // SAFETY: The caller of drop_range owns these initialized values.
                unsafe { ptr::drop_in_place(self.0) };
            }
        }

        let capacity = self.slots.len();
        let len = self.len_between(head, tail);
        let start = self.index(head);
        let front = len.min(capacity - start);
        let values = UnsafeCell::raw_get(self.slots.as_ptr()).cast::<T>();
        // SAFETY: Both parts lie within the slots and hold the caller's initialized values.
        unsafe {
            let _back = Dropper(ptr::slice_from_raw_parts_mut(values, len - front));
            ptr::drop_in_place(ptr::slice_from_raw_parts_mut(values.add(start), front));
        }
    }
}
