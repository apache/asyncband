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

use std::collections::LinkedList;
use std::collections::VecDeque;
use std::mem;

/// Bounds the inline storage of one segment. Payloads that values box themselves are not counted.
pub const SEGMENT_BYTES: usize = 32 * 1024;

/// Returns how many values of type `T` one segment holds.
pub const fn segment_capacity<T>() -> usize {
    if size_of::<T>() == 0 {
        usize::MAX
    } else if size_of::<T>() > SEGMENT_BYTES {
        1
    } else {
        let limit = SEGMENT_BYTES / size_of::<T>();
        // Power-of-two limits keep ordinary VecDeque growth within the segment byte budget.
        1 << (usize::BITS - 1 - limit.leading_zeros())
    }
}

/// FIFO storage that grows and shrinks one segment at a time.
///
/// A queue that fits in one segment is a plain ring that reuses its allocation. A larger backlog
/// adds segments, so growing never copies more than one segment and draining releases storage as
/// it goes. An empty queue retains at most one segment.
pub struct SegmentedQueue<T> {
    // The oldest values. A pop that finds this empty moves on to the next segment.
    front: VecDeque<T>,
    // Later segments, oldest first: never an empty list, and all but the last are full.
    #[expect(
        clippy::box_collection,
        reason = "rarely used, and the owner's contended lock state should stay small"
    )]
    rest: Option<Box<LinkedList<VecDeque<T>>>>,
}

impl<T> SegmentedQueue<T> {
    const SEGMENT_CAPACITY: usize = segment_capacity::<T>();

    pub const fn new() -> Self {
        Self {
            front: VecDeque::new(),
            rest: None,
        }
    }

    pub fn len(&self) -> usize {
        let rest = self.rest.as_ref().map_or(0, |rest| {
            (rest.len() - 1) * Self::SEGMENT_CAPACITY + rest.back().map_or(0, VecDeque::len)
        });
        self.front.len() + rest
    }

    pub fn is_empty(&self) -> bool {
        self.front.is_empty() && self.rest.is_none()
    }

    pub fn push(&mut self, value: T) {
        if self.rest.is_none() && self.front.len() < Self::SEGMENT_CAPACITY {
            self.front.push_back(value);
        } else {
            self.last_segment().push_back(value);
        }
    }

    /// Returns the last of the later segments, adding one if there is none with room.
    #[inline(never)]
    fn last_segment(&mut self) -> &mut VecDeque<T> {
        let rest = self.rest.get_or_insert_default();
        if rest
            .back()
            .is_none_or(|last| last.len() == Self::SEGMENT_CAPACITY)
        {
            rest.push_back(VecDeque::with_capacity(Self::SEGMENT_CAPACITY));
        }
        rest.back_mut()
            .expect("a segment with room was just ensured")
    }

    /// Removes the oldest value, moving an emptied segment that was in the way into `retired`.
    ///
    /// Drop `retired` after unlocking the queue: freeing the last segment of a drained burst can
    /// make the allocator return the whole burst to the operating system.
    pub fn pop(&mut self, retired: &mut Option<VecDeque<T>>) -> Option<T> {
        if self.front.is_empty() && self.rest.is_some() {
            *retired = self.advance();
        }
        self.front.pop_front()
    }

    /// Replaces the empty front with the next segment.
    #[inline(never)]
    fn advance(&mut self) -> Option<VecDeque<T>> {
        let rest = self.rest.as_mut()?;
        let next = rest.pop_front()?;
        if rest.is_empty() {
            self.rest = None;
        }
        Some(mem::replace(&mut self.front, next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pop<T>(queue: &mut SegmentedQueue<T>) -> Option<T> {
        queue.pop(&mut None)
    }

    fn allocated_bytes<T>(queue: &SegmentedQueue<T>) -> usize {
        let rest = queue.rest.iter().flat_map(|rest| rest.iter());
        let rest = rest.map(VecDeque::capacity).sum::<usize>();
        (queue.front.capacity() + rest) * size_of::<T>()
    }

    #[test]
    fn partial_drains_release_segments_and_an_empty_queue_keeps_at_most_one() {
        let mut queue = SegmentedQueue::new();
        // Four values of 8 KiB fill a segment. Drop two placeholders so the first segment wraps.
        for value in [0u64, 0, 0, 1] {
            queue.push([value; 1024]);
        }
        pop(&mut queue);
        pop(&mut queue);
        for value in 2..64 {
            queue.push([value; 1024]);
        }
        assert!(!queue.front.as_slices().1.is_empty());
        assert_eq!(allocated_bytes(&queue), 16 * SEGMENT_BYTES);
        for value in 0..32 {
            assert_eq!(pop(&mut queue).unwrap(), [value; 1024]);
        }
        // The segment that just emptied stays until the next pop.
        assert_eq!(allocated_bytes(&queue), 9 * SEGMENT_BYTES);
        queue.push([64; 1024]);
        for value in 32..=64 {
            assert_eq!(queue.len(), 65 - value as usize);
            assert_eq!(pop(&mut queue).unwrap(), [value; 1024]);
        }
        assert!(queue.is_empty());
        assert!(pop(&mut queue).is_none());
        assert_eq!(allocated_bytes(&queue), SEGMENT_BYTES);
    }

    #[test]
    fn segments_stay_within_the_byte_budget_as_they_grow() {
        fn check<const SIZE: usize>() {
            let mut queue = SegmentedQueue::new();
            for value in 0..segment_capacity::<[u8; SIZE]>() + 1 {
                assert!(queue.rest.is_none());
                queue.push([value as u8; SIZE]);
                assert!(queue.front.capacity() * SIZE <= SEGMENT_BYTES);
            }
            assert_eq!(queue.rest.unwrap().len(), 1);
        }

        // Exercise VecDeque's initial growth and segment rounding around payload-size boundaries.
        check::<1023>();
        check::<1024>();
        check::<1025>();
        check::<{ SEGMENT_BYTES / 2 }>();
        check::<{ SEGMENT_BYTES / 2 + 1 }>();
        check::<SEGMENT_BYTES>();
    }

    #[test]
    fn oversized_and_zero_sized_values_keep_order_and_length() {
        let mut queue = SegmentedQueue::new();
        for value in 0..3u8 {
            queue.push([value; SEGMENT_BYTES + 1]);
        }
        assert_eq!(queue.rest.as_ref().unwrap().len(), 2);
        for value in 0..3u8 {
            assert_eq!(queue.len(), 3 - usize::from(value));
            assert_eq!(pop(&mut queue).unwrap()[0], value);
        }
        assert!(queue.is_empty());

        let mut queue = SegmentedQueue::new();
        for _ in 0..SEGMENT_BYTES + 1 {
            queue.push(());
        }
        assert_eq!(queue.len(), SEGMENT_BYTES + 1);
        assert!(queue.rest.is_none());
    }
}
