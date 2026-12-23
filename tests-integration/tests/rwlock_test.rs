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

use std::future::pending;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;

use asyncband::blocking::FutureExt;
use asyncband::rwlock::*;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tokio::sync::Barrier;
use tokio::sync::oneshot;

#[test]
fn try_methods_respect_held_guards() {
    let rwlock = Arc::new(RwLock::new(42));

    let first_reader = rwlock.try_read().unwrap();
    let second_reader = rwlock.try_read_owned().unwrap();
    assert_eq!(*first_reader, 42);
    assert_eq!(*second_reader, 42);

    assert!(rwlock.try_write().is_none());

    drop(first_reader);
    assert!(rwlock.try_write_owned().is_none());
    drop(second_reader);

    let writer = rwlock.try_write().unwrap();
    assert_eq!(*writer, 42);

    assert!(rwlock.try_read().is_none());
    assert!(rwlock.try_read_owned().is_none());
}

#[test]
fn max_readers_limits_concurrent_readers() {
    let rwlock = RwLock::with_max_readers(10, NonZeroUsize::new(2).unwrap());

    let first = rwlock.try_read().unwrap();
    let second = rwlock.try_read().unwrap();
    assert!(rwlock.try_read().is_none());
    assert!(rwlock.try_write().is_none());

    drop(first);
    let replacement = rwlock.try_read().unwrap();
    assert!(rwlock.try_read().is_none());

    drop(second);
    drop(replacement);
    assert!(rwlock.try_write().is_some());
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_readers_and_writers_preserve_values() {
    const READERS: usize = 50;
    const WRITERS: usize = 10;

    let rwlock = Arc::new(RwLock::new(0));
    let start = Arc::new(Barrier::new(READERS + WRITERS + 1));
    let mut readers = Vec::with_capacity(READERS);
    let mut writers = Vec::with_capacity(WRITERS);

    for _ in 0..READERS {
        let rwlock = rwlock.clone();
        let start = start.clone();
        readers.push(tokio::spawn(async move {
            start.wait().await;
            let value = *rwlock.read().await;
            tokio::task::yield_now().await;
            value
        }));
    }

    for _ in 0..WRITERS {
        let rwlock = rwlock.clone();
        let start = start.clone();
        writers.push(tokio::spawn(async move {
            start.wait().await;
            let mut guard = rwlock.write().await;
            *guard += 1;
            tokio::task::yield_now().await;
        }));
    }

    start.wait().await;
    for reader in readers {
        assert!((0..=WRITERS as i32).contains(&reader.await.unwrap()));
    }
    for writer in writers {
        writer.await.unwrap();
    }
    assert_eq!(*rwlock.read().await, WRITERS as i32);
}

/// Writers split each update across a guard and its projection, finish owned projections on
/// another thread, and downgrade with concurrent readers, so readers must never see a partial
/// update and a downgraded guard must keep the values it wrote.
#[test]
fn threaded_readers_observe_only_completed_mapped_updates() {
    const THREADS: usize = 2;
    let iterations = if cfg!(miri) { 6 } else { 1000 };

    let rwlock = Arc::new(RwLock::new([0; 2]));
    let (handoff, handed_off) = mpsc::channel::<Box<dyn FnOnce() + Send>>();
    thread::scope(|scope| {
        scope.spawn(move || {
            for finish in handed_off {
                finish();
            }
        });
        for _ in 0..THREADS {
            let rwlock = &rwlock;
            let handoff = handoff.clone();
            scope.spawn(move || {
                for _ in 0..iterations {
                    let mut pair = rwlock.write().block_on();
                    pair[0] += 1;
                    *RwLockWriteGuard::map(pair, |pair| &mut pair[1]) += 1;

                    let mut pair = rwlock.clone().write_owned().block_on();
                    pair[0] += 1;
                    let mut second = OwnedRwLockWriteGuard::map(pair, |pair| &mut pair[1]);
                    // This read must wait until the receiving thread completes the update.
                    let mut read = pin!(rwlock.read());
                    assert!(poll_once(read.as_mut()).is_pending());
                    handoff.send(Box::new(move || *second += 1)).unwrap();
                    let pair = read.block_on();
                    assert_eq!(pair[0], pair[1]);
                    drop(pair);

                    let mut pair = rwlock.clone().write_owned().block_on();
                    pair[0] += 1;
                    pair[1] += 1;
                    let written = [pair[0]; 2];
                    let pair = OwnedRwLockReadGuard::map(pair.downgrade(), |pair| pair.as_slice());
                    handoff
                        .send(Box::new(move || assert_eq!(*pair, written)))
                        .unwrap();
                }
            });
        }
        drop(handoff);
        for _ in 0..THREADS {
            scope.spawn(|| {
                for _ in 0..iterations {
                    let pair =
                        RwLockReadGuard::map(rwlock.read().block_on(), |pair| pair.as_slice());
                    assert_eq!(pair[0], pair[1]);
                }
            });
        }
    });

    assert_eq!(*rwlock.try_write().unwrap(), [3 * THREADS * iterations; 2]);
    assert_eq!(Arc::strong_count(&rwlock), 1);
}

#[tokio::test]
async fn zero_sized_values_follow_locking_rules() {
    let rwlock = Arc::new(RwLock::new(()));

    let borrowed = rwlock.read().await;
    let owned = rwlock.clone().read_owned().await;
    assert!(rwlock.try_write().is_none());

    drop(borrowed);
    drop(owned);
    assert!(rwlock.try_write().is_some());
}

#[test]
fn mapped_rwlock_guards_preserve_lock_ownership() {
    let lock = RwLock::new((vec![1, 2], "borrowed".to_owned()));
    let write = lock.try_write().unwrap();
    let mapped = RwLockWriteGuard::map(write, |data| &mut data.0);
    let mut mapped = MappedRwLockWriteGuard::map(mapped, |values| &mut values[1]);
    *mapped = 3;
    assert_eq!(*mapped, 3);
    assert!(lock.try_read().is_none());
    assert!(lock.try_write().is_none());
    drop(mapped);

    let read = lock.try_read().unwrap();
    let mapped = RwLockReadGuard::map(read, |data| &data.1);
    let mapped =
        MappedRwLockReadGuard::filter_map(mapped, |label| label.strip_prefix("bor")).unwrap();
    assert_eq!(&*mapped, "rowed");
    assert!(lock.try_write().is_none());
    drop(mapped);
    assert_eq!(lock.try_write().unwrap().0, [1, 3]);
}

#[test]
fn downgraded_shared_projection_preserves_interior_mutability() {
    let lock = RwLock::new(Some(sync::Mutex::new(0u8)));
    let mut write = lock.try_write().unwrap();
    *write.as_mut().unwrap().get_mut().unwrap() = 1;
    let read = RwLockReadGuard::map(write.downgrade(), |value| value.as_ref().unwrap());

    // The shared projection retains the mutex, so access to its contents remains synchronized.
    let shared = &*read;
    let outer = lock.try_read().unwrap();
    *outer.as_ref().unwrap().lock().unwrap() = 2;
    assert_eq!(*shared.lock().unwrap(), 2);
    assert!(lock.try_write().is_none());

    drop(outer);
    drop(read);
    assert!(lock.try_write().is_some());
}

#[test]
fn owned_downgraded_shared_projection_preserves_interior_mutability() {
    let lock = Arc::new(RwLock::new(Some(sync::Mutex::new(0u8))));
    let weak = Arc::downgrade(&lock);
    let mut write = lock.try_write_owned().unwrap();
    *write.as_mut().unwrap().get_mut().unwrap() = 1;
    let read = OwnedRwLockReadGuard::filter_map(write.downgrade(), Option::as_ref).unwrap();

    let shared = &*read;
    let outer = lock.try_read().unwrap();
    *outer.as_ref().unwrap().lock().unwrap() = 2;
    assert_eq!(*shared.lock().unwrap(), 2);
    assert!(lock.try_write().is_none());

    drop(outer);
    drop(lock);
    assert_eq!(*shared.lock().unwrap(), 2);
    drop(read);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn owned_write_mappings_preserve_lock_ownership() {
    let rwlock = Arc::new(RwLock::new(Some(vec![1, 2, 3])));
    let weak = Arc::downgrade(&rwlock);

    let identity = OwnedRwLockWriteGuard::map(rwlock.clone().write_owned().await, |value| value);
    drop(identity);

    let failed = OwnedRwLockWriteGuard::filter_map(rwlock.clone().write_owned().await, |_| {
        None::<&mut Vec<i32>>
    });
    let original = match failed {
        Ok(_) => panic!("mapping should fail"),
        Err(original) => original,
    };
    drop(original);

    let value =
        OwnedRwLockWriteGuard::filter_map(rwlock.clone().write_owned().await, Option::as_mut)
            .unwrap();
    let value = OwnedMappedRwLockWriteGuard::map(value, Vec::as_mut_slice);
    let mut value =
        OwnedMappedRwLockWriteGuard::filter_map(value, |value| value.first_mut()).unwrap();
    *value = 100;

    drop(rwlock);
    assert!(weak.upgrade().is_some());
    assert_eq!(*value, 100);

    drop(value);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn owned_read_mappings_preserve_lock_ownership() {
    let rwlock = Arc::new(RwLock::new(Some(vec![1, 2, 3])));
    let weak = Arc::downgrade(&rwlock);

    let identity = OwnedRwLockReadGuard::map(rwlock.clone().read_owned().await, |value| value);
    drop(identity);

    let failed =
        OwnedRwLockReadGuard::filter_map(rwlock.clone().read_owned().await, |_| None::<&Vec<i32>>);
    let original = match failed {
        Ok(_) => panic!("mapping should fail"),
        Err(original) => original,
    };
    drop(original);

    let value = OwnedRwLockReadGuard::filter_map(rwlock.clone().read_owned().await, Option::as_ref)
        .unwrap();
    let value = OwnedMappedRwLockReadGuard::map(value, Vec::as_slice);
    let value = OwnedMappedRwLockReadGuard::filter_map(value, |value| value.first()).unwrap();

    drop(rwlock);
    assert!(weak.upgrade().is_some());
    assert_eq!(*value, 1);

    drop(value);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn write_guards_downgrade_before_mapping() {
    let rwlock = Arc::new(RwLock::new((42, "test".to_string())));

    {
        let mut write_guard = rwlock.write().await;
        write_guard.0 = 100;

        let read_guard = write_guard.downgrade();
        assert_eq!(read_guard.0, 100);

        assert!(rwlock.try_write().is_none());
        let concurrent_read = rwlock.try_read().unwrap();
        assert_eq!(concurrent_read.0, 100);
        drop(concurrent_read);
        drop(read_guard);
    }

    {
        let mut owned_write = rwlock.clone().write_owned().await;
        owned_write.1 = "updated".to_string();

        let owned_read = owned_write.downgrade();
        assert_eq!(owned_read.1, "updated");

        assert!(rwlock.try_write().is_none());
        drop(owned_read);
    }

    {
        let mut write_guard = rwlock.write().await;
        write_guard.0 = 200;

        let mapped_read = RwLockReadGuard::map(write_guard.downgrade(), |data| &data.0);
        assert_eq!(*mapped_read, 200);

        assert!(rwlock.try_write().is_none());
        assert_eq!(rwlock.try_read().unwrap().0, 200);
        drop(mapped_read);
    }

    {
        let mut owned_write = rwlock.clone().write_owned().await;
        owned_write.1 = "final".to_string();

        let owned_mapped_read = OwnedRwLockReadGuard::map(owned_write.downgrade(), |data| &data.1);
        assert_eq!(*owned_mapped_read, "final");

        let moved_task = tokio::spawn(async move {
            assert_eq!(*owned_mapped_read, "final");
        });
        moved_task.await.unwrap();
    }
}

#[tokio::test]
async fn downgraded_guard_counts_against_max_readers() {
    let rwlock = Arc::new(RwLock::with_max_readers(0, NonZeroUsize::new(3).unwrap()));

    let mut write_guard = rwlock.write().await;
    *write_guard = 100;

    let read_guard = write_guard.downgrade();
    assert_eq!(*read_guard, 100);

    let read2 = rwlock.try_read().unwrap();
    let read3 = rwlock.try_read().unwrap();
    assert_eq!(*read2, 100);
    assert_eq!(*read3, 100);

    assert!(rwlock.try_read().is_none());

    assert!(rwlock.try_write().is_none());

    drop(read2);
    let read4 = rwlock.try_read().unwrap();
    assert_eq!(*read4, 100);

    drop(read_guard);
    drop(read3);
    drop(read4);

    let write_guard2 = rwlock.try_write().unwrap();
    assert_eq!(*write_guard2, 100);
}

#[tokio::test]
async fn queued_writer_precedes_a_later_reader() {
    let rwlock = RwLock::new(0);
    let first_reader = rwlock.read().await;
    let mut writer = pin!(rwlock.write());
    let mut later_reader = pin!(rwlock.read());

    assert!(poll_once(writer.as_mut()).is_pending());
    assert!(poll_once(later_reader.as_mut()).is_pending());

    drop(first_reader);
    let mut writer_guard = expect_ready(poll_once(writer.as_mut()));
    assert!(poll_once(later_reader.as_mut()).is_pending());

    *writer_guard = 100;
    drop(writer_guard);
    let reader_guard = expect_ready(poll_once(later_reader.as_mut()));
    assert_eq!(*reader_guard, 100);
}

#[test]
fn downgrade_preserves_queue_order_at_reader_limits() {
    for limit in [1, 3, usize::MAX] {
        let lock = RwLock::with_max_readers(0, NonZeroUsize::new(limit).unwrap());
        let writer = lock.try_write().unwrap();
        let mut next_writer = pin!(lock.write());
        let mut reader = pin!(lock.read());
        assert!(poll_once(next_writer.as_mut()).is_pending());
        assert!(poll_once(reader.as_mut()).is_pending());

        let held_reader = writer.downgrade();
        assert!(poll_once(next_writer.as_mut()).is_pending());
        assert!(poll_once(reader.as_mut()).is_pending());
        assert!(lock.try_read().is_none());
        drop(held_reader);

        let next_writer = expect_ready(poll_once(next_writer.as_mut()));
        assert!(poll_once(reader.as_mut()).is_pending());
        drop(next_writer);
        drop(expect_ready(poll_once(reader.as_mut())));
        assert!(lock.try_write().is_some());
    }
}

#[test]
fn cancelling_granted_owned_requests_releases_access_and_ownership() {
    let lock = Arc::new(RwLock::new(0));
    let writer = lock.try_write().unwrap();
    let mut reader = Box::pin(lock.clone().read_owned());
    assert!(poll_once(reader.as_mut()).is_pending());
    drop(writer);
    // The semaphore has granted the permit, but the future has not built a guard yet.
    drop(reader);
    assert_eq!(Arc::strong_count(&lock), 1);

    let reader = lock.try_read().unwrap();
    let mut writer = Box::pin(lock.clone().write_owned());
    assert!(poll_once(writer.as_mut()).is_pending());
    drop(reader);
    drop(writer);
    assert_eq!(Arc::strong_count(&lock), 1);
    assert!(lock.try_write().is_some());
}

#[test]
fn get_mut_and_into_inner_use_exclusive_access() {
    let mut rwlock = RwLock::new(100);

    *rwlock.get_mut() = 200;

    assert_eq!(*rwlock.get_mut(), 200);
    assert_eq!(rwlock.into_inner(), 200);
}

#[test]
fn rejected_rwlock_projection_returns_the_guard() {
    let rwlock = RwLock::new(vec![1, 2]);

    let guard = rwlock.try_write().unwrap();
    // No third value exists, so the guard comes back and the push needs no second acquisition.
    let mut guard = RwLockWriteGuard::filter_map(guard, |values| values.get_mut(2)).unwrap_err();
    assert!(rwlock.try_read().is_none());
    guard.push(3);
    drop(guard);

    assert_eq!(*rwlock.try_read().unwrap(), [1, 2, 3]);
}

#[test]
fn cancelled_mapped_reader_admits_a_queued_writer() {
    let rwlock = RwLock::new(vec![1, 2]);

    let mut reader = Box::pin(async {
        let _mapped = RwLockReadGuard::map(rwlock.read().await, |values| &values[0]);
        pending::<()>().await;
    });
    assert!(poll_once(reader.as_mut()).is_pending());
    let mut writer = pin!(rwlock.write());
    assert!(poll_once(writer.as_mut()).is_pending());

    drop(reader);
    let write_guard = expect_ready(poll_once(writer.as_mut()));
    assert_eq!(*write_guard, [1, 2]);
}

#[test]
fn cancelled_mapped_writer_admits_a_queued_reader() {
    let rwlock = RwLock::new(vec![1, 2]);

    let mut writer = Box::pin(async {
        let mut mapped = RwLockWriteGuard::map(rwlock.write().await, |values| &mut values[0]);
        *mapped = 10;
        pending::<()>().await;
    });
    assert!(poll_once(writer.as_mut()).is_pending());
    let mut reader = pin!(rwlock.read());
    assert!(poll_once(reader.as_mut()).is_pending());

    drop(writer);
    let read_guard = expect_ready(poll_once(reader.as_mut()));
    assert_eq!(*read_guard, [10, 2]);
}

#[tokio::test]
async fn panicking_rwlock_projection_releases_access() {
    let rwlock = Arc::new(RwLock::new(vec![1, 2]));

    let task = tokio::spawn({
        let rwlock = rwlock.clone();
        async move {
            let mapped = OwnedRwLockReadGuard::map(rwlock.read_owned().await, Vec::as_slice);
            // No third value exists, so this projection panics.
            drop(OwnedMappedRwLockReadGuard::map(mapped, |values| &values[2]));
        }
    });
    assert!(task.await.unwrap_err().is_panic());

    assert!(rwlock.try_write().is_some());
    assert_eq!(Arc::strong_count(&rwlock), 1);
}

#[tokio::test]
async fn aborted_task_releases_its_owned_mapped_rwlock_guard() {
    let rwlock = Arc::new(RwLock::new(vec![1, 2]));

    let write_guard = rwlock.clone().write_owned().await;
    let mut mapped = OwnedRwLockWriteGuard::map(write_guard, |values| &mut values[0]);
    *mapped = 10;
    let (entered_tx, entered_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _mapped = mapped;
        entered_tx.send(()).unwrap();
        pending::<()>().await;
    });
    assert!(rwlock.try_read().is_none());

    entered_rx.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(*rwlock.try_read().unwrap(), [10, 2]);
    assert_eq!(Arc::strong_count(&rwlock), 1);
}
