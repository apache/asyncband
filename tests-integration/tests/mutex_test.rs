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

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::ptr;
use std::sync::Arc;
use std::sync::mpsc;
use std::task::Poll;
use std::thread;

use asyncband::blocking::FutureExt;
use asyncband::mutex::*;
use tests_integration::poll_once;

#[test]
fn try_lock_respects_a_handoff_until_the_waiter_is_cancelled() {
    let mutex = Arc::new(Mutex::new(9));
    let guard = mutex.try_lock().unwrap();
    assert!(mutex.try_lock().is_none());
    assert!(mutex.try_lock_owned().is_none());

    {
        let mut waiting = pin!(mutex.lock());
        assert!(poll_once(waiting.as_mut()).is_pending());
        drop(guard);

        assert!(mutex.try_lock().is_none());
        assert!(mutex.try_lock_owned().is_none());
    }
    assert!(mutex.try_lock_owned().is_some());
}

/// Each update is split across the guard and a projection of it, and owned projections are
/// finished on another thread, so every locker must observe only completed updates.
#[test]
fn threads_observe_updates_completed_through_handed_off_projections() {
    const THREADS: usize = 3;
    let iterations = if cfg!(miri) { 8 } else { 1000 };

    let mutex = Arc::new(Mutex::new([0; 2]));
    let (handoff, handed_off) = mpsc::channel::<OwnedMappedMutexGuard<[usize; 2], usize>>();
    thread::scope(|scope| {
        scope.spawn(move || {
            for mut second in handed_off {
                *second += 1;
            }
        });
        for _ in 0..THREADS {
            let mutex = &mutex;
            let handoff = handoff.clone();
            scope.spawn(move || {
                for _ in 0..iterations {
                    let mut pair = mutex.lock().block_on();
                    assert_eq!(pair[0], pair[1]);
                    pair[0] += 1;
                    *MutexGuard::map(pair, |pair| &mut pair[1]) += 1;

                    let mut pair = mutex.clone().lock_owned().block_on();
                    assert_eq!(pair[0], pair[1]);
                    pair[0] += 1;
                    handoff
                        .send(OwnedMutexGuard::map(pair, |pair| &mut pair[1]))
                        .unwrap();
                }
            });
        }
        drop(handoff);
    });

    assert_eq!(*mutex.try_lock().unwrap(), [2 * THREADS * iterations; 2]);
    assert_eq!(Arc::strong_count(&mutex), 1);
}

#[tokio::test]
async fn test_guard_filter_map_failure() {
    let data: Vec<i32> = vec![];
    let mutex = Mutex::new(data);
    let guard = mutex.lock().await;

    let result = MutexGuard::filter_map(guard, |vec| vec.get_mut(0));
    assert!(result.is_err());

    if let Err(mut original_guard) = result {
        original_guard.push(100);
        assert_eq!(*original_guard, vec![100]);
    } else {
        panic!("Expected Err, but got Ok");
    }
}

#[tokio::test]
async fn test_owned_guard_filter_map_failure() {
    let data: Vec<i32> = vec![];
    let mutex = Arc::new(Mutex::new(data));
    let guard = mutex.clone().lock_owned().await;

    let result = OwnedMutexGuard::filter_map(guard, |vec| vec.get_mut(0));
    assert!(result.is_err());

    if let Err(mut original_guard) = result {
        original_guard.push(200);
        assert_eq!(*original_guard, vec![200]);
    } else {
        panic!("Expected Err, but got Ok");
    }
}

#[test]
fn test_guard_prevents_concurrent_access() {
    let mutex = Mutex::new(0);
    let guard = mutex.try_lock().unwrap();
    let mut waiting = pin!(mutex.lock());

    assert!(poll_once(waiting.as_mut()).is_pending());
    drop(guard);

    let Poll::Ready(second_guard) = poll_once(waiting.as_mut()) else {
        panic!("queued lock should complete after the active guard drops");
    };
    assert_eq!(*second_guard, 0);
}

#[test]
fn test_lock_panic_safety() {
    let mutex = Arc::new(Mutex::new(0));
    let mutex_clone = mutex.clone();

    let result = catch_unwind(AssertUnwindSafe(move || {
        let _guard = mutex_clone.try_lock().unwrap();
        panic!("test panic");
    }));

    assert!(result.is_err());
    // Lock should be released after panic
    assert!(mutex.try_lock().is_some());
}

#[test]
fn test_owned_guard_panic_safety() {
    let mutex = Arc::new(Mutex::new(0));
    let mutex_clone = mutex.clone();

    let result = catch_unwind(AssertUnwindSafe(move || {
        let _guard = mutex_clone.try_lock_owned().unwrap();
        panic!("owned guard panic");
    }));

    assert!(result.is_err());
    assert!(mutex.try_lock().is_some());
}

#[test]
fn test_mapped_guard_panic_safety() {
    let mutex = Mutex::new((66, vec![1, 2, 3]));

    let guard = mutex.try_lock().unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = MutexGuard::map(guard, |_| -> &mut i32 { panic!("guard projection panic") });
    }));
    assert!(result.is_err());
    assert!(mutex.try_lock().is_some());

    let guard = mutex.try_lock().unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = MutexGuard::filter_map(guard, |_| -> Option<&mut i32> {
            panic!("guard projection panic")
        });
    }));
    assert!(result.is_err());
    assert!(mutex.try_lock().is_some());

    let mapped = MutexGuard::map(mutex.try_lock().unwrap(), |data| &mut data.1);
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = MappedMutexGuard::map(mapped, |_| -> &mut i32 {
            panic!("mapped projection panic")
        });
    }));
    assert!(result.is_err());
    assert!(mutex.try_lock().is_some());

    let mapped = MutexGuard::map(mutex.try_lock().unwrap(), |data| &mut data.1);
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = MappedMutexGuard::filter_map(mapped, |_| -> Option<&mut i32> {
            panic!("mapped projection panic")
        });
    }));
    assert!(result.is_err());
    assert!(mutex.try_lock().is_some());
}

#[tokio::test]
async fn test_mutex_zst() {
    // Test that Mutex works correctly with Zero-Sized Types
    let mutex = Arc::new(Mutex::new(()));

    let mutex_clone = mutex.clone();
    let handle = tokio::spawn(async move {
        let guard = mutex_clone.lock().await;
        *guard;
    });

    handle.await.unwrap();

    // try_lock and owned guard should also work with ZST
    let _owned_guard = mutex.clone().lock_owned().await;
    assert!(mutex.try_lock().is_none());

    drop(_owned_guard);
    let guard = mutex.try_lock().unwrap();
    *guard;
}

#[tokio::test]
async fn test_mapped_mutex_guard_send() {
    // Test that MappedMutexGuard can be sent across await points
    #[derive(Debug)]
    struct TestStruct {
        field1: i32,
        #[expect(dead_code, reason = "exercises multi-field struct projection")]
        field2: String,
    }

    let mutex = Arc::new(Mutex::new(TestStruct {
        field1: 2,
        field2: "oh".to_owned(),
    }));

    let mutex_clone = mutex.clone();
    let handle = tokio::spawn(async move {
        let guard = mutex_clone.lock().await;
        let mapped_guard = MutexGuard::map(guard, |data| &mut data.field1);

        tokio::task::yield_now().await;
        *mapped_guard
    });

    let result = handle.await.unwrap();
    assert_eq!(result, 2);
}

#[test]
fn guard_mutex_returns_underlying_lock_without_shadowing_deref() {
    struct HasMutexMethod(i32);

    impl HasMutexMethod {
        fn mutex(&self) -> i32 {
            self.0
        }
    }

    let lock = Mutex::new(HasMutexMethod(7));
    let guard = lock.try_lock().unwrap();
    assert_eq!(guard.mutex(), 7);
    let recovered = MutexGuard::mutex(&guard);
    assert!(ptr::eq(recovered, &lock));
    drop(guard);
    assert_eq!(recovered.try_lock().unwrap().0, 7);

    let slice_lock: Arc<Mutex<[i32]>> = Arc::new(Mutex::new([1, 2, 3]));
    let borrowed = slice_lock.try_lock().unwrap();
    let borrowed_lock = MutexGuard::mutex(&borrowed);
    assert!(ptr::eq(borrowed_lock, &*slice_lock));
    drop(borrowed);

    let owned = slice_lock.try_lock_owned().unwrap();
    let owned_lock = OwnedMutexGuard::mutex(&owned).clone();
    assert!(Arc::ptr_eq(&owned_lock, &slice_lock));
    drop(owned);
    assert_eq!(&*owned_lock.try_lock().unwrap(), &[1, 2, 3]);
}

#[test]
fn mapped_mutex_guards_preserve_lock_ownership() {
    let mutex = Mutex::new((vec![1, 2], 3));
    let guard = mutex.try_lock().unwrap();
    let mapped = MutexGuard::map(guard, |value| &mut value.0);
    let mut mapped = MappedMutexGuard::map(mapped, |values| &mut values[1]);
    assert!(mutex.try_lock().is_none());
    *mapped = 4;
    drop(mapped);
    assert_eq!(mutex.into_inner(), (vec![1, 4], 3));

    for fallible_projection in [false, true] {
        let mutex = Arc::new(Mutex::new(Some(vec![5, 6])));
        let weak = Arc::downgrade(&mutex);
        let guard = mutex.try_lock_owned().unwrap();
        let mapped = if fallible_projection {
            OwnedMutexGuard::filter_map(guard, Option::as_mut).unwrap()
        } else {
            OwnedMutexGuard::map(guard, |value| value.as_mut().unwrap())
        };
        let mut mapped = if fallible_projection {
            let mapped =
                OwnedMappedMutexGuard::filter_map(mapped, |values| values.get_mut(2)).unwrap_err();
            assert!(mutex.try_lock().is_none());
            OwnedMappedMutexGuard::filter_map(mapped, |values| values.first_mut()).unwrap()
        } else {
            OwnedMappedMutexGuard::map(mapped, |values| &mut values[0])
        };
        assert!(mutex.try_lock().is_none());
        *mapped = 7;
        drop(mapped);
        let guard = mutex.try_lock().unwrap();
        assert_eq!(guard.as_deref(), Some([7, 6].as_slice()));
        drop(guard);

        drop(mutex);
        assert!(weak.upgrade().is_none());
    }
}
