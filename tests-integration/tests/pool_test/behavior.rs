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

use std::cell::Cell;
use std::convert::Infallible;
use std::fmt;
use std::fmt::Write;
use std::iter;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;
use std::vec;

use asyncband::pool::ManageObject;
use asyncband::pool::ObjectStatus;
use asyncband::pool::QueueStrategy;
use asyncband::pool::bounded;
use asyncband::pool::unbounded;
use tests_integration::assert_completes_without_deadlock;

use crate::support::Manager;
use crate::support::ready;

#[test]
#[should_panic(expected = "bounded pool max_size must be greater than zero")]
fn bounded_pool_rejects_zero_capacity() {
    bounded::Pool::new(bounded::PoolConfig::new(0), Manager::default());
}

#[test]
fn bounded_construction_allocates_idle_storage_lazily() {
    let pool = bounded::Pool::new(bounded::PoolConfig::new(usize::MAX), Manager::default());

    assert_eq!(pool.status().max_size, usize::MAX);
    assert_eq!(pool.status().current_size, 0);
    assert_eq!(pool.status().idle_count, 0);
}

#[test]
fn bounded_last_used_tracks_the_end_of_a_checkout() {
    let pool = bounded::Pool::new(bounded::PoolConfig::new(1), Manager::default());

    let object = ready(pool.get()).unwrap();
    let before_return = Instant::now();
    drop(object);

    let object = ready(pool.get()).unwrap();
    assert!(object.status().last_used() >= before_return);
    assert_eq!(object.status().recycle_count(), 1);
}

#[test]
fn retain_invokes_detachment_hook_once_per_removed_object() {
    let manager = Manager::default();
    let pool = bounded::Pool::new(bounded::PoolConfig::new(4), manager.clone());

    let mut objects = vec![];
    for _ in 0..4 {
        objects.push(ready(pool.get()).unwrap());
    }
    drop(objects);

    let mut result = pool.retain(|object, _status| *object % 2 == 0);
    result.removed.sort_unstable();

    assert_eq!(result.retained, 2);
    assert_eq!(result.removed, [1001, 1003]);
    assert_eq!(manager.detached(), [1, 3]);
    assert_eq!(pool.status().current_size, 2);
    assert_eq!(pool.status().idle_count, 2);
}

#[test]
fn manual_pool_try_get_tracks_return_time() {
    let pool = unbounded::Pool::<usize>::never_manage(unbounded::PoolConfig::default());
    assert!(pool.try_get().is_none());

    pool.extend_one(42);
    let object = pool.try_get().unwrap();
    assert_eq!(object.status().recycle_count(), 1);

    let before_return = Instant::now();
    drop(object);

    let object = pool.try_get().unwrap();
    assert!(object.status().last_used() >= before_return);
    assert_eq!(object.status().recycle_count(), 2);
}

#[test]
fn manual_pool_accepts_a_local_factory_and_reuses_its_object() {
    let pool = unbounded::Pool::<Vec<u8>>::never_manage(unbounded::PoolConfig::default());
    let created = Cell::new(0);
    let create = async || {
        created.set(created.get() + 1);
        Ok::<_, Infallible>(vec![1, 2, 3])
    };

    let mut object = ready(pool.get_or_create(&create)).unwrap();
    object.push(4);
    drop(object);

    let object = ready(pool.get_or_create(&create)).unwrap();
    assert_eq!(*object, [1, 2, 3, 4]);
    assert_eq!(created.get(), 1);
}

#[test]
fn manual_pool_honors_fifo_and_lifo_order() {
    fn drain(strategy: QueueStrategy) -> Vec<usize> {
        let config = unbounded::PoolConfig::new().with_queue_strategy(strategy);
        let pool = unbounded::Pool::<usize>::never_manage(config);
        pool.extend([1, 2, 3]);

        (0..3).map(|_| pool.try_get().unwrap().detach()).collect()
    }

    assert_eq!(drain(QueueStrategy::Fifo), [1, 2, 3]);
    assert_eq!(drain(QueueStrategy::Lifo), [3, 2, 1]);
}

#[test]
fn retain_predicate_panic_preserves_pool_ownership() {
    let pool = unbounded::Pool::<usize>::never_manage(unbounded::PoolConfig::default());
    pool.extend([1, 2, 3, 4]);

    let result = catch_unwind(AssertUnwindSafe(|| {
        pool.retain(|object, _status| {
            assert_ne!(*object, 3, "predicate panic");
            *object % 2 == 0
        });
    }));
    assert!(result.is_err());
    assert_eq!(pool.status().current_size, 4);
    assert_eq!(pool.status().idle_count, 4);

    let mut objects = (0..4)
        .map(|_| pool.try_get().unwrap().detach())
        .collect::<Vec<_>>();
    objects.sort_unstable();
    assert_eq!(objects, [1, 2, 3, 4]);
}

#[test]
fn extend_converts_and_drops_iterator_outside_pool_lock() {
    struct ReentrantIter<'a> {
        pool: &'a unbounded::Pool<usize>,
        items: vec::IntoIter<usize>,
        panic_after_first: bool,
        observed_on_drop: &'a Cell<usize>,
    }

    impl Iterator for ReentrantIter<'_> {
        type Item = usize;

        fn next(&mut self) -> Option<usize> {
            let next = self.items.next()?;
            assert!(
                !(self.panic_after_first && next == 2),
                "iterator step panic"
            );
            Some(next)
        }
    }

    impl Drop for ReentrantIter<'_> {
        fn drop(&mut self) {
            self.observed_on_drop.set(self.pool.status().idle_count);
        }
    }

    struct ReentrantIntoIter<'a>(ReentrantIter<'a>);

    impl<'a> IntoIterator for ReentrantIntoIter<'a> {
        type Item = usize;
        type IntoIter = ReentrantIter<'a>;

        fn into_iter(self) -> Self::IntoIter {
            assert_eq!(
                self.0.pool.status().current_size,
                self.0.observed_on_drop.get()
            );
            self.0
        }
    }

    let pool = unbounded::Pool::<usize>::never_manage(unbounded::PoolConfig::default());
    let observed = Cell::new(0);
    pool.extend(ReentrantIntoIter(ReentrantIter {
        pool: &pool,
        items: vec![1, 2].into_iter(),
        panic_after_first: false,
        observed_on_drop: &observed,
    }));
    assert_eq!(observed.get(), 2);

    let unwound = catch_unwind(AssertUnwindSafe(|| {
        pool.extend(ReentrantIntoIter(ReentrantIter {
            pool: &pool,
            items: vec![1, 2].into_iter(),
            panic_after_first: true,
            observed_on_drop: &observed,
        }));
    }));
    assert!(unwound.is_err());
    assert_eq!(observed.get(), 3);
    assert_eq!(pool.status().idle_count, 3);
}

#[test]
fn panicking_detach_hook_still_releases_bounded_pool_capacity() {
    struct PanicOnFirstDetach(AtomicBool);

    impl ManageObject for PanicOnFirstDetach {
        type Object = usize;
        type Error = Infallible;

        async fn create(&self) -> Result<usize, Infallible> {
            Ok(7)
        }

        async fn is_recyclable(&self, _: &mut usize, _: &ObjectStatus) -> Result<(), Infallible> {
            Ok(())
        }

        fn on_detached(&self, _: &mut usize) {
            assert!(!self.0.swap(false, Ordering::Relaxed), "detach hook panic");
        }
    }

    let pool = bounded::Pool::new(
        bounded::PoolConfig::new(1),
        PanicOnFirstDetach(AtomicBool::new(true)),
    );
    let object = ready(pool.get()).unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| object.detach())).is_err());
    assert_eq!(pool.status().current_size, 0);
    assert_eq!(pool.status().idle_count, 0);
    assert_eq!(*ready(pool.get()).unwrap(), 7);
}

#[test]
fn debug_formatting_does_not_require_debug_objects_or_lock_user_fmt() {
    struct DefaultManager<T>(PhantomData<fn() -> T>);

    impl<T: Default + Send + 'static> ManageObject for DefaultManager<T> {
        type Object = T;
        type Error = Infallible;

        async fn create(&self) -> Result<T, Infallible> {
            Ok(T::default())
        }

        async fn is_recyclable(&self, _: &mut T, _: &ObjectStatus) -> Result<(), Infallible> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct NonDebug;

    let bounded_pool = bounded::Pool::new(
        bounded::PoolConfig::new(2),
        DefaultManager::<NonDebug>(PhantomData),
    );
    drop(ready(bounded_pool.get()).unwrap());
    let _ = format!("{bounded_pool:?}");

    let unbounded_pool = unbounded::Pool::<NonDebug>::never_manage(unbounded::PoolConfig::new());
    unbounded_pool.extend_one(NonDebug);
    let _ = format!("{unbounded_pool:?}");

    assert_completes_without_deadlock(|| {
        struct ReentrantWrite<F> {
            on_write: F,
            writes: usize,
        }

        impl<F: FnMut()> Write for ReentrantWrite<F> {
            fn write_str(&mut self, _: &str) -> fmt::Result {
                (self.on_write)();
                self.writes += 1;
                Ok(())
            }
        }

        struct ReentrantDebug(Weak<unbounded::Pool<Self>>);

        impl fmt::Debug for ReentrantDebug {
            fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
                if let Some(pool) = self.0.upgrade() {
                    let _ = pool.status();
                }
                panic!("Pool::fmt must not format idle objects")
            }
        }

        #[derive(Default)]
        struct PanicOnDebug;

        impl fmt::Debug for PanicOnDebug {
            fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
                panic!("Pool::fmt must not format idle objects")
            }
        }

        let bounded_pool = bounded::Pool::new(
            bounded::PoolConfig::new(1),
            DefaultManager::<PanicOnDebug>(PhantomData),
        );
        drop(ready(bounded_pool.get()).unwrap());
        let mut sink = ReentrantWrite {
            on_write: || {
                let _ = bounded_pool.status();
            },
            writes: 0,
        };
        write!(&mut sink, "{bounded_pool:?}").unwrap();
        assert!(sink.writes > 0);

        let unbounded_pool =
            unbounded::Pool::<ReentrantDebug>::never_manage(unbounded::PoolConfig::new());
        unbounded_pool.extend_one(ReentrantDebug(Arc::downgrade(&unbounded_pool)));
        let mut sink = ReentrantWrite {
            on_write: || {
                let _ = unbounded_pool.status();
            },
            writes: 0,
        };
        write!(&mut sink, "{unbounded_pool:?}").unwrap();
        assert!(sink.writes > 0);
    });
}

#[test]
fn debug_formatting_does_not_block_on_pool_lock() {
    fn assert_non_blocking_debug(
        format_pool: impl FnOnce() -> String + Send + 'static,
        run_under_pool_lock: impl FnOnce(&Barrier, &Mutex<()>),
    ) {
        let barrier = Arc::new(Barrier::new(2));
        let external_lock = Arc::new(Mutex::new(()));

        let formatter_barrier = Arc::clone(&barrier);
        let formatter_lock = Arc::clone(&external_lock);
        let formatter = thread::spawn(move || {
            let _guard = formatter_lock.lock().unwrap();
            formatter_barrier.wait();
            let output = format_pool();
            assert!(!output.is_empty());
        });

        run_under_pool_lock(&barrier, &external_lock);
        formatter.join().unwrap();
    }

    assert_completes_without_deadlock(|| {
        let bounded_pool = bounded::Pool::new(bounded::PoolConfig::new(1), Manager::default());
        drop(ready(bounded_pool.get()).unwrap());
        let formatted_pool = Arc::clone(&bounded_pool);
        assert_non_blocking_debug(
            move || format!("{formatted_pool:?}"),
            |barrier, external_lock| {
                let result = bounded_pool.retain(|_, _| {
                    barrier.wait();
                    let _guard = external_lock.lock().unwrap();
                    true
                });
                assert_eq!(result.retained, 1);
            },
        );

        let unbounded_pool = unbounded::Pool::<usize>::never_manage(unbounded::PoolConfig::new());
        unbounded_pool.extend_one(1);
        let formatted_pool = Arc::clone(&unbounded_pool);
        assert_non_blocking_debug(
            move || format!("{formatted_pool:?}"),
            |barrier, external_lock| {
                let result = unbounded_pool.retain(|_, _| {
                    barrier.wait();
                    let _guard = external_lock.lock().unwrap();
                    true
                });
                assert_eq!(result.retained, 1);
            },
        );

        let formatted_pool = Arc::clone(&unbounded_pool);
        assert_non_blocking_debug(
            move || format!("{formatted_pool:?}"),
            |barrier, external_lock| {
                unbounded_pool.extend(iter::once_with(|| {
                    barrier.wait();
                    let _guard = external_lock.lock().unwrap();
                    2
                }));
            },
        );
        assert_eq!(unbounded_pool.status().idle_count, 2);
    });
}
