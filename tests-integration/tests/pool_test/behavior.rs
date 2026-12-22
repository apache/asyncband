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
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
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
fn debug_writer_can_query_the_same_pool() {
    struct StatusWriter<F>(F);

    impl<S, F: Fn() -> S> Write for StatusWriter<F> {
        fn write_str(&mut self, _: &str) -> fmt::Result {
            (self.0)();
            Ok(())
        }
    }

    assert_completes_without_deadlock(|| {
        let pool = bounded::Pool::new(bounded::PoolConfig::new(1), Manager::default());
        drop(ready(pool.get()).unwrap());
        write!(StatusWriter(|| pool.status()), "{pool:?}").unwrap();

        let pool = unbounded::Pool::never_manage(unbounded::PoolConfig::new());
        pool.extend_one(1);
        write!(StatusWriter(|| pool.status()), "{pool:?}").unwrap();
    });
}

#[test]
fn debug_is_independent_of_pool_lock_contention() {
    struct Connection;
    struct Factory;

    impl ManageObject for Factory {
        type Object = Connection;
        type Error = Infallible;

        async fn create(&self) -> Result<Connection, Infallible> {
            Ok(Connection)
        }

        async fn is_recyclable(
            &self,
            _: &mut Connection,
            _: &ObjectStatus,
        ) -> Result<(), Infallible> {
            Ok(())
        }
    }

    fn format_on_another_thread(pool: &(impl fmt::Debug + Sync)) -> String {
        thread::scope(|scope| scope.spawn(|| format!("{pool:?}")).join().unwrap())
    }

    assert_completes_without_deadlock(|| {
        let pool = bounded::Pool::new(bounded::PoolConfig::new(1), Factory);
        drop(ready(pool.get()).unwrap());
        let before = format!("{pool:?}");
        pool.retain(|_, _| {
            assert_eq!(format_on_another_thread(&pool), before);
            true
        });

        let pool = unbounded::Pool::never_manage(unbounded::PoolConfig::new());
        pool.extend_one(Connection);
        let before = format!("{pool:?}");
        pool.retain(|_, _| {
            assert_eq!(format_on_another_thread(&pool), before);
            true
        });
    });
}

struct RetainDropGuard<F: FnOnce(), O> {
    on_drop: Option<F>,
    #[expect(
        dead_code,
        reason = "held until RetainDropGuard drops so Object::drop runs after on_drop"
    )]
    held: O,
}

impl<F: FnOnce(), O> RetainDropGuard<F, O> {
    fn new(held: O, on_drop: F) -> Self {
        Self {
            on_drop: Some(on_drop),
            held,
        }
    }
}

impl<F: FnOnce(), O> Drop for RetainDropGuard<F, O> {
    fn drop(&mut self) {
        if let Some(on_drop) = self.on_drop.take() {
            on_drop();
        }
    }
}

#[test]
fn bounded_retain_drops_predicate_outside_pool_lock() {
    assert_completes_without_deadlock(|| {
        let manager = Manager::default();
        let pool = bounded::Pool::new(bounded::PoolConfig::new(3), manager.clone());

        let first = ready(pool.get()).unwrap();
        let second = ready(pool.get()).unwrap();
        let held = ready(pool.get()).unwrap();
        drop((first, second));

        let observed = Cell::new(None);
        let guard = RetainDropGuard::new(held, || {
            let status = pool.status();
            observed.set(Some((
                status.current_size,
                status.idle_count,
                manager.detached().len(),
            )));
        });

        let result = pool.retain(move |object, _status| {
            let _ = &guard;
            *object % 2 == 0
        });
        assert_eq!(result.retained, 1);
        assert_eq!(result.removed, [1001]);
        assert_eq!(observed.get(), Some((2, 1, 1)));
        assert_eq!(manager.detached(), [1]);
        assert_eq!(pool.status().current_size, 2);
        assert_eq!(pool.status().idle_count, 2);

        let a = ready(pool.get()).unwrap();
        let b = ready(pool.get()).unwrap();
        let held = ready(pool.get()).unwrap();
        drop((a, b));

        let observed_on_panic = Cell::new(None);
        let panic_guard = RetainDropGuard::new(held, || {
            let status = pool.status();
            observed_on_panic.set(Some((
                status.current_size,
                status.idle_count,
                manager.detached().len(),
            )));
        });

        let mut seen = 0;
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            pool.retain(move |_object, _status| {
                let _ = &panic_guard;
                seen += 1;
                assert_ne!(seen, 2, "predicate panic");
                false
            });
        }));
        assert!(unwound.is_err());
        assert_eq!(observed_on_panic.get(), Some((3, 2, 1)));
        assert_eq!(manager.detached(), [1]);
        assert_eq!(pool.status().current_size, 3);
        assert_eq!(pool.status().idle_count, 3);

        let remaining = (0..3)
            .map(|_| ready(pool.get()).unwrap())
            .collect::<Vec<_>>();
        let mut ids = remaining.iter().map(|object| **object).collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [0, 2, 3]);
    });
}

#[test]
fn unbounded_retain_drops_predicate_outside_pool_lock() {
    assert_completes_without_deadlock(|| {
        let manager = Manager::default();
        let pool = unbounded::Pool::new(unbounded::PoolConfig::default(), manager.clone());

        let first = ready(pool.get()).unwrap();
        let second = ready(pool.get()).unwrap();
        let held = ready(pool.get()).unwrap();
        drop((first, second));

        let observed = Cell::new(None);
        let guard = RetainDropGuard::new(held, || {
            let status = pool.status();
            observed.set(Some((
                status.current_size,
                status.idle_count,
                manager.detached().len(),
            )));
        });

        let result = pool.retain(move |object, _status| {
            let _ = &guard;
            *object % 2 == 0
        });
        assert_eq!(result.retained, 1);
        assert_eq!(result.removed, [1001]);
        assert_eq!(observed.get(), Some((2, 1, 1)));
        assert_eq!(manager.detached(), [1]);
        assert_eq!(pool.status().current_size, 2);
        assert_eq!(pool.status().idle_count, 2);

        let a = ready(pool.get()).unwrap();
        let b = ready(pool.get()).unwrap();
        let held = ready(pool.get()).unwrap();
        drop((a, b));

        let observed_on_panic = Cell::new(None);
        let panic_guard = RetainDropGuard::new(held, || {
            let status = pool.status();
            observed_on_panic.set(Some((
                status.current_size,
                status.idle_count,
                manager.detached().len(),
            )));
        });

        let mut seen = 0;
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            pool.retain(move |_object, _status| {
                let _ = &panic_guard;
                seen += 1;
                assert_ne!(seen, 2, "predicate panic");
                false
            });
        }));
        assert!(unwound.is_err());
        assert_eq!(observed_on_panic.get(), Some((3, 2, 1)));
        assert_eq!(manager.detached(), [1]);
        assert_eq!(pool.status().current_size, 3);
        assert_eq!(pool.status().idle_count, 3);

        let remaining = (0..3)
            .map(|_| ready(pool.get()).unwrap())
            .collect::<Vec<_>>();
        let mut ids = remaining.iter().map(|object| **object).collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [0, 2, 3]);
    });
}
