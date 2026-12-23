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

use std::borrow::Borrow;
use std::cell::Cell;
use std::future::pending;
use std::hash::BuildHasherDefault;
use std::hash::Hash;
use std::hash::Hasher;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::thread;

use asyncband::once::OnceMap;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tokio::sync::oneshot;

#[tokio::test]
async fn concurrent_compute_runs_once() {
    let map = OnceMap::new();
    let count = AtomicUsize::new(0);
    let (release_tx, release_rx) = oneshot::channel();

    let first = map.compute("key", async || {
        count.fetch_add(1, Ordering::SeqCst);
        release_rx.await.unwrap();
        42
    });
    tokio::pin!(first);
    assert!(poll_once(first.as_mut()).is_pending());

    let mut waiters = (0..9)
        .map(|_| {
            Box::pin(map.compute("key", async || {
                count.fetch_add(1, Ordering::SeqCst);
                99
            }))
        })
        .collect::<Vec<_>>();
    for waiter in &mut waiters {
        assert!(poll_once(waiter.as_mut()).is_pending());
    }
    assert_eq!(count.load(Ordering::SeqCst), 1);

    release_tx.send(()).unwrap();
    assert_eq!(first.await, 42);
    for waiter in waiters {
        assert_eq!(waiter.await, 42);
    }
    assert_eq!(
        map.compute("key", async || panic!("cached value must be reused"))
            .await,
        42
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_growth_keeps_every_entry() {
    let map = Arc::new(OnceMap::new());
    let mut workers = vec![];
    for worker in 0..8 {
        let map = Arc::clone(&map);
        workers.push(tokio::spawn(async move {
            for offset in 0..128 {
                let key = worker * 128 + offset;
                assert_eq!(map.compute(key, async move || key * 2).await, key * 2);
            }
        }));
    }

    for worker in workers {
        worker.await.unwrap();
    }
    for key in 0..1024 {
        assert_eq!(map.get(&key), Some(key * 2));
    }
}

#[tokio::test]
async fn failed_try_compute_can_be_retried_and_then_cached() {
    let map = OnceMap::new();

    let failed: Result<i32, &str> = map.try_compute("key", async || Err("fail")).await;
    assert_eq!(failed, Err("fail"));

    let success = map.try_compute("key", async || Ok::<i32, &str>(1)).await;
    assert_eq!(success, Ok(1));

    let cached = map.try_compute("key", async || Ok::<i32, &str>(2)).await;
    assert_eq!(cached, Ok(1));
}

#[tokio::test]
async fn get_remove_and_discard() {
    let map = OnceMap::<String, i32>::new();
    assert_eq!(map.get("key"), None);
    assert_eq!(map.remove("key"), None);

    map.compute("key".to_owned(), async || 1).await;
    assert_eq!(map.get("key"), Some(1));
    assert_eq!(map.remove("key"), Some(1));
    assert_eq!(map.get("key"), None);

    map.compute("key".to_owned(), async || 2).await;
    map.discard("key");
    assert_eq!(map.get("key"), None);
}

#[tokio::test]
async fn discard_releases_the_removed_key_and_value_after_growth() {
    struct Key {
        value: usize,
        drops: Arc<AtomicUsize>,
    }

    impl Borrow<usize> for Key {
        fn borrow(&self) -> &usize {
            &self.value
        }
    }

    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            self.value == other.value
        }
    }

    impl Eq for Key {}

    impl Hash for Key {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.value.hash(state);
        }
    }

    impl Drop for Key {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let key_drops = Arc::new(AtomicUsize::new(0));
    let value_drops = Arc::new(AtomicUsize::new(0));
    let value = Arc::new(DropCounter(Arc::clone(&value_drops)));
    let map = OnceMap::new();
    map.compute(
        Key {
            value: 1,
            drops: Arc::clone(&key_drops),
        },
        async || Arc::clone(&value),
    )
    .await;
    drop(value);

    let filler_key_drops = Arc::new(AtomicUsize::new(0));
    let filler_value_drops = Arc::new(AtomicUsize::new(0));
    for value in 2..=64 {
        map.compute(
            Key {
                value,
                drops: Arc::clone(&filler_key_drops),
            },
            async || Arc::new(DropCounter(Arc::clone(&filler_value_drops))),
        )
        .await;
    }

    map.discard(&1);

    assert_eq!(key_drops.load(Ordering::SeqCst), 1);
    assert_eq!(value_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn remove_while_computing_allows_a_new_generation() {
    let map = Arc::new(OnceMap::new());
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();

    let map_clone = map.clone();
    let task = tokio::spawn(async move {
        map_clone
            .compute("key", async move || {
                started_tx.send(()).unwrap();
                release_rx.await.unwrap();
                1
            })
            .await
    });

    started_rx.await.unwrap();
    assert_eq!(map.get("key"), None);
    assert_eq!(map.remove("key"), None);
    assert_eq!(map.compute("key", async || 2).await, 2);
    release_tx.send(()).unwrap();

    assert_eq!(task.await.unwrap(), 1);
    assert_eq!(map.get("key"), Some(2));
}

#[test]
fn from_iter_keeps_last_value_for_duplicate_key() {
    #[derive(Hash, PartialEq, Eq)]
    struct Key(&'static str);

    let map: OnceMap<_, _> = vec![(Key("a"), 1), (Key("b"), 2), (Key("a"), 3)]
        .into_iter()
        .collect();

    assert_eq!(map.get(&Key("a")), Some(3));
    assert_eq!(map.get(&Key("b")), Some(2));
    assert_eq!(map.get(&Key("c")), None);
}

#[test]
fn entries_remain_accessible_as_the_map_grows() {
    let map: OnceMap<usize, usize> = (0..1024).map(|key| (key, key * 2)).collect();

    for key in 0..1024 {
        assert_eq!(map.get(&key), Some(key * 2));
    }

    for key in (0..1024).step_by(3) {
        assert_eq!(map.remove(&key), Some(key * 2));
    }
    for key in 0..1024 {
        let expected = (key % 3 != 0).then_some(key * 2);
        assert_eq!(map.get(&key), expected);
    }
}

#[tokio::test]
async fn supports_non_clone_keys_and_owned_values() {
    #[derive(Hash, PartialEq, Eq, Debug)]
    struct Key(i32);

    let map = OnceMap::new();
    let value = map.compute(Key(1), async || "value".to_owned()).await;

    assert_eq!(value, "value");
    assert_eq!(map.get(&Key(1)), Some("value".to_owned()));
}

#[tokio::test]
async fn entries_with_colliding_hashes_remain_independent() {
    #[derive(Default)]
    struct ConstantHasher;

    impl Hasher for ConstantHasher {
        fn finish(&self) -> u64 {
            0
        }

        fn write(&mut self, _bytes: &[u8]) {}
    }

    let map = OnceMap::with_hasher(BuildHasherDefault::<ConstantHasher>::default());
    for key in 0..32 {
        assert_eq!(map.compute(key, async move || key * 2).await, key * 2);
    }
    for key in 0..32 {
        assert_eq!(map.get(&key), Some(key * 2));
    }

    for key in (0..32).step_by(2) {
        map.discard(&key);
    }
    for key in 0..32 {
        let expected = (key % 2 != 0).then_some(key * 2);
        assert_eq!(map.get(&key), expected);
    }
}

#[test]
fn abandoned_compute_drops_key_and_allows_retry() {
    let map = OnceMap::new();
    let key: Rc<str> = Rc::from("key");

    let failed = map.try_compute(Rc::clone(&key), async || Err("failed"));
    assert_eq!(poll_once(pin!(failed)), Poll::Ready(Err("failed")));
    assert_eq!(Rc::strong_count(&key), 1);

    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = poll_once(pin!(
            map.compute(Rc::clone(&key), async || panic!("aborted"))
        ));
    }));
    assert_eq!(result.unwrap_err().downcast_ref::<&str>(), Some(&"aborted"));
    assert_eq!(Rc::strong_count(&key), 1);

    let mut cancelled = Box::pin(map.compute(Rc::clone(&key), async || pending().await));
    assert!(poll_once(cancelled.as_mut()).is_pending());
    assert_eq!(Rc::strong_count(&key), 2);
    drop(cancelled);
    assert_eq!(Rc::strong_count(&key), 1);

    assert_eq!(
        poll_once(pin!(map.compute(Rc::clone(&key), async || 1))),
        Poll::Ready(1)
    );
    map.discard("key");

    let (release_tx, release_rx) = oneshot::channel();
    let mut leader = pin!(map.try_compute(Rc::clone(&key), async || {
        release_rx.await.unwrap();
        Err("failed")
    }));
    let mut retry = pin!(map.compute(Rc::from("key"), async || 2));
    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_once(retry.as_mut()).is_pending());
    release_tx.send(()).unwrap();
    assert_eq!(poll_once(leader.as_mut()), Poll::Ready(Err("failed")));
    assert_eq!(Rc::strong_count(&key), 2);
    assert_eq!(poll_once(retry.as_mut()), Poll::Ready(2));
    assert_eq!(map.get("key"), Some(2));
}

#[test]
fn pending_computation_does_not_block_another_key() {
    let map = OnceMap::new();
    let mut first = pin!(map.compute("pending", async || pending().await));
    assert!(poll_once(first.as_mut()).is_pending());
    assert_eq!(
        poll_once(pin!(map.compute("ready", async || 1))),
        Poll::Ready(1)
    );
}

#[test]
fn duplicate_key_panic_drops_cached_value_clone() {
    struct KeyWithDrop {
        key: &'static str,
        on_drop: Option<Box<dyn FnOnce()>>,
    }

    impl PartialEq for KeyWithDrop {
        fn eq(&self, other: &Self) -> bool {
            self.key == other.key
        }
    }

    impl Eq for KeyWithDrop {}

    impl Hash for KeyWithDrop {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.key.hash(state);
        }
    }

    impl Borrow<str> for KeyWithDrop {
        fn borrow(&self) -> &str {
            self.key
        }
    }

    impl Drop for KeyWithDrop {
        fn drop(&mut self) {
            if let Some(on_drop) = self.on_drop.take() {
                on_drop();
            }
        }
    }

    let map = Rc::new(OnceMap::new());
    let value = Arc::new(());
    assert!(
        poll_once(pin!(map.compute(
            KeyWithDrop {
                key: "key",
                on_drop: None
            },
            async || Arc::clone(&value),
        )))
        .is_ready()
    );
    let dropping_map = Rc::clone(&map);
    let key = KeyWithDrop {
        key: "key",
        on_drop: Some(Box::new(move || {
            dropping_map.discard("key");
            panic!("duplicate key destructor");
        })),
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = poll_once(pin!(map.compute(key, async || Arc::clone(&value))));
    }));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"duplicate key destructor")
    );
    assert!(map.get("key").is_none());
    assert_eq!(Arc::strong_count(&value), 1);
}

#[tokio::test]
async fn clone_panic_preserves_publication_and_does_not_undo_removal() {
    #[derive(Debug)]
    struct FailNextClone<'a>(&'a Cell<bool>);

    impl Clone for FailNextClone<'_> {
        fn clone(&self) -> Self {
            assert!(!self.0.replace(false), "value clone failed");
            Self(self.0)
        }
    }

    let fail = Cell::new(true);
    let map = OnceMap::new();
    let (release_tx, release_rx) = oneshot::channel();
    let mut first = pin!(map.compute("key", async || {
        release_rx.await.unwrap();
        (42, FailNextClone(&fail))
    }));
    let mut waiter = pin!(map.compute("key", async || unreachable!()));
    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_once(waiter.as_mut()).is_pending());

    release_tx.send(()).unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| poll_once(first.as_mut())));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"value clone failed")
    );
    assert_eq!(map.get("key").unwrap().0, 42);

    // The waiter still holds the entry, so removal must clone the published value.
    fail.set(true);
    let result = catch_unwind(AssertUnwindSafe(|| map.remove("key")));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"value clone failed")
    );
    assert!(map.get("key").is_none());
    assert_eq!(waiter.await.0, 42);
}

#[tokio::test]
async fn remove_clones_only_while_another_caller_holds_the_entry() {
    struct CountClones<'a>(&'a Cell<usize>);

    impl Clone for CountClones<'_> {
        fn clone(&self) -> Self {
            self.0.set(self.0.get() + 1);
            Self(self.0)
        }
    }

    let clones = Cell::new(0);
    let map = OnceMap::new();
    map.compute("unique", async || (1, CountClones(&clones)))
        .await;

    clones.set(0);
    assert_eq!(map.remove("unique").unwrap().0, 1);
    assert_eq!(clones.get(), 0);

    let (release_tx, release_rx) = oneshot::channel();
    let first = map.compute("shared", async || {
        release_rx.await.unwrap();
        (2, CountClones(&clones))
    });
    let waiter = map.compute("shared", async || unreachable!());
    tokio::pin!(first);
    tokio::pin!(waiter);
    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_once(waiter.as_mut()).is_pending());

    release_tx.send(()).unwrap();
    first.await;

    clones.set(0);
    assert_eq!(map.remove("shared").unwrap().0, 2);
    assert_eq!(clones.get(), 1);
    assert_eq!(waiter.await.0, 2);
}

#[test]
fn cancelled_waiter_racing_with_completion_keeps_cached_entry() {
    let map = OnceMap::new();

    for key in 0..32 {
        let (release_tx, release_rx) = oneshot::channel();
        let mut leader = pin!(map.compute(key, async || release_rx.await.unwrap()));
        assert!(poll_once(leader.as_mut()).is_pending());

        let published = Arc::new(AtomicBool::new(false));
        thread::scope(|scope| {
            scope.spawn(|| {
                let mut waiter = pin!(map.compute(key, async || unreachable!()));
                let published = Arc::clone(&published);
                // Pause cancellation after unregistering the waiter, before orphan cleanup.
                let waker = waker_on_drop(move || {
                    release_tx.send(key).unwrap();
                    while !published.load(Ordering::Relaxed) {
                        thread::yield_now();
                    }
                });
                assert!(poll_with(waiter.as_mut(), &waker).is_pending());
            });

            while poll_once(leader.as_mut()).is_pending() {
                thread::yield_now();
            }
            // An acquire/release handoff here would hide a missing synchronization in the map.
            published.store(true, Ordering::Relaxed);
        });

        assert_eq!(map.get(&key), Some(key));
    }
}
