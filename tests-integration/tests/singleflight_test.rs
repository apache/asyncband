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
use std::hash::Hash;
use std::hash::Hasher;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;

use asyncband::singleflight::Group;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::poll_once;
use tokio::sync::oneshot;

#[test]
fn constructors_and_forget_support_non_clone_values() {
    struct Key;
    struct Value;

    let _ = Group::<Key, Value>::new();
    let _ = Group::<Key, Value, _>::with_hasher(());
    let _ = Group::<Key, Value, ()>::default();

    Group::<&str, Value>::new().forget("key");
}

#[tokio::test]
async fn supports_non_clone_key() {
    #[derive(Hash, PartialEq, Eq)]
    struct Key(&'static str);

    let group = Group::new();
    let res = group.work(Key("key"), || async { "val" }).await;
    assert_eq!(res, "val");
}

#[tokio::test]
async fn concurrent_work_is_coalesced() {
    let group = Group::new();
    let counter = AtomicUsize::new(0);
    let (release_tx, release_rx) = oneshot::channel();

    let leader = group.work("key", || async {
        counter.fetch_add(1, Ordering::SeqCst);
        release_rx.await.unwrap();
        "val"
    });
    tokio::pin!(leader);
    assert!(poll_once(leader.as_mut()).is_pending());

    let mut waiters = (0..9)
        .map(|_| {
            Box::pin(group.work("key", || async {
                counter.fetch_add(1, Ordering::SeqCst);
                "other"
            }))
        })
        .collect::<Vec<_>>();
    for waiter in &mut waiters {
        assert!(poll_once(waiter.as_mut()).is_pending());
    }
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    release_tx.send(()).unwrap();
    assert_eq!(leader.await, "val");
    for waiter in waiters {
        assert_eq!(waiter.await, "val");
    }
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn work_clones_only_while_another_caller_holds_the_entry() {
    struct CountClones<'a>(&'a Cell<usize>);

    impl Clone for CountClones<'_> {
        fn clone(&self) -> Self {
            self.0.set(self.0.get() + 1);
            Self(self.0)
        }
    }

    let clones = Cell::new(0);
    let group = Group::new();
    group.work("unique", async || CountClones(&clones)).await;
    assert_eq!(clones.get(), 0);

    let (release_tx, release_rx) = oneshot::channel();
    let leader = group.work("shared", async || {
        release_rx.await.unwrap();
        CountClones(&clones)
    });
    let waiter = group.work("shared", async || unreachable!());
    tokio::pin!(leader);
    tokio::pin!(waiter);
    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_once(waiter.as_mut()).is_pending());

    release_tx.send(()).unwrap();
    leader.await;
    assert_eq!(clones.get(), 1);
    waiter.await;
    assert_eq!(clones.get(), 1);
}

#[tokio::test]
async fn pending_work_does_not_block_other_keys() {
    let group = Group::new();
    let (release_tx, release_rx) = oneshot::channel();

    let first = group.work("key1", || async {
        release_rx.await.unwrap();
        "val1"
    });
    tokio::pin!(first);
    assert!(poll_once(first.as_mut()).is_pending());

    assert_eq!(group.work("key2", || async { "val2" }).await, "val2");

    release_tx.send(()).unwrap();
    assert_eq!(first.await, "val1");
}

#[tokio::test]
async fn forget_detaches_in_flight_work() {
    let group = Group::new();
    let counter = AtomicUsize::new(0);
    let (first_release_tx, first_release_rx) = oneshot::channel();
    let (second_release_tx, second_release_rx) = oneshot::channel();

    let first = group.work("key".to_owned(), || async {
        counter.fetch_add(1, Ordering::SeqCst);
        first_release_rx.await.unwrap();
        "val1"
    });
    tokio::pin!(first);
    assert!(poll_once(first.as_mut()).is_pending());
    let mut first_waiter = pin!(group.work("key".to_owned(), async || unreachable!()));
    assert!(poll_once(first_waiter.as_mut()).is_pending());

    group.forget("key");

    let second = group.work("key".to_owned(), || async {
        counter.fetch_add(1, Ordering::SeqCst);
        second_release_rx.await.unwrap();
        "val2"
    });
    tokio::pin!(second);
    assert!(poll_once(second.as_mut()).is_pending());
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    first_release_tx.send(()).unwrap();
    assert_eq!(first.await, "val1");
    assert_eq!(poll_once(first_waiter.as_mut()), Poll::Ready("val1"));

    let mut second_waiter = pin!(group.work("key".to_owned(), async || unreachable!()));
    assert!(poll_once(second_waiter.as_mut()).is_pending());
    second_release_tx.send(()).unwrap();
    assert_eq!(second.await, "val2");
    assert_eq!(poll_once(second_waiter.as_mut()), Poll::Ready("val2"));
}

#[tokio::test]
async fn try_work_returns_value_without_caching_it() {
    let group = Group::new();
    let res = group
        .try_work("key", || async { Ok::<&str, ()>("val") })
        .await;
    assert_eq!(res, Ok("val"));

    let res2 = group
        .try_work("key", || async { Ok::<&str, ()>("val2") })
        .await;
    assert_eq!(res2, Ok("val2"));
}

#[test]
fn duplicate_key_destructor_can_forget_another_key() {
    struct Key {
        value: usize,
        on_drop: Option<Box<dyn FnOnce()>>,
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
            if let Some(on_drop) = self.on_drop.take() {
                on_drop();
            }
        }
    }

    assert_completes_without_deadlock(|| {
        let group = Rc::new(Group::new());
        let (release_tx, release_rx) = oneshot::channel();
        let mut leader = pin!(group.work(
            Key {
                value: 7,
                on_drop: None,
            },
            async || {
                release_rx.await.unwrap();
                "leader"
            }
        ));
        assert!(poll_once(leader.as_mut()).is_pending());

        let key_dropped = Rc::new(Cell::new(false));
        let dropped = key_dropped.clone();
        let weak = Rc::downgrade(&group);
        let key = Key {
            value: 7,
            on_drop: Some(Box::new(move || {
                weak.upgrade().unwrap().forget(&42_usize);
                dropped.set(true);
            })),
        };
        let mut duplicate = pin!(group.work(key, async || "duplicate"));
        assert!(poll_once(duplicate.as_mut()).is_pending());
        assert!(key_dropped.get());

        release_tx.send(()).unwrap();
        assert_eq!(poll_once(leader.as_mut()), Poll::Ready("leader"));
        assert_eq!(poll_once(duplicate.as_mut()), Poll::Ready("leader"));
    });
}

#[test]
fn abandoned_work_drops_key_and_allows_retry() {
    let group = Group::new();
    let key: Rc<str> = Rc::from("key");

    let failed = group.try_work(Rc::clone(&key), async || Err("failed"));
    assert_eq!(poll_once(pin!(failed)), Poll::Ready(Err("failed")));
    assert_eq!(Rc::strong_count(&key), 1);

    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = poll_once(pin!(
            group.work(Rc::clone(&key), async || panic!("aborted"))
        ));
    }));
    assert_eq!(result.unwrap_err().downcast_ref::<&str>(), Some(&"aborted"));
    assert_eq!(Rc::strong_count(&key), 1);

    let mut cancelled = Box::pin(group.work(Rc::clone(&key), async || pending().await));
    assert!(poll_once(cancelled.as_mut()).is_pending());
    assert_eq!(Rc::strong_count(&key), 2);
    drop(cancelled);
    assert_eq!(Rc::strong_count(&key), 1);

    assert_eq!(
        poll_once(pin!(group.work(Rc::clone(&key), async || 1))),
        Poll::Ready(1)
    );

    let (release_tx, release_rx) = oneshot::channel();
    let mut leader = pin!(group.try_work(Rc::clone(&key), async || {
        release_rx.await.unwrap();
        Err("failed")
    }));
    let mut retry = pin!(group.work(Rc::from("key"), async || 2));
    assert!(poll_once(leader.as_mut()).is_pending());
    assert!(poll_once(retry.as_mut()).is_pending());
    release_tx.send(()).unwrap();
    assert_eq!(poll_once(leader.as_mut()), Poll::Ready(Err("failed")));
    assert_eq!(Rc::strong_count(&key), 2);
    let mut follower = pin!(group.work(Rc::from("key"), async || unreachable!()));
    assert!(poll_once(follower.as_mut()).is_pending());
    assert_eq!(poll_once(retry.as_mut()), Poll::Ready(2));
    assert_eq!(poll_once(follower.as_mut()), Poll::Ready(2));
    assert_eq!(Rc::strong_count(&key), 1);
}
