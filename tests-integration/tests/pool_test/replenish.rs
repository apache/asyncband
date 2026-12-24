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

use std::pin::pin;
use std::task::Poll;
use std::thread;

use asyncband::pool::bounded::Pool;
use asyncband::pool::bounded::PoolConfig;
use tests_integration::WakeCounter;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;

use crate::support::Manager;
use crate::support::ManagerError;
use crate::support::ready;

#[test]
fn targets_account_for_idle_objects_and_checked_out_capacity() {
    for capacity in [1, 4] {
        for checked_out in 0..=capacity {
            for idle in 0..=capacity - checked_out {
                for target in [0, 1, capacity, usize::MAX] {
                    let manager = Manager::default();
                    let pool = Pool::new(PoolConfig::new(capacity), manager.clone());
                    let active: Vec<_> = (0..checked_out)
                        .map(|_| ready(pool.get()).unwrap())
                        .collect();
                    assert_eq!(ready(pool.replenish_to(idle)), Ok(idle));
                    let expected_idle = target.min(capacity - checked_out).max(idle);
                    assert_eq!(ready(pool.replenish_to(target)), Ok(expected_idle - idle));
                    assert_eq!(pool.status().idle_count, expected_idle);
                    assert_eq!(pool.status().current_size, checked_out + expected_idle);
                    assert_eq!(manager.created(), checked_out + expected_idle);
                    drop(active);
                    assert_eq!(pool.status().idle_count, manager.created());
                }
            }
        }
    }
}

#[test]
fn creation_failure_keeps_completed_work_and_allows_a_retry() {
    let manager = Manager::default();
    manager.pause_create().send(Ok(())).unwrap();
    manager.pause_create().send(Err(ManagerError)).unwrap();
    let pool = Pool::new(PoolConfig::new(3), manager.clone());

    assert_eq!(ready(pool.replenish_to(3)), Err(ManagerError));
    assert_eq!(pool.status().current_size, 1);
    assert_eq!(pool.status().idle_count, 1);
    assert_eq!(manager.created(), 2);

    assert_eq!(ready(pool.replenish_to(3)), Ok(2));
    let mut ids: Vec<_> = (0..3)
        .map(|_| ready(pool.get()).unwrap().detach())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, [1000, 1002, 1003]);
}

#[test]
fn in_flight_creation_reserves_capacity_against_other_replenishers() {
    let manager = Manager::default();
    let pool = Pool::new(PoolConfig::new(3), manager.clone());
    assert_eq!(ready(pool.replenish_to(1)), Ok(1));

    let creation = manager.pause_create();
    let mut first = pin!(pool.replenish_to(3));
    assert!(poll_once(first.as_mut()).is_pending());
    assert_eq!(manager.created(), 2);
    assert_eq!(ready(pool.replenish_to(3)), Ok(1));
    assert_eq!(manager.created(), 3);
    assert_eq!(ready(pool.replenish_to(3)), Ok(0));

    creation.send(Ok(())).unwrap();
    assert_eq!(poll_once(first.as_mut()), Poll::Ready(Ok(1)));
    assert_eq!(manager.created(), 3);
    assert_eq!(pool.status().current_size, 3);
    assert_eq!(pool.status().idle_count, 3);
}

#[test]
fn replenishment_refills_concurrent_checkouts_up_to_the_target_count() {
    let manager = Manager::default();
    let pool = Pool::new(PoolConfig::new(4), manager.clone());
    assert_eq!(ready(pool.replenish_to(1)), Ok(1));

    let first_creation = manager.pause_create();
    let second_creation = manager.pause_create();
    let mut replenish = pin!(pool.replenish_to(2));
    assert!(poll_once(replenish.as_mut()).is_pending());
    let first = ready(pool.get()).unwrap();
    first_creation.send(Ok(())).unwrap();
    assert!(poll_once(replenish.as_mut()).is_pending());
    let second = ready(pool.get()).unwrap();
    second_creation.send(Ok(())).unwrap();

    assert_eq!(ready(replenish), Ok(2));
    assert_eq!(manager.created(), 3);
    assert_eq!(pool.status().current_size, 3);
    assert_eq!(pool.status().idle_count, 1);
    drop((first, second));
}

#[test]
fn checkouts_use_capacity_not_reserved_by_an_in_flight_replenishment() {
    for succeeds in [true, false] {
        let manager = Manager::default();
        let pool = Pool::new(PoolConfig::new(2), manager.clone());
        let creation = manager.pause_create();
        let mut replenish = pin!(pool.replenish_to(2));
        assert!(poll_once(replenish.as_mut()).is_pending());

        let acquired = ready(pool.get()).unwrap();
        assert_eq!(manager.created(), 2);
        assert_eq!(pool.status().current_size, 1);
        assert!(poll_once(pin!(pool.get())).is_pending());

        let (outcome, expected) = if succeeds {
            (Ok(()), Ok(1))
        } else {
            (Err(ManagerError), Err(ManagerError))
        };
        creation.send(outcome).unwrap();
        assert_eq!(ready(replenish), expected);
        let replenished = usize::from(succeeds);
        let status = pool.status();
        assert_eq!(status.current_size, 1 + replenished);
        assert_eq!(status.idle_count, replenished);

        drop(acquired);
        let active: Vec<_> = (0..2).map(|_| ready(pool.get()).unwrap()).collect();
        assert_eq!(pool.status().current_size, 2);
        assert!(poll_once(pin!(pool.get())).is_pending());
        drop(active);
        assert_eq!(pool.status().idle_count, 2);
    }
}

#[test]
fn overlapping_replenishments_share_remaining_capacity_with_checkouts() {
    let manager = Manager::default();
    let pool = Pool::new(PoolConfig::new(4), manager.clone());
    let held = ready(pool.get()).unwrap();
    let checkout_creation = manager.pause_create();
    let mut checkout = pin!(pool.get());
    assert!(poll_once(checkout.as_mut()).is_pending());
    drop(held);

    let first_creation = manager.pause_create();
    let mut first = pin!(pool.replenish_to(2));
    assert!(poll_once(first.as_mut()).is_pending());
    let second_creation = manager.pause_create();
    let mut second = pin!(pool.replenish_to(4));
    assert!(poll_once(second.as_mut()).is_pending());

    let idle = ready(pool.get()).unwrap();
    assert_eq!(pool.status().idle_count, 0);
    second_creation.send(Ok(())).unwrap();
    assert_eq!(ready(second), Ok(1));
    first_creation.send(Ok(())).unwrap();
    assert_eq!(ready(first), Ok(1));
    checkout_creation.send(Ok(())).unwrap();
    let acquired = ready(checkout).unwrap();
    assert_eq!(pool.status().current_size, 4);
    assert_eq!(manager.created(), 4);
    drop((idle, acquired));
    assert_eq!(pool.status().idle_count, 4);
}

#[test]
fn replenished_object_wakes_a_checkout_waiting_for_capacity() {
    let manager = Manager::default();
    let pool = Pool::new(PoolConfig::new(2), manager.clone());
    let held = ready(pool.get()).unwrap();
    let creation = manager.pause_create();
    let mut replenish = pin!(pool.replenish_to(2));
    assert!(poll_once(replenish.as_mut()).is_pending());

    let (waker, wakes) = WakeCounter::new();
    let mut checkout = pin!(pool.get());
    assert!(poll_with(checkout.as_mut(), &waker).is_pending());
    assert_eq!(manager.created(), 2);
    creation.send(Ok(())).unwrap();
    assert_eq!(poll_once(replenish.as_mut()), Poll::Ready(Ok(1)));
    assert!(wakes.count() > 0);
    let acquired = expect_ready(poll_with(checkout.as_mut(), &waker)).unwrap();
    assert_ne!(*held, *acquired);
    assert_eq!(manager.created(), 2);
    assert_eq!(pool.status().idle_count, 0);
    drop((held, acquired));
    assert_eq!(pool.status().idle_count, 2);
}

#[test]
fn cancellation_keeps_finished_objects_and_releases_the_in_flight_slot() {
    for completed in [0, 1] {
        let manager = Manager::default();
        for _ in 0..completed {
            manager.pause_create().send(Ok(())).unwrap();
        }
        let creation = manager.pause_create();
        let pool = Pool::new(PoolConfig::new(3), manager.clone());
        let mut replenish = Box::pin(pool.replenish_to(3));
        assert!(poll_once(replenish.as_mut()).is_pending());
        assert_eq!(pool.status().current_size, completed);
        assert_eq!(pool.status().idle_count, completed);

        let mut active: Vec<_> = (0..2).map(|_| ready(pool.get()).unwrap()).collect();
        let (waker, wakes) = WakeCounter::new();
        let mut checkout = pin!(pool.get());
        assert!(poll_with(checkout.as_mut(), &waker).is_pending());
        drop(replenish);
        assert!(creation.is_closed());
        assert!(wakes.count() > 0);
        let acquired = expect_ready(poll_with(checkout.as_mut(), &waker)).unwrap();
        active.push(acquired);
        assert_eq!(pool.status().current_size, 3);
        assert_eq!(pool.status().idle_count, 0);
        assert!(manager.detached().is_empty());
        assert!(poll_once(pin!(pool.get())).is_pending());
        drop(active);
        assert_eq!(pool.status().idle_count, 3);
    }
}

#[test]
fn saturated_replenish_does_not_steal_permits_from_idle_checkouts() {
    const ROUNDS: usize = if cfg!(miri) { 32 } else { 2_000 };

    let pool = Pool::new(PoolConfig::new(2), Manager::default());
    let _held = ready(pool.get()).unwrap();
    drop(ready(pool.get()).unwrap());
    assert_eq!(pool.status().current_size, 2);
    assert_eq!(pool.status().idle_count, 1);

    thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..ROUNDS {
                assert_eq!(ready(pool.replenish_to(2)), Ok(0));
            }
        });
        scope.spawn(|| {
            for _ in 0..ROUNDS {
                let object = ready(pool.get()).unwrap();
                drop(object);
            }
        });
    });

    // An in-flight creation occupies the second slot via a permit before `current_size` grows.
    let manager = Manager::default();
    let pool = Pool::new(PoolConfig::new(2), manager.clone());
    let first = ready(pool.get()).unwrap();
    let _in_flight_create = manager.pause_create();
    let mut creating = pin!(pool.get());
    assert!(poll_once(creating.as_mut()).is_pending());
    drop(first);
    assert_eq!(pool.status().current_size, 1);
    assert_eq!(pool.status().idle_count, 1);

    thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..ROUNDS {
                assert_eq!(ready(pool.replenish_to(2)), Ok(0));
            }
        });
        scope.spawn(|| {
            for _ in 0..ROUNDS {
                let object = ready(pool.get()).unwrap();
                drop(object);
            }
        });
    });
}
