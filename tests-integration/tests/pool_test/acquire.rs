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

use std::future::Future;
use std::mem;
use std::pin::pin;
use std::task::Poll;
use std::task::Waker;

use asyncband::pool::bounded::Pool;
use asyncband::pool::bounded::PoolConfig;
use tests_integration::WakeCounter;
use tests_integration::poll_once;
use tests_integration::poll_with;

use crate::support::Manager;
use crate::support::ManagerError;

fn ready<T>(future: impl Future<Output = Result<T, ManagerError>>) -> T {
    let (waker, wakes) = WakeCounter::new();
    waker.wake_by_ref();
    ready_after_wake(future, &waker, &wakes)
}

fn ready_after_wake<T>(
    future: impl Future<Output = Result<T, ManagerError>>,
    waker: &Waker,
    wakes: &WakeCounter,
) -> T {
    let mut future = pin!(future);
    // Allow cooperative yields, but never poll away a missing notification or spin forever.
    for _ in 0..32 {
        assert!(wakes.take() > 0, "missing wake");
        match poll_with(future.as_mut(), waker) {
            Poll::Ready(Ok(value)) => return value,
            Poll::Ready(Err(ManagerError)) => panic!("operation should succeed"),
            Poll::Pending => {}
        }
    }
    panic!("operation did not finish within the test's poll budget");
}

fn cancel_waiter(return_before_cancel: bool) {
    let manager = Manager::default();
    let pool = Pool::new(PoolConfig::new(1), manager.clone());
    let held = ready(pool.get());
    let (mut first_waker, mut first_wakes) = WakeCounter::new();
    let (mut next_waker, mut next_wakes) = WakeCounter::new();
    let mut first = Box::pin(pool.get());
    let mut next = Box::pin(pool.get());
    assert!(poll_with(first.as_mut(), &first_waker).is_pending());
    assert!(poll_with(next.as_mut(), &next_waker).is_pending());
    assert_eq!(manager.created(), 1);

    if return_before_cancel {
        drop(held);
        // Cancel a notified waiter without requiring FIFO notification order.
        if first_wakes.count() == 0 {
            mem::swap(&mut first, &mut next);
            mem::swap(&mut first_waker, &mut next_waker);
            mem::swap(&mut first_wakes, &mut next_wakes);
        }
        assert!(first_wakes.count() > 0);
        // Cancel the notified future without polling it to retrieve its permit.
        drop(first);
    } else {
        drop(first);
        drop(held);
    }

    // A notification from returning the object is just as valid as one from cancellation.
    let object = ready_after_wake(next.as_mut(), &next_waker, &next_wakes);
    assert_eq!(*object, 0);
    assert_eq!(manager.created(), 1);
    assert_eq!(pool.status().current_size, 1);
    assert_eq!(pool.status().idle_count, 0);

    let mut extra = Box::pin(pool.get());
    assert!(poll_once(extra.as_mut()).is_pending());
    assert_eq!(manager.created(), 1);
    drop(extra);
    drop(object);
    assert_eq!(pool.status().idle_count, 1);
    assert_eq!(*ready(pool.get()), 0);
}

#[test]
fn cancelling_queued_get_preserves_follower_progress() {
    cancel_waiter(false);
}

#[test]
fn cancelling_notified_get_preserves_follower_progress() {
    cancel_waiter(true);
}

#[test]
fn cancelling_create_restores_capacity_for_waiting_get() {
    let manager = Manager::default();
    let creation = manager.pause_create();
    let pool = Pool::new(PoolConfig::new(1), manager.clone());
    let mut creating = Box::pin(pool.get());
    assert!(poll_once(creating.as_mut()).is_pending());
    assert_eq!(manager.created(), 1);
    assert_eq!(pool.status().current_size, 0);

    let (waker, wakes) = WakeCounter::new();
    let mut next = pin!(pool.get());
    assert!(poll_with(next.as_mut(), &waker).is_pending());
    assert_eq!(manager.created(), 1);
    drop(creating);
    assert!(wakes.count() > 0);
    assert_eq!(pool.status().current_size, 0);
    assert_eq!(pool.status().idle_count, 0);

    assert!(creation.is_closed());
    let object = ready_after_wake(next.as_mut(), &waker, &wakes);
    assert_eq!(*object, 1);
    assert_eq!(manager.created(), 2);
    assert_eq!(pool.status().current_size, 1);
    assert_eq!(pool.status().idle_count, 0);
    let mut extra = Box::pin(pool.get());
    assert!(poll_once(extra.as_mut()).is_pending());
    assert_eq!(manager.created(), 2);
    drop(extra);
    drop(object);
    assert_eq!(pool.status().idle_count, 1);
    assert_eq!(*ready(pool.get()), 1);
    assert_eq!(manager.created(), 2);
}
