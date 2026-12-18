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
use std::sync::Arc;

use asyncband::condvar::Condvar;
use asyncband::mutex::Mutex;
use tests_integration::WakeCounter;
use tests_integration::assert_completes_without_deadlock;
use tests_integration::expect_ready;
use tests_integration::poll_once;
use tests_integration::poll_with;
use tests_integration::waker_on_drop;
use tokio::task::JoinHandle;

#[test]
fn predicate_preserves_state_when_notification_precedes_wait() {
    let mutex = Mutex::new(false);
    let condvar = Condvar::new();

    {
        let mut ready = mutex.try_lock().unwrap();
        *ready = true;
        condvar.notify_one();
    }

    // The notification itself was not buffered. The predicate is the durable state, so a task
    // that arrives later observes it and does not wait.
    let mut wait = pin!(condvar.wait_while(mutex.try_lock().unwrap(), |ready| !*ready));
    let ready = expect_ready(poll_once(wait.as_mut()));
    assert!(*ready);
}

#[test]
fn notify_one_is_not_buffered() {
    let mutex = Mutex::new(());
    let condvar = Condvar::new();

    for _ in 0..3 {
        condvar.notify_one();
    }

    let mut wait = pin!(condvar.wait(mutex.try_lock().unwrap()));
    assert!(poll_once(wait.as_mut()).is_pending());
}

#[test]
fn notify_all_is_not_buffered() {
    let mutex = Mutex::new(());
    let condvar = Condvar::new();

    condvar.notify_all();

    let mut wait = pin!(condvar.wait(mutex.try_lock().unwrap()));
    assert!(poll_once(wait.as_mut()).is_pending());
}

#[test]
fn notify_one_wakes_one_waiter_at_a_time() {
    let mutex = Mutex::new(());
    let condvar = Condvar::new();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();

    let mut first = pin!(condvar.wait(mutex.try_lock().unwrap()));
    assert!(poll_with(first.as_mut(), &first_waker).is_pending());

    let mut second = pin!(condvar.wait(mutex.try_lock().unwrap()));
    assert!(poll_with(second.as_mut(), &second_waker).is_pending());

    condvar.notify_one();
    // Manual polling can observe the notified state even if no wake was delivered.
    assert_eq!(first_wakes.count(), 1);
    assert_eq!(second_wakes.count(), 0);
    drop(expect_ready(poll_with(first.as_mut(), &first_waker)));
    assert!(poll_with(second.as_mut(), &second_waker).is_pending());

    condvar.notify_one();
    assert_eq!(first_wakes.count(), 1);
    assert_eq!(second_wakes.count(), 1);
    drop(expect_ready(poll_with(second.as_mut(), &second_waker)));
}

#[cfg_attr(miri, ignore = "requires an OS-backed Tokio runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notify_all_wakes_current_waiters_using_a_predicate_loop() {
    const WAITERS: usize = 10;

    #[derive(Default)]
    struct State {
        ready: bool,
        waiting: usize,
    }

    let pair = Arc::new((Mutex::new(State::default()), Condvar::new()));
    let mut tasks: Vec<JoinHandle<()>> = vec![];

    for _ in 0..WAITERS {
        let pair = pair.clone();
        tasks.push(tokio::spawn(async move {
            let (mutex, condvar) = &*pair;
            let mut state = mutex.lock().await;
            state.waiting += 1;
            let state = condvar.wait_while(state, |state| !state.ready).await;
            assert!(state.ready);
        }));
    }

    let (mutex, condvar) = &*pair;
    loop {
        let state = mutex.lock().await;
        if state.waiting == WAITERS {
            break;
        }
        drop(state);
        tokio::task::yield_now().await;
    }

    // Seeing every task's `waiting` update while holding this mutex also means every task has
    // registered with the condition variable before releasing the same mutex.
    {
        let mut state = mutex.lock().await;
        state.ready = true;
        condvar.notify_all();
    }

    for task in tasks {
        task.await.unwrap();
    }
}

#[test]
fn cancelling_waiter_drops_its_waker_outside_the_waiter_lock() {
    assert_completes_without_deadlock(|| {
        let mutex = Mutex::new(());
        let condvar = Arc::new(Condvar::new());
        let waker = waker_on_drop({
            let condvar = condvar.clone();
            move || condvar.notify_one()
        });
        let mut wait = Box::pin(condvar.wait(mutex.try_lock().unwrap()));

        assert!(poll_with(wait.as_mut(), &waker).is_pending());
        drop(waker);
        drop(wait);
    });
}

#[test]
fn cancelling_notified_waiter_passes_notify_one_to_next_waiter() {
    for reacquire in [false, true] {
        let mutex = Mutex::new(());
        let condvar = Condvar::new();
        let (first_waker, first_wakes) = WakeCounter::new();
        let (second_waker, second_wakes) = WakeCounter::new();

        let mut first = Box::pin(condvar.wait(mutex.try_lock().unwrap()));
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());

        let mut second = pin!(condvar.wait(mutex.try_lock().unwrap()));
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());

        let held = mutex.try_lock().unwrap();
        condvar.notify_one();
        assert_eq!(first_wakes.count(), 1);
        assert_eq!(second_wakes.count(), 0);

        // Cancel either before the selected waiter is polled again or while it reacquires
        // the mutex. Both paths must pass the notification to the next waiter.
        if reacquire {
            assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        }
        drop(first);
        // The transfer itself must wake the next task, before polling it or releasing the mutex.
        assert_eq!(second_wakes.count(), 1);
        drop(held);

        drop(expect_ready(poll_with(second.as_mut(), &second_waker)));
    }
}

#[test]
fn cancelling_only_notified_waiter_does_not_buffer_notify_one() {
    for reacquire in [false, true] {
        let mutex = Mutex::new(());
        let condvar = Condvar::new();

        let mut first = Box::pin(condvar.wait(mutex.try_lock().unwrap()));
        assert!(poll_once(first.as_mut()).is_pending());

        let held = mutex.try_lock().unwrap();
        condvar.notify_one();
        if reacquire {
            assert!(poll_once(first.as_mut()).is_pending());
        }
        drop(first);
        drop(held);

        let mut late = pin!(condvar.wait(mutex.try_lock().unwrap()));
        assert!(poll_once(late.as_mut()).is_pending());
    }
}

#[test]
fn cancelled_notify_all_waiter_does_not_wake_late_waiter() {
    let mutex = Mutex::new(());
    let condvar = Condvar::new();

    let mut current = Box::pin(condvar.wait(mutex.try_lock().unwrap()));
    assert!(poll_once(current.as_mut()).is_pending());
    condvar.notify_all();

    let mut late = pin!(condvar.wait(mutex.try_lock().unwrap()));
    assert!(poll_once(late.as_mut()).is_pending());
    drop(current);

    assert!(poll_once(late.as_mut()).is_pending());
    condvar.notify_one();
    drop(expect_ready(poll_once(late.as_mut())));
}

#[test]
fn wait_owned_reacquires_the_mutex() {
    let mutex = Arc::new(Mutex::new(0));
    let condvar = Condvar::new();

    let mut wait = pin!(condvar.wait_owned(mutex.clone().try_lock_owned().unwrap()));
    assert!(poll_once(wait.as_mut()).is_pending());
    condvar.notify_one();

    let mut guard = expect_ready(poll_once(wait.as_mut()));
    *guard = 1;
    drop(guard);
    assert_eq!(*mutex.try_lock().unwrap(), 1);
}

#[test]
fn cancelling_notified_wait_owned_after_mutex_grant_passes_notify_one() {
    let mutex = Arc::new(Mutex::new(()));
    let condvar = Condvar::new();
    let (first_waker, first_wakes) = WakeCounter::new();
    let (second_waker, second_wakes) = WakeCounter::new();

    let mut first = Box::pin(condvar.wait_owned(mutex.clone().try_lock_owned().unwrap()));
    assert!(poll_with(first.as_mut(), &first_waker).is_pending());

    let mut second = pin!(condvar.wait_owned(mutex.clone().try_lock_owned().unwrap()));
    assert!(poll_with(second.as_mut(), &second_waker).is_pending());

    let held = mutex.clone().try_lock_owned().unwrap();
    condvar.notify_one();
    assert_eq!(first_wakes.count(), 1);
    assert_eq!(second_wakes.count(), 0);

    // `first` advances into `mutex.lock_owned().await` holding `NotifyOneBaton`, then receives the
    // mutex grant when `held` drops, but is cancelled before polling again.
    assert!(poll_with(first.as_mut(), &first_waker).is_pending());
    drop(held);
    assert_eq!(first_wakes.count(), 2);

    drop(first);
    assert_eq!(second_wakes.count(), 1);
    drop(expect_ready(poll_with(second.as_mut(), &second_waker)));
}

#[test]
fn predicate_waits_support_unsized_state() {
    let mutex: Arc<Mutex<[u8]>> = Arc::new(Mutex::new([0, 0]));
    let condvar = Condvar::new();

    let guard = mutex.try_lock().unwrap();
    let mut borrowed = pin!(condvar.wait_while(guard, |bytes| bytes[0] == 0));
    assert!(poll_once(borrowed.as_mut()).is_pending());
    mutex.try_lock().unwrap()[0] = 1;
    condvar.notify_one();
    let guard = expect_ready(poll_once(borrowed.as_mut()));
    assert_eq!(&*guard, &[1, 0]);
    assert!(mutex.try_lock().is_none());
    drop(guard);

    let guard = mutex.clone().try_lock_owned().unwrap();
    let mut owned = pin!(condvar.wait_while_owned(guard, |bytes| bytes[1] == 0));
    assert!(poll_once(owned.as_mut()).is_pending());
    mutex.try_lock().unwrap()[1] = 2;
    condvar.notify_one();
    let guard = expect_ready(poll_once(owned.as_mut()));
    assert_eq!(&*guard, &[1, 2]);
    assert!(mutex.try_lock().is_none());
}
