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
use std::sync::atomic::AtomicU8;
use std::task::Wake;
use std::task::Waker;

use super::*;

#[test]
fn arrive_wakes_outside_waiter_lock() {
    struct ProbeWaker {
        latch: Arc<Latch>,
        state: AtomicU8,
    }

    impl Wake for ProbeWaker {
        fn wake(self: Arc<Self>) {
            // Terminal waits are lock-free, so reentering wait() cannot detect a held lock.
            let unlocked = self.latch.waiters.try_lock().is_some();
            // Record the result without panicking inside the callback: 0 means no wake.
            self.state
                .store(if unlocked { 2 } else { 1 }, Ordering::Relaxed);
        }
    }

    let latch = Arc::new(Latch::new(1));
    let probe = Arc::new(ProbeWaker {
        latch: latch.clone(),
        state: AtomicU8::new(0),
    });
    let waker = Waker::from(probe.clone());
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(latch.wait());
    assert!(wait.as_mut().poll(&mut cx).is_pending());

    latch.count_down();

    assert_eq!(
        probe.state.load(Ordering::Relaxed),
        2,
        "wake callback must run after releasing the waiter lock"
    );
}
