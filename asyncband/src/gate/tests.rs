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

use std::panic::catch_unwind;
use std::sync::atomic::AtomicBool;
use std::task::Wake;
use std::task::Waker;

use super::*;

struct ProbeWaker {
    gate: Arc<DrainGate>,
    woke_unlocked: AtomicBool,
}

impl Wake for ProbeWaker {
    fn wake(self: Arc<Self>) {
        self.woke_unlocked
            .store(self.gate.waiters.try_lock().is_some(), Ordering::Relaxed);
    }
}

fn assert_wakes_unlocked(gate: &Arc<DrainGate>, drain: impl FnOnce()) {
    let probe = Arc::new(ProbeWaker {
        gate: gate.clone(),
        woke_unlocked: AtomicBool::new(false),
    });
    let waker = Waker::from(probe.clone());
    let mut wait = gate.wait();
    assert!(
        Pin::new(&mut wait)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drain();
    assert!(probe.woke_unlocked.load(Ordering::Relaxed));
}

#[test]
fn close_wakes_outside_waiter_lock() {
    let gate = Arc::new(DrainGate::new());
    assert_wakes_unlocked(&gate, || {
        gate.close();
    });
}

#[test]
fn guard_drop_wakes_outside_waiter_lock() {
    let gate = Arc::new(DrainGate::new());
    let guard = gate.enter().unwrap();
    gate.close();
    assert_wakes_unlocked(&gate, || drop(guard));
}

#[test]
fn enter_overflow_panics_without_corrupting_state() {
    let gate = DrainGate::new();
    gate.state.store(usize::MAX - 1, Ordering::Relaxed);
    assert!(catch_unwind(|| gate.enter()).is_err());
    assert_eq!(gate.in_flight(), usize::MAX >> 1);
    assert!(!gate.is_closed());
    assert!(gate.close());
    assert!(gate.enter().is_none());
}
