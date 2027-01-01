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

// This file contains test support adapted from the oneshot crate.
// Asyncband uses the upstream crate's Apache-2.0 license option for that code.
// The incorporated code has been modified for use in Apache Asyncband.
// Upstream test support (oneshot v0.1.11):
// https://github.com/faern/oneshot/blob/25274e995ee0a702b3e9e1ac81e577f8c3ce0892/tests/helpers/mod.rs
// https://github.com/faern/oneshot/blob/25274e995ee0a702b3e9e1ac81e577f8c3ce0892/tests/helpers/waker.rs

use std::hint::spin_loop;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
#[cfg(not(miri))]
use std::time::Duration;
#[cfg(not(miri))]
use std::time::Instant;

pub struct DropProbe<T> {
    drop_count: Arc<AtomicUsize>,
    value: T,
}

impl<T> DropProbe<T> {
    pub fn new(value: T) -> (Self, Arc<AtomicUsize>) {
        let drop_count = Arc::new(AtomicUsize::new(0));
        (
            Self {
                drop_count: drop_count.clone(),
                value,
            },
            drop_count,
        )
    }

    pub fn value(&self) -> &T {
        &self.value
    }
}

impl<T> Drop for DropProbe<T> {
    fn drop(&mut self) {
        self.drop_count.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn spawn_named<F, T>(name: &str, f: F) -> thread::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(f)
        .unwrap()
}

pub fn spin_until<F>(label: &str, mut f: F)
where
    F: FnMut() -> bool,
{
    #[cfg(miri)]
    let _ = label;
    #[cfg(not(miri))]
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut spins = 0usize;

    loop {
        if f() {
            break;
        }

        #[cfg(not(miri))]
        assert!(Instant::now() < deadline, "timed out waiting for {label}");

        if spins % 64 == 0 {
            thread::yield_now();
        } else {
            spin_loop();
        }

        spins += 1;
    }
}
