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

use std::fmt;
use std::mem;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;

use crate::internal::mutex::Mutex;
use crate::internal::wakerset::WakerSet;
use crate::internal::wakerset::WakerToken;

pub struct Latch {
    state: AtomicU32,
    waiters: Mutex<WakerSet>,
}

impl fmt::Debug for Latch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Latch")
            .field("count", &self.count())
            .finish_non_exhaustive()
    }
}

impl Latch {
    pub const fn new(count: u32) -> Self {
        Self {
            state: AtomicU32::new(count),
            waiters: Mutex::new(WakerSet::new()),
        }
    }

    pub fn count(&self) -> u32 {
        self.state.load(Ordering::Acquire)
    }

    pub fn count_down(&self) {
        self.arrive(1);
    }

    pub fn arrive(&self, n: u32) {
        if n == 0 {
            return;
        }
        let mut cnt = self.count();
        loop {
            if cnt == 0 {
                return;
            }

            let new_cnt = cnt.saturating_sub(n);
            match self.state.compare_exchange_weak(
                cnt,
                new_cnt,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if new_cnt == 0 {
                        let wakers = mem::take(&mut *self.waiters.lock());
                        wakers.wake_all();
                    }
                    return;
                }
                Err(observed) => cnt = observed,
            }
        }
    }

    pub fn try_wait(&self) -> Result<(), u32> {
        match self.count() {
            0 => Ok(()),
            count => Err(count),
        }
    }

    // Return the leaf future directly so public async wrappers do not nest another state machine.
    pub fn wait(&self) -> impl Future<Output = ()> + '_ {
        LatchWait {
            latch: self,
            token: None,
        }
    }

    pub async fn wait_owned(self: Arc<Self>) {
        LatchWait {
            latch: self,
            token: None,
        }
        .await;
    }

    fn poll_wait(&self, token: &mut Option<WakerToken>, cx: &mut Context<'_>) -> Poll<()> {
        if self.try_wait().is_ok() {
            // The zero transition owns detaching every registration. Avoid taking the waiter lock
            // again when the completed future is dropped.
            *token = None;
            return Poll::Ready(());
        }

        let mut waiters = self.waiters.lock();
        if self.count() == 0 {
            // A concurrent zero transition detaches the registrations under this same lock.
            *token = None;
            return Poll::Ready(());
        }

        let retired_waker = waiters.register(token, cx.waker());
        drop(waiters);
        drop(retired_waker);
        Poll::Pending
    }

    fn unregister_waiter(&self, token: &mut Option<WakerToken>) {
        let mut waiters = self.waiters.lock();
        if self.count() == 0 {
            // The terminal zero transition owns this registration or has already detached it.
            return;
        }

        let removed_waker = waiters.unregister(token);
        drop(waiters);
        drop(removed_waker);
    }
}

struct LatchWait<L: Deref<Target = Latch>> {
    latch: L,
    token: Option<WakerToken>,
}

impl<L: Deref<Target = Latch> + Unpin> Future for LatchWait<L> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        this.latch.poll_wait(&mut this.token, cx)
    }
}

impl<L: Deref<Target = Latch>> Drop for LatchWait<L> {
    fn drop(&mut self) {
        if self.token.is_some() && self.latch.count() != 0 {
            self.latch.unregister_waiter(&mut self.token);
        }
    }
}

#[cfg(test)]
mod tests {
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
}
