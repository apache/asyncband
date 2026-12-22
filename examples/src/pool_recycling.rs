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

//! Report why the pool replaces idle connections even when checkout succeeds.
//!
//! The manager checks for disconnects at checkout. The borrower resets session state before
//! return. Install the guard before doing any work so cancellation during work or reset detaches
//! the connection. A yield stands in for network I/O.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use asyncband::pool::ManageObject;
use asyncband::pool::ObjectStatus;
use asyncband::pool::bounded::Object;
use asyncband::pool::bounded::Pool;
use asyncband::pool::bounded::PoolConfig;

#[derive(Default)]
struct Connection {
    closed: Arc<AtomicBool>,
    dirty: bool,
}

#[derive(Debug)]
struct ResetFailed;

impl Connection {
    async fn reset(&mut self) -> Result<(), ResetFailed> {
        tokio::task::yield_now().await;
        if self.closed.load(Ordering::Relaxed) {
            return Err(ResetFailed);
        }
        self.dirty = false;
        Ok(())
    }
}

#[derive(Debug)]
enum RecycleError {
    PingFailed,
    Retired,
}

struct Manager;

impl ManageObject for Manager {
    type Object = Connection;
    type Error = RecycleError;

    async fn create(&self) -> Result<Connection, RecycleError> {
        Ok(Connection::default())
    }

    async fn is_recyclable(
        &self,
        connection: &mut Connection,
        status: &ObjectStatus,
    ) -> Result<(), RecycleError> {
        if status.recycle_count() >= 1 {
            println!("Retiring a connection after one reuse");
            return Err(RecycleError::Retired);
        }

        tokio::task::yield_now().await;
        if connection.closed.load(Ordering::Relaxed) {
            eprintln!("Ping failed because the server closed an idle connection");
            return Err(RecycleError::PingFailed);
        }
        Ok(())
    }
}

struct ReturnAfterReset(Option<Object<Manager>>);

impl ReturnAfterReset {
    fn connection(&mut self) -> &mut Connection {
        self.0.as_mut().unwrap()
    }

    async fn reset_and_return(mut self) -> Result<(), ResetFailed> {
        // Keep ownership until reset succeeds so cancellation runs the guard's drop handler.
        self.connection().reset().await?;
        self.0 = None;
        Ok(())
    }
}

impl Drop for ReturnAfterReset {
    fn drop(&mut self) {
        if let Some(object) = self.0.take() {
            drop(object.detach());
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let pool = Pool::new(PoolConfig::new(1), Manager);

    let first = pool.get().await.unwrap();
    let closed = first.closed.clone();
    drop(first);
    // The server closes the connection while it is idle.
    closed.store(true, Ordering::Relaxed);
    let replacement = pool.get().await.unwrap();
    assert!(!replacement.closed.load(Ordering::Relaxed));
    println!("Checkout succeeded with a replacement connection");

    let mut session = ReturnAfterReset(Some(replacement));
    session.connection().dirty = true;
    session.reset_and_return().await.unwrap();
    let reused = pool.get().await.unwrap();
    assert_eq!(reused.status().recycle_count(), 1);
    assert!(!reused.dirty);
    drop(reused);

    // A borrower that already knows the connection is broken can skip cleanup.
    let broken = pool.get().await.unwrap();
    assert_eq!(broken.status().recycle_count(), 0);
    broken.closed.store(true, Ordering::Relaxed);
    drop(broken.detach());
    assert_eq!(pool.status().current_size, 0);

    let mut session = ReturnAfterReset(Some(pool.get().await.unwrap()));
    let connection = session.connection();
    connection.dirty = true;
    connection.closed.store(true, Ordering::Relaxed);
    assert!(session.reset_and_return().await.is_err());
    assert_eq!(pool.status().current_size, 0);
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use super::*;

    #[test]
    fn diagnostics_and_cleanup() {
        main();
    }

    #[tokio::test]
    async fn cancellation_before_or_during_reset_detaches() {
        let pool = Pool::new(PoolConfig::new(1), Manager);

        let mut session = ReturnAfterReset(Some(pool.get().await.unwrap()));
        session.connection().dirty = true;
        drop(session);
        assert_eq!(pool.status().current_size, 0);

        let mut session = ReturnAfterReset(Some(pool.get().await.unwrap()));
        session.connection().dirty = true;
        tokio::select! {
            biased;
            _ = session.reset_and_return() => panic!("reset should yield before completing"),
            // Poll reset once, then cancel it while the simulated I/O is pending.
            _ = ready(()) => {}
        }
        assert_eq!(pool.status().current_size, 0);
    }
}
