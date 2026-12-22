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

//! Log why a pool replaces idle connections and reset the session role between borrowers.
//!
//! The manager checks for disconnects at checkout. The borrower owns a guard from the start
//! of the request so a failed reset or cancellation detaches the connection. A yield stands
//! in for network I/O.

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
    role: Option<&'static str>,
}

#[derive(Debug)]
struct ResetFailed;

impl Connection {
    async fn reset(&mut self) -> Result<(), ResetFailed> {
        tokio::task::yield_now().await;
        if self.closed.load(Ordering::Relaxed) {
            return Err(ResetFailed);
        }
        self.role = None;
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
    let mut session = ReturnAfterReset(Some(replacement));
    let role = "report_reader";
    session.connection().role = Some(role);
    println!("Running a report as {role} on the replacement connection");
    session.reset_and_return().await.unwrap();

    let reused = pool.get().await.unwrap();
    println!(
        "Next borrower uses the {} role",
        reused.role.unwrap_or("default")
    );
    drop(reused);

    let connection = pool.get().await.unwrap();
    // Simulate a disconnect during a query. The borrower can skip reset and detach immediately.
    connection.closed.store(true, Ordering::Relaxed);
    drop(connection.detach());
    println!("Detached the connection after the query failed");
}
