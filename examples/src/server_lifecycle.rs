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

//! Keep a node's lease alive until both listeners finish closing. A startup error after
//! registration must also stop the heartbeat before the node can retire.

use std::sync::Arc;
use std::time::Duration;

use asyncband::latch::Latch;
use asyncband::watch;
use tokio::time;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let failed = run(async { Err("peer lookup failed") }).await;
    assert_eq!(failed, Err("peer lookup failed"));
    run(async { Ok(()) }).await.unwrap();
}

async fn run(
    discover_peers: impl Future<Output = Result<(), &'static str>>,
) -> Result<(), &'static str> {
    let (renew, mut lease) = watch::channel(());
    let heartbeat = tokio::spawn(async move {
        let mut ticks = time::interval(Duration::from_millis(10));
        loop {
            ticks.tick().await;
            if renew.send(()).is_err() {
                return;
            }
        }
    });

    // A failed lookup exits this block, leaving the owner to clean up the live lease.
    let result = async {
        lease.changed().await.map_err(|_| "registration failed")?;
        discover_peers.await?;

        // Only the owner can signal shutdown. Even a listener first polled after the
        // signal observes it through its wait future.
        let stop = Arc::new(Latch::new(1));
        let public = tokio::spawn(listen("public", stop.clone().wait_owned(), lease.clone()));
        let internal = tokio::spawn(listen("internal", stop.clone().wait_owned(), lease.clone()));

        stop.count_down();
        // Check for errors only after both listeners have finished using the lease.
        let (public, internal) = tokio::join!(public, internal);
        let public = public.map_err(|_| "public listener failed")?;
        let internal = internal.map_err(|_| "internal listener failed")?;
        public.and(internal)
    }
    .await;

    // A renewal racing retirement could publish stale membership. Join before retiring.
    heartbeat.abort();
    if let Err(error) = heartbeat.await {
        assert!(error.is_cancelled(), "{error}");
    }
    assert!(lease.is_disconnected());
    println!("Retired node after {result:?}");
    result
}

async fn listen(
    name: &str,
    stopping: impl Future<Output = ()>,
    mut lease: watch::Receiver<()>,
) -> Result<(), &'static str> {
    stopping.await;
    // Model a final response that spans a lease renewal.
    lease
        .changed()
        .await
        .map_err(|_| "lease lost during drain")?;
    println!("Closed {name} listener");
    Ok(())
}
