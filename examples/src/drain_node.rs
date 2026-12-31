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

//! Withdraw a node from a cluster. Reject new local writes immediately, but let a peer
//! finish dispatching writes from its cached route. Both paths feed the same worker.

use std::sync::Arc;

use asyncband::gate::DrainGate;
use asyncband::gate::OwnedGateGuard;
use asyncband::mpsc;
use asyncband::oneshot;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let local = Arc::new(DrainGate::new());
    let peers = Arc::new(DrainGate::new());
    let (writes, queue) = mpsc::bounded(1);
    let (stop, stopping) = oneshot::channel();
    let worker = tokio::spawn(commit_writes(queue, stopping));

    // The queued write holds the guard until commit, even if the client disconnects.
    let guard = local.enter_owned().unwrap();
    writes.send(("local", guard)).await.unwrap();

    local.close();
    assert!(local.enter_owned().is_none());

    // The peer acknowledges withdrawal once its last dispatch reaches our queue.
    // That acknowledgement can arrive before the worker commits the write.
    let withdraw = async {
        let guard = peers.enter_owned().expect("peer route still active");
        writes.send(("forwarded", guard)).await.unwrap();
    };
    tokio::join!(local.wait(), withdraw);

    peers.close();
    assert!(peers.enter_owned().is_none());
    peers.wait().await;
    // Idle handlers can keep sender clones alive after both gates have closed.
    stop.send(()).unwrap();

    let committed = worker.await.unwrap();
    assert_eq!(committed, ["local", "forwarded"]);
    println!("Committed {committed:?} before stopping the worker");
}

async fn commit_writes(
    mut queue: mpsc::BoundedReceiver<(&'static str, OwnedGateGuard)>,
    stopping: oneshot::Receiver<()>,
) -> Vec<&'static str> {
    let mut stopping = stopping.into_future();
    let mut committed = Vec::new();
    loop {
        // An early stop would discard queued writes.
        let (batch, guard) = tokio::select! {
            biased;
            _ = &mut stopping => return committed,
            write = queue.recv() => write.unwrap(),
        };
        committed.push(batch);
        drop(guard);
    }
}
