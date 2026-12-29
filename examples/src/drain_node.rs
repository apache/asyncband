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

use std::sync::Mutex;

use asyncband::mpsc;
use asyncband::oneshot;
use asyncband::waitgroup::Wait;
use asyncband::waitgroup::WaitGroup;

struct Admission(Mutex<Option<WaitGroup>>);

impl Admission {
    fn new() -> Self {
        Self(Mutex::new(Some(WaitGroup::new())))
    }

    fn enter(&self) -> Option<WaitGroup> {
        // Checking the gate and registering a write must be atomic with respect to close().
        self.0.lock().unwrap().clone()
    }

    fn close(&self) -> Wait {
        // Take the root handle now. Waiting for existing writes can happen later.
        let group = self.0.lock().unwrap().take().expect("already closed");
        group.into_future()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let local = Admission::new();
    let peers = Admission::new();
    let (writes, queue) = mpsc::bounded(1);
    let (stop, stopping) = oneshot::channel();
    let worker = tokio::spawn(commit_writes(queue, stopping));

    // The guard travels with the write, even if its client disconnects after enqueueing.
    let guard = local.enter().unwrap();
    writes.send(("local", guard)).await.unwrap();

    let local_drained = local.close();
    assert!(local.enter().is_none());

    // The peer acknowledges withdrawal once its last dispatch reaches our queue.
    // That acknowledgement can arrive before the worker commits the write.
    let withdraw = async {
        let guard = peers.enter().expect("peer route still active");
        writes.send(("forwarded", guard)).await.unwrap();
    };
    tokio::join!(local_drained, withdraw);

    let peers_drained = peers.close();
    assert!(peers.enter().is_none());
    peers_drained.await;
    // Idle handlers can keep sender clones alive after both gates have closed.
    stop.send(()).unwrap();

    let committed = worker.await.unwrap();
    assert_eq!(committed, ["local", "forwarded"]);
    println!("Committed {committed:?} before stopping the worker");
}

async fn commit_writes(
    mut queue: mpsc::BoundedReceiver<(&'static str, WaitGroup)>,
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
