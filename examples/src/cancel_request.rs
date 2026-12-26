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

//! Stop forwarding a stream when its client disconnects. Other clients continue until the
//! service stops. Each request races its own disconnect against the shared stop request.

use std::pin::pin;
use std::sync::Arc;

use asyncband::latch::Latch;
use asyncband::mpsc;

#[derive(Debug, PartialEq, Eq)]
enum End {
    ClientDisconnected,
    ServiceStopped,
    StreamEnded,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let stop = Arc::new(Latch::new(1));
    let connect = || {
        let (upstream, input) = mpsc::bounded(1);
        let (output, client) = mpsc::bounded(1);
        let task = tokio::spawn(forward(input, output, stop.clone().wait_owned()));
        (upstream, client, task)
    };

    let (first, alice, alice_task) = connect();
    let (second, mut bob, bob_task) = connect();

    drop(alice);
    first.disconnected().await;
    assert_eq!(alice_task.await.unwrap(), End::ClientDisconnected);
    println!("Alice disconnected, Bob is still streaming");

    second.send(42).await.unwrap();
    assert_eq!(bob.recv().await.unwrap(), 42);

    // Both channels hold one frame. Once 45 fits upstream, 43 is queued for Bob
    // and the relay is waiting for space to deliver 44.
    for frame in 43..=45 {
        second.send(frame).await.unwrap();
    }
    stop.count_down();
    assert_eq!(bob_task.await.unwrap(), End::ServiceStopped);
    assert_eq!(bob.recv().await.unwrap(), 43);
    assert!(bob.recv().await.is_err());
    println!("Bob received the queued frame after the service stopped");
}

async fn forward(
    mut input: mpsc::BoundedReceiver<u64>,
    output: mpsc::BoundedSender<u64>,
    stop: impl Future<Output = ()>,
) -> End {
    let mut stop = pin!(stop);
    let mut disconnected = pin!(output.disconnected());
    loop {
        // Race the whole transfer so an idle upstream and a blocked write are both interruptible.
        let transfer = async {
            let frame = input.recv().await.map_err(|_| End::StreamEnded)?;
            output
                .send(frame)
                .await
                .map_err(|_| End::ClientDisconnected)
        };
        tokio::select! {
            biased;
            _ = &mut stop => return End::ServiceStopped,
            _ = &mut disconnected => return End::ClientDisconnected,
            result = transfer => {
                if let Err(reason) = result {
                    return reason;
                }
            }
        }
    }
}
