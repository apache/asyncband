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

use asyncband::broadcast::spmc;
use asyncband::broadcast::spmc::TryRecvError;

#[tokio::test]
async fn receivers_keep_independent_lossless_subscriptions() {
    let (mut sender, mut first) = spmc::unbounded();

    sender.send(1);
    let mut second = sender.subscribe();
    sender.send(2);

    assert_eq!(sender.retained_message_count(), 2);
    assert_eq!(*first.recv().await.unwrap(), 1);
    assert_eq!(*first.recv().await.unwrap(), 2);
    assert_eq!(sender.retained_message_count(), 1);
    assert_eq!(*second.recv().await.unwrap(), 2);
    assert_eq!(sender.retained_message_count(), 0);
    assert_eq!(second.try_recv(), Err(TryRecvError::Empty));
}

#[tokio::test]
async fn receiver_wrapper_preserves_cloned_reads_and_disconnect_errors() {
    let (mut sender, mut receiver) = spmc::unbounded();
    sender.send(String::from("first"));
    assert_eq!(receiver.try_recv_cloned().unwrap(), "first");

    sender.send(String::from("last"));
    drop(sender);

    assert_eq!(receiver.recv_cloned().await.unwrap(), "last");
    assert_eq!(receiver.recv().await, Err(spmc::RecvError::Disconnected));
}

#[test]
fn receiver_resubscribe_skips_backlog_and_reports_state() {
    let (mut sender, mut receiver) = spmc::unbounded();
    assert!(receiver.is_empty());
    assert!(!receiver.is_disconnected());

    sender.send(1);
    let mut fresh = receiver.resubscribe();
    assert_eq!(fresh.try_recv(), Err(TryRecvError::Empty));

    sender.send(2);
    drop(sender);
    assert!(fresh.is_disconnected());
    assert!(!fresh.is_empty());
    assert_eq!(*fresh.try_recv().unwrap(), 2);
    assert_eq!(*receiver.try_recv().unwrap(), 1);
}

#[test]
fn discarded_values_are_not_replayed_and_buffered_values_drain_on_disconnect() {
    let (mut sender, receiver) = spmc::unbounded();
    drop(receiver);

    sender.send(1);
    let mut receiver = sender.subscribe();
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));

    sender.send(2);
    drop(sender);

    assert_eq!(*receiver.try_recv().unwrap(), 2);
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Disconnected));
}
