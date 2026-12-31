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

//! Ask every session to disconnect, then write a final journal entry after all sessions have
//! published their closing records. The journal must keep accepting writes during the drain.

use std::sync::Arc;

use asyncband::latch::Latch;
use asyncband::mpsc;
use asyncband::waitgroup::WaitGroup;

#[derive(Debug, PartialEq)]
enum Record {
    Disconnected(u32),
    Offline,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (journal, mut records) = mpsc::bounded(1);
    let writer = tokio::spawn(async move {
        let mut entries = Vec::new();
        while let Ok(record) = records.recv().await {
            entries.push(record);
        }
        entries
    });

    let stop = Arc::new(Latch::new(1));
    let sessions = WaitGroup::new();
    for id in 1..=3 {
        // Register before spawning. A session first polled after the request still sees it.
        let session = sessions.clone();
        let stopping = stop.clone().wait_owned();
        let journal = journal.clone();
        tokio::spawn(async move {
            let _session = session;
            stopping.await;
            journal.send(Record::Disconnected(id)).await.unwrap();
        });
    }

    // Only the accept loop can register sessions. It has stopped, so no new session can
    // race the drain. See `drain_node` for admission from concurrent callers.
    stop.count_down();
    sessions.await;
    journal.send(Record::Offline).await.unwrap();
    drop(journal);

    let entries = writer.await.unwrap();
    assert_eq!(entries.last(), Some(&Record::Offline));
    for id in 1..=3 {
        assert!(entries.contains(&Record::Disconnected(id)));
    }
    println!("{entries:?}");
}
