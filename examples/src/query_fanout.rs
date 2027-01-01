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

//! Rank the first shard responses to a distributed query and stop the remaining scans.
//! A client can cancel its own query, while service shutdown stops every active query.

use std::cmp::Reverse;

use asyncband::cancellation;
use asyncband::cancellation::CancellationToken;
use asyncband::oneshot;
use tokio::task::JoinSet;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (service, service_token) = cancellation::new();

    let (_query1, query1_token) = service_token.child();
    let (east, a) = oneshot::channel();
    let (west, b) = oneshot::channel();
    let (north, c) = oneshot::channel();
    let shards = vec![("east", a), ("west", b), ("north", c)];
    east.send(70).unwrap();
    west.send(95).unwrap();
    let ranked = run_query(shards, 2, query1_token.clone()).await;
    assert_eq!(ranked, Some(vec![("west", 95), ("east", 70)]));
    assert!(north.is_disconnected());
    assert!(!query1_token.is_cancelled());
    println!("Query 1 ranked two results without waiting for north");

    let (query2, query2_token) = service_token.child();
    let (orders, orders_rows) = oneshot::channel();
    let (inventory, inventory_rows) = oneshot::channel();
    let shards = vec![("orders", orders_rows), ("inventory", inventory_rows)];
    let second = tokio::spawn(run_query(shards, 1, query2_token));

    let (query3, query3_token) = service_token.child();
    let (sales, sales_rows) = oneshot::channel();
    let shards = vec![("sales", sales_rows)];
    let third = tokio::spawn(run_query(shards, 1, query3_token.clone()));
    // Dropping the source leaves query 3 linked to service shutdown.
    drop(query3);

    query2.cancel();
    assert_eq!(second.await.unwrap(), None);
    assert!(orders.is_disconnected());
    assert!(inventory.is_disconnected());
    assert!(!service.is_cancelled());
    assert!(!query3_token.is_cancelled());
    assert!(!sales.is_disconnected());
    println!("Query 2 cancelled both scans, query 3 is still active");

    service.cancel();
    assert_eq!(third.await.unwrap(), None);
    assert!(sales.is_disconnected());
    println!("Service shutdown stopped query 3");
}

async fn run_query(
    shards: Vec<(&'static str, oneshot::Receiver<u64>)>,
    needed: usize,
    token: CancellationToken,
) -> Option<Vec<(&'static str, u64)>> {
    let (scan, scan_token) = token.child();
    let mut scans = JoinSet::new();
    for (shard, rows) in shards {
        scans.spawn(scan_shard(shard, rows, scan_token.clone()));
    }

    let mut candidates = Vec::new();
    while let Some(result) = scans.join_next().await {
        if let Some(candidate) = result.unwrap() {
            candidates.push(candidate);
            if candidates.len() == needed {
                break;
            }
        }
    }
    scan.cancel();
    while let Some(result) = scans.join_next().await {
        result.unwrap();
    }

    if token.is_cancelled() {
        return None;
    }
    candidates.sort_unstable_by_key(|&(_, score)| Reverse(score));
    Some(candidates)
}

async fn scan_shard(
    shard: &'static str,
    rows: oneshot::Receiver<u64>,
    token: CancellationToken,
) -> Option<(&'static str, u64)> {
    tokio::select! {
        biased;
        _ = token.cancelled() => None,
        row = rows.into_future() => row.ok().map(|score| (shard, score)),
    }
}
