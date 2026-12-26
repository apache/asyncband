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

//! Stop a group of importers on the first failure. Publish its cause to the other importers,
//! then collect every task outcome, including failures that raced the first one.

use asyncband::completion;
use asyncband::completion::Completion;
use asyncband::mpsc;
use tokio::task::JoinSet;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (publish, failure) = completion::new();
    let mut tasks = JoinSet::new();
    let mut sources = Vec::new();
    for name in ["orders", "payments", "shipments"] {
        let (source, rows) = mpsc::bounded(1);
        sources.push(source);
        tasks.spawn(import(name, rows, failure.clone()));
    }

    sources[0].send("42").await.unwrap();
    sources[1].send("invalid").await.unwrap();

    // Only the supervisor can publish the cause. A clean exit leaves siblings running.
    let mut publish = Some(publish);
    while let Some(result) = tasks.join_next().await {
        let cause = match result {
            Ok(Ok(())) => continue,
            Ok(Err(cause)) => cause,
            Err(error) => error.to_string(),
        };
        if let Some(first) = publish.take() {
            first.complete(cause).unwrap();
        } else {
            eprintln!("another importer failed with {cause}");
        }
    }

    if let Some(Ok(cause)) = failure.get() {
        println!("all importers stopped after {cause}");
    }
}

async fn import(
    name: &str,
    mut rows: mpsc::BoundedReceiver<&str>,
    failure: Completion<String>,
) -> Result<(), String> {
    loop {
        let row = tokio::select! {
            biased;
            cause = failure.wait() => {
                println!("stopping {name} after {}", cause.unwrap());
                return Ok(());
            }
            row = rows.recv() => match row {
                Ok(row) => row,
                Err(_) => return Ok(()),
            }
        };
        let id = row
            .parse::<u64>()
            .map_err(|_| format!("{name} received an invalid row"))?;
        println!("imported {name} row {id}");
    }
}
