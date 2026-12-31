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

//! Stop a sampler on Ctrl+C or at the end of its sampling window. Let the current batch finish,
//! then abort and reap the worker if it exceeds the grace period.

use std::error::Error;
use std::time::Duration;

use asyncband::oneshot;
use tokio::time;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let (request, stop) = oneshot::channel();
    let mut worker = tokio::spawn(sample(stop));

    let signal = tokio::select! {
        signal = tokio::signal::ctrl_c() => signal,
        _ = time::sleep(Duration::from_secs(3)) => Ok(()),
    };

    // Issue the request before starting the deadline. Borrow the handle so a timeout
    // leaves us able to abort the task and observe its final outcome.
    let _ = request.send(());
    let result = match time::timeout(Duration::from_secs(1), &mut worker).await {
        Ok(result) => result,
        Err(_) => {
            worker.abort();
            worker.await
        }
    };
    match result {
        Ok(batches) => println!("finished {batches} batches"),
        Err(error) if error.is_cancelled() => eprintln!("sampler exceeded its grace period"),
        Err(error) => return Err(error.into()),
    }
    signal?;
    Ok(())
}

async fn sample(stop: oneshot::Receiver<()>) -> usize {
    let mut stop = stop.into_future();
    let mut ticks = time::interval(Duration::from_millis(500));
    let mut batches = 0;
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => return batches,
            _ = ticks.tick() => {}
        }

        // The stop request takes effect between batches. Only the deadline can interrupt a write.
        time::sleep(Duration::from_millis(100)).await;
        batches += 1;
        println!("wrote batch {batches}");
    }
}
