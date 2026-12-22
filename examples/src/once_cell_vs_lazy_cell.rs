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

//! Initialize service endpoints and clients with OnceCell or LazyCell. Compare fixed initializers,
//! access-time configuration, and a captured credential initializer that survives caller
//! cancellation.

use std::cell::Cell;
use std::future::Ready;
use std::future::ready;
use std::pin::pin;

use asyncband::event::AutoResetEvent;
use asyncband::once::LazyCell;
use asyncband::once::OnceCell;

static ONCE_ENDPOINT: OnceCell<String> = OnceCell::new();
static LAZY_ENDPOINT: LazyCell<String, Ready<String>> = LazyCell::new(load_default_endpoint);

fn load_default_endpoint() -> Ready<String> {
    ready("https://service.example".to_owned())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    fixed_static_initializer_can_use_either_cell().await;
    once_cell_accepts_access_time_context().await;
    lazy_cell_owns_a_local_fn_once().await;
}

async fn fixed_static_initializer_can_use_either_cell() {
    // When restarting after cancellation is acceptable, a stateless, repeatable initializer does
    // not require `LazyCell`. An accessor can pass the same free function to `OnceCell`.
    assert_eq!(
        ONCE_ENDPOINT.get_or_init(load_default_endpoint).await,
        "https://service.example"
    );

    // `LazyCell` instead stores that fixed initializer in the static itself, so callers only need
    // to force the value.
    assert_eq!(
        LazyCell::force(&LAZY_ENDPOINT).await,
        "https://service.example"
    );
}

async fn once_cell_accepts_access_time_context() {
    let endpoint = OnceCell::new();

    // Failed attempts leave `OnceCell` empty. A later caller can retry with fresh context.
    let first = endpoint
        .get_or_try_init(async || Err::<String, _>("service discovery unavailable"))
        .await;
    assert_eq!(first.unwrap_err(), "service discovery unavailable");

    let discovered_endpoint = "https://discovered.example".to_owned();
    let endpoint = endpoint
        .get_or_try_init(async move || Ok::<_, &'static str>(discovered_endpoint))
        .await
        .unwrap();
    assert_eq!(endpoint, "https://discovered.example");
}

async fn lazy_cell_owns_a_local_fn_once() {
    struct Credentials {
        token: String,
    }

    struct Client {
        token: String,
    }

    let attempts = Cell::new(0);
    let started = AutoResetEvent::new();
    let resume = AutoResetEvent::new();
    let credentials = Credentials {
        token: "secret".to_owned(),
    };

    // Moving the token into the client makes this initializer `FnOnce`.
    let initialize = async || {
        let token = credentials.token;
        attempts.set(attempts.get() + 1);
        started.set();
        resume.wait().await;
        Client { token }
    };

    // A caller could pass `initialize` to `OnceCell::get_or_init` only once. With `LazyCell`,
    // cancelling the first caller leaves the in-flight future and its token in the cell.
    let client = pin!(LazyCell::new(initialize));
    tokio::select! {
        _ = LazyCell::force_pin(client.as_ref()) => panic!("client completed before resume"),
        _ = started.wait() => {}
    }

    // The next caller resumes the same future.
    resume.set();
    assert_eq!(LazyCell::force_pin(client.as_ref()).await.token, "secret");
    assert_eq!(attempts.get(), 1);
}
