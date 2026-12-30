<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Apache Asyncband™

[![Crates.io][crates-badge]][crates-url]
[![Documentation][docs-badge]][docs-url]
[![MSRV 1.86][msrv-badge]](https://www.whatrustisit.com)
[![Apache 2.0 licensed][license-badge]][license-url]
[![Build Status][actions-badge]][actions-url]

[crates-badge]: https://img.shields.io/crates/v/asyncband.svg
[crates-url]: https://crates.io/crates/asyncband
[docs-badge]: https://docs.rs/asyncband/badge.svg
[docs-url]: https://docs.rs/asyncband
[msrv-badge]: https://img.shields.io/badge/MSRV-1.86-green?logo=rust
[license-badge]: https://img.shields.io/crates/l/asyncband
[license-url]: LICENSE
[actions-badge]: https://github.com/apache/asyncband/actions/workflows/ci.yml/badge.svg
[actions-url]: https://github.com/apache/asyncband/actions/workflows/ci.yml

## Overview

Apache Asyncband™ is a focused collection of composable, runtime-agnostic concurrency building blocks for async Rust. It provides synchronization, initialization, task coordination, channels, resource reuse, and workload control without choosing an executor for the application.

Asyncband's async APIs build on standard Rust `Future` and `Waker` contracts without binding to a concrete executor, I/O reactor, or OS timer driver, and compose directly with native `async`/`await` control flow rather than callback or combinator chains. Applications can poll its futures on Tokio, async-std, smol, or a custom executor; see [DESIGN.md](DESIGN.md) for the project's architectural guidelines.

## Getting started

The crate enables no APIs by default. Enable only the features your application uses:

```shell
cargo add asyncband --features mutex
```

```rust
use asyncband::mutex::Mutex;

async fn increment() {
    let counter = Mutex::new(0);
    *counter.lock().await += 1;
    assert_eq!(*counter.lock().await, 1);
}
```

Public paths stay direct—such as `asyncband::mutex`, `asyncband::pool`, and `asyncband::once::OnceCell`—while Cargo features keep unused implementations out of the build.

## Examples

The [`examples`](examples) crate includes runnable shutdown recipes.

- [Stop a worker between batches](examples/src/graceful_shutdown.rs) or [cancel a blocked request on disconnect](examples/src/cancel_request.rs).
- [Drain sessions before closing a journal](examples/src/drain_sessions.rs) or [stop local and forwarded writes in stages](examples/src/drain_node.rs).
- [Keep a lease alive through listener shutdown](examples/src/server_lifecycle.rs) or [stop sibling tasks after a failure](examples/src/component_failure.rs).

## Benchmarks

Use `cargo x bench` to run fixed workloads measured in milliseconds. See the [benchmark guide](benchmarks/README.md) for filtering, repeated comparisons, workload sizes, and timing boundaries.

## API map

The table links to API definitions in this checkout. For the published API reference, see [docs.rs][docs-url].

| Area                 | API                                                                                             | Feature        | Use                                                                                                           |
|----------------------|-------------------------------------------------------------------------------------------------|----------------|---------------------------------------------------------------------------------------------------------------|
| Locks and conditions | [`Mutex`](asyncband/src/mutex/mod.rs)                                                           | `mutex`        | Protect shared data with asynchronous mutual exclusion.                                                       |
|                      | [`RwLock`](asyncband/src/rwlock/mod.rs)                                                         | `rwlock`       | Allow multiple readers or one writer.                                                                         |
|                      | [`UpgradableRwLock`](asyncband/src/rwlock/upgradable.rs)                                        | `rwlock`       | Allow multiple readers or one writer, with one upgradable reader.                                             |
|                      | [`Condvar`](asyncband/src/condvar/mod.rs)                                                       | `condvar`      | Wait for notifications while releasing a mutex.                                                               |
| Coordination         | [`Semaphore`](asyncband/src/semaphore/mod.rs)                                                   | `semaphore`    | Limit concurrent work by acquiring permits.                                                                   |
|                      | [`Barrier`](asyncband/src/barrier/mod.rs)                                                       | `barrier`      | Synchronize a fixed number of participants at a reusable rendezvous.                                          |
|                      | [`ManualResetEvent`](asyncband/src/event/manual_reset.rs)                                       | `event`        | Signal current and future waits until explicitly reset.                                                       |
|                      | [`AutoResetEvent`](asyncband/src/event/auto_reset.rs)                                           | `event`        | Retain one signal and release one waiter per consumed signal.                                                 |
|                      | [`DrainGate`](asyncband/src/gate/mod.rs)                                                        | `gate`         | Close admission atomically and wait until all in-flight guards are dropped.                                   |
|                      | [`Latch`](asyncband/src/latch/mod.rs)                                                           | `latch`        | Wait until a fixed one-way countdown reaches zero.                                                            |
|                      | [`Phaser`](asyncband/src/phaser/mod.rs)                                                         | `phaser`       | Coordinate repeated phases with a dynamic participant set.                                                    |
|                      | [`WaitGroup`](asyncband/src/waitgroup/mod.rs)                                                   | `waitgroup`    | Dynamically register participants and wait until all have completed.                                          |
| Work coalescing      | [`Once`](asyncband/src/once/once/mod.rs)                                                        | `once`         | Complete one asynchronous initialization; cancelled or panicked attempts may be retried.                      |
|                      | [`OnceCell`](asyncband/src/once/once_cell/mod.rs)                                               | `once-cell`    | Store one value from an access-time initializer; failed, cancelled, or panicked attempts may be retried.      |
|                      | [`LazyCell`](asyncband/src/once/lazy_cell/mod.rs)                                               | `lazy-cell`    | Initialize one value with a stored function and resume the same in-flight future after caller cancellation.   |
|                      | [`OnceMap`](asyncband/src/once/once_map/mod.rs)                                                 | `once-map`     | Coalesce work per key and retain each successful value until explicitly removed.                              |
|                      | [`Group`](asyncband/src/singleflight/mod.rs)                                                    | `singleflight` | Coalesce overlapping work per key without retaining completed values.                                         |
| Communication        | [`Completion`](asyncband/src/completion/mod.rs)                                                 | `completion`   | Publish one shared result to any number of current and future observers.                                      |
|                      | [`oneshot`](asyncband/src/oneshot/mod.rs)                                                       | `oneshot`      | Send one value from one sender to one receiver.                                                               |
|                      | [`mpmc`](asyncband/src/mpmc/mod.rs)                                                             | `mpmc`         | Distribute each value to exactly one of multiple competing receivers.                                         |
|                      | [`mpsc`](asyncband/src/mpsc/mod.rs)                                                             | `mpsc`         | Send each value from multiple producers to one receiver with bounded backpressure or an unbounded queue.      |
|                      | [`spmc`](asyncband/src/spmc/mod.rs)                                                             | `spmc`         | Distribute work from one exclusive sender to multiple competing receivers, with bounded or unbounded storage. |
|                      | [`broadcast`](asyncband/src/broadcast/mod.rs)                                                   | `broadcast`    | Deliver every value to active receivers with bounded backpressure or unbounded retention.                     |
|                      | [`watch`](asyncband/src/watch/mod.rs)                                                           | `watch`        | Publish the latest state from one or more senders; receivers independently coalesce intermediate updates.     |
| Object reuse         | [`pool`](asyncband/src/pool/mod.rs)                                                             | `pool`         | Reuse objects through bounded or unbounded pool variants.                                                     |
| Sync interop         | [`FutureExt`](asyncband/src/blocking/mod.rs)                                                    | `blocking`     | Drive one runtime-agnostic future from a blocking thread.                                                     |

## Synchronous interoperability

The optional `blocking` module is a boundary adapter for synchronous callers. It parks the calling thread while driving one future; it is not a general-purpose executor.

```shell
cargo add asyncband --features blocking,oneshot
```

```rust
use std::thread;

use asyncband::blocking::FutureExt as _;
use asyncband::oneshot;

let (sender, receiver) = oneshot::channel();
thread::spawn(move || {
    let result = 6 * 7;
    sender.send(result).unwrap();
});

assert_eq!(receiver.block_on(), Ok(42));
```

### Async first, blocking by adaptation

Async and synchronous synchronization primitives have different optimization constraints. Once an async operation is exposed as a runtime-agnostic future, synchronous code can usually drive that future through a `block_on` adapter. Asyncband therefore designs its primitives for async use and provides blocking interoperability at the boundary instead of duplicating synchronous methods across every type.

A sync-first implementation can exploit OS- or platform-specific facilities that an async implementation cannot assume. Libraries focused on synchronous code can therefore make different and sometimes better tradeoffs. Asyncband leaves those optimizations to dedicated libraries rather than treating blocking adaptation as a second family of primitives.

### Execution constraints

The `blocking` module is a lightweight, thread-parking single-future executor, not a general-purpose async runtime. `wait_timeout` drops the future on timeout. Futures that depend on a runtime-specific timer or I/O driver still need that runtime's driver to make progress, and blocking an executor thread can cause starvation or deadlocks. See the [`blocking` module documentation](https://docs.rs/asyncband/*/asyncband/blocking/) for the full contract.

## Thread safety

Asyncband types implement `Send` and `Sync` only when the protected, transferred, or managed value satisfies the necessary bounds. See each API's documentation for its exact contract.

## Minimum Supported Rust Version (MSRV)

This crate is built against the latest stable release, and its minimum supported rustc version is 1.86.0.

The policy is that the minimum Rust version required to use this crate can be increased in minor version updates. For example, if Asyncband 1.0 requires Rust 1.20.0, then Asyncband 1.0.z for all values of z will also require Rust 1.20.0 or newer. However, Asyncband 1.y for y > 0 may require a newer minimum version of Rust.

## Community and contributing

Questions, bug reports, and feature requests are welcome through [GitHub issues](https://github.com/apache/asyncband/issues) and [GitHub discussions](https://github.com/apache/asyncband/discussions). Visit the [Apache Asyncband website](https://asyncband.apache.org/) for engineering blog posts and verified downloads, and the [community guide](https://asyncband.apache.org/community/) for public mailing lists, governance, voting rules, and other ways to participate.

See [CONTRIBUTING.md](CONTRIBUTING.md) to build, test, and contribute to Asyncband. All project participation is governed by the [Apache Software Foundation Code of Conduct](https://www.apache.org/foundation/policies/conduct.html).

## Security

Report suspected vulnerabilities privately to [security@apache.org](mailto:security@apache.org), with "Asyncband" in the subject. Follow the [ASF vulnerability reporting process](https://security.apache.org/report/) and see [SECURITY-THREAT-MODEL.md](SECURITY-THREAT-MODEL.md) for scope details.

## Branding

The first and most prominent mentions must use the full form: **Apache Asyncband™** for any individual usage (webpage, handout, slides, etc.). Depending on the context and writing style, you should use the full form of the name sufficiently often to ensure that readers clearly understand the association of both the Asyncband project and the Asyncband software product to the ASF as the parent organization.

Source code is licensed under the Apache License, Version 2.0, which does not grant rights to use the project names, logos, or icons; third-party distributions or derivative works must comply with the [ASF Trademark Policy](https://www.apache.org/foundation/marks/) and use distinct branding.

For more details, see the [Apache Product Name Usage Guide](https://www.apache.org/foundation/marks/guide).

## License and Trademarks

This project is licensed under [Apache License, Version 2.0](LICENSE); the license file also records incorporated third-party works and their terms.

Apache Asyncband, Asyncband, Apache, the Apache logo, and the Apache Asyncband project logo are either registered trademarks or trademarks of The Apache Software Foundation in the United States and/or other countries. All other marks mentioned may be trademarks or registered trademarks of their respective owners.
