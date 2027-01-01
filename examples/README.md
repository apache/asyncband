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

# Examples

This crate contains standalone runnable end-to-end scenarios showing how to compose Apache Asyncband™ primitives in real coordination, initialization, resource-reuse, and migration workflows.

Run any example from the workspace root with `cargo run -p examples --example <name>`.

| Area                               | Example                                                          | Scenario                                                                                                        |
|------------------------------------|------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| Cancellation, shutdown & draining  | [`graceful_shutdown`](src/graceful_shutdown.rs)                  | Stop a sampler between batches on Ctrl+C or deadline, then abort after a grace period.                          |
|                                    | [`cancel_request`](src/cancel_request.rs)                        | Stop forwarding a stream on client disconnect while other streams continue until service stop.                  |
|                                    | [`query_fanout`](src/query_fanout.rs)                            | Stop straggler shard scans early while keeping the parent query active, isolate query cancel, and cascade stop. |
|                                    | [`drain_sessions`](src/drain_sessions.rs)                        | Ask sessions to disconnect and write a final journal record only after all sessions close.                      |
|                                    | [`drain_node`](src/drain_node.rs)                                | Close local write admission before stopping forwarded peer writes feeding one worker.                           |
|                                    | [`server_lifecycle`](src/server_lifecycle.rs)                    | Keep a node lease alive through listener shutdown and stop the heartbeat on startup failure.                    |
|                                    | [`component_failure`](src/component_failure.rs)                  | Stop sibling importers on the first failure, publish its cause, and collect every task outcome.                 |
| Phased & single-event coordination | [`phaser_rounds`](src/phaser_rounds.rs)                          | Coordinate batch rounds with a start gate, dynamic membership changes, and cancellation retries.                |
|                                    | [`phaser_completion`](src/phaser_completion.rs)                  | Publish consistent progress snapshots across parallel workers with paired ready/resume phasers.                 |
|                                    | [`phaser_groups`](src/phaser_groups.rs)                          | Synchronize regional worker groups through per-region drivers and a root phaser.                                |
|                                    | [`coalesced_worker`](src/coalesced_worker.rs)                    | Coalesce intermediate rebuild requests for a single background worker with `AutoResetEvent`.                    |
|                                    | [`shared_completion`](src/shared_completion.rs)                  | Share one immutable job result across current and late observers with `Completion`.                             |
| Initialization & resource reuse    | [`once_cell_vs_lazy_cell`](src/once_cell_vs_lazy_cell.rs)        | Compare `OnceCell` and `LazyCell` across fixed, access-time, and cancellation-resilient init.                   |
|                                    | [`lazy_cell_boxed_vs_inline`](src/lazy_cell_boxed_vs_inline.rs)  | Compare boxed vs pinned inline storage for `LazyCell` futures.                                                  |
|                                    | [`pool_recycling`](src/pool_recycling.rs)                        | Validate idle connections at checkout, reset session roles, and detach on failure or cancel.                    |
| Migration                          | [`notify_vs_event`](src/notify_vs_event.rs)                      | Migrate Tokio `Notify` patterns by separating single-worker wakeups from broadcast revision waits.              |
