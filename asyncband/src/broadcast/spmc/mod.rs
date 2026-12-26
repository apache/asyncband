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

//! Single-producer, multi-consumer broadcast channels.
//!
//! [`unbounded`] has the same lossless retention and independent subscription behavior as
//! [`crate::broadcast::mpmc::unbounded`], with one non-cloneable sender whose synchronous send
//! method requires exclusive access.

mod unbounded;
pub use self::unbounded::UnboundedSender;
pub use self::unbounded::unbounded;

pub use crate::broadcast::mpmc::RecvError;
pub use crate::broadcast::mpmc::TryRecvError;
pub use crate::broadcast::mpmc::UnboundedReceiver;
