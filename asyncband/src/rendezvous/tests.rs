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

use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use super::*;

#[test]
fn repeated_handoffs_reuse_waiter_slots_without_growth() {
    let (tx, rx) = channel();
    let mut cx = Context::from_waker(Waker::noop());

    for round in 0..128usize {
        let mut recv = pin!(rx.recv());
        assert!(recv.as_mut().poll(&mut cx).is_pending());

        let mut send = pin!(tx.send(round));
        assert!(send.as_mut().poll(&mut cx).is_pending());

        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Ready(Ok(round)));
        assert_eq!(send.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }

    let state = tx.shared.state.lock();
    assert!(!state.send_waiters.has_occupied_slots());
    assert!(!state.recv_waiters.has_occupied_slots());
    assert!(state.send_waiters.capacity() <= 4);
    assert!(state.recv_waiters.capacity() <= 4);
}

#[test]
fn cancellations_and_disconnect_after_delivery_leave_no_occupied_slots() {
    let (tx, rx) = channel();
    let mut cx = Context::from_waker(Waker::noop());

    // Cancelled send and cancelled recv both reclaim their slots immediately.
    {
        let mut send = pin!(tx.send(1));
        assert!(send.as_mut().poll(&mut cx).is_pending());
    }
    {
        let mut recv = pin!(rx.recv());
        assert!(recv.as_mut().poll(&mut cx).is_pending());
    }
    {
        let state = tx.shared.state.lock();
        assert!(!state.send_waiters.has_occupied_slots());
        assert!(!state.recv_waiters.has_occupied_slots());
    }

    // Mix one delivered send, one waiting send polled after disconnect, and one waiting send
    // dropped after disconnect.
    let mut delivered = tx.send(10);
    let mut disconnected_polled = tx.send(20);
    let mut disconnected_dropped = tx.send(30);
    assert!(Pin::new(&mut delivered).poll(&mut cx).is_pending());
    assert!(
        Pin::new(&mut disconnected_polled)
            .poll(&mut cx)
            .is_pending()
    );
    assert!(
        Pin::new(&mut disconnected_dropped)
            .poll(&mut cx)
            .is_pending()
    );

    assert_eq!(rx.try_recv(), Ok(10));
    drop(rx);

    assert_eq!(Pin::new(&mut delivered).poll(&mut cx), Poll::Ready(Ok(())));
    assert_eq!(
        Pin::new(&mut disconnected_polled).poll(&mut cx),
        Poll::Ready(Err(SendError::new(20)))
    );
    drop(disconnected_dropped);

    let state = tx.shared.state.lock();
    assert!(!state.send_waiters.has_occupied_slots());
    assert!(!state.recv_waiters.has_occupied_slots());
}
