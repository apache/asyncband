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

use std::cell::Cell;
use std::convert::Infallible;
use std::fmt;
use std::future::Ready;
use std::marker::PhantomData;
use std::marker::PhantomPinned;
use std::panic::AssertUnwindSafe;
use std::panic::RefUnwindSafe;
use std::panic::UnwindSafe;
use std::rc::Rc;
use std::sync::Arc;

use asyncband::barrier::Barrier;
use asyncband::broadcast;
use asyncband::completion;
use asyncband::condvar::Condvar;
use asyncband::event::AutoResetEvent;
use asyncband::event::ManualResetEvent;
use asyncband::latch::Latch;
use asyncband::mpmc;
use asyncband::mpsc;
use asyncband::mutex::Mutex;
use asyncband::mutex::MutexGuard;
use asyncband::mutex::OwnedMappedMutexGuard;
use asyncband::once::LazyCell;
use asyncband::once::Once;
use asyncband::once::OnceCell;
use asyncband::once::OnceMap;
use asyncband::oneshot;
use asyncband::phaser::Closed;
use asyncband::phaser::Phaser;
use asyncband::phaser::PhaserParticipant;
use asyncband::phaser::PhaserParticipants;
use asyncband::pool;
use asyncband::pool::ManageObject;
use asyncband::pool::ObjectStatus;
use asyncband::rendezvous;
use asyncband::rwlock::MappedRwLockReadGuard;
use asyncband::rwlock::MappedRwLockWriteGuard;
use asyncband::rwlock::OwnedMappedRwLockWriteGuard;
use asyncband::rwlock::OwnedRwLockReadGuard;
use asyncband::rwlock::RwLock;
use asyncband::rwlock::RwLockReadGuard;
use asyncband::rwlock::RwLockUpgradableReadGuard;
use asyncband::rwlock::RwLockWriteGuard;
use asyncband::rwlock::UpgradableRwLock;
use asyncband::semaphore::Semaphore;
use asyncband::shutdown::Shutdown;
use asyncband::shutdown::ShutdownGuard;
use asyncband::shutdown::ShutdownWatch;
use asyncband::singleflight;
use asyncband::spmc;
use asyncband::waitgroup::Wait;
use asyncband::waitgroup::WaitGroup;
use asyncband::watch;

struct PoolManager;

impl ManageObject for PoolManager {
    type Object = i64;
    type Error = Infallible;

    async fn create(&self) -> Result<Self::Object, Self::Error> {
        Ok(0)
    }

    async fn is_recyclable(
        &self,
        _object: &mut Self::Object,
        _status: &ObjectStatus,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[test]
fn public_types_are_send_and_sync() {
    fn assert_send_and_sync<T: Send + Sync>() {}

    assert_send_and_sync::<Barrier>();
    assert_send_and_sync::<Condvar>();
    assert_send_and_sync::<ManualResetEvent>();
    assert_send_and_sync::<AutoResetEvent>();
    assert_send_and_sync::<completion::Completer<Cell<u8>>>();
    assert_send_and_sync::<completion::Completer<i64>>();
    assert_send_and_sync::<completion::Completion<i64>>();
    assert_send_and_sync::<completion::Abandoned>();
    assert_send_and_sync::<LazyCell<u32, Ready<u32>>>();
    assert_send_and_sync::<Once>();
    assert_send_and_sync::<OnceCell<u32>>();
    assert_send_and_sync::<OnceMap<String, u32>>();
    assert_send_and_sync::<singleflight::Group<String, u32>>();
    assert_send_and_sync::<Latch>();
    assert_send_and_sync::<Semaphore>();
    assert_send_and_sync::<Shutdown>();
    assert_send_and_sync::<ShutdownGuard>();
    assert_send_and_sync::<ShutdownWatch>();
    assert_send_and_sync::<WaitGroup>();
    assert_send_and_sync::<Mutex<i64>>();
    assert_send_and_sync::<MutexGuard<'_, i64>>();
    assert_send_and_sync::<OwnedMappedMutexGuard<Cell<u8>, u8>>();
    assert_send_and_sync::<RwLock<i64>>();
    assert_send_and_sync::<UpgradableRwLock<i64>>();
    assert_send_and_sync::<RwLockUpgradableReadGuard<'_, i64>>();
    assert_send_and_sync::<OwnedRwLockReadGuard<i64>>();
    assert_send_and_sync::<RwLockReadGuard<'_, i64>>();
    assert_send_and_sync::<RwLockReadGuard<'_, std::sync::MutexGuard<'static, ()>>>();
    assert_send_and_sync::<RwLockWriteGuard<'_, i64>>();
    assert_send_and_sync::<broadcast::mpmc::UnboundedSender<i64>>();
    assert_send_and_sync::<broadcast::mpmc::UnboundedReceiver<i64>>();
    assert_send_and_sync::<broadcast::mpmc::BoundedSender<i64>>();
    assert_send_and_sync::<broadcast::mpmc::BoundedReceiver<i64>>();
    assert_send_and_sync::<broadcast::mpmc::Permit<'_, i64>>();
    assert_send_and_sync::<broadcast::mpmc::RecvError>();
    assert_send_and_sync::<broadcast::mpmc::TryRecvError>();
    assert_send_and_sync::<broadcast::mpmc::TrySendError<i64>>();
    assert_send_and_sync::<oneshot::SendError<i64>>();
    assert_send_and_sync::<oneshot::Sender<i64>>();
    assert_send_and_sync::<oneshot::Sender<Cell<u8>>>();
    assert_send_and_sync::<Closed>();
    assert_send_and_sync::<Phaser>();
    assert_send_and_sync::<PhaserParticipant>();
    assert_send_and_sync::<PhaserParticipants>();
    assert_send_and_sync::<pool::bounded::Pool<PoolManager>>();
    assert_send_and_sync::<pool::bounded::Object<PoolManager>>();
    assert_send_and_sync::<pool::unbounded::Pool<i64>>();
    assert_send_and_sync::<pool::unbounded::Object<i64>>();
    assert_send_and_sync::<pool::unbounded::Pool<Cell<u8>>>();
    assert_send_and_sync::<mpsc::SendError<i64>>();
    assert_send_and_sync::<mpsc::TrySendError<i64>>();
    assert_send_and_sync::<mpsc::RecvError>();
    assert_send_and_sync::<mpsc::TryRecvError>();
    assert_send_and_sync::<mpsc::UnboundedSender<i64>>();
    assert_send_and_sync::<mpsc::UnboundedReceiver<i64>>();
    assert_send_and_sync::<mpsc::BoundedSender<i64>>();
    assert_send_and_sync::<mpsc::BoundedReceiver<i64>>();
    assert_send_and_sync::<mpsc::Permit<'_, i64>>();
    assert_send_and_sync::<mpmc::SendError<i64>>();
    assert_send_and_sync::<mpmc::TrySendError<i64>>();
    assert_send_and_sync::<mpmc::RecvError>();
    assert_send_and_sync::<mpmc::TryRecvError>();
    assert_send_and_sync::<mpmc::UnboundedSender<i64>>();
    assert_send_and_sync::<mpmc::UnboundedReceiver<i64>>();
    assert_send_and_sync::<mpmc::BoundedSender<i64>>();
    assert_send_and_sync::<mpmc::BoundedReceiver<i64>>();
    assert_send_and_sync::<mpmc::Permit<'_, i64>>();
    assert_send_and_sync::<mpmc::UnboundedSender<Cell<u8>>>();
    assert_send_and_sync::<mpmc::UnboundedReceiver<Cell<u8>>>();
    assert_send_and_sync::<mpmc::BoundedSender<Cell<u8>>>();
    assert_send_and_sync::<mpmc::BoundedReceiver<Cell<u8>>>();
    assert_send_and_sync::<spmc::SendError<i64>>();
    assert_send_and_sync::<spmc::TrySendError<i64>>();
    assert_send_and_sync::<spmc::RecvError>();
    assert_send_and_sync::<spmc::TryRecvError>();
    assert_send_and_sync::<spmc::UnboundedSender<i64>>();
    assert_send_and_sync::<spmc::UnboundedReceiver<i64>>();
    assert_send_and_sync::<spmc::BoundedSender<i64>>();
    assert_send_and_sync::<spmc::BoundedReceiver<i64>>();
    assert_send_and_sync::<spmc::Permit<'_, i64>>();
    assert_send_and_sync::<spmc::UnboundedSender<Cell<u8>>>();
    assert_send_and_sync::<spmc::UnboundedReceiver<Cell<u8>>>();
    assert_send_and_sync::<spmc::BoundedSender<Cell<u8>>>();
    assert_send_and_sync::<spmc::BoundedReceiver<Cell<u8>>>();
    assert_send_and_sync::<rendezvous::SendError<i64>>();
    assert_send_and_sync::<rendezvous::RecvError>();
    assert_send_and_sync::<rendezvous::TryRecvError>();
    assert_send_and_sync::<rendezvous::Sender<i64>>();
    assert_send_and_sync::<rendezvous::Receiver<i64>>();
    assert_send_and_sync::<rendezvous::Sender<Cell<u8>>>();
    assert_send_and_sync::<rendezvous::Receiver<Cell<u8>>>();
    assert_send_and_sync::<watch::Sender<i64>>();
    assert_send_and_sync::<watch::Receiver<i64>>();
    assert_send_and_sync::<watch::Sender<Cell<u8>>>();
    assert_send_and_sync::<watch::Receiver<Cell<u8>>>();
    assert_send_and_sync::<watch::SendError<i64>>();
    assert_send_and_sync::<watch::RecvError>();
}

#[test]
fn movable_public_types_are_send() {
    fn assert_send<T: Send>() {}
    fn assert_send_value<T: Send>(_: T) {}

    assert_send::<UpgradableRwLock<Cell<u8>>>();
    assert_send::<MappedRwLockReadGuard<'_, std::sync::MutexGuard<'static, ()>>>();
    assert_send::<MappedRwLockWriteGuard<'_, Cell<u8>>>();
    assert_send::<OwnedMappedRwLockWriteGuard<(), Cell<u8>>>();
    assert_send::<oneshot::Receiver<i64>>();
    assert_send::<oneshot::Recv<i64>>();
    assert_send::<pool::unbounded::Object<Cell<u8>>>();

    let lock = UpgradableRwLock::new(0);
    assert_send_value(lock.read());
    assert_send_value(lock.write());
    assert_send_value(lock.upgradable_read());
    assert_send_value(RwLockUpgradableReadGuard::upgrade(
        lock.try_upgradable_read().unwrap(),
    ));

    let (_tx, mut rx) = watch::channel(Cell::new(0u8));
    assert_send_value(rx.changed());
    assert_send_value(rx.recv());

    let (_completer, completion) = completion::new::<i64>();
    assert_send_value(completion.wait());

    let once = Once::new();
    assert_send_value(once.wait());

    let once_cell = OnceCell::<i64>::new();
    assert_send_value(once_cell.wait());

    let (unbounded_sender, mut unbounded_receiver) = mpsc::unbounded::<Cell<u8>>();
    assert_send_value(unbounded_sender.disconnected());
    assert_send_value(unbounded_receiver.recv());
    drop(unbounded_sender);

    let (bounded_sender, mut bounded_receiver) = mpsc::bounded::<Cell<u8>>(1);
    assert_send_value(bounded_sender.send(Cell::new(0)));
    assert_send_value(bounded_sender.reserve());
    assert_send_value(bounded_sender.disconnected());
    assert_send_value(bounded_receiver.recv());

    let (unbounded_sender, unbounded_receiver) = mpmc::unbounded::<Cell<u8>>();
    assert_send_value(unbounded_sender.disconnected());
    assert_send_value(unbounded_receiver.recv());
    drop(unbounded_sender);

    let (bounded_sender, bounded_receiver) = mpmc::bounded::<Cell<u8>>(1);
    assert_send_value(bounded_sender.send(Cell::new(0)));
    assert_send_value(bounded_sender.reserve());
    assert_send_value(bounded_sender.disconnected());
    assert_send_value(bounded_receiver.recv());

    let (unbounded_sender, unbounded_receiver) = spmc::unbounded::<Cell<u8>>();
    assert_send_value(unbounded_sender.disconnected());
    assert_send_value(unbounded_receiver.recv());
    drop(unbounded_sender);

    let (mut bounded_sender, bounded_receiver) = spmc::bounded::<Cell<u8>>(1);
    assert_send_value(bounded_sender.send(Cell::new(0)));
    let (mut bounded_sender, _bounded_receiver) = spmc::bounded::<Cell<u8>>(1);
    assert_send_value(bounded_sender.reserve());
    assert_send_value(bounded_sender.disconnected());
    assert_send_value(bounded_receiver.recv());

    let (rendezvous_sender, rendezvous_receiver) = rendezvous::channel::<Cell<u8>>();
    assert_send_value(rendezvous_sender.send(Cell::new(0)));
    assert_send_value(rendezvous_sender.disconnected());
    assert_send_value(rendezvous_receiver.recv());

    let (broadcast_unbounded_tx, mut broadcast_unbounded_rx) = broadcast::mpmc::unbounded::<i64>();
    assert_send_value(broadcast_unbounded_rx.recv());
    let mut broadcast_unbounded_rx2 = broadcast_unbounded_tx.subscribe();
    assert_send_value(broadcast_unbounded_rx2.recv_cloned());

    let (broadcast_bounded_tx, mut broadcast_bounded_rx) = broadcast::mpmc::bounded::<i64>(1);
    assert_send_value(broadcast_bounded_tx.send(0));
    assert_send_value(broadcast_bounded_tx.reserve());
    assert_send_value(broadcast_bounded_rx.recv());
    let mut broadcast_bounded_rx2 = broadcast_bounded_tx.subscribe();
    assert_send_value(broadcast_bounded_rx2.recv_cloned());

    struct CellPoolManager;

    impl ManageObject for CellPoolManager {
        type Object = Cell<u8>;
        type Error = Infallible;

        async fn create(&self) -> Result<Self::Object, Self::Error> {
            Ok(Cell::new(0))
        }

        async fn is_recyclable(
            &self,
            _object: &mut Self::Object,
            _status: &ObjectStatus,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    let bounded_pool = pool::bounded::Pool::new(pool::bounded::PoolConfig::new(1), CellPoolManager);
    assert_send_value(bounded_pool.get());
    assert_send_value(bounded_pool.replenish_to(1));

    let unbounded_pool =
        pool::unbounded::Pool::new(pool::unbounded::PoolConfig::new(), CellPoolManager);
    assert_send_value(unbounded_pool.get());
}

#[test]
fn shared_public_types_are_sync() {
    fn assert_sync<T: Sync>() {}

    assert_sync::<completion::Completer<Rc<u8>>>();
    assert_sync::<oneshot::Sender<Rc<u8>>>();
    assert_sync::<RwLockWriteGuard<'_, std::sync::MutexGuard<'static, ()>>>();
    assert_sync::<RwLockUpgradableReadGuard<'_, std::sync::MutexGuard<'static, ()>>>();
    assert_sync::<MappedRwLockWriteGuard<'_, std::sync::MutexGuard<'static, ()>>>();
    assert_sync::<OwnedMappedMutexGuard<i32, std::sync::MutexGuard<'static, ()>>>();
}

#[test]
fn public_types_are_unpin() {
    fn assert_unpin<T: Unpin>() {}
    fn assert_unpin_value<T: Unpin>(_: T) {}

    #[derive(Clone)]
    struct PinnedClone(PhantomPinned);

    assert_unpin::<Barrier>();
    assert_unpin::<Condvar>();
    assert_unpin::<ManualResetEvent>();
    assert_unpin::<AutoResetEvent>();
    assert_unpin::<completion::Completer<i64>>();
    assert_unpin::<completion::Completion<i64>>();
    assert_unpin::<completion::Abandoned>();
    assert_unpin::<Latch>();
    assert_unpin::<LazyCell<u32, Ready<u32>>>();
    assert_unpin::<Once>();
    assert_unpin::<OnceCell<u32>>();
    assert_unpin::<OnceMap<String, u32>>();
    assert_unpin::<OnceMap<PhantomPinned, u32>>();
    assert_unpin::<singleflight::Group<String, u32>>();
    assert_unpin::<singleflight::Group<u32, PhantomPinned>>();
    assert_unpin::<Semaphore>();
    assert_unpin::<Shutdown>();
    assert_unpin::<ShutdownGuard>();
    assert_unpin::<ShutdownWatch>();
    assert_unpin::<WaitGroup>();
    assert_unpin::<Wait>();
    assert_unpin::<Mutex<i64>>();
    assert_unpin::<MutexGuard<'_, i64>>();
    assert_unpin::<RwLock<i64>>();
    assert_unpin::<UpgradableRwLock<i64>>();
    assert_unpin::<RwLockUpgradableReadGuard<'_, i64>>();
    assert_unpin::<RwLockReadGuard<'_, i64>>();
    assert_unpin::<RwLockWriteGuard<'_, i64>>();
    assert_unpin::<broadcast::mpmc::UnboundedSender<i64>>();
    assert_unpin::<broadcast::mpmc::UnboundedReceiver<i64>>();
    assert_unpin::<broadcast::mpmc::BoundedSender<i64>>();
    assert_unpin::<broadcast::mpmc::BoundedReceiver<i64>>();
    assert_unpin::<broadcast::mpmc::Permit<'_, i64>>();
    assert_unpin::<broadcast::mpmc::RecvError>();
    assert_unpin::<broadcast::mpmc::TryRecvError>();
    assert_unpin::<broadcast::mpmc::TrySendError<i64>>();
    assert_unpin::<oneshot::Sender<i64>>();
    assert_unpin::<oneshot::SendError<i64>>();
    assert_unpin::<oneshot::Receiver<i64>>();
    assert_unpin::<oneshot::Recv<i64>>();
    assert_unpin::<Closed>();
    assert_unpin::<Phaser>();
    assert_unpin::<PhaserParticipant>();
    assert_unpin::<PhaserParticipants>();
    assert_unpin::<pool::bounded::Pool<PoolManager>>();
    assert_unpin::<pool::bounded::Object<PoolManager>>();
    assert_unpin::<pool::unbounded::Pool<i64>>();
    assert_unpin::<pool::unbounded::Object<i64>>();
    assert_unpin::<mpsc::SendError<i64>>();
    assert_unpin::<mpsc::TrySendError<i64>>();
    assert_unpin::<mpsc::RecvError>();
    assert_unpin::<mpsc::TryRecvError>();
    assert_unpin::<mpsc::UnboundedSender<i64>>();
    assert_unpin::<mpsc::UnboundedReceiver<i64>>();
    assert_unpin::<mpsc::BoundedSender<i64>>();
    assert_unpin::<mpsc::BoundedReceiver<i64>>();
    assert_unpin::<mpsc::Permit<'_, i64>>();
    assert_unpin::<mpmc::SendError<i64>>();
    assert_unpin::<mpmc::TrySendError<i64>>();
    assert_unpin::<mpmc::RecvError>();
    assert_unpin::<mpmc::TryRecvError>();
    assert_unpin::<mpmc::UnboundedSender<i64>>();
    assert_unpin::<mpmc::UnboundedReceiver<i64>>();
    assert_unpin::<mpmc::BoundedSender<i64>>();
    assert_unpin::<mpmc::BoundedReceiver<i64>>();
    assert_unpin::<mpmc::Permit<'_, i64>>();
    assert_unpin::<spmc::SendError<i64>>();
    assert_unpin::<spmc::TrySendError<i64>>();
    assert_unpin::<spmc::RecvError>();
    assert_unpin::<spmc::TryRecvError>();
    assert_unpin::<spmc::UnboundedSender<i64>>();
    assert_unpin::<spmc::UnboundedReceiver<i64>>();
    assert_unpin::<spmc::BoundedSender<i64>>();
    assert_unpin::<spmc::BoundedReceiver<i64>>();
    assert_unpin::<spmc::Permit<'_, i64>>();
    assert_unpin::<rendezvous::SendError<i64>>();
    assert_unpin::<rendezvous::RecvError>();
    assert_unpin::<rendezvous::TryRecvError>();
    assert_unpin::<rendezvous::Sender<i64>>();
    assert_unpin::<rendezvous::Receiver<i64>>();
    assert_unpin::<watch::Sender<i64>>();
    assert_unpin::<watch::Receiver<i64>>();
    assert_unpin::<watch::SendError<i64>>();
    assert_unpin::<watch::RecvError>();

    let (bounded_tx, mut bounded_rx) = mpsc::bounded::<PhantomPinned>(1);
    assert_unpin_value(bounded_tx.send(PhantomPinned));
    assert_unpin_value(bounded_tx.reserve());
    assert_unpin_value(bounded_tx.disconnected());
    assert_unpin_value(bounded_rx.recv());

    let (unbounded_tx, mut unbounded_rx) = mpsc::unbounded::<PhantomPinned>();
    assert_unpin_value(unbounded_tx.disconnected());
    assert_unpin_value(unbounded_rx.recv());

    let (mpmc_bounded_tx, _mpmc_bounded_rx) = mpmc::bounded::<PhantomPinned>(1);
    assert_unpin_value(mpmc_bounded_tx.disconnected());
    let (mpmc_bounded_rc_tx, _mpmc_bounded_rc_rx) = mpmc::bounded::<Rc<u8>>(1);
    assert_unpin_value(mpmc_bounded_rc_tx.disconnected());

    let (mpmc_unbounded_tx, _mpmc_unbounded_rx) = mpmc::unbounded::<PhantomPinned>();
    assert_unpin_value(mpmc_unbounded_tx.disconnected());
    let (mpmc_unbounded_rc_tx, _mpmc_unbounded_rc_rx) = mpmc::unbounded::<Rc<u8>>();
    assert_unpin_value(mpmc_unbounded_rc_tx.disconnected());

    let (spmc_bounded_tx, _spmc_bounded_rx) = spmc::bounded::<PhantomPinned>(1);
    assert_unpin_value(spmc_bounded_tx.disconnected());
    let (spmc_bounded_rc_tx, _spmc_bounded_rc_rx) = spmc::bounded::<Rc<u8>>(1);
    assert_unpin_value(spmc_bounded_rc_tx.disconnected());

    let (spmc_unbounded_tx, _spmc_unbounded_rx) = spmc::unbounded::<PhantomPinned>();
    assert_unpin_value(spmc_unbounded_tx.disconnected());
    let (spmc_unbounded_rc_tx, _spmc_unbounded_rc_rx) = spmc::unbounded::<Rc<u8>>();
    assert_unpin_value(spmc_unbounded_rc_tx.disconnected());

    let (rendezvous_tx, rendezvous_rx) = rendezvous::channel::<PhantomPinned>();
    assert_unpin_value(rendezvous_tx.send(PhantomPinned));
    assert_unpin_value(rendezvous_tx.disconnected());
    assert_unpin_value(rendezvous_rx.recv());
    let (rendezvous_rc_tx, rendezvous_rc_rx) = rendezvous::channel::<Rc<u8>>();
    assert_unpin_value(rendezvous_rc_tx.disconnected());
    assert_unpin_value(rendezvous_rc_rx.recv());

    let (broadcast_tx, mut broadcast_rx) = broadcast::mpmc::unbounded::<PinnedClone>();
    let mut broadcast_rx2 = broadcast_tx.subscribe();
    assert_unpin_value(broadcast_rx.recv());
    assert_unpin_value(broadcast_rx2.recv_cloned());
}

#[test]
fn once_and_singleflight_types_propagate_unwind_safety() {
    #[expect(dead_code, reason = "only the field type matters")]
    struct RefUnwindSafeOnly(&'static mut u8);
    impl RefUnwindSafe for RefUnwindSafeOnly {}

    struct Check<T>(PhantomData<T>);

    trait Fallback {
        const UNWIND_SAFE: bool = false;
        const REF_UNWIND_SAFE: bool = false;
    }

    impl<T> Fallback for Check<T> {}

    impl<T: UnwindSafe> Check<T> {
        const UNWIND_SAFE: bool = true;
    }

    impl<T: RefUnwindSafe> Check<T> {
        const REF_UNWIND_SAFE: bool = true;
    }

    macro_rules! assert_traits {
        ($ty:ty, $unwind:literal, $ref_unwind:literal) => {
            const _: () = assert!(matches!(
                (Check::<$ty>::UNWIND_SAFE, Check::<$ty>::REF_UNWIND_SAFE),
                ($unwind, $ref_unwind)
            ));
        };
    }

    assert_traits!(Once, true, true);
    assert_traits!(OnceCell<u32>, true, true);
    assert_traits!(OnceCell<AssertUnwindSafe<Cell<u8>>>, true, true);
    assert_traits!(LazyCell<u32, Ready<u32>>, true, true);
    assert_traits!(OnceMap<String, u32>, true, true);
    assert_traits!(singleflight::Group<String, u32>, true, true);

    assert_traits!(Cell<u8>, true, false);
    assert_traits!(OnceCell<Cell<u8>>, true, false);
    assert_traits!(OnceMap<String, Cell<u8>>, true, false);
    assert_traits!(singleflight::Group<String, Cell<u8>>, true, false);

    assert_traits!(OnceCell<Arc<Cell<u8>>>, false, false);
    assert_traits!(OnceCell<&'static mut i32>, false, false);
    assert_traits!(OnceMap<String, Arc<Cell<u8>>>, false, false);
    assert_traits!(OnceMap<&'static mut i32, u32>, false, false);
    assert_traits!(singleflight::Group<String, Arc<Cell<u8>>>, false, false);
    assert_traits!(singleflight::Group<&'static mut i32, u32>, false, false);

    assert_traits!(RefUnwindSafeOnly, false, true);
    assert_traits!(OnceCell<RefUnwindSafeOnly>, false, false);
    assert_traits!(OnceMap<String, RefUnwindSafeOnly>, false, false);
    assert_traits!(OnceMap<RefUnwindSafeOnly, u32>, false, false);
    assert_traits!(singleflight::Group<String, RefUnwindSafeOnly>, false, false);
    assert_traits!(singleflight::Group<RefUnwindSafeOnly, u32>, false, false);
}

#[test]
fn channel_endpoints_and_permits_preserve_traits_for_send_payloads() {
    fn assert_traits<T: Send + Sync + Unpin + UnwindSafe + RefUnwindSafe>() {}

    macro_rules! assert_channel_family {
        ($($path:ident)::+, $payload:ty) => {
            assert_traits::<$($path)::+::BoundedSender<$payload>>();
            assert_traits::<$($path)::+::BoundedReceiver<$payload>>();
            assert_traits::<$($path)::+::UnboundedSender<$payload>>();
            assert_traits::<$($path)::+::UnboundedReceiver<$payload>>();
            assert_traits::<$($path)::+::Permit<'static, $payload>>();
        };
    }

    macro_rules! assert_payload_traits {
        ($payload:ty) => {
            assert_channel_family!(mpsc, $payload);
            assert_channel_family!(mpmc, $payload);
            assert_channel_family!(spmc, $payload);
            assert_traits::<rendezvous::Sender<$payload>>();
            assert_traits::<rendezvous::Receiver<$payload>>();
        };
    }

    assert_payload_traits!(i32);
    assert_payload_traits!(Cell<u8>);
    assert_payload_traits!(&'static mut i32);
    assert_payload_traits!(PhantomPinned);

    assert_channel_family!(broadcast::mpmc, i32);
    assert_channel_family!(broadcast::mpmc, &'static mut i32);
    assert_channel_family!(broadcast::mpmc, PhantomPinned);
}

#[test]
fn unbounded_manual_manager_traits_do_not_depend_on_the_object() {
    fn assert_copy<T: Copy>() {}
    fn assert_debug<T: fmt::Debug>() {}

    assert_copy::<pool::unbounded::NeverManageObject<String>>();
    assert_debug::<pool::unbounded::NeverManageObject<String>>();
}
