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

// Portions of this file originated from Tokio 1.47.0's OnceCell implementation.
// Copyright (c) Tokio Contributors
// The Tokio-derived portions remain licensed under the MIT License.
// Asyncband substantially changed the synchronization model: exclusive initialization and
// completion notification are delegated to Asyncband's own OnceState rather than a closed
// semaphore, the cell can be emptied and initialized again, and the value is stored inline
// alongside OnceState.
// Upstream source:
// https://github.com/tokio-rs/tokio/blob/3911cb8523f190142f61c64b66881c07c0d3e7be/tokio/src/sync/once_cell.rs

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;

use crate::internal::once_state::InitGuard;
use crate::internal::once_state::OnceState;

pub struct OnceCell<T> {
    value: UnsafeCell<MaybeUninit<T>>,
    state: OnceState,
}

// SAFETY: Moving the cell transfers ownership of any stored `T`.
unsafe impl<T: Send> Send for OnceCell<T> {}

// SAFETY: `OnceState` grants one writer exclusive access and publishes its write to readers.
// Initialization can transfer `T` across threads, and readers can share `&T` concurrently.
unsafe impl<T: Send + Sync> Sync for OnceCell<T> {}

impl<T> OnceCell<T> {
    pub const fn new() -> Self {
        Self {
            value: UnsafeCell::new(MaybeUninit::uninit()),
            state: OnceState::new(false),
        }
    }

    pub const fn from_value(value: T) -> Self {
        Self {
            value: UnsafeCell::new(MaybeUninit::new(value)),
            state: OnceState::new(true),
        }
    }

    pub fn initialized(&self) -> bool {
        self.state.is_completed()
    }

    pub fn state(&self) -> &OnceState {
        &self.state
    }

    pub fn state_mut(&mut self) -> &mut OnceState {
        &mut self.state
    }

    pub fn get(&self) -> Option<&T> {
        if !self.state.is_completed() {
            return None;
        }
        // SAFETY: The Acquire load observed publication, and only exclusive access can clear it.
        Some(unsafe { (*self.value.get()).assume_init_ref() })
    }

    pub fn get_mut(&mut self) -> Option<&mut T> {
        if !self.state.is_completed_mut() {
            return None;
        }
        // SAFETY: Completion guarantees a stored value and `&mut self` gives exclusive access.
        Some(unsafe { self.value.get_mut().assume_init_mut() })
    }

    pub async fn wait(&self) -> &T {
        if let Some(value) = self.get() {
            return value;
        }

        self.state.wait().await;
        self.get().expect("completed OnceCell must contain a value")
    }

    pub async fn get_or_try_init<E, F>(&self, init: F) -> Result<&T, E>
    where
        F: AsyncFnOnce() -> Result<T, E>,
    {
        if let Some(v) = self.get() {
            return Ok(v);
        }

        let Some(guard) = self.state.acquire_init().await else {
            return Ok(self.get().expect("completed OnceCell must contain a value"));
        };

        let value = init().await?;
        // SAFETY: The guard was acquired from this cell and still owns its empty slot.
        Ok(unsafe { self.set_value(value, guard) })
    }

    pub async fn get_mut_or_try_init<E, F>(&mut self, init: F) -> Result<&mut T, E>
    where
        F: AsyncFnOnce() -> Result<T, E>,
    {
        if self.state.is_completed_mut() {
            // SAFETY: Completion guarantees a stored value and `&mut self` gives exclusive access.
            return Ok(unsafe { self.value.get_mut().assume_init_mut() });
        }

        self.state.reset_mut();
        let value = init().await?;
        Ok(self.set_value_mut(value))
    }

    pub async fn try_insert(&self, value: T) -> Result<&T, (&T, T)> {
        if let Some(existing) = self.get() {
            return Err((existing, value));
        }

        match self.state.acquire_init().await {
            // SAFETY: The guard grants exclusive access to this cell's empty slot.
            Some(guard) => Ok(unsafe { self.set_value(value, guard) }),
            None => Err((
                self.get().expect("completed OnceCell must contain a value"),
                value,
            )),
        }
    }

    pub async fn set(&self, value: T) -> Result<(), T> {
        if self.initialized() {
            return Err(value);
        }

        match self.state.acquire_init().await {
            Some(guard) => {
                // SAFETY: The guard grants exclusive access to this cell's empty slot.
                unsafe { self.set_value(value, guard) };
                Ok(())
            }
            None => {
                debug_assert!(self.initialized());
                Err(value)
            }
        }
    }

    pub fn into_inner(mut self) -> Option<T> {
        self.take()
    }

    pub fn take(&mut self) -> Option<T> {
        let was_completed = self.state.is_completed_mut();
        self.state.reset_mut();
        if !was_completed {
            return None;
        }
        // SAFETY: Completion guarantees an initialized slot, and the reset prevents a second drop.
        Some(unsafe { self.value.get_mut().assume_init_read() })
    }

    /// # Safety
    ///
    /// The cell must be empty and `guard` must come from `self.state.acquire_init()`.
    pub unsafe fn set_value(&self, value: T, guard: InitGuard<'_>) -> &T {
        // SAFETY: `guard` gives exclusive access to the empty slot until completion publishes it.
        unsafe { self.value.get().cast::<T>().write(value) };
        guard.complete();
        // SAFETY: The initialized value stays immutable for the lifetime of this shared borrow.
        unsafe { (*self.value.get()).assume_init_ref() }
    }

    pub fn set_value_mut(&mut self, value: T) -> &mut T {
        let stored = self.value.get_mut().write(value);
        self.state.complete_mut();
        stored
    }
}

impl<T> Drop for OnceCell<T> {
    fn drop(&mut self) {
        if self.state.is_completed_mut() {
            // SAFETY: Only a completed cell still owns an initialized value.
            unsafe { self.value.get_mut().assume_init_drop() };
        }
    }
}
