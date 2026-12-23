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
// semaphore, the cell can be emptied and initialized again, and value storage is delegated to
// Asyncband's own ValueCell shared with LazyCell.
// Upstream source:
// https://github.com/tokio-rs/tokio/blob/3911cb8523f190142f61c64b66881c07c0d3e7be/tokio/src/sync/once_cell.rs

use crate::internal::once_state::InitGuard;
use crate::internal::once_state::OnceState;
use crate::internal::value_cell::ValueCell;

pub struct OnceCell<T> {
    value: ValueCell<T>,
    state: OnceState,
}

impl<T> OnceCell<T> {
    pub const fn new() -> Self {
        Self {
            value: ValueCell::empty(),
            state: OnceState::new(false),
        }
    }

    pub const fn from_value(value: T) -> Self {
        Self {
            value: ValueCell::with_value(value),
            state: OnceState::new(true),
        }
    }

    pub fn initialized(&self) -> bool {
        self.value.is_published()
    }

    pub fn get(&self) -> Option<&T> {
        self.value.get()
    }

    pub fn get_mut(&mut self) -> Option<&mut T> {
        self.value.get_mut()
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
        Ok(self.set_value(value, guard))
    }

    pub async fn get_mut_or_try_init<E, F>(&mut self, init: F) -> Result<&mut T, E>
    where
        F: AsyncFnOnce() -> Result<T, E>,
    {
        // Check the flag before borrowing so the fallback branch can call `set_value_mut`.
        if self.value.has_value_mut() {
            debug_assert!(self.state.is_completed());
            return Ok(self
                .value
                .get_mut()
                .expect("OnceCell initialized value missing"));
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
            Some(guard) => Ok(self.set_value(value, guard)),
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
                self.set_value(value, guard);
                Ok(())
            }
            None => {
                debug_assert!(self.initialized());
                Err(value)
            }
        }
    }

    pub fn into_inner(self) -> Option<T> {
        self.value.into_inner()
    }

    pub fn take(&mut self) -> Option<T> {
        self.state.reset_mut();
        self.value.take()
    }

    fn set_value(&self, value: T, guard: InitGuard<'_>) -> &T {
        // SAFETY: `guard` holds exclusive initialization ownership and no value was published
        // before this attempt began. Publishing before `guard.complete()` ensures woken callers
        // observe the stored value.
        let published = unsafe { self.value.publish(value) };
        guard.complete();
        published
    }

    fn set_value_mut(&mut self, value: T) -> &mut T {
        let stored = self.value.init_mut(value);
        self.state.complete_mut();
        stored
    }
}
