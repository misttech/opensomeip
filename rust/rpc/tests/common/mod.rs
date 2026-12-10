// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! What the C++ cases take from `<future>`: a `std::promise<void>` with its future
//! ([`Signal`]) and `std::async(std::launch::async, ...)` with its future ([`Async`]).

// Each test file uses a part of this.
#![allow(dead_code)]

use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// A `std::promise<void>` and the future every waiter shares.
pub struct Signal {
    set: Mutex<bool>,
    cv: Condvar,
}

impl Signal {
    pub fn new() -> Arc<Self> {
        Arc::new(Self { set: Mutex::new(false), cv: Condvar::new() })
    }

    /// `promise.set_value()`.
    pub fn set_value(&self) {
        *self.set.lock().unwrap() = true;
        self.cv.notify_all();
    }

    /// `future.wait()`.
    pub fn wait(&self) {
        let set = self.set.lock().unwrap();
        let _set = self.cv.wait_while(set, |set| !*set).unwrap();
    }

    /// `future.wait_for(timeout) == std::future_status::ready`.
    pub fn wait_for(&self, timeout: Duration) -> bool {
        let set = self.set.lock().unwrap();
        *self.cv.wait_timeout_while(set, timeout, |set| !*set).unwrap().0
    }
}

/// The future of a `std::async(std::launch::async, ...)`.
pub struct Async<T> {
    result: Receiver<T>,
    value: Option<T>,
    taken: bool,
    thread: Option<JoinHandle<()>>,
}

/// `std::async(std::launch::async, f)`.
pub fn spawn_async<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Async<T> {
    let (sender, result) = channel();
    let thread = thread::spawn(move || {
        let _ = sender.send(f());
    });
    Async { result, value: None, taken: false, thread: Some(thread) }
}

impl<T> Async<T> {
    /// `future.wait_for(timeout) == std::future_status::ready`.
    pub fn wait_for(&mut self, timeout: Duration) -> bool {
        if self.value.is_none() && !self.taken {
            self.value = self.result.recv_timeout(timeout).ok();
        }
        self.value.is_some()
    }

    /// `future.get()`.
    pub fn get(&mut self) -> T {
        let value = self.value.take().or_else(|| self.result.recv().ok());
        self.taken = true;
        value.expect("the asynchronous call did not return a value")
    }

    /// `future.valid()`.
    pub fn valid(&self) -> bool {
        !self.taken
    }
}

impl<T> Drop for Async<T> {
    /// The future of a `std::async` waits for its thread. A case that already failed does
    /// not, so that it reports the failure instead of waiting for a thread it left blocked.
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take()
            && !thread::panicking()
        {
            let _ = thread.join();
        }
    }
}
