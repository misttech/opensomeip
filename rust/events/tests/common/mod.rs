// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// CallbackReleaseGuard is ported from tests/callback_release_guard.h, Copyright (c) 2025
// Vinicius Tadeu Zein.

//! What the C++ cases take from `<future>`: a `std::promise<void>` with its future
//! ([`Signal`]) and `std::async(std::launch::async, ...)` with its future ([`Async`]);
//! and what a callback captures by reference: a counter and a value.

// Each test file uses a part of this.
#![allow(dead_code)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use opensomeip_events::{EventNotification, EventNotificationCallback};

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
    thread: Option<JoinHandle<()>>,
}

/// `std::async(std::launch::async, f)`.
pub fn spawn_async<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Async<T> {
    let (sender, result) = channel();
    let thread = thread::spawn(move || {
        let _ = sender.send(f());
    });
    Async { result, value: None, thread: Some(thread) }
}

impl<T> Async<T> {
    /// `future.wait_for(timeout) == std::future_status::ready`.
    pub fn wait_for(&mut self, timeout: Duration) -> bool {
        if self.value.is_none() {
            self.value = self.result.recv_timeout(timeout).ok();
        }
        self.value.is_some()
    }

    /// `future.get()`.
    pub fn get(&mut self) -> T {
        let value = self.value.take().or_else(|| self.result.recv().ok());
        value.expect("the asynchronous call did not return a value")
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

/// The C++ `test::CallbackReleaseGuard`. Declare after all async futures so failure-path
/// unwinding releases callbacks before joining.
pub struct CallbackReleaseGuard {
    release: Arc<Signal>,
    released: bool,
}

impl CallbackReleaseGuard {
    pub fn new(release: &Arc<Signal>) -> Self {
        Self { release: release.clone(), released: false }
    }

    pub fn release(&mut self) {
        if !self.released {
            self.release.set_value();
            self.released = true;
        }
    }
}

impl Drop for CallbackReleaseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/// An `unsigned` a callback captures by reference.
#[derive(Clone, Default)]
pub struct Counter(Arc<AtomicU32>);

impl Counter {
    pub fn new() -> Self {
        Self::default()
    }

    /// `++counter`.
    pub fn increment(&self) {
        self.add(1);
    }

    /// `counter += amount`.
    pub fn add(&self, amount: u32) {
        self.0.fetch_add(amount, Ordering::SeqCst);
    }

    pub fn get(&self) -> u32 {
        self.0.load(Ordering::SeqCst)
    }
}

/// A value a callback captures by reference.
#[derive(Clone)]
pub struct Shared<T>(Arc<Mutex<T>>);

impl<T: Clone> Shared<T> {
    pub fn new(value: T) -> Self {
        Self(Arc::new(Mutex::new(value)))
    }

    pub fn set(&self, value: T) {
        *self.0.lock().unwrap() = value;
    }

    pub fn get(&self) -> T {
        self.0.lock().unwrap().clone()
    }
}

/// A notification or field callback from a closure, as the C++ passes a lambda.
pub fn notify(
    callback: impl Fn(&EventNotification) + Send + Sync + 'static,
) -> Option<EventNotificationCallback> {
    Some(Arc::new(callback))
}

/// The C++ `[](const EventNotification&) {}`.
pub fn ignore() -> Option<EventNotificationCallback> {
    notify(|_| {})
}
