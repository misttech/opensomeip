// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/posix/thread_impl.h and
// include/platform/host/host_condition_variable.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! POSIX/Host threading backend, ported from `platform/posix/thread_impl.h` and
//! `platform/host/host_condition_variable.h`.

use core::time::Duration;
use std::sync::{Condvar, Mutex as StdMutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

/// Takes a standard-library lock. The build aborts on panic, so a lock is never left
/// poisoned by a thread that went on running.
fn locked<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A lock with `lock` and `unlock` as separate calls, as the C++ `Mutex` has them.
///
/// The C++ backend is `std::mutex`. The standard library's lock here hands out a guard
/// instead, so this one is a flag under such a lock: any thread may release it, and
/// releasing it twice does nothing.
///
/// Implements REQ_PLATFORM_POSIX_001, REQ_PAL_MUTEX_LOCK, REQ_PAL_MUTEX_UNLOCK,
/// REQ_PAL_MUTEX_TRYLOCK, REQ_PAL_MUTEX_NONCOPY.
#[derive(Debug, Default)]
pub struct Mutex {
    held: StdMutex<bool>,
    released: Condvar,
}

impl Mutex {
    /// A lock nobody holds.
    pub const fn new() -> Self {
        Self { held: StdMutex::new(false), released: Condvar::new() }
    }

    /// Waits until the lock is free, and takes it.
    pub fn lock(&self) {
        let mut held = locked(&self.held);
        while *held {
            held = self.released.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        *held = true;
    }

    /// Releases the lock.
    pub fn unlock(&self) {
        *locked(&self.held) = false;
        self.released.notify_one();
    }

    /// Takes the lock if it is free, and says whether it did.
    pub fn try_lock(&self) -> bool {
        let mut held = locked(&self.held);
        !core::mem::replace(&mut *held, true)
    }
}

/// Opaque identity of a thread, usable for per-thread reentrancy checks.
pub type ThreadId = std::thread::ThreadId;

/// Host ConditionVariable backend.
///
/// A waiter gives up the caller's [`Mutex`] while it waits and holds it again when
/// `wait` returns. Each notification moves a counter on; a waiter sleeps until the
/// counter has moved since it began to wait, so a notification sent between the release
/// of the mutex and the sleep is not lost.
///
/// Implements REQ_PAL_CV_WAIT, REQ_PAL_CV_WAIT_PRED, REQ_PAL_CV_NOTIFY_ONE,
/// REQ_PAL_CV_NOTIFY_ALL, REQ_PAL_CV_OWNERSHIP.
#[derive(Debug, Default)]
pub struct ConditionVariable {
    notifications: StdMutex<u64>,
    notified: Condvar,
}

impl ConditionVariable {
    /// A condition variable nobody waits on.
    pub const fn new() -> Self {
        Self { notifications: StdMutex::new(0), notified: Condvar::new() }
    }

    /// Wakes one waiter. Implements REQ_PAL_CV_NOTIFY_ONE.
    pub fn notify_one(&self) {
        let mut notifications = locked(&self.notifications);
        *notifications = notifications.wrapping_add(1);
        self.notified.notify_one();
    }

    /// Wakes every waiter. Implements REQ_PAL_CV_NOTIFY_ALL.
    pub fn notify_all(&self) {
        let mut notifications = locked(&self.notifications);
        *notifications = notifications.wrapping_add(1);
        self.notified.notify_all();
    }

    /// Releases `mutex`, which the caller holds, waits for a notification, and takes
    /// `mutex` again. It may return without one, as the C++ `wait` may.
    ///
    /// Implements REQ_PAL_CV_WAIT, REQ_PAL_CV_OWNERSHIP.
    pub fn wait(&self, mutex: &Mutex) {
        let mut notifications = locked(&self.notifications);
        let seen = *notifications;
        mutex.unlock();
        while *notifications == seen {
            notifications =
                self.notified.wait(notifications).unwrap_or_else(PoisonError::into_inner);
        }
        drop(notifications);
        mutex.lock();
    }

    /// Waits, as [`wait`](Self::wait) does, until `pred` holds. `pred` runs with
    /// `mutex` held.
    ///
    /// Implements REQ_PAL_CV_WAIT_PRED, REQ_PAL_CV_OWNERSHIP.
    pub fn wait_pred(&self, mutex: &Mutex, mut pred: impl FnMut() -> bool) {
        while !pred() {
            self.wait(mutex);
        }
    }
}

/// A thread of the stack.
///
/// Implements REQ_PAL_THREAD_CREATE, REQ_PAL_THREAD_JOINABLE, REQ_PAL_THREAD_JOIN,
/// REQ_PAL_THREAD_NONCOPY, REQ_PAL_THREAD_CREATE_E01, REQ_PAL_THREAD_DTOR_E01.
#[derive(Debug, Default)]
pub struct Thread {
    handle: Option<JoinHandle<()>>,
    started: bool,
}

impl Thread {
    /// No thread: not joinable and not started, as the C++ default constructor leaves
    /// it.
    pub const fn new() -> Self {
        Self { handle: None, started: false }
    }

    /// Starts a thread running `body`. If the system refuses one, the result is not
    /// joinable and [`started`](Self::started) is false, which callers check.
    ///
    /// The C++ constructor also takes the function's arguments; a closure captures
    /// them here.
    ///
    /// Implements REQ_PAL_THREAD_CREATE, REQ_PAL_THREAD_CREATE_E01.
    pub fn spawn(body: impl FnOnce() + Send + 'static) -> Self {
        match std::thread::Builder::new().spawn(body) {
            Ok(handle) => Self { handle: Some(handle), started: true },
            Err(_) => Self::new(),
        }
    }

    /// Whether there is a thread to join. Implements REQ_PAL_THREAD_JOINABLE.
    pub fn joinable(&self) -> bool {
        self.handle.is_some()
    }

    /// Returns true if the thread was successfully created and started.
    pub fn started(&self) -> bool {
        self.started
    }

    /// Waits for the thread to end. Does nothing if there is none, if it was joined
    /// already, or if the thread calls it on itself.
    ///
    /// Implements REQ_PAL_THREAD_JOIN.
    pub fn join(&mut self) {
        if self.handle.as_ref().is_some_and(|h| h.thread().id() != std::thread::current().id())
            && let Some(handle) = self.handle.take()
        {
            // The build aborts on panic, so a thread that ended has returned.
            let _ = handle.join();
        }
    }
}

impl Drop for Thread {
    /// Callers must explicitly join() before destruction. A joinable thread at
    /// destruction is a fatal programming error: the C++ calls `std::terminate`.
    ///
    /// Implements REQ_PAL_THREAD_DTOR_E01.
    fn drop(&mut self) {
        if self.joinable() {
            std::process::abort();
        }
    }
}

/// Blocks the calling thread for `duration`. Implements REQ_PAL_SLEEP_DURATION,
/// REQ_PAL_SLEEP_ZERO.
pub fn sleep_for(duration: Duration) {
    std::thread::sleep(duration);
}

/// Identity of the calling thread. Implements REQ_PAL_THREAD_ID.
pub fn get_id() -> ThreadId {
    std::thread::current().id()
}
