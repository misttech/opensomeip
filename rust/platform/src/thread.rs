// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/thread.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Portable threading primitives, ported from `platform/thread.h`.
//!
//! [`Mutex`], [`ConditionVariable`], [`Thread`] and [`this_thread`] come from the
//! backend. [`ScopedLock`] is shared, as in the C++. [`Locked`] is new here: the C++
//! keeps a `Mutex` beside the fields it guards, which Rust cannot check, so the rest of
//! the port keeps those fields inside a `Locked` instead.

use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::ops::{Deref, DerefMut};

pub use crate::backend::thread::{ConditionVariable, Mutex, Thread, ThreadId};

/// What a thread does to itself.
pub mod this_thread {
    pub use crate::backend::thread::{get_id, sleep_for};
}

/// Holds a [`Mutex`] for as long as it lives.
///
/// Implements REQ_PLATFORM_ARCH_001, REQ_PAL_LOCK_ACQUIRE, REQ_PAL_LOCK_RELEASE,
/// REQ_PAL_LOCK_NONCOPY.
#[derive(Debug)]
pub struct ScopedLock<'a> {
    mutex: &'a Mutex,
    // An RTOS mutex is released by the thread that took it, so the lock stays there.
    not_send: PhantomData<*mut ()>,
}

impl<'a> ScopedLock<'a> {
    /// Takes `mutex`. Implements REQ_PAL_LOCK_ACQUIRE.
    pub fn new(mutex: &'a Mutex) -> Self {
        mutex.lock();
        Self { mutex, not_send: PhantomData }
    }
}

impl Drop for ScopedLock<'_> {
    /// Implements REQ_PAL_LOCK_RELEASE.
    fn drop(&mut self) {
        self.mutex.unlock();
    }
}

/// A value and the [`Mutex`] that guards it: the value is reached only through
/// [`lock`](Self::lock).
#[derive(Debug, Default)]
pub struct Locked<T> {
    mutex: Mutex,
    value: UnsafeCell<T>,
}

// SAFETY: the value is reached only while `mutex` is held, by one thread at a time, so
// sharing a `Locked` shares the value no more than sending it from thread to thread.
unsafe impl<T: Send> Sync for Locked<T> {}

impl<T> Locked<T> {
    /// Guards `value`.
    pub const fn new(value: T) -> Self {
        Self { mutex: Mutex::new(), value: UnsafeCell::new(value) }
    }

    /// Takes the lock, and gives the value for as long as the result lives.
    pub fn lock(&self) -> LockedGuard<'_, T> {
        LockedGuard { owner: self, _lock: ScopedLock::new(&self.mutex) }
    }
}

/// The value of a [`Locked`], held locked.
#[derive(Debug)]
pub struct LockedGuard<'a, T> {
    owner: &'a Locked<T>,
    _lock: ScopedLock<'a>,
}

impl<T> LockedGuard<'_, T> {
    /// Gives up the lock, waits for a notification on `cv`, and takes the lock again.
    pub fn wait(&mut self, cv: &ConditionVariable) {
        cv.wait(&self.owner.mutex);
    }

    /// Waits on `cv`, as [`wait`](Self::wait) does, until `pred` holds for the value.
    pub fn wait_pred(&mut self, cv: &ConditionVariable, mut pred: impl FnMut(&mut T) -> bool) {
        while !pred(self) {
            self.wait(cv);
        }
    }
}

impl<T> Deref for LockedGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: this guard holds the mutex, so no other reference to the value exists.
        unsafe { &*self.owner.value.get() }
    }
}

impl<T> DerefMut for LockedGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: this guard holds the mutex and is borrowed mutably, so this is the
        // only reference to the value.
        unsafe { &mut *self.owner.value.get() }
    }
}

// tests/test_platform_threading.cpp. Its MemoryTest and NetTest cases come with the
// modules they test. ConditionVariableTest.PredicateExceptionPreservesMutexOwnership has
// no counterpart: a predicate here cannot throw, and a panic ends the program.
#[cfg(test)]
mod tests {
    use super::*;
    use core::sync::atomic::{AtomicBool, AtomicI32, Ordering};
    use core::time::Duration;
    use std::sync::Arc;
    use std::time::Instant;
    use std::vec::Vec;

    /// Whether another thread can take `m` now. The probe releases what it takes.
    fn another_thread_can_lock(m: &Arc<Mutex>) -> bool {
        let m = Arc::clone(m);
        std::thread::spawn(move || {
            let acquired = m.try_lock();
            if acquired {
                m.unlock();
            }
            acquired
        })
        .join()
        .unwrap()
    }

    struct Shared {
        m: Mutex,
        cv: ConditionVariable,
        flag: AtomicBool,
        permits: AtomicI32,
        woken: AtomicI32,
        ready_count: AtomicI32,
    }

    fn shared() -> Arc<Shared> {
        Arc::new(Shared {
            m: Mutex::new(),
            cv: ConditionVariable::new(),
            flag: AtomicBool::new(false),
            permits: AtomicI32::new(0),
            woken: AtomicI32::new(0),
            ready_count: AtomicI32::new(0),
        })
    }

    /// Sets the flag under the mutex after 20 ms, then notifies one waiter.
    fn notify_later(s: &Arc<Shared>) -> std::thread::JoinHandle<()> {
        let s = Arc::clone(s);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            s.m.lock();
            s.flag.store(true, Ordering::SeqCst);
            s.m.unlock();
            s.cv.notify_one();
        })
    }

    /// TC_PAL_CV_001: after `wait`, the caller holds the mutex.
    #[test]
    fn caller_retains_mutex_ownership_after_wait() {
        let m = Arc::new(Mutex::new());
        let cv = Arc::new(ConditionVariable::new());
        let notified = Arc::new(AtomicBool::new(false));
        let notifier = {
            let (m, cv, notified) = (Arc::clone(&m), Arc::clone(&cv), Arc::clone(&notified));
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(20));
                m.lock();
                notified.store(true, Ordering::SeqCst);
                m.unlock();
                cv.notify_one();
            })
        };

        m.lock();
        while !notified.load(Ordering::SeqCst) {
            cv.wait(&m);
        }
        assert!(notified.load(Ordering::SeqCst), "wait must not return until the flag is set");
        let other_locked = another_thread_can_lock(&m);
        assert!(!other_locked, "mutex must still be held by the caller after wait() returns");
        m.unlock();
        notifier.join().unwrap();
    }

    /// TC_PAL_CV_002: after `wait` with a predicate, the caller holds the mutex.
    #[test]
    fn caller_retains_mutex_ownership_after_wait_with_predicate() {
        let m = Arc::new(Mutex::new());
        let cv = Arc::new(ConditionVariable::new());
        let ready = Arc::new(AtomicBool::new(false));
        let producer = {
            let (m, cv, ready) = (Arc::clone(&m), Arc::clone(&cv), Arc::clone(&ready));
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(20));
                m.lock();
                ready.store(true, Ordering::SeqCst);
                m.unlock();
                cv.notify_one();
            })
        };

        m.lock();
        cv.wait_pred(&m, || ready.load(Ordering::SeqCst));
        let other_locked = another_thread_can_lock(&m);
        assert!(!other_locked, "mutex must still be held by the caller after wait(pred) returns");
        m.unlock();
        producer.join().unwrap();
    }

    #[test]
    fn notify_one_wakes_exactly_one_waiter() {
        const WAITERS: i32 = 4;
        let s = shared();
        let waiters: Vec<_> = (0..WAITERS)
            .map(|_| {
                let s = Arc::clone(&s);
                std::thread::spawn(move || {
                    s.m.lock();
                    s.ready_count.fetch_add(1, Ordering::Release);
                    s.cv.wait_pred(&s.m, || s.permits.load(Ordering::SeqCst) > 0);
                    s.permits.fetch_sub(1, Ordering::SeqCst);
                    s.woken.fetch_add(1, Ordering::SeqCst);
                    s.m.unlock();
                })
            })
            .collect();
        while s.ready_count.load(Ordering::Acquire) < WAITERS {
            std::thread::yield_now();
        }

        s.m.lock();
        s.permits.store(1, Ordering::SeqCst);
        s.m.unlock();
        s.cv.notify_one();

        let deadline = Instant::now() + Duration::from_secs(2);
        while s.woken.load(Ordering::SeqCst) < 1 && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(s.woken.load(Ordering::SeqCst), 1, "notify_one must wake exactly one waiter");

        s.m.lock();
        s.permits.store(WAITERS, Ordering::SeqCst);
        s.m.unlock();
        s.cv.notify_all();
        for t in waiters {
            t.join().unwrap();
        }
        assert_eq!(s.woken.load(Ordering::SeqCst), WAITERS);
    }

    #[test]
    fn notify_all_wakes_all_waiters() {
        const WAITERS: i32 = 4;
        let s = shared();
        let waiters: Vec<_> = (0..WAITERS)
            .map(|_| {
                let s = Arc::clone(&s);
                std::thread::spawn(move || {
                    s.m.lock();
                    s.ready_count.fetch_add(1, Ordering::Release);
                    s.cv.wait_pred(&s.m, || s.flag.load(Ordering::SeqCst));
                    s.woken.fetch_add(1, Ordering::SeqCst);
                    s.m.unlock();
                })
            })
            .collect();
        while s.ready_count.load(Ordering::Acquire) < WAITERS {
            std::thread::yield_now();
        }

        s.m.lock();
        s.flag.store(true, Ordering::SeqCst);
        s.m.unlock();
        s.cv.notify_all();
        for t in waiters {
            t.join().unwrap();
        }
        assert_eq!(s.woken.load(Ordering::SeqCst), WAITERS, "notify_all must wake all waiters");
    }

    /// The call sites the Zephyr backend must also serve: `wait(m, pred)` with the
    /// caller's mutex, and `notify_one` after the mutex is released.
    #[test]
    fn zephyr_api_contract_compilable() {
        let s = shared();
        let t = notify_later(&s);
        s.m.lock();
        s.cv.wait_pred(&s.m, || s.flag.load(Ordering::SeqCst));
        s.m.unlock();
        t.join().unwrap();
        assert!(s.flag.load(Ordering::SeqCst));
    }

    /// TC_PAL_MUTEX_001: REQ_PAL_MUTEX_LOCK, REQ_PAL_MUTEX_UNLOCK, REQ_PAL_MUTEX_TRYLOCK.
    #[test]
    fn lock_unlock_try_lock() {
        let m = Arc::new(Mutex::new());
        m.lock();
        assert!(!another_thread_can_lock(&m), "try_lock must fail while mutex is held");
        m.unlock();
        assert!(another_thread_can_lock(&m), "try_lock must succeed after unlock");
    }

    #[test]
    fn double_unlock_no_crash() {
        let m = Mutex::new();
        m.lock();
        m.unlock();
        m.unlock();
        assert!(m.try_lock(), "the mutex is free after it is released");
    }

    /// TC_PAL_LOCK_001: REQ_PAL_LOCK_ACQUIRE, REQ_PAL_LOCK_RELEASE.
    #[test]
    fn raii_lock_unlock() {
        let m = Arc::new(Mutex::new());
        {
            let _guard = ScopedLock::new(&m);
            assert!(!another_thread_can_lock(&m), "Mutex must be held inside ScopedLock scope");
        }
        assert!(another_thread_can_lock(&m), "Mutex must be released after ScopedLock destructor");
    }

    /// TC_PAL_THREAD_001: REQ_PAL_THREAD_CREATE, REQ_PAL_THREAD_JOINABLE,
    /// REQ_PAL_THREAD_JOIN.
    #[test]
    fn run_and_join() {
        let ran = Arc::new(AtomicBool::new(false));
        let mut t = {
            let ran = Arc::clone(&ran);
            Thread::spawn(move || ran.store(true, Ordering::SeqCst))
        };
        assert!(t.started());
        assert!(t.joinable());
        t.join();
        assert!(!t.joinable());
        assert!(ran.load(Ordering::SeqCst), "Thread body must have executed");
    }

    #[test]
    fn thread_with_arguments() {
        let result = Arc::new(AtomicI32::new(0));
        let (a, b) = (40, 2);
        let mut t = {
            let result = Arc::clone(&result);
            Thread::spawn(move || result.store(a + b, Ordering::SeqCst))
        };
        t.join();
        assert_eq!(result.load(Ordering::SeqCst), 42);
    }

    #[test]
    fn double_join_is_safe() {
        let ran = Arc::new(AtomicBool::new(false));
        let mut t = {
            let ran = Arc::clone(&ran);
            Thread::spawn(move || ran.store(true, Ordering::SeqCst))
        };
        t.join();
        assert!(!t.joinable());
        t.join();
        assert!(!t.joinable());
        assert!(ran.load(Ordering::SeqCst));
    }

    #[test]
    fn a_thread_that_was_never_started_is_not_joinable() {
        let mut t = Thread::new();
        assert!(!t.started());
        assert!(!t.joinable());
        t.join();
    }

    /// TC_PAL_SLEEP_001: REQ_PAL_SLEEP_DURATION.
    #[test]
    fn timing_bounds() {
        let t0 = Instant::now();
        this_thread::sleep_for(Duration::from_millis(50));
        let elapsed_ms = t0.elapsed().as_millis();
        assert!(elapsed_ms >= 40, "sleep_for must block for at least ~50ms");
        assert!(elapsed_ms <= 500, "sleep_for should not block excessively");
    }

    /// TC_PAL_SLEEP_002: REQ_PAL_SLEEP_ZERO.
    #[test]
    fn zero_duration() {
        let t0 = Instant::now();
        this_thread::sleep_for(Duration::from_millis(0));
        assert!(
            t0.elapsed().as_millis() <= 50,
            "Zero-duration sleep should return almost immediately"
        );
    }

    #[test]
    fn get_id_tells_threads_apart() {
        let here = this_thread::get_id();
        assert_eq!(here, this_thread::get_id());
        let there = std::thread::spawn(this_thread::get_id).join().unwrap();
        assert_ne!(here, there);
    }

    #[test]
    fn locked_guards_its_value_and_waits_on_it() {
        let state = Arc::new((Locked::new(0_u32), ConditionVariable::new()));
        let producer = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                for _ in 0..1000 {
                    *state.0.lock() += 1;
                }
                state.1.notify_all();
            })
        };
        for _ in 0..1000 {
            *state.0.lock() += 1;
        }
        let mut value = state.0.lock();
        value.wait_pred(&state.1, |v| *v == 2000);
        assert_eq!(*value, 2000);
        drop(value);
        producer.join().unwrap();
    }
}
