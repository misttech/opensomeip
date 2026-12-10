// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/zephyr/thread_impl.h, Copyright (c) 2025 Vinicius Tadeu
// Zein.

//! Zephyr threading backend, ported from `platform/zephyr/thread_impl.h`.
//!
//! The kernel objects are in the C shim, since their sizes depend on the kernel's
//! configuration. A `Mutex` or `ConditionVariable` can be made in a constant, so its
//! kernel object is made the first time it is used.

use alloc::boxed::Box;
use core::ffi::c_void;
use core::sync::atomic::{AtomicPtr, Ordering};
use core::time::Duration;

unsafe extern "C" {
    fn cpp_someip_free(ptr: *mut c_void);
    fn cpp_someip_mutex_new() -> *mut c_void;
    fn cpp_someip_mutex_lock(mutex: *mut c_void);
    fn cpp_someip_mutex_unlock(mutex: *mut c_void);
    fn cpp_someip_mutex_try_lock(mutex: *mut c_void) -> bool;
    fn cpp_someip_condvar_new() -> *mut c_void;
    fn cpp_someip_condvar_signal(condvar: *mut c_void);
    fn cpp_someip_condvar_broadcast(condvar: *mut c_void);
    fn cpp_someip_condvar_wait(condvar: *mut c_void, mutex: *mut c_void);
    fn cpp_someip_thread_create(
        entry: unsafe extern "C" fn(*mut c_void),
        arg: *mut c_void,
    ) -> *mut c_void;
    fn cpp_someip_thread_join(thread: *mut c_void);
    fn cpp_someip_thread_abort(thread: *mut c_void);
    fn cpp_someip_thread_is_current(thread: *mut c_void) -> bool;
    fn cpp_someip_current_thread() -> usize;
    fn cpp_someip_msleep(milliseconds: i32);
    fn rust_panic_wrap() -> !;
}

/// A kernel object the shim allocates, made at its first use.
#[derive(Debug)]
struct Lazy {
    object: AtomicPtr<c_void>,
    new: unsafe extern "C" fn() -> *mut c_void,
}

impl Lazy {
    const fn new(new: unsafe extern "C" fn() -> *mut c_void) -> Self {
        Self { object: AtomicPtr::new(core::ptr::null_mut()), new }
    }

    fn get(&self) -> *mut c_void {
        let object = self.object.load(Ordering::Acquire);
        if !object.is_null() {
            return object;
        }
        // SAFETY: the shim's constructor takes nothing.
        let made = unsafe { (self.new)() };
        if made.is_null() {
            // SAFETY: the application's panic entry, which does not return. Without the
            // kernel object there is no lock to give.
            unsafe { rust_panic_wrap() }
        }
        let installed = self.object.compare_exchange(
            core::ptr::null_mut(),
            made,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        match installed {
            Ok(_) => made,
            Err(first) => {
                // Another thread made it first.
                // SAFETY: `made` came from the shim's allocator and nothing else has it.
                unsafe { cpp_someip_free(made) };
                first
            }
        }
    }
}

impl Drop for Lazy {
    fn drop(&mut self) {
        let object = *self.object.get_mut();
        if !object.is_null() {
            // SAFETY: the object came from the shim's allocator, and dropping the owner
            // means no thread uses it.
            unsafe { cpp_someip_free(object) };
        }
    }
}

/// Implements REQ_PLATFORM_ZEPHYR_001, REQ_PAL_MUTEX_LOCK, REQ_PAL_MUTEX_UNLOCK,
/// REQ_PAL_MUTEX_TRYLOCK, REQ_PAL_MUTEX_NONCOPY, REQ_PAL_MUTEX_UNLOCK_E01.
#[derive(Debug)]
pub struct Mutex {
    m: Lazy,
}

impl Default for Mutex {
    fn default() -> Self {
        Self::new()
    }
}

impl Mutex {
    /// An unlocked mutex.
    pub const fn new() -> Self {
        Self { m: Lazy::new(cpp_someip_mutex_new) }
    }

    /// Implements REQ_PAL_MUTEX_LOCK.
    pub fn lock(&self) {
        // SAFETY: `get` gives a live k_mutex.
        unsafe { cpp_someip_mutex_lock(self.m.get()) }
    }

    /// Implements REQ_PAL_MUTEX_UNLOCK, REQ_PAL_MUTEX_UNLOCK_E01.
    pub fn unlock(&self) {
        // SAFETY: `get` gives a live k_mutex.
        unsafe { cpp_someip_mutex_unlock(self.m.get()) }
    }

    /// Implements REQ_PAL_MUTEX_TRYLOCK.
    pub fn try_lock(&self) -> bool {
        // SAFETY: `get` gives a live k_mutex.
        unsafe { cpp_someip_mutex_try_lock(self.m.get()) }
    }
}

/// Opaque identity of a thread, usable for per-thread reentrancy checks: the kernel's
/// thread id.
pub type ThreadId = usize;

/// Implements REQ_PAL_CV_WAIT, REQ_PAL_CV_WAIT_PRED, REQ_PAL_CV_NOTIFY_ONE,
/// REQ_PAL_CV_NOTIFY_ALL, REQ_PAL_CV_OWNERSHIP.
#[derive(Debug)]
pub struct ConditionVariable {
    cv: Lazy,
}

impl Default for ConditionVariable {
    fn default() -> Self {
        Self::new()
    }
}

impl ConditionVariable {
    /// A condition variable nothing waits on.
    pub const fn new() -> Self {
        Self { cv: Lazy::new(cpp_someip_condvar_new) }
    }

    /// Implements REQ_PAL_CV_NOTIFY_ONE.
    pub fn notify_one(&self) {
        // SAFETY: `get` gives a live k_condvar.
        unsafe { cpp_someip_condvar_signal(self.cv.get()) }
    }

    /// Implements REQ_PAL_CV_NOTIFY_ALL.
    pub fn notify_all(&self) {
        // SAFETY: `get` gives a live k_condvar.
        unsafe { cpp_someip_condvar_broadcast(self.cv.get()) }
    }

    /// Implements REQ_PAL_CV_WAIT, REQ_PAL_CV_OWNERSHIP.
    pub fn wait(&self, mutex: &Mutex) {
        // SAFETY: `get` gives a live k_condvar and a live k_mutex, which the caller
        // holds.
        unsafe { cpp_someip_condvar_wait(self.cv.get(), mutex.m.get()) }
    }

    /// Implements REQ_PAL_CV_WAIT_PRED, REQ_PAL_CV_OWNERSHIP.
    pub fn wait_pred(&self, mutex: &Mutex, mut pred: impl FnMut() -> bool) {
        while !pred() {
            self.wait(mutex);
        }
    }
}

type Body = Box<dyn FnOnce() + Send + 'static>;

/// Runs the body a thread was started with.
unsafe extern "C" fn trampoline(arg: *mut c_void) {
    // SAFETY: `arg` is the `Box<Body>` that `spawn` made raw for this thread alone.
    let body = unsafe { Box::from_raw(arg.cast::<Body>()) };
    body();
}

/// Implements REQ_PAL_THREAD_CREATE, REQ_PAL_THREAD_JOINABLE, REQ_PAL_THREAD_JOIN,
/// REQ_PAL_THREAD_NONCOPY, REQ_PAL_THREAD_CREATE_E01, REQ_PAL_THREAD_DTOR_E01.
#[derive(Debug)]
pub struct Thread {
    /// The shim's thread, while it is joinable.
    thread: *mut c_void,
    started: bool,
}

// SAFETY: the pointer names a kernel thread the shim owns; the kernel's calls on it may
// come from any thread.
unsafe impl Send for Thread {}

impl Default for Thread {
    fn default() -> Self {
        Self::new()
    }
}

impl Thread {
    /// No thread.
    pub const fn new() -> Self {
        Self { thread: core::ptr::null_mut(), started: false }
    }

    /// Starts a thread running `body`, with the stack size
    /// `CONFIG_SOMEIP_THREAD_STACK_SIZE` and the priority `K_PRIO_PREEMPT(7)`. If the
    /// thread cannot be made, the result is not joinable and not started.
    ///
    /// Implements REQ_PAL_THREAD_CREATE, REQ_PAL_THREAD_CREATE_E01.
    pub fn spawn(body: impl FnOnce() + Send + 'static) -> Self {
        let body: Box<Body> = Box::new(Box::new(body));
        let arg = Box::into_raw(body).cast::<c_void>();
        // SAFETY: `trampoline` takes back the box `arg` points to.
        let thread = unsafe { cpp_someip_thread_create(trampoline, arg) };
        if thread.is_null() {
            // SAFETY: no thread took `arg`, so it is still this function's box.
            drop(unsafe { Box::from_raw(arg.cast::<Body>()) });
            return Self::new();
        }
        Self { thread, started: true }
    }

    /// Implements REQ_PAL_THREAD_JOINABLE.
    pub fn joinable(&self) -> bool {
        !self.thread.is_null()
    }

    /// Returns true if the thread was successfully created and started.
    pub fn started(&self) -> bool {
        self.started
    }

    /// Waits for the thread to end. A thread does not join itself.
    ///
    /// Implements REQ_PAL_THREAD_JOIN.
    pub fn join(&mut self) {
        // SAFETY: `thread` is a live thread of the shim's while it is not null.
        if self.joinable() && !unsafe { cpp_someip_thread_is_current(self.thread) } {
            let thread = core::mem::replace(&mut self.thread, core::ptr::null_mut());
            // SAFETY: as above; the shim frees it, and the handle is cleared.
            unsafe { cpp_someip_thread_join(thread) };
        }
    }
}

impl Drop for Thread {
    /// Implements REQ_PAL_THREAD_DTOR_E01.
    fn drop(&mut self) {
        if self.joinable() {
            // SAFETY: `thread` is a live thread of the shim's; the shim frees it.
            unsafe { cpp_someip_thread_abort(self.thread) };
        }
    }
}

/// Implements REQ_PAL_SLEEP_DURATION, REQ_PAL_SLEEP_ZERO.
pub fn sleep_for(duration: Duration) {
    let mut ms = duration.as_millis();
    while ms > 0 {
        let chunk = ms.min(i32::MAX as u128) as i32;
        // SAFETY: plain scalar call.
        unsafe { cpp_someip_msleep(chunk) };
        ms -= chunk as u128;
    }
}

/// Identity of the calling thread.
///
/// Implements REQ_PAL_THREAD_ID.
pub fn get_id() -> ThreadId {
    // SAFETY: the shim function takes nothing.
    unsafe { cpp_someip_current_thread() }
}
