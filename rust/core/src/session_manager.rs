// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/core/session_manager.h and src/core/session_manager.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The session manager, ported from `core/session_manager.h` and
//! `src/core/session_manager.cpp`.

use alloc::collections::BTreeMap;
use core::time::Duration;

use opensomeip_platform::thread::Locked;
use opensomeip_platform::time::{Instant, steady_now};

/// Session state enumeration.
#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SessionState {
    /// In use.
    ACTIVE,
    /// Not in use.
    INACTIVE,
    /// Left idle for longer than the timeout.
    EXPIRED,
    /// Failed.
    ERROR,
}

/// Session information.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    /// The session's ID.
    pub session_id: u16,
    /// The client the session belongs to.
    pub client_id: u16,
    /// When the session was last used.
    pub last_activity: Instant,
    /// The session's state.
    pub state: SessionState,
}

impl Default for Session {
    fn default() -> Self {
        Self::new(0, 0)
    }
}

impl Session {
    /// An active session of `client_id`, last used now.
    pub fn new(session_id: u16, client_id: u16) -> Self {
        Self { session_id, client_id, last_activity: steady_now(), state: SessionState::ACTIVE }
    }

    /// Marks the session as used now.
    pub fn update_activity(&mut self) {
        self.last_activity = steady_now();
    }

    /// Whether the session was last used `timeout` ago or longer.
    pub fn is_expired(&self, timeout: Duration) -> bool {
        steady_now().duration_since(self.last_activity) >= timeout
    }
}

/// What the manager's mutex guards.
#[derive(Debug)]
struct Sessions {
    // The C++ table is an unordered map; nothing depends on its order.
    table: BTreeMap<u16, Session>,
    next_session_id: u16,
}

impl Sessions {
    /// Get the next available session ID: the next unused one in 1..65535, or 0 when
    /// every usable ID is taken. Does not spin if the ID space is full.
    fn get_next_session_id(&mut self) -> u16 {
        // Session id 0 is reserved. Usable ids are 1..65535. A table that already holds
        // every usable id returns 0; searching until one is free would not finish.
        const FIRST_SESSION_ID: u16 = 1;
        const USABLE_SESSION_ID_COUNT: u32 = 65535;
        if self.table.len() >= USABLE_SESSION_ID_COUNT as usize {
            return 0;
        }
        let advance = |candidate: u16| match candidate.checked_add(1) {
            Some(advanced) => advanced,
            None => FIRST_SESSION_ID,
        };
        let mut candidate = self.next_session_id;
        if candidate == 0 {
            candidate = FIRST_SESSION_ID;
        }
        for _ in 0..USABLE_SESSION_ID_COUNT {
            if !self.table.contains_key(&candidate) {
                self.next_session_id = advance(candidate);
                return candidate;
            }
            candidate = advance(candidate);
        }
        0
    }
}

/// Session manager for managing client sessions.
///
/// This class manages client sessions for SOME/IP communication, ensuring unique session
/// IDs and proper session lifecycle. Thread-safe session management using mutex
/// protection.
#[derive(Debug)]
pub struct SessionManager {
    sessions: Locked<Sessions>,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionManager {
    /// A manager with no sessions.
    pub const fn new() -> Self {
        Self { sessions: Locked::new(Sessions { table: BTreeMap::new(), next_session_id: 1 }) }
    }

    /// Create a new session for a client.
    ///
    /// Returns the new session ID in the range 1..65535, or 0 when every usable session
    /// ID is already taken. Session ID 0 is reserved. The C++ also returns 0 when the
    /// static backend's table is full; the dynamic backend's has no such limit.
    ///
    /// Implements REQ_ARCH_002, REQ_ARCH_003, REQ_MSG_118.
    pub fn create_session(&self, client_id: u16) -> u16 {
        let mut sessions = self.sessions.lock();
        let session_id = sessions.get_next_session_id();
        // 0 means the 16-bit space is exhausted. Do not insert a reserved ID.
        if session_id == 0 {
            return 0;
        }
        sessions.table.insert(session_id, Session::new(session_id, client_id));
        session_id
    }

    /// Get session information (thread-safe snapshot): a copy of the session, or `None`
    /// if not found.
    pub fn get_session(&self, session_id: u16) -> Option<Session> {
        self.sessions.lock().table.get(&session_id).copied()
    }

    /// Set session state (thread-safe mutation). Returns true if the session exists and
    /// its state was updated.
    pub fn set_session_state(&self, session_id: u16, state: SessionState) -> bool {
        match self.sessions.lock().table.get_mut(&session_id) {
            Some(session) => {
                session.state = state;
                true
            }
            None => false,
        }
    }

    /// Remove a session.
    pub fn remove_session(&self, session_id: u16) {
        self.sessions.lock().table.remove(&session_id);
    }

    /// Validate if a session is active: true if it exists and is active.
    pub fn validate_session(&self, session_id: u16) -> bool {
        self.sessions
            .lock()
            .table
            .get(&session_id)
            .is_some_and(|session| session.state == SessionState::ACTIVE)
    }

    /// Update session activity timestamp.
    pub fn update_session_activity(&self, session_id: u16) {
        if let Some(session) = self.sessions.lock().table.get_mut(&session_id) {
            session.update_activity();
        }
    }

    /// Clean up expired sessions: those idle for `timeout` or longer. Returns the number
    /// of sessions cleaned up.
    pub fn cleanup_expired_sessions(&self, timeout: Duration) -> usize {
        let mut sessions = self.sessions.lock();
        let before = sessions.table.len();
        sessions.table.retain(|_, session| !session.is_expired(timeout));
        before - sessions.table.len()
    }

    /// Get the next available session ID: the next unused one in 1..65535, or 0 when
    /// every usable ID is taken. Session ID 0 is reserved and is never returned as a
    /// live ID.
    ///
    /// The C++ asks its caller to hold the manager's mutex; this takes it.
    pub fn get_next_session_id(&self) -> u16 {
        self.sessions.lock().get_next_session_id()
    }

    /// Get number of active sessions.
    pub fn get_active_session_count(&self) -> usize {
        let sessions = self.sessions.lock();
        sessions.table.values().filter(|session| session.state == SessionState::ACTIVE).count()
    }

    /// Entries stored in the session table, including non-active ones. Completed
    /// sessions that were removed do not count.
    pub fn session_count(&self) -> usize {
        self.sessions.lock().table.len()
    }
}

// tests/test_session_manager.cpp. CreateSession_CapacityLimit is for the static backend
// only, which is not ported.
#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::collections::HashSet;
    use std::thread::sleep;

    // ========================================================================
    // Basic session creation
    // ========================================================================

    #[test]
    fn create_session() {
        let session_mgr = SessionManager::new();
        let session_id = session_mgr.create_session(0x1001);
        assert_ne!(session_id, 0);
        assert!(session_mgr.validate_session(session_id));
    }

    #[test]
    fn multiple_clients() {
        let session_mgr = SessionManager::new();
        let session1 = session_mgr.create_session(0x1001);
        let session2 = session_mgr.create_session(0x1002);
        assert!(session_mgr.validate_session(session1));
        assert!(session_mgr.validate_session(session2));
        assert_ne!(session1, session2);
    }

    #[test]
    fn session_not_found() {
        assert!(!SessionManager::new().validate_session(9999));
    }

    #[test]
    fn get_session_info() {
        let session_mgr = SessionManager::new();
        let client_id = 0x1001;
        let session_id = session_mgr.create_session(client_id);
        let session = session_mgr.get_session(session_id).expect("the session exists");
        assert_eq!(session.session_id, session_id);
        assert_eq!(session.client_id, client_id);
        assert_eq!(session.state, SessionState::ACTIVE);
    }

    // ========================================================================
    // Session removal and invalidation
    // ========================================================================

    #[test]
    fn remove_session() {
        let session_mgr = SessionManager::new();
        let session_id = session_mgr.create_session(0x1001);
        assert!(session_mgr.validate_session(session_id));
        session_mgr.remove_session(session_id);
        assert!(!session_mgr.validate_session(session_id));
        assert!(session_mgr.get_session(session_id).is_none());
    }

    #[test]
    fn remove_nonexistent_session() {
        let session_mgr = SessionManager::new();
        session_mgr.remove_session(9999);
        assert_eq!(session_mgr.get_active_session_count(), 0);
    }

    #[test]
    fn get_session_invalid_id() {
        let session_mgr = SessionManager::new();
        assert!(session_mgr.get_session(0).is_none());
        assert!(session_mgr.get_session(0xFFFF).is_none());
    }

    // ========================================================================
    // Same client, multiple sessions
    // ========================================================================

    #[test]
    fn same_client_multiple_sessions() {
        let session_mgr = SessionManager::new();
        let client_id = 0x1001;
        let s1 = session_mgr.create_session(client_id);
        let s2 = session_mgr.create_session(client_id);
        let s3 = session_mgr.create_session(client_id);
        assert_ne!(s1, s2);
        assert_ne!(s2, s3);
        assert_ne!(s1, s3);
        assert!(session_mgr.validate_session(s1));
        assert!(session_mgr.validate_session(s2));
        assert!(session_mgr.validate_session(s3));
        assert_eq!(session_mgr.get_session(s2).expect("the session exists").client_id, client_id);
    }

    // ========================================================================
    // Session state and activity
    // ========================================================================

    #[test]
    fn validate_session_inactive_state() {
        let session_mgr = SessionManager::new();
        let session_id = session_mgr.create_session(0x1001);
        assert!(session_mgr.validate_session(session_id));
        assert!(session_mgr.set_session_state(session_id, SessionState::INACTIVE));
        assert!(!session_mgr.validate_session(session_id));
    }

    #[test]
    fn validate_session_error_state() {
        let session_mgr = SessionManager::new();
        let session_id = session_mgr.create_session(0x1001);
        assert!(session_mgr.set_session_state(session_id, SessionState::ERROR));
        assert!(!session_mgr.validate_session(session_id));
        assert!(!session_mgr.set_session_state(9999, SessionState::ERROR));
    }

    #[test]
    fn update_activity() {
        let session_mgr = SessionManager::new();
        let session_id = session_mgr.create_session(0x1001);
        let before = session_mgr.get_session(session_id).expect("the session exists");
        sleep(Duration::from_millis(10));
        session_mgr.update_session_activity(session_id);
        let after = session_mgr.get_session(session_id).expect("the session exists");
        assert!(after.last_activity > before.last_activity);
    }

    #[test]
    fn update_activity_invalid_id() {
        let session_mgr = SessionManager::new();
        session_mgr.update_session_activity(9999);
        assert_eq!(session_mgr.get_active_session_count(), 0);
    }

    // ========================================================================
    // Expiry
    // ========================================================================

    #[test]
    fn cleanup_expired_sessions() {
        let session_mgr = SessionManager::new();
        let session_id = session_mgr.create_session(0x1001);
        let cleaned = session_mgr.cleanup_expired_sessions(Duration::from_secs(0));
        assert_eq!(cleaned, 1);
        assert!(!session_mgr.validate_session(session_id));
    }

    #[test]
    fn cleanup_keeps_fresh_sessions() {
        let session_mgr = SessionManager::new();
        session_mgr.create_session(0x1001);
        session_mgr.create_session(0x1002);
        let cleaned = session_mgr.cleanup_expired_sessions(Duration::from_secs(3600));
        assert_eq!(cleaned, 0);
        assert_eq!(session_mgr.get_active_session_count(), 2);
    }

    #[test]
    fn cleanup_mixed_sessions() {
        let session_mgr = SessionManager::new();
        let s1 = session_mgr.create_session(0x1001);
        sleep(Duration::from_millis(100));
        let s2 = session_mgr.create_session(0x1002);
        // s1 is 100ms+ old; s2 is fresh. Use 50ms timeout.
        let cleaned = session_mgr.cleanup_expired_sessions(Duration::from_millis(50));
        assert_eq!(cleaned, 1);
        assert!(!session_mgr.validate_session(s1));
        assert!(session_mgr.validate_session(s2));
    }

    // ========================================================================
    // Session count
    // ========================================================================

    #[test]
    fn session_count() {
        let session_mgr = SessionManager::new();
        assert_eq!(session_mgr.get_active_session_count(), 0);
        session_mgr.create_session(0x1001);
        session_mgr.create_session(0x1002);
        assert_eq!(session_mgr.get_active_session_count(), 2);
        session_mgr.cleanup_expired_sessions(Duration::from_secs(0));
        assert_eq!(session_mgr.get_active_session_count(), 0);
    }

    #[test]
    fn session_count_excludes_non_active() {
        let session_mgr = SessionManager::new();
        let s1 = session_mgr.create_session(0x1001);
        session_mgr.create_session(0x1002);
        assert_eq!(session_mgr.get_active_session_count(), 2);
        assert!(session_mgr.set_session_state(s1, SessionState::INACTIVE));
        assert_eq!(session_mgr.get_active_session_count(), 1);
    }

    // ========================================================================
    // Session struct direct tests
    // ========================================================================

    #[test]
    fn session_default_construction() {
        let s = Session::default();
        assert_eq!(s.session_id, 0);
        assert_eq!(s.client_id, 0);
        assert_eq!(s.state, SessionState::ACTIVE);
    }

    #[test]
    fn session_parameterized_construction() {
        let s = Session::new(42, 0x1234);
        assert_eq!(s.session_id, 42);
        assert_eq!(s.client_id, 0x1234);
        assert_eq!(s.state, SessionState::ACTIVE);
    }

    #[test]
    fn session_is_expired() {
        let s = Session::new(1, 0x1001);
        assert!(!s.is_expired(Duration::from_secs(3600)));
        assert!(s.is_expired(Duration::from_secs(0)));
    }

    #[test]
    fn session_update_activity() {
        let mut s = Session::new(1, 0x1001);
        let t1 = s.last_activity;
        sleep(Duration::from_millis(10));
        s.update_activity();
        assert!(s.last_activity > t1);
    }

    // ========================================================================
    // Session ID generation edge cases
    // ========================================================================

    #[test]
    fn session_id_generation_never_zero() {
        let session_mgr = SessionManager::new();
        for _ in 0..100 {
            assert_ne!(session_mgr.create_session(0x1001), 0, "Session ID must never be 0");
        }
    }

    #[test]
    fn session_id_generation_uniqueness() {
        let session_mgr = SessionManager::new();
        let mut ids = HashSet::new();
        for _ in 0..200 {
            let sid = session_mgr.create_session(0x1001);
            assert!(ids.insert(sid), "Duplicate session ID: {sid}");
        }
    }

    #[test]
    fn session_id_wraps_when_released() {
        const CALLS: u32 = 65536;
        const USABLE_SESSION_IDS: u32 = 65535;
        let session_mgr = SessionManager::new();
        let mut first = 0;
        for n in 0..CALLS {
            let sid = session_mgr.create_session(0x1001);
            assert_ne!(sid, 0, "call {}", n + 1);
            assert_eq!(u32::from(sid), (n % USABLE_SESSION_IDS) + 1, "call {}", n + 1);
            assert_eq!(session_mgr.session_count(), 1, "call {}", n + 1);
            session_mgr.remove_session(sid);
            assert_eq!(session_mgr.session_count(), 0, "call {}", n + 1);
            if n == 0 {
                first = sid;
            }
        }
        assert_eq!(first, 1);
        assert_eq!(session_mgr.create_session(0x1001), 2);
        assert_eq!(session_mgr.session_count(), 1);
    }

    #[test]
    fn full_session_id_space_returns_zero() {
        const USABLE_SESSION_IDS: usize = 65535;
        let session_mgr = SessionManager::new();
        for n in 0..USABLE_SESSION_IDS {
            assert_ne!(session_mgr.create_session(0x1001), 0, "{n}");
        }
        assert_eq!(session_mgr.session_count(), USABLE_SESSION_IDS);

        let started = std::time::Instant::now();
        assert_eq!(session_mgr.create_session(0x1001), 0);
        assert!(started.elapsed() < Duration::from_millis(200));
        assert_eq!(session_mgr.session_count(), USABLE_SESSION_IDS);
        assert_eq!(session_mgr.get_next_session_id(), 0);

        session_mgr.remove_session(1);
        assert_eq!(session_mgr.session_count(), USABLE_SESSION_IDS - 1);
        assert_eq!(session_mgr.create_session(0x1001), 1);
        assert_eq!(session_mgr.session_count(), USABLE_SESSION_IDS);
    }
}
