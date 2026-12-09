// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_profile_registry.h and src/e2e/e2e_profile_registry.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! Registry for E2E protection profiles, ported from `e2e/e2e_profile_registry.h` and
//! `src/e2e/e2e_profile_registry.cpp`.

use alloc::collections::BTreeMap;
use alloc::sync::Arc;

use opensomeip_platform::containers::String;
use opensomeip_platform::thread::Locked;

use crate::e2e_profile::{E2EProfile, E2EProfilePtr};

struct Profiles {
    by_id: BTreeMap<u32, Arc<dyn E2EProfile>>,
    by_name: BTreeMap<String, Arc<dyn E2EProfile>>,
}

/// Registry for E2E protection profiles.
///
/// Manages registration and lookup of E2E protection profiles. Allows external profiles
/// (e.g., AUTOSAR) to be plugged in.
///
/// A lookup gives a shared pointer. The C++ gives a raw one, which dangles if the
/// profile is unregistered while in use; a profile here lives until its last user lets
/// go.
pub struct E2EProfileRegistry {
    profiles: Locked<Profiles>,
}

static REGISTRY: E2EProfileRegistry = E2EProfileRegistry {
    profiles: Locked::new(Profiles { by_id: BTreeMap::new(), by_name: BTreeMap::new() }),
};

impl E2EProfileRegistry {
    /// Get the singleton instance. Implements REQ_E2E_PLUGIN_002.
    pub fn instance() -> &'static E2EProfileRegistry {
        &REGISTRY
    }

    /// Register an E2E profile.
    ///
    /// Returns true if registration was successful, false if the profile's ID or name
    /// already exists.
    ///
    /// Implements REQ_E2E_PLUGIN_002, REQ_E2E_PLUGIN_003.
    pub fn register_profile(&self, profile: E2EProfilePtr) -> bool {
        let mut profiles = self.profiles.lock();

        let profile_id = profile.get_profile_id();
        let profile_name = profile.get_profile_name();

        // Check if profile ID already exists
        if profiles.by_id.contains_key(&profile_id) {
            return false;
        }

        // Check if profile name already exists
        if profiles.by_name.contains_key(&profile_name) {
            return false;
        }

        // Register profile
        let profile: Arc<dyn E2EProfile> = Arc::from(profile);
        profiles.by_id.insert(profile_id, Arc::clone(&profile));
        profiles.by_name.insert(profile_name, profile);

        true
    }

    /// Get a profile by ID, or `None` if not found. Implements REQ_E2E_PLUGIN_002.
    pub fn get_profile(&self, profile_id: u32) -> Option<Arc<dyn E2EProfile>> {
        self.profiles.lock().by_id.get(&profile_id).cloned()
    }

    /// Get a profile by name, or `None` if not found.
    pub fn get_profile_by_name(&self, profile_name: &[u8]) -> Option<Arc<dyn E2EProfile>> {
        self.profiles.lock().by_name.get(profile_name).cloned()
    }

    /// Unregister a profile by ID. Returns true if unregistered, false if not found.
    pub fn unregister_profile(&self, profile_id: u32) -> bool {
        let mut profiles = self.profiles.lock();
        let Some(profile) = profiles.by_id.remove(&profile_id) else {
            return false;
        };
        // Remove from name map
        profiles.by_name.remove(&profile.get_profile_name());
        true
    }

    /// Check if a profile is registered.
    pub fn is_registered(&self, profile_id: u32) -> bool {
        self.profiles.lock().by_id.contains_key(&profile_id)
    }

    /// Get default profile (basic profile), or `None` if not available.
    pub fn get_default_profile(&self) -> Option<Arc<dyn E2EProfile>> {
        // Default profile has ID 0 and name "basic"
        self.get_profile(0)
    }
}
