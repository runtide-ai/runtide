// SPDX-License-Identifier: Apache-2.0

//! Bounded TTL in-process cache of zeroized workspace DEKs keyed by KMS scope,
//! workspace, and DEK version.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use zeroize::Zeroizing;

use super::types::ActiveDek;

/// Default TTL in seconds for the in-process zeroizing DEK cache.
pub const DEFAULT_DEK_CACHE_TTL_SECONDS: u64 = 120;

/// Maximum allowed TTL in seconds for the in-process zeroizing DEK cache (24 hours).
pub const MAX_DEK_CACHE_TTL_SECONDS: u64 = 86_400;

/// Multiplier applied to the DEK cache TTL before a demoted version may be retired.
pub(crate) const DEK_RETIRE_CACHE_DRAIN_FACTOR: u64 = 2;

/// Default maximum number of cached `(scope, workspace_id, dek_version)` entries.
pub const DEFAULT_DEK_CACHE_MAX_ENTRIES: usize = 4096;

#[derive(Clone, Hash, PartialEq, Eq)]
struct VersionCacheKey {
    kms_scope: String,
    workspace_id: String,
    dek_version: i32,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct ActiveCacheKey {
    kms_scope: String,
    workspace_id: String,
}

struct CachedDek {
    key: Zeroizing<[u8; 32]>,
    inserted_at: Instant,
    expires_at: Instant,
}

struct CachedActiveVersion {
    dek_version: i32,
    inserted_at: Instant,
    expires_at: Instant,
}

#[derive(Default)]
struct DekCacheState {
    versions: HashMap<VersionCacheKey, CachedDek>,
    active: HashMap<ActiveCacheKey, CachedActiveVersion>,
}

/// Bounded TTL in-process cache of zeroized workspace DEKs.
pub(crate) struct DekCache {
    ttl: Duration,
    max_entries: usize,
    state: Mutex<DekCacheState>,
}

impl fmt::Debug for DekCache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DekCache")
            .field("ttl", &self.ttl)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl DekCache {
    pub(crate) fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            ttl: ttl.min(Duration::from_secs(MAX_DEK_CACHE_TTL_SECONDS)),
            max_entries: max_entries.max(1),
            state: Mutex::new(DekCacheState::default()),
        }
    }

    pub(crate) fn ttl(&self) -> Duration {
        self.ttl
    }

    fn enabled(&self) -> bool {
        !self.ttl.is_zero()
    }

    fn expires_at(now: Instant, ttl: Duration) -> Instant {
        now.checked_add(ttl)
            .or_else(|| now.checked_add(Duration::from_secs(MAX_DEK_CACHE_TTL_SECONDS)))
            .unwrap_or(now)
    }

    pub(crate) fn get_version(
        &self,
        kms_scope: &str,
        workspace_id: &str,
        dek_version: i32,
    ) -> Option<Zeroizing<[u8; 32]>> {
        if !self.enabled() {
            return None;
        }
        let now = Instant::now();
        let key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version,
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.versions.get(&key) {
            if entry.expires_at > now {
                return Some(entry.key.clone());
            }
            guard.versions.remove(&key);
        }
        None
    }

    pub(crate) fn get_active(&self, kms_scope: &str, workspace_id: &str) -> Option<ActiveDek> {
        if !self.enabled() {
            return None;
        }
        let now = Instant::now();
        let active_key = ActiveCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let version = match guard.active.get(&active_key) {
            Some(entry) if entry.expires_at > now => entry.dek_version,
            Some(_) => {
                guard.active.remove(&active_key);
                return None;
            }
            None => return None,
        };
        let version_key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version: version,
        };
        match guard.versions.get(&version_key) {
            Some(entry) if entry.expires_at > now => Some(ActiveDek {
                version,
                key: entry.key.clone(),
            }),
            Some(_) => {
                guard.versions.remove(&version_key);
                None
            }
            None => None,
        }
    }

    pub(crate) fn insert_version(
        &self,
        kms_scope: &str,
        workspace_id: &str,
        dek_version: i32,
        key: Zeroizing<[u8; 32]>,
    ) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let expires_at = Self::expires_at(now, self.ttl);
        let cache_key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version,
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.versions.len() >= self.max_entries && !guard.versions.contains_key(&cache_key) {
            guard.versions.retain(|_, entry| entry.expires_at > now);
            if guard.versions.len() >= self.max_entries
                && let Some(oldest_key) = guard
                    .versions
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                guard.versions.remove(&oldest_key);
            }
        }
        guard.versions.insert(
            cache_key,
            CachedDek {
                key,
                inserted_at: now,
                expires_at,
            },
        );
    }

    pub(crate) fn insert_active(
        &self,
        kms_scope: &str,
        workspace_id: &str,
        dek_version: i32,
        key: Zeroizing<[u8; 32]>,
    ) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let expires_at = Self::expires_at(now, self.ttl);
        let active_key = ActiveCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
        };
        let version_key = VersionCacheKey {
            kms_scope: kms_scope.to_owned(),
            workspace_id: workspace_id.to_owned(),
            dek_version,
        };
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.active.len() >= self.max_entries && !guard.active.contains_key(&active_key) {
            guard.active.retain(|_, entry| entry.expires_at > now);
            if guard.active.len() >= self.max_entries
                && let Some(oldest_key) = guard
                    .active
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                guard.active.remove(&oldest_key);
            }
        }
        guard.active.insert(
            active_key,
            CachedActiveVersion {
                dek_version,
                inserted_at: now,
                expires_at,
            },
        );
        if guard.versions.len() >= self.max_entries && !guard.versions.contains_key(&version_key) {
            guard.versions.retain(|_, entry| entry.expires_at > now);
            if guard.versions.len() >= self.max_entries
                && let Some(oldest_key) = guard
                    .versions
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                guard.versions.remove(&oldest_key);
            }
        }
        guard.versions.insert(
            version_key,
            CachedDek {
                key,
                inserted_at: now,
                expires_at,
            },
        );
    }

    pub(crate) fn invalidate_active(&self, workspace_id: &str) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .active
            .retain(|key, _| key.workspace_id != workspace_id);
    }

    pub(crate) fn evict_version(&self, workspace_id: &str, dek_version: i32) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .versions
            .retain(|key, _| !(key.workspace_id == workspace_id && key.dek_version == dek_version));
        guard.active.retain(|key, entry| {
            !(key.workspace_id == workspace_id && entry.dek_version == dek_version)
        });
    }

    pub(crate) fn invalidate_workspace(&self, workspace_id: &str) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .versions
            .retain(|key, _| key.workspace_id != workspace_id);
        guard
            .active
            .retain(|key, _| key.workspace_id != workspace_id);
    }
}
