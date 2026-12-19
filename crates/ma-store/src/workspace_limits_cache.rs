// SPDX-License-Identifier: Apache-2.0

//! Bounded in-process TTL cache for workspace limit rows.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::usage::WorkspaceLimits;

/// Default workspace-limits cache TTL in seconds.
pub const DEFAULT_WORKSPACE_LIMITS_CACHE_TTL_SECONDS: u64 = 5;
/// Default maximum number of cached workspace-limit entries.
pub const DEFAULT_WORKSPACE_LIMITS_CACHE_MAX_ENTRIES: usize = 1024;

struct CachedLimits {
    value: Option<WorkspaceLimits>,
    expires_at: Instant,
}

/// Bounded per-workspace TTL cache owned by [`crate::Store`].
///
/// `Duration::ZERO` disables caching. Entries are only populated from
/// workspace-scoped queries, and local writes invalidate the workspace key.
pub(crate) struct WorkspaceLimitsCache {
    ttl: Duration,
    max_entries: usize,
    entries: Mutex<HashMap<String, CachedLimits>>,
}

impl WorkspaceLimitsCache {
    pub(crate) fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            ttl,
            max_entries: max_entries.max(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn enabled(&self) -> bool {
        !self.ttl.is_zero()
    }

    pub(crate) fn get(&self, workspace_id: &str) -> Option<Option<WorkspaceLimits>> {
        if !self.enabled() {
            return None;
        }
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        match entries.get(workspace_id) {
            Some(entry) if entry.expires_at > now => Some(entry.value.clone()),
            Some(_) => {
                entries.remove(workspace_id);
                None
            }
            None => None,
        }
    }

    pub(crate) fn insert(&self, workspace_id: &str, value: Option<WorkspaceLimits>) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let expires_at = now.checked_add(self.ttl).unwrap_or(now);
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if !entries.contains_key(workspace_id) && entries.len() >= self.max_entries {
            entries.retain(|_, entry| entry.expires_at > now);
            if entries.len() >= self.max_entries
                && let Some(evict_key) = entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.expires_at)
                    .map(|(key, _)| key.clone())
            {
                entries.remove(&evict_key);
            }
        }
        entries.insert(workspace_id.to_owned(), CachedLimits { value, expires_at });
    }

    pub(crate) fn invalidate(&self, workspace_id: &str) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        entries.remove(workspace_id);
    }
}
