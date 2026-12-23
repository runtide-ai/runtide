// SPDX-License-Identifier: Apache-2.0

//! Process-local bounded TTL cache for normalized model catalogs with last-good retention.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::normalize::NormalizedModel;

/// TTL for successful normalized catalog results.
pub(crate) const CATALOG_CACHE_TTL: Duration = Duration::from_secs(300);
/// Short TTL for remembering providers whose native catalog endpoints are unsupported.
pub(crate) const UNSUPPORTED_CACHE_TTL: Duration = Duration::from_secs(60);
/// Fixed bound on cached provider catalogs and unsupported markers.
const MAX_CACHE_ENTRIES: usize = 64;

/// Last successful catalog payload and its optional validation tag.
#[derive(Debug, Clone)]
pub(crate) struct StoredCatalog {
    pub(crate) models: Vec<NormalizedModel>,
    pub(crate) etag: Option<String>,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    fetched_at: Instant,
    stored: StoredCatalog,
}

#[derive(Debug)]
pub(crate) struct CatalogCache {
    entries: HashMap<String, CacheEntry>,
    unsupported: HashMap<String, Instant>,
    ttl: Duration,
    unsupported_ttl: Duration,
}

impl CatalogCache {
    pub(crate) fn new() -> Self {
        Self::with_ttls(CATALOG_CACHE_TTL, UNSUPPORTED_CACHE_TTL)
    }

    pub(crate) fn with_ttls(ttl: Duration, unsupported_ttl: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            unsupported: HashMap::new(),
            ttl,
            unsupported_ttl,
        }
    }

    /// Returns a fresh (within TTL) catalog, if present.
    pub(crate) fn get(&self, provider_id: &str, now: Instant) -> Option<Vec<NormalizedModel>> {
        self.get_fresh(provider_id, now).map(|stored| stored.models)
    }

    /// Returns a fresh (within TTL) stored catalog including its ETag.
    pub(crate) fn get_fresh(&self, provider_id: &str, now: Instant) -> Option<StoredCatalog> {
        let entry = self.entries.get(provider_id)?;
        if now.saturating_duration_since(entry.fetched_at) < self.ttl {
            Some(entry.stored.clone())
        } else {
            None
        }
    }

    /// Returns the last successful catalog regardless of TTL, for ETag revalidation.
    pub(crate) fn last_good(&self, provider_id: &str) -> Option<StoredCatalog> {
        self.entries
            .get(provider_id)
            .map(|entry| entry.stored.clone())
    }

    /// Returns whether native catalog discovery is marked unsupported within its TTL.
    pub(crate) fn is_unsupported(&self, provider_id: &str, now: Instant) -> bool {
        self.unsupported.get(provider_id).is_some_and(|marked_at| {
            now.saturating_duration_since(*marked_at) < self.unsupported_ttl
        })
    }

    /// Marks native catalog discovery unsupported without touching the discovered catalog entry.
    pub(crate) fn mark_unsupported(&mut self, provider_id: &str, now: Instant) {
        if !self.unsupported.contains_key(provider_id)
            && self.unsupported.len() >= MAX_CACHE_ENTRIES
            && let Some(oldest) = self
                .unsupported
                .iter()
                .min_by_key(|(_, marked_at)| **marked_at)
                .map(|(key, _)| key.clone())
        {
            self.unsupported.remove(&oldest);
        }
        self.unsupported.insert(provider_id.to_owned(), now);
    }

    /// Clears any unsupported marker after successful discovery or revalidation.
    pub(crate) fn clear_unsupported(&mut self, provider_id: &str) {
        self.unsupported.remove(provider_id);
    }

    /// Stores a non-empty successful catalog, preserving the last-good entry on empty lists.
    pub(crate) fn insert(
        &mut self,
        provider_id: &str,
        models: Vec<NormalizedModel>,
        etag: Option<String>,
        now: Instant,
    ) {
        if models.is_empty() {
            return;
        }
        self.unsupported.remove(provider_id);
        if !self.entries.contains_key(provider_id)
            && self.entries.len() >= MAX_CACHE_ENTRIES
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.fetched_at)
                .map(|(key, _)| key.clone())
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(
            provider_id.to_owned(),
            CacheEntry {
                fetched_at: now,
                stored: StoredCatalog { models, etag },
            },
        );
    }

    /// Refreshes the TTL of an unchanged last-good catalog after a 304 response.
    pub(crate) fn touch(&mut self, provider_id: &str, now: Instant) {
        if let Some(entry) = self.entries.get_mut(provider_id) {
            entry.fetched_at = now;
        }
        self.unsupported.remove(provider_id);
    }
}
