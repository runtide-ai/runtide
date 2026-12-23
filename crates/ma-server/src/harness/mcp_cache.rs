// SPDX-License-Identifier: Apache-2.0

//! Safe in-memory discovery cache (ADR 0053 Phase 2).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use ma_harness::mcp::{McpDiscoveredTool, McpDiscoveryLimits};
use sha2::{Digest, Sha256};
use url::Url;

/// Default discovery-cache TTL in seconds (`0` disables caching).
pub const DEFAULT_DISCOVERY_CACHE_TTL_SECONDS: u64 = 60;
/// Default global discovery-cache weight cap in bytes (64 MiB).
pub const DEFAULT_DISCOVERY_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Default global discovery-cache entry cap.
pub const DEFAULT_DISCOVERY_CACHE_MAX_ENTRIES: usize = 256;
/// Fixed structural overhead charged to each cached server catalog.
pub const DISCOVERY_CACHE_ENTRY_OVERHEAD_BYTES: usize = 128;
/// Fixed structural overhead charged to each cached discovered tool.
pub const DISCOVERY_CACHE_TOOL_OVERHEAD_BYTES: usize = 128;

/// Configuration for the in-memory discovery cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscoveryCacheConfig {
    /// Time-to-live for successful discovery entries; zero disables caching.
    pub ttl: Duration,
    /// Global maximum cached entry count; least-recently-used entries are evicted.
    pub max_entries: usize,
    /// Global maximum cached weight in bytes; least-recently-used entries are evicted.
    pub max_bytes: usize,
}

impl Default for DiscoveryCacheConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(DEFAULT_DISCOVERY_CACHE_TTL_SECONDS),
            max_entries: DEFAULT_DISCOVERY_CACHE_MAX_ENTRIES,
            max_bytes: DEFAULT_DISCOVERY_CACHE_MAX_BYTES,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum DiscoveryCredentialIdentity {
    Anonymous,
    Credential {
        vault_id: String,
        credential_id: String,
        token_fingerprint: Option<String>,
    },
}

/// Tenant- and credential-scoped cache key for one MCP server's discovery result.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct DiscoveryCacheKey {
    workspace_id: String,
    canonical_url: String,
    credential: DiscoveryCredentialIdentity,
    limits_fingerprint: String,
}

impl DiscoveryCacheKey {
    /// Builds a cache key from tenant, canonical server URL, credential binding,
    /// and raw token material. Only a SHA-256 hex fingerprint of the token is
    /// retained; the plaintext token is never stored or formatted.
    pub fn new(
        workspace_id: impl Into<String>,
        canonical_url: impl Into<String>,
        vault_id: Option<&str>,
        credential_id: Option<&str>,
        token: Option<&str>,
    ) -> Self {
        let credential = match (vault_id, credential_id) {
            (Some(vault_id), Some(credential_id)) => DiscoveryCredentialIdentity::Credential {
                vault_id: vault_id.to_owned(),
                credential_id: credential_id.to_owned(),
                token_fingerprint: token.map(token_fingerprint),
            },
            _ => DiscoveryCredentialIdentity::Anonymous,
        };
        Self {
            workspace_id: workspace_id.into(),
            canonical_url: canonical_url.into(),
            credential,
            limits_fingerprint: String::new(),
        }
    }

    /// Binds the cache entry to the effective discovery limits so changing
    /// workspace overrides never reuses a catalog accepted under other limits.
    #[must_use]
    pub fn with_discovery_limits(mut self, limits: &McpDiscoveryLimits) -> Self {
        self.limits_fingerprint = format!(
            "{}:{}:{}:{}:{}:{}:{}:{}:{}",
            limits.timeout.as_nanos(),
            limits.max_list_pages,
            limits.max_tools,
            limits.max_cursor_bytes,
            limits.max_tool_name_bytes,
            limits.max_tool_schema_bytes,
            limits.max_catalog_bytes,
            limits.max_page_response_bytes,
            limits.max_description_chars,
        );
        self
    }

    fn workspace_server(&self) -> (&str, &str) {
        (&self.workspace_id, &self.canonical_url)
    }
}

impl fmt::Debug for DiscoveryCacheKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("DiscoveryCacheKey");
        debug
            .field("workspace_id", &self.workspace_id)
            .field("canonical_url", &self.canonical_url);
        match &self.credential {
            DiscoveryCredentialIdentity::Anonymous => {
                debug.field("credential", &"anonymous");
            }
            DiscoveryCredentialIdentity::Credential {
                vault_id,
                credential_id,
                ..
            } => {
                debug
                    .field("vault_id", vault_id)
                    .field("credential_id", credential_id)
                    .field("token_fingerprint", &"<redacted>");
            }
        }
        debug.finish()
    }
}

fn token_fingerprint(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

struct CacheEntry {
    tools: Vec<McpDiscoveredTool>,
    weight_bytes: usize,
    expires_at: Instant,
    last_used: u64,
}

struct CacheState {
    entries: HashMap<DiscoveryCacheKey, CacheEntry>,
    weight_bytes: usize,
    next_used: u64,
}

/// Bounded, tenant- and credential-scoped cache of successful MCP discovery results.
pub struct DiscoveryCache {
    config: DiscoveryCacheConfig,
    state: Mutex<CacheState>,
}

impl Default for DiscoveryCache {
    fn default() -> Self {
        Self::new(DiscoveryCacheConfig::default())
    }
}

impl fmt::Debug for DiscoveryCache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        formatter
            .debug_struct("DiscoveryCache")
            .field("config", &self.config)
            .field("entries", &state.entries.len())
            .field("weight_bytes", &state.weight_bytes)
            .finish()
    }
}

impl DiscoveryCache {
    /// Creates an empty cache with the supplied bounds.
    #[must_use]
    pub fn new(config: DiscoveryCacheConfig) -> Self {
        Self {
            config,
            state: Mutex::new(CacheState {
                entries: HashMap::new(),
                weight_bytes: 0,
                next_used: 0,
            }),
        }
    }

    /// Returns this cache's configured bounds.
    #[must_use]
    pub const fn config(&self) -> DiscoveryCacheConfig {
        self.config
    }

    /// Computes the cache weight of one server catalog: compact catalog bytes
    /// plus fixed per-entry and per-tool structural overhead.
    #[must_use]
    pub fn weight_for_tools(tools: &[McpDiscoveredTool]) -> usize {
        tools
            .iter()
            .fold(DISCOVERY_CACHE_ENTRY_OVERHEAD_BYTES, |weight, tool| {
                let tool_bytes = compact_len(&tool.name)
                    .saturating_add(compact_len(&tool.description))
                    .saturating_add(compact_len(&tool.input_schema));
                weight
                    .saturating_add(DISCOVERY_CACHE_TOOL_OVERHEAD_BYTES)
                    .saturating_add(tool_bytes)
            })
    }

    fn limits_enabled(&self) -> bool {
        self.config.max_entries > 0 && self.config.max_bytes > 0
    }

    /// Returns a cached catalog and refreshes its LRU position, or `None` when
    /// missing or expired. Expired entries are removed.
    pub fn get(&self, key: &DiscoveryCacheKey, now: Instant) -> Option<Vec<McpDiscoveredTool>> {
        if !self.limits_enabled() {
            return None;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let expired = state
            .entries
            .get(key)
            .is_some_and(|entry| now >= entry.expires_at);
        if expired {
            remove_entry(&mut state, key);
            return None;
        }
        let next_used = state.next_used.saturating_add(1);
        state.next_used = next_used;
        let entry = state.entries.get_mut(key)?;
        entry.last_used = next_used;
        Some(entry.tools.clone())
    }

    /// Inserts a successful discovery catalog using this cache's configured
    /// default TTL.
    pub fn insert(&self, key: DiscoveryCacheKey, tools: Vec<McpDiscoveredTool>, now: Instant) {
        self.insert_with_ttl(key, tools, self.config.ttl, now);
    }

    /// Inserts a successful discovery catalog with a per-entry TTL, refreshing
    /// LRU state, removing expired entries first, and evicting least-recently-used
    /// entries to fit the configured entry and byte caps.
    ///
    /// A zero TTL removes any existing entry for `key` and does not cache the
    /// new result. Entries heavier than the global byte cap are not cached.
    pub fn insert_with_ttl(
        &self,
        key: DiscoveryCacheKey,
        tools: Vec<McpDiscoveredTool>,
        ttl: Duration,
        now: Instant,
    ) {
        if !self.limits_enabled() {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if ttl.is_zero() {
            remove_entry(&mut state, &key);
            return;
        }
        let Some(expires_at) = now.checked_add(ttl) else {
            remove_entry(&mut state, &key);
            return;
        };
        let weight = Self::weight_for_tools(&tools);
        if weight > self.config.max_bytes {
            remove_entry(&mut state, &key);
            return;
        }
        remove_entry(&mut state, &key);
        remove_expired(&mut state, now);
        let next_used = state.next_used.saturating_add(1);
        state.next_used = next_used;
        state.entries.insert(
            key,
            CacheEntry {
                tools,
                weight_bytes: weight,
                expires_at,
                last_used: next_used,
            },
        );
        state.weight_bytes = state.weight_bytes.saturating_add(weight);
        evict_to_limits(&mut state, self.config);
    }

    /// Removes one exact cache entry.
    pub fn invalidate(&self, key: &DiscoveryCacheKey) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        remove_entry(&mut state, key);
    }

    /// Removes all entries for one workspace and canonical server URL across
    /// credentials and token fingerprints.
    pub fn invalidate_workspace_server(&self, workspace_id: &str, canonical_url: &str) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut removed = 0usize;
        state.entries.retain(|key, entry| {
            let (entry_workspace, entry_url) = key.workspace_server();
            let matches = entry_workspace == workspace_id && entry_url == canonical_url;
            if matches {
                removed = removed.saturating_add(entry.weight_bytes);
            }
            !matches
        });
        state.weight_bytes = state.weight_bytes.saturating_sub(removed);
    }
}

fn compact_len<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

fn remove_entry(state: &mut CacheState, key: &DiscoveryCacheKey) {
    if let Some(entry) = state.entries.remove(key) {
        state.weight_bytes = state.weight_bytes.saturating_sub(entry.weight_bytes);
    }
}

fn remove_expired(state: &mut CacheState, now: Instant) {
    let mut removed = 0usize;
    state.entries.retain(|_, entry| {
        let expired = now >= entry.expires_at;
        if expired {
            removed = removed.saturating_add(entry.weight_bytes);
        }
        !expired
    });
    state.weight_bytes = state.weight_bytes.saturating_sub(removed);
}

fn evict_to_limits(state: &mut CacheState, config: DiscoveryCacheConfig) {
    while state.entries.len() > config.max_entries || state.weight_bytes > config.max_bytes {
        let Some(oldest) = state
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        remove_entry(state, &oldest);
    }
}

/// Canonicalizes an MCP URL for credential matching and cache scoping.
///
/// Scheme and host are lowercased, default ports are omitted, trailing path
/// slashes are trimmed, and the query string is preserved.
pub(crate) fn canonical_credential_url(raw: &str) -> Option<String> {
    let url = Url::parse(raw).ok()?;
    let scheme = url.scheme();
    if !matches!(scheme, "http" | "https") {
        return None;
    }
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    let port = match (url.port(), scheme) {
        (Some(80), "http") | (Some(443), "https") | (None, _) => None,
        (Some(port), _) => Some(port),
    };
    let port = port.map(|port| format!(":{port}")).unwrap_or_default();
    let path = url.path().trim_end_matches('/');
    let query = url
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    Some(format!("{scheme}://{host}{port}{path}{query}"))
}
