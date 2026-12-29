// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use ma_harness::mcp::McpDiscoveredTool;
use serde_json::{Value, json};

use crate::harness::mcp_cache::{
    DISCOVERY_CACHE_ENTRY_OVERHEAD_BYTES, DISCOVERY_CACHE_TOOL_OVERHEAD_BYTES, DiscoveryCache,
    DiscoveryCacheConfig, DiscoveryCacheKey,
};

fn at(base: Instant, seconds: u64) -> Instant {
    base + Duration::from_secs(seconds)
}

fn cache(ttl_seconds: u64, max_bytes: usize, max_entries: usize) -> DiscoveryCache {
    DiscoveryCache::new(DiscoveryCacheConfig {
        ttl: Duration::from_secs(ttl_seconds),
        max_entries,
        max_bytes,
    })
}

fn key(
    workspace_id: &str,
    url: &str,
    vault_id: Option<&str>,
    credential_id: Option<&str>,
    token: Option<&str>,
) -> DiscoveryCacheKey {
    DiscoveryCacheKey::new(workspace_id, url, vault_id, credential_id, token)
}

fn tool(name: &str) -> McpDiscoveredTool {
    McpDiscoveredTool {
        name: name.to_owned(),
        description: format!("tool {name}"),
        input_schema: json!({"type": "object"}),
    }
}

fn compact_len(value: &Value) -> usize {
    serde_json::to_vec(value).expect("serialize").len()
}

fn catalog_bytes(tools: &[McpDiscoveredTool]) -> usize {
    tools
        .iter()
        .map(|tool| {
            let name = serde_json::to_vec(&tool.name).expect("name");
            let description = serde_json::to_vec(&tool.description).expect("description");
            name.len() + description.len() + compact_len(&tool.input_schema)
        })
        .sum()
}

#[test]
fn defaults_match_adr_0053_phase_2() {
    assert_eq!(
        DiscoveryCacheConfig::default(),
        DiscoveryCacheConfig {
            ttl: Duration::from_secs(60),
            max_entries: 256,
            max_bytes: 64 * 1024 * 1024,
        }
    );
}

#[test]
fn cache_hit_within_ttl_and_expiry_removes_entry() {
    let cache = cache(60, 1024 * 1024, 16);
    let base = Instant::now();
    let entry_key = key(
        "ws-a",
        "https://mcp.example/mcp",
        Some("vault-a"),
        Some("cred-a"),
        Some("token-a"),
    );
    cache.insert(entry_key.clone(), vec![tool("echo")], base);

    let hit = cache
        .get(&entry_key, at(base, 59))
        .expect("entry is valid before ttl");
    assert_eq!(hit, vec![tool("echo")]);
    assert!(cache.get(&entry_key, at(base, 60)).is_none());

    cache.insert(entry_key.clone(), vec![tool("echo")], at(base, 61));
    assert_eq!(
        cache
            .get(&entry_key, at(base, 62))
            .expect("reinsert after expiry")
            .len(),
        1
    );
}

#[test]
fn ttl_zero_disables_cache() {
    let cache = cache(0, 1024 * 1024, 16);
    let base = Instant::now();
    let entry_key = key("ws-a", "https://mcp.example/mcp", None, None, None);
    cache.insert(entry_key.clone(), vec![tool("echo")], base);
    assert!(cache.get(&entry_key, base).is_none());
    assert_eq!(cache.config().ttl, Duration::ZERO);
}

#[test]
fn lru_evicts_least_recently_used_by_entry_count_and_get_refreshes() {
    let cache = cache(60, 1024 * 1024, 2);
    let base = Instant::now();
    let a = key("ws-a", "https://mcp.example/a", None, None, None);
    let b = key("ws-a", "https://mcp.example/b", None, None, None);
    let c = key("ws-a", "https://mcp.example/c", None, None, None);
    cache.insert(a.clone(), vec![tool("alpha")], base);
    cache.insert(b.clone(), vec![tool("bravo")], at(base, 1));
    assert!(cache.get(&a, at(base, 2)).is_some());
    cache.insert(c.clone(), vec![tool("charl")], at(base, 3));

    assert!(cache.get(&a, at(base, 4)).is_some());
    assert!(cache.get(&b, at(base, 4)).is_none());
    assert!(cache.get(&c, at(base, 4)).is_some());
}

#[test]
fn lru_insert_refreshes_recency() {
    let cache = cache(60, 1024 * 1024, 2);
    let base = Instant::now();
    let a = key("ws-a", "https://mcp.example/a", None, None, None);
    let b = key("ws-a", "https://mcp.example/b", None, None, None);
    let c = key("ws-a", "https://mcp.example/c", None, None, None);
    cache.insert(a.clone(), vec![tool("alpha")], base);
    cache.insert(b.clone(), vec![tool("bravo")], at(base, 1));
    cache.insert(a.clone(), vec![tool("alpha")], at(base, 2));
    cache.insert(c.clone(), vec![tool("charl")], at(base, 3));

    assert!(cache.get(&a, at(base, 4)).is_some());
    assert!(cache.get(&b, at(base, 4)).is_none());
    assert!(cache.get(&c, at(base, 4)).is_some());
}

#[test]
fn lru_evicts_least_recently_used_by_global_byte_cap() {
    let sample = vec![tool("a001")];
    let weight = DiscoveryCache::weight_for_tools(&sample);
    let cache = cache(60, weight * 2, 16);
    let base = Instant::now();
    let a = key("ws-a", "https://mcp.example/a", None, None, None);
    let b = key("ws-a", "https://mcp.example/b", None, None, None);
    let c = key("ws-a", "https://mcp.example/c", None, None, None);
    cache.insert(a.clone(), sample.clone(), base);
    cache.insert(b.clone(), sample.clone(), at(base, 1));
    assert!(cache.get(&a, at(base, 2)).is_some());
    cache.insert(c.clone(), sample, at(base, 3));

    assert!(cache.get(&a, at(base, 4)).is_some());
    assert!(cache.get(&b, at(base, 4)).is_none());
    assert!(cache.get(&c, at(base, 4)).is_some());
}

#[test]
fn single_entry_larger_than_global_byte_cap_is_not_cached() {
    let tools = vec![tool("echo")];
    let weight = DiscoveryCache::weight_for_tools(&tools);
    assert!(weight > 0);
    let cache = cache(60, weight - 1, 16);
    let base = Instant::now();
    let entry_key = key("ws-a", "https://mcp.example/mcp", None, None, None);
    cache.insert(entry_key.clone(), tools, base);
    assert!(cache.get(&entry_key, base).is_none());
}

#[test]
fn entry_weight_includes_catalog_bytes_and_structural_overhead() {
    let tools = vec![tool("echo"), tool("calc")];
    let catalog = catalog_bytes(&tools);
    let weight = DiscoveryCache::weight_for_tools(&tools);
    assert_eq!(
        weight,
        catalog + DISCOVERY_CACHE_ENTRY_OVERHEAD_BYTES + 2 * DISCOVERY_CACHE_TOOL_OVERHEAD_BYTES
    );

    let base = Instant::now();
    let entry_key = key("ws-a", "https://mcp.example/mcp", None, None, None);
    let without_overhead = cache(60, weight - 1, 16);
    without_overhead.insert(entry_key.clone(), tools.clone(), base);
    assert!(
        without_overhead.get(&entry_key, base).is_none(),
        "catalog bytes alone fit, but weight including overhead must reject"
    );

    let exact = cache(60, weight, 16);
    exact.insert(entry_key.clone(), tools, base);
    assert!(exact.get(&entry_key, base).is_some());
}

#[test]
fn cache_key_isolates_workspace_url_credential_and_token_fingerprint() {
    let base_url = "https://mcp.example/mcp";
    let base_key = key(
        "ws-a",
        base_url,
        Some("vault-a"),
        Some("cred-a"),
        Some("token-a"),
    );
    assert_eq!(
        base_key,
        key(
            "ws-a",
            base_url,
            Some("vault-a"),
            Some("cred-a"),
            Some("token-a"),
        )
    );
    assert_ne!(
        base_key,
        key(
            "ws-b",
            base_url,
            Some("vault-a"),
            Some("cred-a"),
            Some("token-a"),
        )
    );
    assert_ne!(
        base_key,
        key(
            "ws-a",
            "https://mcp.example/other",
            Some("vault-a"),
            Some("cred-a"),
            Some("token-a"),
        )
    );
    assert_ne!(
        base_key,
        key(
            "ws-a",
            base_url,
            Some("vault-b"),
            Some("cred-a"),
            Some("token-a"),
        )
    );
    assert_ne!(
        base_key,
        key(
            "ws-a",
            base_url,
            Some("vault-a"),
            Some("cred-b"),
            Some("token-a"),
        )
    );
    assert_ne!(
        base_key,
        key(
            "ws-a",
            base_url,
            Some("vault-a"),
            Some("cred-a"),
            Some("token-b"),
        )
    );
    let anonymous = key("ws-a", base_url, None, None, None);
    assert_ne!(base_key, anonymous);
    assert_eq!(
        anonymous,
        key("ws-a", base_url, None, None, Some("ignored"))
    );
}

#[test]
fn cache_never_reuses_across_workspace_url_credential_or_token() {
    let cache = cache(60, 1024 * 1024, 16);
    let base = Instant::now();
    let entries = vec![
        (
            key(
                "ws-a",
                "https://mcp.example/mcp",
                Some("vault-a"),
                Some("cred-a"),
                Some("token-a"),
            ),
            tool("t000"),
        ),
        (
            key(
                "ws-b",
                "https://mcp.example/mcp",
                Some("vault-a"),
                Some("cred-a"),
                Some("token-a"),
            ),
            tool("t001"),
        ),
        (
            key(
                "ws-a",
                "https://mcp.example/other",
                Some("vault-a"),
                Some("cred-a"),
                Some("token-a"),
            ),
            tool("t002"),
        ),
        (
            key(
                "ws-a",
                "https://mcp.example/mcp",
                Some("vault-a"),
                Some("cred-b"),
                Some("token-a"),
            ),
            tool("t003"),
        ),
        (
            key(
                "ws-a",
                "https://mcp.example/mcp",
                Some("vault-a"),
                Some("cred-a"),
                Some("token-b"),
            ),
            tool("t004"),
        ),
        (
            key("ws-a", "https://mcp.example/mcp", None, None, None),
            tool("t005"),
        ),
    ];
    for (entry_key, entry_tool) in &entries {
        cache.insert(entry_key.clone(), vec![entry_tool.clone()], base);
    }
    for (entry_key, entry_tool) in &entries {
        let hit = cache.get(entry_key, base).expect("entry cached");
        assert_eq!(hit, vec![entry_tool.clone()]);
    }
}

#[test]
fn cache_key_debug_redacts_token_material() {
    let secret = "very-secret-bearer-token";
    let entry_key = key(
        "ws-a",
        "https://mcp.example/mcp",
        Some("vault-a"),
        Some("cred-a"),
        Some(secret),
    );
    let debug = format!("{entry_key:?}");
    assert!(!debug.contains(secret), "{debug}");
    assert!(debug.contains("token_fingerprint"), "{debug}");
    assert!(!debug.contains("sha256"), "{debug}");

    let cache = cache(60, 1024 * 1024, 16);
    let base = Instant::now();
    let mut entry_tool = tool("echo");
    entry_tool.description = "secret-cache-description".to_owned();
    cache.insert(entry_key, vec![entry_tool], base);
    let cache_debug = format!("{cache:?}");
    assert!(!cache_debug.contains("secret-cache-description"));
    assert!(cache_debug.contains("DiscoveryCache"), "{cache_debug}");
}

#[test]
fn invalidate_removes_one_key_and_workspace_server_removes_matching_entries() {
    let cache = cache(60, 1024 * 1024, 16);
    let base = Instant::now();
    let first = key(
        "ws-a",
        "https://mcp.example/mcp",
        Some("vault-a"),
        Some("cred-a"),
        Some("token-a"),
    );
    let second_credential = key(
        "ws-a",
        "https://mcp.example/mcp",
        Some("vault-a"),
        Some("cred-b"),
        Some("token-b"),
    );
    let other_url = key("ws-a", "https://mcp.example/other", None, None, None);
    let other_workspace = key("ws-b", "https://mcp.example/mcp", None, None, None);
    for (entry_key, name) in [
        (&first, "aaaa"),
        (&second_credential, "bbbb"),
        (&other_url, "cccc"),
        (&other_workspace, "dddd"),
    ] {
        cache.insert(entry_key.clone(), vec![tool(name)], base);
    }

    cache.invalidate(&first);
    assert!(cache.get(&first, base).is_none());
    assert!(cache.get(&second_credential, base).is_some());
    assert!(cache.get(&other_url, base).is_some());
    assert!(cache.get(&other_workspace, base).is_some());

    cache.invalidate_workspace_server("ws-a", "https://mcp.example/mcp");
    assert!(cache.get(&second_credential, base).is_none());
    assert!(cache.get(&other_url, base).is_some());
    assert!(cache.get(&other_workspace, base).is_some());
}

#[test]
fn insert_purges_expired_entries_before_lru_eviction() {
    let cache = cache(10, 1024 * 1024, 2);
    let base = Instant::now();
    let expired_first = key("ws-a", "https://mcp.example/a", None, None, None);
    let valid = key("ws-a", "https://mcp.example/b", None, None, None);
    let fresh = key("ws-a", "https://mcp.example/c", None, None, None);
    cache.insert(expired_first.clone(), vec![tool("aaaa")], base);
    assert!(cache.get(&expired_first, at(base, 9)).is_some());
    cache.insert(valid.clone(), vec![tool("bbbb")], at(base, 5));
    cache.insert(fresh.clone(), vec![tool("cccc")], at(base, 11));

    assert!(cache.get(&expired_first, at(base, 11)).is_none());
    assert!(
        cache.get(&valid, at(base, 11)).is_some(),
        "expired entry must be purged instead of evicting a valid entry"
    );
    assert!(cache.get(&fresh, at(base, 11)).is_some());
}

#[test]
fn insert_with_ttl_uses_absolute_per_entry_expiry_and_zero_skips_cache() {
    let cache = cache(60, 1024 * 1024, 16);
    let base = Instant::now();
    let entry_key = key("ws-a", "https://mcp.example/mcp", None, None, None);
    cache.insert_with_ttl(
        entry_key.clone(),
        vec![tool("echo")],
        Duration::from_secs(5),
        base,
    );
    assert_eq!(
        cache
            .get(&entry_key, at(base, 4))
            .expect("entry valid before per-entry ttl")
            .len(),
        1
    );
    assert!(
        cache.get(&entry_key, at(base, 5)).is_none(),
        "per-entry ttl must expire before the default cache ttl"
    );

    cache.insert_with_ttl(
        entry_key.clone(),
        vec![tool("echo")],
        Duration::from_secs(5),
        base,
    );
    assert!(cache.get(&entry_key, at(base, 1)).is_some());
    cache.insert_with_ttl(
        entry_key.clone(),
        vec![tool("echo")],
        Duration::ZERO,
        at(base, 2),
    );
    assert!(
        cache.get(&entry_key, at(base, 2)).is_none(),
        "zero ttl must not cache and clears an existing entry"
    );
    assert_eq!(cache.config().ttl, Duration::from_secs(60));
}

#[test]
fn per_entry_ttl_can_enable_cache_when_default_ttl_is_zero() {
    let cache = cache(0, 1024 * 1024, 16);
    let base = Instant::now();
    let entry_key = key("ws-a", "https://mcp.example/mcp", None, None, None);
    cache.insert(entry_key.clone(), vec![tool("echo")], base);
    assert!(
        cache.get(&entry_key, base).is_none(),
        "default insert with zero ttl must not cache"
    );
    cache.insert_with_ttl(
        entry_key.clone(),
        vec![tool("echo")],
        Duration::from_secs(10),
        base,
    );
    assert!(
        cache.get(&entry_key, at(base, 9)).is_some(),
        "explicit per-server ttl overrides the zero default"
    );
    assert!(cache.get(&entry_key, at(base, 10)).is_none());
}

#[test]
fn insert_with_ttl_preserves_weight_and_lru_eviction() {
    let sample = vec![tool("echo")];
    let weight = DiscoveryCache::weight_for_tools(&sample);
    let cache = cache(60, weight * 2, 16);
    let base = Instant::now();
    let a = key("ws-a", "https://mcp.example/a", None, None, None);
    let b = key("ws-a", "https://mcp.example/b", None, None, None);
    let c = key("ws-a", "https://mcp.example/c", None, None, None);
    cache.insert_with_ttl(a.clone(), sample.clone(), Duration::from_secs(5), base);
    cache.insert_with_ttl(
        b.clone(),
        sample.clone(),
        Duration::from_secs(5),
        at(base, 1),
    );
    assert!(cache.get(&a, at(base, 2)).is_some());
    cache.insert_with_ttl(c.clone(), sample, Duration::from_secs(5), at(base, 3));
    assert!(cache.get(&a, at(base, 3)).is_some());
    assert!(cache.get(&b, at(base, 3)).is_none());
    assert!(cache.get(&c, at(base, 3)).is_some());
}
