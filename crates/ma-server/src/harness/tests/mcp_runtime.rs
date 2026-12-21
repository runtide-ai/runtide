// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use ma_harness::mcp::McpDiscoveryLimits;

use crate::config::{McpExposureConfig, McpLoadMode, McpServerPolicy};
use crate::harness::mcp_cache::{DiscoveryCache, DiscoveryCacheConfig, canonical_credential_url};
use crate::harness::mcp_runtime::McpRuntime;

#[test]
fn credential_url_canonicalization_matches_equivalent_urls() {
    let base = canonical_credential_url("https://mcp.example.com/mcp").expect("canonical");
    assert_eq!(base, "https://mcp.example.com/mcp");
    assert_eq!(
        canonical_credential_url("HTTPS://MCP.EXAMPLE.COM:443/mcp/").as_deref(),
        Some(base.as_str())
    );
    assert_eq!(
        canonical_credential_url("https://mcp.example.com./mcp").as_deref(),
        Some(base.as_str())
    );
    assert_eq!(
        canonical_credential_url("http://Example.COM:80/mcp//").as_deref(),
        Some("http://example.com/mcp")
    );
    assert_eq!(
        canonical_credential_url("https://mcp.example.com/mcp/?a=1").as_deref(),
        Some("https://mcp.example.com/mcp?a=1")
    );
    assert_ne!(
        canonical_credential_url("https://mcp.example.com/mcp?a=1"),
        canonical_credential_url("https://mcp.example.com/mcp?a=2")
    );
    assert!(canonical_credential_url("not a url").is_none());
    assert!(canonical_credential_url("ssh://example.com/mcp").is_none());
}

#[tokio::test]
async fn runtime_exposes_injected_exposure_config_through_read_only_query() {
    let store = ma_store::Store::connect_lazy("postgres://localhost/runtide").expect("lazy store");
    let config = McpExposureConfig {
        load_mode: McpLoadMode::Discoverable,
        max_eager_tools: 4,
        max_eager_catalog_bytes: 2048,
        server_policies: [(
            "https://mcp.example/mcp".to_owned(),
            McpServerPolicy {
                load_mode: Some(McpLoadMode::Essential),
                max_tools: Some(10),
                max_catalog_bytes: Some(4096),
                list_cache_ttl_secs: Some(0),
            },
        )]
        .into_iter()
        .collect(),
    };
    let runtime = McpRuntime::new(
        store,
        Arc::new(ma_store::kms::LocalKms::new("mcp-runtime-test")),
        false,
        Vec::new(),
        Duration::from_secs(1),
    )
    .with_exposure_config(config.clone());
    assert_eq!(runtime.exposure_config(), &config);
    assert_eq!(
        runtime
            .exposure_config()
            .effective_load_mode("https://mcp.example/mcp"),
        McpLoadMode::Essential
    );
    let limits = runtime
        .exposure_config()
        .effective_discovery_limits(Default::default(), "https://mcp.example/mcp");
    assert_eq!(limits.max_tools, 10);
    assert_eq!(limits.max_catalog_bytes, 4096);
    assert_eq!(
        runtime
            .exposure_config()
            .effective_cache_ttl(Duration::from_secs(60), "https://mcp.example/mcp"),
        Duration::ZERO
    );
}

#[tokio::test]
async fn runtime_debug_and_builder_accessors_cover_discovery_configuration_paths() {
    let store = ma_store::Store::connect_lazy("postgres://localhost/runtide").expect("lazy store");
    let runtime = McpRuntime::new(
        store,
        Arc::new(ma_store::kms::LocalKms::new("mcp-runtime-test")),
        false,
        Vec::new(),
        Duration::from_secs(1),
    )
    .with_discovery_limits(McpDiscoveryLimits {
        timeout: Duration::from_secs(9),
        max_list_pages: 7,
        ..McpDiscoveryLimits::default()
    })
    .with_discovery_timeout(Duration::from_secs(11))
    .with_discovery_cache(Arc::new(DiscoveryCache::default()))
    .with_discovery_cache_config(DiscoveryCacheConfig {
        ttl: Duration::from_secs(5),
        max_entries: 12,
        max_bytes: 4096,
    });
    let debug = format!("{runtime:?}");
    assert!(debug.contains("McpRuntime"), "{debug}");
    assert!(debug.contains("discovery_limits"), "{debug}");
    let limits = runtime.discovery_limits();
    assert_eq!(limits.timeout, Duration::from_secs(11));
    assert_eq!(limits.max_list_pages, 7);
    assert_eq!(runtime.discovery_cache_config().ttl, Duration::from_secs(5));
}
