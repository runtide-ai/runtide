// SPDX-License-Identifier: Apache-2.0

use std::path::PathBuf;
use std::time::Duration;

use ma_harness::mcp::McpDiscoveryLimits;

use super::super::file::ConfigFile;
use super::super::load::build_loaded_config;
use super::super::*;
use super::env_consts::*;
use super::lookup;

#[test]
fn mcp_discovery_config_defaults_and_overrides_parse() {
    let config = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("config");
    assert_eq!(config.mcp.discovery, McpDiscoveryConfig::default());
    assert_eq!(config.mcp.discovery.timeout_seconds, 30);
    assert_eq!(config.mcp.discovery.max_list_pages, 64);
    assert_eq!(config.mcp.discovery.max_tools, 2048);
    assert_eq!(config.mcp.discovery.max_cursor_bytes, 65_536);
    assert_eq!(config.mcp.discovery.max_tool_name_bytes, 256);
    assert_eq!(config.mcp.discovery.max_tool_schema_bytes, 65_536);
    assert_eq!(config.mcp.discovery.max_catalog_bytes, 4_194_304);
    assert_eq!(config.mcp.discovery.max_page_response_bytes, 8_388_608);
    assert_eq!(config.mcp.discovery.max_description_chars, 2048);
    assert_eq!(config.mcp.discovery.list_cache_ttl_seconds, 60);
    assert_eq!(config.mcp.discovery.list_cache_max_bytes, 67_108_864);
    assert_eq!(config.mcp.discovery.list_cache_max_entries, 256);

    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_MCP_DISCOVERY_TIMEOUT_SECONDS, "12"),
        (ENV_MCP_MAX_LIST_PAGES, "8"),
        (ENV_MCP_MAX_TOOLS, "100"),
        (ENV_MCP_MAX_CURSOR_BYTES, "1024"),
        (ENV_MCP_MAX_TOOL_NAME_BYTES, "64"),
        (ENV_MCP_MAX_TOOL_SCHEMA_BYTES, "2048"),
        (ENV_MCP_MAX_CATALOG_BYTES, "4096"),
        (ENV_MCP_MAX_PAGE_RESPONSE_BYTES, "8192"),
        (ENV_MCP_MAX_DESCRIPTION_CHARS, "128"),
        (ENV_MCP_LIST_CACHE_TTL_SECONDS, "15"),
        (ENV_MCP_LIST_CACHE_MAX_BYTES, "1048576"),
        (ENV_MCP_LIST_CACHE_MAX_ENTRIES, "32"),
    ]))
    .expect("config");
    assert_eq!(
        config.mcp.discovery.limits(),
        McpDiscoveryLimits {
            timeout: Duration::from_secs(12),
            max_list_pages: 8,
            max_tools: 100,
            max_cursor_bytes: 1024,
            max_tool_name_bytes: 64,
            max_tool_schema_bytes: 2048,
            max_catalog_bytes: 4096,
            max_page_response_bytes: 8192,
            max_description_chars: 128,
        }
    );
    assert_eq!(config.mcp.discovery.list_cache_ttl_seconds, 15);
    assert_eq!(config.mcp.discovery.list_cache_max_bytes, 1_048_576);
    assert_eq!(config.mcp.discovery.list_cache_max_entries, 32);
    assert_eq!(
        config.mcp.discovery.cache_config(),
        crate::harness::mcp_cache::DiscoveryCacheConfig {
            ttl: Duration::from_secs(15),
            max_entries: 32,
            max_bytes: 1_048_576,
        }
    );
    let debug = format!("{config:?}");
    assert!(debug.contains("discovery: McpDiscoveryConfig"), "{debug}");
}

#[test]
fn mcp_discovery_cache_ttl_zero_disables_caching() {
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_MCP_LIST_CACHE_TTL_SECONDS, "0"),
    ]))
    .expect("config");
    assert_eq!(config.mcp.discovery.list_cache_ttl_seconds, 0);
    assert_eq!(config.mcp.discovery.cache_config().ttl, Duration::ZERO);
}

#[test]
fn mcp_discovery_config_rejects_invalid_limits() {
    for (name, value) in [
        (ENV_MCP_DISCOVERY_TIMEOUT_SECONDS, "0"),
        (ENV_MCP_DISCOVERY_TIMEOUT_SECONDS, "301"),
        (ENV_MCP_DISCOVERY_TIMEOUT_SECONDS, "soon"),
        (ENV_MCP_MAX_LIST_PAGES, "0"),
        (ENV_MCP_MAX_LIST_PAGES, "1025"),
        (ENV_MCP_MAX_LIST_PAGES, "-1"),
        (ENV_MCP_MAX_TOOLS, "0"),
        (ENV_MCP_MAX_TOOLS, "65537"),
        (ENV_MCP_MAX_TOOLS, "many"),
        (ENV_MCP_MAX_CURSOR_BYTES, "0"),
        (ENV_MCP_MAX_CURSOR_BYTES, "1048577"),
        (ENV_MCP_MAX_TOOL_NAME_BYTES, "0"),
        (ENV_MCP_MAX_TOOL_NAME_BYTES, "4097"),
        (ENV_MCP_MAX_TOOL_SCHEMA_BYTES, "0"),
        (ENV_MCP_MAX_TOOL_SCHEMA_BYTES, "16777217"),
        (ENV_MCP_MAX_CATALOG_BYTES, "0"),
        (ENV_MCP_MAX_CATALOG_BYTES, "33554433"),
        (ENV_MCP_MAX_PAGE_RESPONSE_BYTES, "0"),
        (ENV_MCP_MAX_PAGE_RESPONSE_BYTES, "67108865"),
        (ENV_MCP_MAX_DESCRIPTION_CHARS, "0"),
        (ENV_MCP_MAX_DESCRIPTION_CHARS, "65537"),
        (ENV_MCP_LIST_CACHE_TTL_SECONDS, "-1"),
        (ENV_MCP_LIST_CACHE_TTL_SECONDS, "soon"),
        (ENV_MCP_LIST_CACHE_MAX_BYTES, "0"),
        (ENV_MCP_LIST_CACHE_MAX_BYTES, "-1"),
        (ENV_MCP_LIST_CACHE_MAX_ENTRIES, "0"),
        (ENV_MCP_LIST_CACHE_MAX_ENTRIES, "many"),
    ] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (name, value),
        ]))
        .expect_err("invalid MCP discovery setting must fail");
        assert!(
            matches!(error, ConfigError::Invalid { name: actual, .. } if actual == name),
            "{name}={value}: {error:?}"
        );
    }

    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_MCP_MAX_CATALOG_BYTES, "4096"),
        (ENV_MCP_MAX_PAGE_RESPONSE_BYTES, "2048"),
    ]))
    .expect_err("page cap below catalog cap must fail");
    assert!(
        matches!(
            error,
            ConfigError::Invalid { name: actual, .. }
                if actual == ENV_MCP_MAX_PAGE_RESPONSE_BYTES
        ),
        "{error:?}"
    );
}

#[test]
fn mcp_discovery_config_file_keys_layer_with_env() {
    let file = ConfigFile::parse(
        PathBuf::from("runtide.toml"),
        "database_url = \"postgres://db/runtide\"\nmcp_max_tools = 10\nmcp_max_page_response_bytes = 10000000\nmcp_list_cache_ttl_seconds = 0\nmcp_list_cache_max_bytes = 4096\nmcp_list_cache_max_entries = 7\n",
    )
    .expect("config file");
    let loaded = build_loaded_config(
        Some(file),
        ValueSource::File,
        lookup(&[
            (ENV_MCP_MAX_TOOLS, "12"),
            (ENV_MCP_LIST_CACHE_MAX_ENTRIES, "9"),
        ]),
    )
    .expect("loaded config");
    assert_eq!(loaded.config.mcp.discovery.max_tools, 12);
    assert_eq!(
        loaded.config.mcp.discovery.max_page_response_bytes,
        10_000_000
    );
    assert_eq!(loaded.config.mcp.discovery.list_cache_ttl_seconds, 0);
    assert_eq!(loaded.config.mcp.discovery.list_cache_max_bytes, 4096);
    assert_eq!(loaded.config.mcp.discovery.list_cache_max_entries, 9);
}

#[test]
fn mcp_exposure_defaults_overrides_and_per_server_policies_parse() {
    let config = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("config");
    assert_eq!(config.mcp.exposure, McpExposureConfig::default());
    assert_eq!(config.mcp.exposure.load_mode, McpLoadMode::Auto);
    assert_eq!(config.mcp.exposure.max_eager_tools, 24);
    assert_eq!(config.mcp.exposure.max_eager_catalog_bytes, 32_768);
    assert!(config.mcp.exposure.server_policies.is_empty());

    let policies = r#"{
        "HTTPS://MCP.EXAMPLE.COM:443/mcp/?a=1": {
            "load_mode": "essential",
            "max_tools": 16,
            "max_catalog_bytes": 2048,
            "list_cache_ttl_secs": 0
        },
        "http://localhost:9000/mcp": {"load_mode": "discoverable"}
    }"#;
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_MCP_LOAD_MODE, "discoverable"),
        (ENV_MCP_MAX_EAGER_TOOLS, "12"),
        (ENV_MCP_MAX_EAGER_CATALOG_BYTES, "4096"),
        (ENV_MCP_SERVER_POLICIES_JSON, policies),
    ]))
    .expect("config");
    assert_eq!(config.mcp.exposure.load_mode, McpLoadMode::Discoverable);
    assert_eq!(config.mcp.exposure.max_eager_tools, 12);
    assert_eq!(config.mcp.exposure.max_eager_catalog_bytes, 4096);
    let canonical = "https://mcp.example.com/mcp?a=1";
    let policy = config
        .mcp
        .exposure
        .server_policy(canonical)
        .expect("canonical policy");
    assert_eq!(policy.load_mode, Some(McpLoadMode::Essential));
    assert_eq!(policy.max_tools, Some(16));
    assert_eq!(policy.max_catalog_bytes, Some(2048));
    assert_eq!(policy.list_cache_ttl_secs, Some(0));
    assert_eq!(
        config.mcp.exposure.effective_load_mode(canonical),
        McpLoadMode::Essential
    );
    assert_eq!(
        config
            .mcp
            .exposure
            .effective_load_mode("http://localhost:9000/mcp"),
        McpLoadMode::Discoverable
    );
    assert_eq!(
        config
            .mcp
            .exposure
            .effective_load_mode("https://other.example.com/mcp"),
        McpLoadMode::Discoverable
    );

    let base = McpDiscoveryConfig::default().limits();
    let limits = config
        .mcp
        .exposure
        .effective_discovery_limits(base, canonical);
    assert_eq!(limits.max_tools, 16);
    assert_eq!(limits.max_catalog_bytes, 2048);
    assert_eq!(limits.effective_page_cap(), base.max_page_response_bytes);
    let default_ttl = Duration::from_secs(60);
    assert_eq!(
        config
            .mcp
            .exposure
            .effective_cache_ttl(default_ttl, canonical),
        Duration::ZERO
    );
    assert_eq!(
        config
            .mcp
            .exposure
            .effective_cache_ttl(default_ttl, "https://other.example.com/mcp"),
        default_ttl
    );

    // A larger per-server catalog override grows the effective page cap.
    let large = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"max_catalog_bytes": 6000000}}"#,
        ),
    ]))
    .expect("config");
    let limits = large
        .mcp
        .exposure
        .effective_discovery_limits(base, "https://mcp.example.com/mcp");
    assert_eq!(limits.max_catalog_bytes, 6_000_000);
    assert_eq!(
        limits.effective_page_cap(),
        base.max_page_response_bytes.max(12_000_000)
    );

    let debug = format!("{config:?}");
    assert!(debug.contains("exposure: McpExposureConfig"), "{debug}");
}

#[test]
fn mcp_exposure_debug_and_policy_report_redact_url_queries() {
    let secret = "policy-query-secret";
    let policies =
        format!(r#"{{"https://mcp.example.com/mcp?token={secret}": {{"max_tools": 7}}}}"#);
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_MCP_SERVER_POLICIES_JSON, policies.as_str()),
    ]))
    .expect("config");
    let debug = format!("{config:?}");
    assert!(!debug.contains(secret), "{debug}");
    assert!(!debug.contains("mcp.example.com"), "{debug}");
    assert!(debug.contains("server_policy_count: 1"), "{debug}");
    let redacted = config.mcp.exposure.redacted_policies_json();
    assert!(!redacted.contains(secret), "{redacted}");
    assert!(
        redacted.contains("https://mcp.example.com/mcp?<redacted>"),
        "{redacted}"
    );
    assert!(redacted.contains("\"max_tools\":7"), "{redacted}");

    let file = ConfigFile::parse(
        PathBuf::from("runtide.toml"),
        "database_url = \"postgres://db/runtide\"\ndeployment_profile = \"development\"\n",
    )
    .expect("config file");
    let loaded = build_loaded_config(
        Some(file),
        ValueSource::File,
        lookup(&[(ENV_MCP_SERVER_POLICIES_JSON, policies.as_str())]),
    )
    .expect("loaded config");
    let report = render_config_report(&loaded, None, false);
    assert!(report.contains("mcp_load_mode = auto"), "{report}");
    assert!(report.contains("mcp_max_eager_tools = 24"), "{report}");
    assert!(
        report.contains("mcp_max_eager_catalog_bytes = 32768"),
        "{report}"
    );
    assert!(report.contains("mcp_server_policies_json = "), "{report}");
    assert!(!report.contains(secret), "{report}");
}

#[test]
fn mcp_exposure_config_rejects_invalid_values() {
    for (name, value) in [
        (ENV_MCP_LOAD_MODE, "sometimes"),
        (ENV_MCP_LOAD_MODE, "Essential"),
        (ENV_MCP_MAX_EAGER_TOOLS, "0"),
        (ENV_MCP_MAX_EAGER_TOOLS, "1025"),
        (ENV_MCP_MAX_EAGER_TOOLS, "-1"),
        (ENV_MCP_MAX_EAGER_TOOLS, "many"),
        (ENV_MCP_MAX_EAGER_CATALOG_BYTES, "0"),
        (ENV_MCP_MAX_EAGER_CATALOG_BYTES, "16777217"),
        (ENV_MCP_MAX_EAGER_CATALOG_BYTES, "12.5"),
        (ENV_MCP_SERVER_POLICIES_JSON, "not json"),
        (ENV_MCP_SERVER_POLICIES_JSON, "[]"),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"ftp://example.com/mcp": {}}"#,
        ),
        (ENV_MCP_SERVER_POLICIES_JSON, r#"{"not a url": {}}"#),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": []}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"unknown": 1}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"load_mode": 1}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"load_mode": "lazy"}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"max_tools": 0}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"max_tools": -1}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"max_tools": "8"}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"max_catalog_bytes": 0}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"max_catalog_bytes": 1.5}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"list_cache_ttl_secs": -1}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {"list_cache_ttl_secs": "60"}}"#,
        ),
        (
            ENV_MCP_SERVER_POLICIES_JSON,
            r#"{"https://mcp.example.com/mcp": {}, "HTTPS://MCP.EXAMPLE.COM:443/mcp/": {}}"#,
        ),
    ] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (name, value),
        ]))
        .expect_err("invalid MCP exposure setting must fail");
        assert!(
            matches!(error, ConfigError::Invalid { name: actual, .. } if actual == name),
            "{name}={value}: {error:?}"
        );
    }
}

#[test]
fn mcp_exposure_config_file_keys_layer_with_env() {
    let file = ConfigFile::parse(
        PathBuf::from("runtide.toml"),
        "database_url = \"postgres://db/runtide\"\nmcp_load_mode = \"essential\"\nmcp_max_eager_tools = 10\nmcp_max_eager_catalog_bytes = 2048\nmcp_server_policies_json = '{\"https://mcp.example.com/mcp\": {\"list_cache_ttl_secs\": 0}}'\n",
    )
    .expect("config file");
    let loaded = build_loaded_config(
        Some(file),
        ValueSource::File,
        lookup(&[(ENV_MCP_MAX_EAGER_TOOLS, "9")]),
    )
    .expect("loaded config");
    assert_eq!(loaded.config.mcp.exposure.load_mode, McpLoadMode::Essential);
    assert_eq!(loaded.config.mcp.exposure.max_eager_tools, 9);
    assert_eq!(loaded.config.mcp.exposure.max_eager_catalog_bytes, 2048);
    let policy = loaded
        .config
        .mcp
        .exposure
        .server_policy("https://mcp.example.com/mcp")
        .expect("file policy");
    assert_eq!(policy.list_cache_ttl_secs, Some(0));
    assert_eq!(loaded.source("mcp_max_eager_tools"), ValueSource::Env);
    assert_eq!(loaded.source("mcp_load_mode"), ValueSource::File);
}
