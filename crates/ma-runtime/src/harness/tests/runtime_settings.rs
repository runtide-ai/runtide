// SPDX-License-Identifier: Apache-2.0

//! Typed workspace runtime settings validation and harness effective policy.

use std::sync::Arc;
use std::time::Duration;

use ma_harness::provider::{ModelProviderRoute, ProviderFailure};
use ma_harness::thinking::ThinkingContentPolicy;
use ma_store::Store;
use ma_store::harness::MultiagentQuota;
use serde_json::json;

use crate::harness::HarnessRuntime;
use crate::runtime_settings::{RuntimeSettings, RuntimeSettingsOverrides};

struct NoRoute;

impl ma_harness::provider::ModelRouteResolver for NoRoute {
    fn resolve(
        &self,
        _model: &serde_json::Value,
    ) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Err(ProviderFailure {
            message: "no route".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })
    }
}

#[test]
fn runtime_settings_cover_all_keys_roundtrip_and_validation() {
    let defaults = RuntimeSettings::default();
    let effective = defaults
        .apply_overrides(&RuntimeSettingsOverrides::default())
        .expect("defaults valid");
    assert_eq!(effective, defaults);
    let values = effective.to_json();
    assert_eq!(values.as_object().map(serde_json::Map::len), Some(21));
    assert_eq!(values["thinking_content_enabled"], false);
    assert_eq!(values["thinking_content_max_bytes"], 65_536);
    assert_eq!(values["harness_max_model_attempts"], 3);
    assert_eq!(values["harness_model_timeout_seconds"], 300);
    assert_eq!(values["multiagent_max_concurrent_threads"], 8);
    assert_eq!(values["multiagent_max_threads_per_session"], 64);
    assert_eq!(values["mcp_load_mode"], "auto");
    assert_eq!(values["web_fetch_max_redirects"], 3);

    let patch = json!({
        "thinking_content_enabled": true,
        "thinking_content_max_bytes": 1024,
        "harness_max_model_attempts": 5,
        "harness_model_timeout_seconds": 7,
        "multiagent_max_concurrent_threads": 3,
        "multiagent_max_threads_per_session": 10,
        "mcp_discovery_timeout_seconds": 11,
        "mcp_max_list_pages": 12,
        "mcp_max_tools": 13,
        "mcp_max_cursor_bytes": 14,
        "mcp_max_tool_name_bytes": 15,
        "mcp_max_tool_schema_bytes": 16,
        "mcp_max_catalog_bytes": 17,
        "mcp_max_page_response_bytes": 18,
        "mcp_max_description_chars": 19,
        "mcp_load_mode": "essential",
        "mcp_max_eager_tools": 20,
        "mcp_max_eager_catalog_bytes": 21,
        "web_timeout_seconds": 22,
        "web_fetch_max_bytes": 23,
        "web_fetch_max_redirects": 4,
    });
    let overrides = RuntimeSettingsOverrides::default()
        .patched(&patch)
        .expect("valid patch");
    assert_eq!(overrides.to_json(), patch);
    let effective = defaults.apply_overrides(&overrides).expect("effective");
    let values = effective.to_json();
    assert_eq!(values, patch);

    let stored = RuntimeSettingsOverrides::from_stored_json(&patch).expect("stored parse");
    assert_eq!(stored, overrides);

    // Every key accepts null to clear its override.
    let mut clear = serde_json::Map::new();
    for key in patch.as_object().expect("patch object").keys() {
        clear.insert(key.clone(), serde_json::Value::Null);
    }
    let cleared = overrides
        .patched(&serde_json::Value::Object(clear))
        .expect("clear patch");
    assert!(cleared.is_empty());
    assert_eq!(
        defaults.apply_overrides(&cleared).expect("defaults"),
        defaults
    );

    let maxima = json!({
        "thinking_content_enabled": true,
        "thinking_content_max_bytes": 1_048_576,
        "harness_max_model_attempts": 10,
        "harness_model_timeout_seconds": 3_600,
        "multiagent_max_concurrent_threads": 25,
        "multiagent_max_threads_per_session": 1_000,
        "mcp_discovery_timeout_seconds": 300,
        "mcp_max_list_pages": 1_024,
        "mcp_max_tools": 65_536,
        "mcp_max_cursor_bytes": 1_048_576,
        "mcp_max_tool_name_bytes": 4_096,
        "mcp_max_tool_schema_bytes": 16_777_216,
        "mcp_max_catalog_bytes": 33_554_432,
        "mcp_max_page_response_bytes": 67_108_864,
        "mcp_max_description_chars": 65_536,
        "mcp_load_mode": "discoverable",
        "mcp_max_eager_tools": 1_024,
        "mcp_max_eager_catalog_bytes": 16_777_216,
        "web_timeout_seconds": 300,
        "web_fetch_max_bytes": 16_777_216,
        "web_fetch_max_redirects": 10,
    });
    let at_max = RuntimeSettingsOverrides::default()
        .patched(&maxima)
        .expect("maximum values accepted");
    assert_eq!(at_max.to_json(), maxima);
    assert_eq!(
        RuntimeSettingsOverrides::from_stored_json(&maxima).expect("stored maxima"),
        at_max
    );
    let effective = defaults.apply_overrides(&at_max).expect("maxima effective");
    assert_eq!(effective.to_json(), maxima);

    let rejected = [
        json!({"unknown_key": 1}),
        json!({"thinking_content_enabled": "true"}),
        json!({"thinking_content_max_bytes": 1023}),
        json!({"thinking_content_max_bytes": 1_048_577}),
        json!({"harness_max_model_attempts": 0}),
        json!({"harness_max_model_attempts": 11}),
        json!({"harness_model_timeout_seconds": 0}),
        json!({"harness_model_timeout_seconds": 3_601}),
        json!({"multiagent_max_concurrent_threads": 26}),
        json!({"multiagent_max_threads_per_session": 1001}),
        json!({"mcp_discovery_timeout_seconds": 301}),
        json!({"mcp_max_list_pages": 1_025}),
        json!({"mcp_max_tools": 0}),
        json!({"mcp_max_tools": 65_537}),
        json!({"mcp_max_cursor_bytes": 1_048_577}),
        json!({"mcp_max_tool_name_bytes": 4_097}),
        json!({"mcp_max_tool_schema_bytes": 16_777_217}),
        json!({"mcp_max_catalog_bytes": 33_554_433}),
        json!({"mcp_max_page_response_bytes": 67_108_865}),
        json!({"mcp_max_description_chars": 65_537}),
        json!({"mcp_max_eager_tools": 1_025}),
        json!({"mcp_max_eager_catalog_bytes": 16_777_217}),
        json!({"mcp_load_mode": "eager"}),
        json!({"web_timeout_seconds": 0}),
        json!({"web_timeout_seconds": 301}),
        json!({"web_fetch_max_bytes": 16_777_217}),
        json!({"web_fetch_max_redirects": 11}),
        json!({"web_fetch_max_redirects": -1}),
        json!({"web_fetch_max_bytes": 1.5}),
    ];
    for bad in &rejected {
        assert!(
            RuntimeSettingsOverrides::default().patched(bad).is_err(),
            "{bad}"
        );
        assert!(
            RuntimeSettingsOverrides::from_stored_json(bad).is_err(),
            "{bad}"
        );
    }
    assert!(
        RuntimeSettingsOverrides::from_stored_json(&json!({"thinking_content_enabled": null}))
            .is_err()
    );
    let tolerant = RuntimeSettingsOverrides::from_stored_json_tolerant(&json!({
        "thinking_content_enabled": true,
        "web_timeout_seconds": 0,
        "unknown_key": 1,
        "mcp_max_tools": null,
    }));
    assert_eq!(tolerant.thinking_content_enabled, Some(true));
    assert_eq!(tolerant.web_timeout_seconds, None);
    assert_eq!(tolerant.mcp_max_tools, None);
    assert_eq!(
        tolerant.to_json(),
        json!({"thinking_content_enabled": true})
    );
    assert!(RuntimeSettingsOverrides::from_stored_json_tolerant(&json!([])).is_empty());

    let mut over_limit = defaults;
    over_limit.web_timeout_seconds = 301;
    assert!(over_limit.validate().is_err());
    let mut at_limit = defaults;
    at_limit.web_timeout_seconds = 300;
    assert_eq!(at_limit.validate().expect("at limit"), at_limit);

    // Cross-field validation runs on the merged effective values.
    let catalog_too_large = RuntimeSettingsOverrides::default()
        .patched(&json!({"mcp_max_catalog_bytes": 8_388_609}))
        .expect("individually valid");
    assert!(
        defaults.apply_overrides(&catalog_too_large).is_err(),
        "page response must cover effective catalog bytes"
    );
    let paired = RuntimeSettingsOverrides::default()
        .patched(&json!({
            "mcp_max_catalog_bytes": 9_000_000,
            "mcp_max_page_response_bytes": 9_000_000,
        }))
        .expect("paired patch");
    let effective = defaults.apply_overrides(&paired).expect("merged valid");
    assert_eq!(effective.mcp_max_catalog_bytes, 9_000_000);
    assert_eq!(effective.mcp_max_page_response_bytes, 9_000_000);
}

#[tokio::test]
async fn harness_resolves_effective_policy_from_workspace_overrides() {
    let store = Store::connect_lazy("postgres://localhost/runtide").expect("lazy store");
    let runtime = HarnessRuntime::new(store, Arc::new(NoRoute), "owner".to_owned(), 30, 2, 10)
        .with_thinking_content_policy(ThinkingContentPolicy {
            enabled: false,
            max_bytes: 4_096,
        })
        .with_multiagent_quota(MultiagentQuota {
            max_concurrent_threads: 8,
            max_threads_per_session: 64,
        });

    let base = runtime.resolve_step_settings(RuntimeSettingsOverrides::default());
    assert_eq!(base.max_model_attempts, 2);
    assert_eq!(base.model_timeout, Duration::from_secs(10));
    assert!(!base.thinking_content.enabled);
    assert_eq!(base.thinking_content.max_bytes, 4_096);
    assert_eq!(base.multiagent_quota.max_concurrent_threads, 8);
    assert_eq!(base.multiagent_quota.max_threads_per_session, 64);

    let overrides = RuntimeSettingsOverrides {
        thinking_content_enabled: Some(true),
        thinking_content_max_bytes: Some(1_024),
        harness_max_model_attempts: Some(5),
        harness_model_timeout_seconds: Some(3),
        multiagent_max_concurrent_threads: Some(2),
        multiagent_max_threads_per_session: Some(9),
        ..RuntimeSettingsOverrides::default()
    };
    let effective = runtime.resolve_step_settings(overrides);
    assert_eq!(effective.max_model_attempts, 5);
    assert_eq!(effective.model_timeout, Duration::from_secs(3));
    assert!(effective.thinking_content.enabled);
    assert_eq!(effective.thinking_content.max_bytes, 1_024);
    assert_eq!(effective.multiagent_quota.max_concurrent_threads, 2);
    assert_eq!(effective.multiagent_quota.max_threads_per_session, 9);
    assert_eq!(effective.overrides, overrides);
}
