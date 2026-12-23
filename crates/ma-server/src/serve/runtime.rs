// SPDX-License-Identifier: Apache-2.0

//! Harness runtime assembly for the long-running server.

use std::sync::Arc;
use std::time::Duration;

use ma_harness::provider::ModelRouteResolver;
use ma_harness::registry::HarnessRegistry;
use ma_server::config::Config;
use ma_server::harness::HarnessRuntime;
use ma_server::harness::mcp_runtime::McpRuntime;
use ma_server::harness::web_runtime::WebRuntime;
use ma_store::Store;
use ma_store::blob::BlobStore;
use ma_store::kms::Kms;

pub(super) fn build_harness_runtime(
    config: &Config,
    background_store: &Store,
    resolver: Arc<dyn ModelRouteResolver>,
    registry: &Arc<HarnessRegistry>,
    preview_store: &Store,
    kms: Arc<dyn Kms>,
    blob: Arc<dyn BlobStore>,
) -> anyhow::Result<HarnessRuntime> {
    Ok(HarnessRuntime::new(
        background_store.clone(),
        resolver,
        format!("ma-server-{}", uuid::Uuid::now_v7().simple()),
        config.harness_lease_ttl_seconds,
        config.harness_max_model_attempts,
        config.harness_model_timeout_seconds,
    )
    .with_registry(Arc::clone(registry))
    .with_preview_store(preview_store.clone())
    .with_thinking_content_policy(config.thinking_content_policy())
    .with_blob(blob)
    .with_mcp(Arc::new(
        McpRuntime::new(
            background_store.clone(),
            kms,
            config.deployment_profile == "production",
            config.mcp_allowed_hosts.clone(),
            Duration::from_secs(config.harness_model_timeout_seconds.max(1)),
        )
        .with_discovery_limits(config.mcp_discovery.limits())
        .with_discovery_cache_config(config.mcp_discovery.cache_config())
        .with_exposure_config(config.mcp_exposure.clone()),
    ))
    .with_web(Arc::new(
        WebRuntime::from_config(config).map_err(anyhow::Error::msg)?,
    ))
    .with_multiagent_quota(config.multiagent.quota()))
}
