// SPDX-License-Identifier: Apache-2.0

//! Effective-setting row construction for `ma-server config check`.

use secrecy::SecretString;

use super::super::schema::{SETTINGS, spec_for_key};
use super::super::{Config, LoadedConfig, ValueSource};

pub(super) const REDACTED: &str = "<redacted>";
pub(super) const UNSET: &str = "<unset>";

#[derive(Debug)]
pub(super) struct SettingRow {
    pub(super) key: &'static str,
    pub(super) env: &'static str,
    pub(super) value: String,
    pub(super) source: ValueSource,
    pub(super) description: &'static str,
}

fn push_row(rows: &mut Vec<SettingRow>, loaded: &LoadedConfig, key: &'static str, value: String) {
    if let Some(spec) = spec_for_key(key) {
        let value = if spec.secret && value != REDACTED && value != UNSET {
            REDACTED.to_owned()
        } else {
            value
        };
        rows.push(SettingRow {
            key: spec.key,
            env: spec.env,
            value,
            source: loaded.source(spec.key),
            description: spec.description,
        });
    }
}

fn push_plain(
    rows: &mut Vec<SettingRow>,
    loaded: &LoadedConfig,
    key: &'static str,
    value: impl Into<String>,
) {
    push_row(rows, loaded, key, value.into());
}

fn push_optional(
    rows: &mut Vec<SettingRow>,
    loaded: &LoadedConfig,
    key: &'static str,
    value: Option<String>,
) {
    push_row(rows, loaded, key, value.unwrap_or_else(|| UNSET.to_owned()));
}

fn push_secret(
    rows: &mut Vec<SettingRow>,
    loaded: &LoadedConfig,
    key: &'static str,
    present: bool,
) {
    let value = if present { REDACTED } else { UNSET };
    push_row(rows, loaded, key, value.to_owned());
}

fn optional_secret(value: &Option<SecretString>) -> bool {
    value.is_some()
}

pub(super) fn build_rows(config: &Config, loaded: &LoadedConfig) -> Vec<SettingRow> {
    let mut rows = Vec::with_capacity(SETTINGS.len());
    push_database_rows(&mut rows, config, loaded);
    push_kms_blob_rows(&mut rows, config, loaded);
    push_provider_rows(&mut rows, config, loaded);
    push_harness_rows(&mut rows, config, loaded);
    push_observability_rows(&mut rows, config, loaded);
    rows
}

fn push_database_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_secret(rows, loaded, "database_url", true);
    push_secret(
        rows,
        loaded,
        "database_background_url",
        optional_secret(&config.database_background_url),
    );
    push_secret(
        rows,
        loaded,
        "database_migrate_url",
        optional_secret(&config.database_migrate_url),
    );
    push_secret(
        rows,
        loaded,
        "database_listen_url",
        optional_secret(&config.database_listen_url),
    );
    push_plain(
        rows,
        loaded,
        "database_pool_mode",
        config.database_pool_mode.as_str(),
    );
    push_plain(
        rows,
        loaded,
        "retention_interval_seconds",
        config.retention_interval_seconds.to_string(),
    );
    push_plain(rows, loaded, "bind_addr", config.bind_addr.to_string());
    push_plain(
        rows,
        loaded,
        "auto_migrate",
        config.auto_migrate.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "lock_connections",
        config.lock_connections.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "max_connections",
        config.max_connections.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "database_acquire_timeout_ms",
        config.database_acquire_timeout_ms.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "max_body_bytes",
        config.max_body_bytes.to_string(),
    );
}

fn push_kms_blob_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(rows, loaded, "kms_provider", config.kms_provider.clone());
    push_secret(
        rows,
        loaded,
        "kms_master_key",
        optional_secret(&config.kms_master_key),
    );
    push_optional(rows, loaded, "vault_addr", config.vault_addr.clone());
    push_secret(
        rows,
        loaded,
        "vault_token",
        optional_secret(&config.vault_token),
    );
    push_optional(
        rows,
        loaded,
        "vault_transit_key",
        config.vault_transit_key.clone(),
    );
    push_optional(
        rows,
        loaded,
        "vault_namespace",
        config.vault_namespace.clone(),
    );
    push_plain(
        rows,
        loaded,
        "dek_cache_ttl_seconds",
        config.dek_cache_ttl_seconds.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "deployment_profile",
        config.deployment_profile.clone(),
    );
    push_plain(rows, loaded, "blob_backend", config.blob_backend.clone());
    push_plain(rows, loaded, "blob_dir", config.blob_dir.clone());
    push_optional(rows, loaded, "s3_endpoint", config.s3_endpoint.clone());
    push_optional(rows, loaded, "s3_bucket", config.s3_bucket.clone());
    push_plain(rows, loaded, "s3_region", config.s3_region.clone());
    push_secret(
        rows,
        loaded,
        "s3_access_key_id",
        config.s3_access_key_id.is_some(),
    );
    push_secret(
        rows,
        loaded,
        "s3_secret_access_key",
        optional_secret(&config.s3_secret_access_key),
    );
}

fn push_provider_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(
        rows,
        loaded,
        "server_base_url",
        config.server_base_url.clone(),
    );
    push_plain(
        rows,
        loaded,
        "model_provider",
        config.model_provider.clone(),
    );
    push_plain(
        rows,
        loaded,
        "model_providers_json",
        format!("{:?}", config.model_providers),
    );
    push_secret(
        rows,
        loaded,
        "anthropic_api_key",
        optional_secret(&config.anthropic_api_key),
    );
    push_plain(
        rows,
        loaded,
        "anthropic_base_url",
        config.anthropic_base_url.clone(),
    );
    let hosts = if config.mcp_allowed_hosts.is_empty() {
        UNSET.to_owned()
    } else {
        config.mcp_allowed_hosts.join(",")
    };
    push_plain(rows, loaded, "mcp_allowed_hosts", hosts);
    push_mcp_discovery_rows(rows, config, loaded);
    push_mcp_exposure_rows(rows, config, loaded);
    let oidc = config.oidc.as_ref();
    push_optional(
        rows,
        loaded,
        "oidc_issuer",
        oidc.map(|oidc| oidc.issuer.clone()),
    );
    push_optional(
        rows,
        loaded,
        "oidc_audience",
        oidc.map(|oidc| oidc.audience.clone()),
    );
    push_optional(
        rows,
        loaded,
        "oidc_jwks_uri",
        oidc.map(|oidc| oidc.jwks_uri.clone()),
    );
    push_optional(
        rows,
        loaded,
        "oidc_workspace_claim",
        oidc.map(|oidc| oidc.workspace_claim.clone()),
    );
    push_optional(
        rows,
        loaded,
        "oidc_roles_claim",
        oidc.map(|oidc| oidc.roles_claim.clone()),
    );
    push_optional(
        rows,
        loaded,
        "oidc_subject_claim",
        oidc.map(|oidc| oidc.subject_claim.clone()),
    );
    push_plain(
        rows,
        loaded,
        "acp_harnesses_json",
        format!("{:?}", config.acp_harnesses),
    );
    push_plain(
        rows,
        loaded,
        "acp_allow_stdio_in_production",
        config.acp_allow_stdio_in_production.to_string(),
    );
    let web_hosts = if config.web.allowed_hosts.is_empty() {
        UNSET.to_owned()
    } else {
        config.web.allowed_hosts.join(",")
    };
    push_plain(rows, loaded, "web_allowed_hosts", web_hosts);
    push_plain(
        rows,
        loaded,
        "web_timeout_seconds",
        config.web.timeout_seconds.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "web_fetch_max_bytes",
        config.web.fetch_max_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "web_fetch_max_redirects",
        config.web.fetch_max_redirects.to_string(),
    );
    push_optional(
        rows,
        loaded,
        "web_search_endpoint",
        config.web.search_endpoint.clone(),
    );
    push_secret(
        rows,
        loaded,
        "web_search_api_key",
        optional_secret(&config.web.search_api_key),
    );
    push_multiagent_rows(rows, config, loaded);
}

fn push_harness_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(
        rows,
        loaded,
        "harness_lease_ttl_seconds",
        config.harness_lease_ttl_seconds.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "harness_max_model_attempts",
        config.harness_max_model_attempts.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "harness_model_timeout_seconds",
        config.harness_model_timeout_seconds.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "harness_concurrency",
        config.harness_concurrency.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "thinking_content_enabled",
        config.thinking_content_enabled.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "thinking_content_max_bytes",
        config.thinking_content_max_bytes.to_string(),
    );
}

fn push_mcp_discovery_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    let mcp = &config.mcp_discovery;
    push_plain(
        rows,
        loaded,
        "mcp_discovery_timeout_seconds",
        mcp.timeout_seconds.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_max_list_pages",
        mcp.max_list_pages.to_string(),
    );
    push_plain(rows, loaded, "mcp_max_tools", mcp.max_tools.to_string());
    push_plain(
        rows,
        loaded,
        "mcp_max_cursor_bytes",
        mcp.max_cursor_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_max_tool_name_bytes",
        mcp.max_tool_name_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_max_tool_schema_bytes",
        mcp.max_tool_schema_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_max_catalog_bytes",
        mcp.max_catalog_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_max_page_response_bytes",
        mcp.max_page_response_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_max_description_chars",
        mcp.max_description_chars.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_list_cache_ttl_seconds",
        mcp.list_cache_ttl_seconds.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_list_cache_max_bytes",
        mcp.list_cache_max_bytes.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "mcp_list_cache_max_entries",
        mcp.list_cache_max_entries.to_string(),
    );
}

fn push_mcp_exposure_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    for (key, value) in super::super::mcp::exposure_row_values(&config.mcp_exposure) {
        push_plain(rows, loaded, key, value);
    }
}

fn push_multiagent_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(
        rows,
        loaded,
        "multiagent_max_concurrent_threads",
        config.multiagent.max_concurrent_threads.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "multiagent_max_threads_per_session",
        config.multiagent.max_threads_per_session.to_string(),
    );
}

fn push_observability_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(rows, loaded, "log_format", config.log_format.as_str());
    push_secret(
        rows,
        loaded,
        "metrics_token",
        optional_secret(&config.metrics_token),
    );
    push_optional(
        rows,
        loaded,
        "otel_exporter_otlp_endpoint",
        config.otel_exporter_otlp_endpoint.clone(),
    );
    push_plain(
        rows,
        loaded,
        "otel_service_name",
        config.otel_service_name.clone(),
    );
    push_plain(
        rows,
        loaded,
        "otel_sample_rate",
        config.otel_sample_rate.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "auth_rate_limit_per_minute",
        config.auth_rate_limit_per_minute.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "auth_max_concurrent",
        config.auth_max_concurrent.to_string(),
    );
}
