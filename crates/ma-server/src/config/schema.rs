// SPDX-License-Identifier: Apache-2.0

//! Documented configuration-file keys and environment variable mappings.

use super::*;

mod provider;
mod timeouts;

/// One supported configuration-file key and its environment mapping.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SettingSpec {
    pub(crate) key: &'static str,
    pub(crate) env: &'static str,
    pub(crate) aliases: &'static [&'static str],
    pub(crate) secret: bool,
    pub(crate) description: &'static str,
}

pub(crate) const fn plain(
    key: &'static str,
    env: &'static str,
    description: &'static str,
) -> SettingSpec {
    SettingSpec {
        key,
        env,
        aliases: &[],
        secret: false,
        description,
    }
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
    SettingSpec {
        key: "database_url",
        env: ENV_DATABASE_URL,
        aliases: &[],
        secret: true,
        description: "Primary Postgres connection string for the application role.",
    },
    SettingSpec {
        key: "database_background_url",
        env: ENV_DATABASE_BACKGROUND_URL,
        aliases: &[],
        secret: true,
        description: "Optional privileged/BYPASSRLS connection string for background workers; required in production.",
    },
    SettingSpec {
        key: "database_migrate_url",
        env: ENV_DATABASE_MIGRATE_URL,
        aliases: &[],
        secret: true,
        description: "Optional privileged connection string used by migrate and constraint validation.",
    },
    SettingSpec {
        key: "database_listen_url",
        env: ENV_DATABASE_LISTEN_URL,
        aliases: &[],
        secret: true,
        description: "Direct Postgres URL used for LISTEN/NOTIFY; required with transaction_pooler.",
    },
    plain(
        "database_pool_mode",
        ENV_DATABASE_POOL_MODE,
        "Postgres pool topology: direct or transaction_pooler.",
    ),
    plain(
        "retention_interval_seconds",
        ENV_RETENTION_INTERVAL_SECONDS,
        "Seconds between retention and tombstone sweep runs (must be positive).",
    ),
    plain(
        "bind_addr",
        ENV_BIND_ADDR,
        "HTTP listen socket address, for example 0.0.0.0:8080.",
    ),
    plain(
        "auto_migrate",
        ENV_AUTO_MIGRATE,
        "Apply pending migrations at startup; must be false in production.",
    ),
    plain(
        "lock_connections",
        ENV_LOCK_CONNECTIONS,
        "Size of the separate idempotency advisory-lock pool (must be positive).",
    ),
    plain(
        "max_connections",
        ENV_MAX_CONNECTIONS,
        "Maximum handler Postgres pool connections (must be positive).",
    ),
    plain(
        "database_acquire_timeout_ms",
        ENV_DATABASE_ACQUIRE_TIMEOUT_MS,
        "Postgres pool acquire timeout in milliseconds (must be positive).",
    ),
    plain(
        "max_body_bytes",
        ENV_MAX_BODY_BYTES,
        "Maximum HTTP request body size in bytes (must be positive).",
    ),
    plain(
        "kms_provider",
        ENV_KMS_PROVIDER,
        "KMS provider: local or vault; vault is required in production.",
    ),
    SettingSpec {
        key: "kms_master_key",
        env: ENV_KMS_MASTER_KEY,
        aliases: &[],
        secret: true,
        description: "Development KMS master secret; required when kms_provider is local.",
    },
    SettingSpec {
        key: "vault_addr",
        env: ENV_VAULT_ADDR,
        aliases: &[],
        secret: false,
        description: "HashiCorp Vault base URL for the Transit KMS adapter.",
    },
    SettingSpec {
        key: "vault_token",
        env: ENV_VAULT_TOKEN,
        aliases: &[],
        secret: true,
        description: "HashiCorp Vault token for the Transit KMS adapter.",
    },
    SettingSpec {
        key: "vault_transit_key",
        env: ENV_VAULT_TRANSIT_KEY,
        aliases: &[],
        secret: false,
        description: "HashiCorp Vault Transit key name.",
    },
    SettingSpec {
        key: "vault_namespace",
        env: ENV_VAULT_NAMESPACE,
        aliases: &[],
        secret: false,
        description: "Optional HashiCorp Vault namespace header.",
    },
    plain(
        "dek_cache_ttl_seconds",
        ENV_DEK_CACHE_TTL_SECONDS,
        "TTL in seconds for the in-process DEK cache (0 disables caching).",
    ),
    SettingSpec {
        key: "deployment_profile",
        env: ENV_DEPLOYMENT_PROFILE,
        aliases: &[],
        secret: false,
        description: "Deployment profile: production or development.",
    },
    SettingSpec {
        key: "blob_backend",
        env: ENV_BLOB_BACKEND,
        aliases: &[],
        secret: false,
        description: "Blob backend: local or s3; s3 is required in production.",
    },
    SettingSpec {
        key: "blob_dir",
        env: ENV_BLOB_DIR,
        aliases: &[],
        secret: false,
        description: "Local blob root directory used when blob_backend is local.",
    },
    SettingSpec {
        key: "s3_endpoint",
        env: ENV_S3_ENDPOINT,
        aliases: &[],
        secret: false,
        description: "S3-compatible endpoint URL; https is required in production.",
    },
    SettingSpec {
        key: "s3_bucket",
        env: ENV_S3_BUCKET,
        aliases: &[],
        secret: false,
        description: "S3 bucket name.",
    },
    SettingSpec {
        key: "s3_region",
        env: ENV_S3_REGION,
        aliases: &[],
        secret: false,
        description: "S3 signing region.",
    },
    SettingSpec {
        key: "s3_access_key_id",
        env: ENV_S3_ACCESS_KEY_ID,
        aliases: &[],
        secret: true,
        description: "S3 access key id (redacted in reports).",
    },
    SettingSpec {
        key: "s3_secret_access_key",
        env: ENV_S3_SECRET_ACCESS_KEY,
        aliases: &[],
        secret: true,
        description: "S3 secret access key (redacted in reports).",
    },
    SettingSpec {
        key: "server_base_url",
        env: ENV_SERVER_BASE_URL,
        aliases: &[ENV_CLI_BASE_URL],
        secret: false,
        description: "Public base URL for absolute server URLs; falls back to MA_BASE_URL.",
    },
    plain(
        "enrollment_base_url",
        ENV_ENROLLMENT_BASE_URL,
        "Public base URL for user-profile enrollment links; defaults to server_base_url.",
    ),
    SettingSpec {
        key: "harness_lease_ttl_seconds",
        env: ENV_HARNESS_LEASE_TTL_SECONDS,
        aliases: &[],
        secret: false,
        description: "Harness run lease TTL in seconds (minimum 3).",
    },
    SettingSpec {
        key: "harness_max_model_attempts",
        env: ENV_HARNESS_MAX_MODEL_ATTEMPTS,
        aliases: &[],
        secret: false,
        description: "Maximum model attempts per harness step (range 1-10).",
    },
    SettingSpec {
        key: "harness_model_timeout_seconds",
        env: ENV_HARNESS_MODEL_TIMEOUT_SECONDS,
        aliases: &[],
        secret: false,
        description: "Per-attempt model timeout in seconds (range 1-3600).",
    },
    SettingSpec {
        key: "harness_concurrency",
        env: ENV_HARNESS_CONCURRENCY,
        aliases: &[],
        secret: false,
        description: "Number of concurrent harness run workers (must be positive).",
    },
    plain(
        "thinking_content_enabled",
        ENV_THINKING_CONTENT_ENABLED,
        "Deployment-default enablement for the optional runtide.thinking extension events and previews; workspaces may override through GET/PATCH /v1/runtide/runtime-settings (default false).",
    ),
    plain(
        "thinking_content_max_bytes",
        ENV_THINKING_CONTENT_MAX_BYTES,
        "Deployment-default maximum UTF-8 bytes persisted or previewed per readable thinking block (1024-1048576); workspace-overridable through runtime settings.",
    ),
    SettingSpec {
        key: "mcp_allowed_hosts",
        env: ENV_MCP_ALLOWED_HOSTS,
        aliases: &[],
        secret: false,
        description: "Comma-separated MCP hostnames allowed to resolve privately in production.",
    },
    plain(
        "mcp_discovery_timeout_seconds",
        ENV_MCP_DISCOVERY_TIMEOUT_SECONDS,
        "Single overall MCP discovery deadline in seconds (range 1-300).",
    ),
    plain(
        "mcp_max_list_pages",
        ENV_MCP_MAX_LIST_PAGES,
        "Maximum MCP tools/list pages per server (range 1-1024).",
    ),
    plain(
        "mcp_max_tools",
        ENV_MCP_MAX_TOOLS,
        "Maximum MCP tools accepted per server (range 1-65536).",
    ),
    plain(
        "mcp_max_cursor_bytes",
        ENV_MCP_MAX_CURSOR_BYTES,
        "Maximum MCP nextCursor size in UTF-8 bytes (range 1-1048576).",
    ),
    plain(
        "mcp_max_tool_name_bytes",
        ENV_MCP_MAX_TOOL_NAME_BYTES,
        "Maximum MCP tool name size in UTF-8 bytes (range 1-4096).",
    ),
    plain(
        "mcp_max_tool_schema_bytes",
        ENV_MCP_MAX_TOOL_SCHEMA_BYTES,
        "Maximum compact MCP tool schema size in bytes (range 1-16777216).",
    ),
    plain(
        "mcp_max_catalog_bytes",
        ENV_MCP_MAX_CATALOG_BYTES,
        "Maximum accumulated MCP catalog size per server (range 1-33554432).",
    ),
    plain(
        "mcp_max_page_response_bytes",
        ENV_MCP_MAX_PAGE_RESPONSE_BYTES,
        "Maximum raw MCP page response size in bytes (range 1-67108864, at least mcp_max_catalog_bytes).",
    ),
    plain(
        "mcp_max_description_chars",
        ENV_MCP_MAX_DESCRIPTION_CHARS,
        "Maximum sanitized MCP description length in characters (range 1-65536).",
    ),
    plain(
        "mcp_list_cache_ttl_seconds",
        ENV_MCP_LIST_CACHE_TTL_SECONDS,
        "Successful MCP discovery cache TTL in seconds (non-negative; 0 disables caching).",
    ),
    plain(
        "mcp_list_cache_max_bytes",
        ENV_MCP_LIST_CACHE_MAX_BYTES,
        "Global MCP discovery cache weight cap in bytes with LRU eviction (positive).",
    ),
    plain(
        "mcp_list_cache_max_entries",
        ENV_MCP_LIST_CACHE_MAX_ENTRIES,
        "Global MCP discovery cache entry cap with LRU eviction (positive).",
    ),
    SettingSpec {
        key: "oidc_issuer",
        env: ENV_OIDC_ISSUER,
        aliases: &[],
        secret: false,
        description: "OIDC/JWT expected token issuer; set together with audience and JWKS URI.",
    },
    SettingSpec {
        key: "oidc_audience",
        env: ENV_OIDC_AUDIENCE,
        aliases: &[],
        secret: false,
        description: "OIDC/JWT expected token audience.",
    },
    SettingSpec {
        key: "oidc_jwks_uri",
        env: ENV_OIDC_JWKS_URI,
        aliases: &[],
        secret: false,
        description: "OIDC/JWT JWKS document URL used to fetch signing keys.",
    },
    SettingSpec {
        key: "oidc_workspace_claim",
        env: ENV_OIDC_WORKSPACE_CLAIM,
        aliases: &[],
        secret: false,
        description: "OIDC claim name carrying the workspace identifier.",
    },
    SettingSpec {
        key: "oidc_roles_claim",
        env: ENV_OIDC_ROLES_CLAIM,
        aliases: &[],
        secret: false,
        description: "OIDC claim name carrying role names.",
    },
    SettingSpec {
        key: "oidc_subject_claim",
        env: ENV_OIDC_SUBJECT_CLAIM,
        aliases: &[],
        secret: false,
        description: "OIDC claim name carrying the external subject.",
    },
    SettingSpec {
        key: "log_format",
        env: ENV_LOG_FORMAT,
        aliases: &[],
        secret: false,
        description: "Structured logging format: text or json.",
    },
    SettingSpec {
        key: "metrics_token",
        env: ENV_METRICS_TOKEN,
        aliases: &[],
        secret: true,
        description: "Optional bearer token protecting GET /metrics (redacted in reports).",
    },
    SettingSpec {
        key: "otel_exporter_otlp_endpoint",
        env: ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
        aliases: &[],
        secret: false,
        description: "Optional OTLP/HTTP traces endpoint.",
    },
    SettingSpec {
        key: "otel_service_name",
        env: ENV_OTEL_SERVICE_NAME,
        aliases: &[],
        secret: false,
        description: "Service name attached to exported spans.",
    },
    SettingSpec {
        key: "otel_sample_rate",
        env: ENV_OTEL_SAMPLE_RATE,
        aliases: &[],
        secret: false,
        description: "Fraction of requests sampled for traces (0.0..=1.0).",
    },
    SettingSpec {
        key: "auth_rate_limit_per_minute",
        env: ENV_AUTH_RATE_LIMIT_PER_MINUTE,
        aliases: &[],
        secret: false,
        description: "Per-client pre-auth request budget per minute.",
    },
    SettingSpec {
        key: "auth_max_concurrent",
        env: ENV_AUTH_MAX_CONCURRENT,
        aliases: &[],
        secret: false,
        description: "Global concurrent pre-auth attempts.",
    },
    SettingSpec {
        key: "acp_harnesses_json",
        env: ENV_ACP_HARNESSES_JSON,
        aliases: &[],
        secret: false,
        description: "JSON array of standard Zed ACP v1 harness drivers (rendered with secret fields redacted).",
    },
    SettingSpec {
        key: "acp_allow_stdio_in_production",
        env: ENV_ACP_ALLOW_STDIO_IN_PRODUCTION,
        aliases: &[],
        secret: false,
        description: "Explicit operator opt-in for stdio ACP commands in production.",
    },
    SettingSpec {
        key: "web_allowed_hosts",
        env: ENV_WEB_ALLOWED_HOSTS,
        aliases: &[],
        secret: false,
        description: "Comma-separated web tool hostnames allowed to resolve privately in production.",
    },
    SettingSpec {
        key: "web_timeout_seconds",
        env: ENV_WEB_TIMEOUT_SECONDS,
        aliases: &[],
        secret: false,
        description: "Per-operation timeout in seconds for web_fetch and web_search (range 1-300).",
    },
    SettingSpec {
        key: "web_fetch_max_bytes",
        env: ENV_WEB_FETCH_MAX_BYTES,
        aliases: &[],
        secret: false,
        description: "Maximum response bytes read for one web_fetch request (range 1-16777216).",
    },
    SettingSpec {
        key: "web_fetch_max_redirects",
        env: ENV_WEB_FETCH_MAX_REDIRECTS,
        aliases: &[],
        secret: false,
        description: "Maximum redirects followed by one web_fetch request (range 0-10).",
    },
    SettingSpec {
        key: "web_search_endpoint",
        env: ENV_WEB_SEARCH_ENDPOINT,
        aliases: &[],
        secret: false,
        description: "Tavily-compatible JSON search endpoint for web_search; unset disables the tool.",
    },
    SettingSpec {
        key: "web_search_api_key",
        env: ENV_WEB_SEARCH_API_KEY,
        aliases: &[],
        secret: true,
        description: "Optional bearer API key for the web_search endpoint (redacted in reports).",
    },
    SettingSpec {
        key: "multiagent_max_concurrent_threads",
        env: ENV_MULTIAGENT_MAX_CONCURRENT_THREADS,
        aliases: &[],
        secret: false,
        description: "Maximum active unsettled child delegations per multiagent session (1-25).",
    },
    SettingSpec {
        key: "multiagent_max_threads_per_session",
        env: ENV_MULTIAGENT_MAX_THREADS_PER_SESSION,
        aliases: &[],
        secret: false,
        description: "Maximum total child threads created per multiagent session (1-1000).",
    },
];

pub(crate) fn settings() -> impl Iterator<Item = &'static SettingSpec> {
    SETTINGS
        .iter()
        .chain(timeouts::SETTINGS)
        .chain(provider::SETTINGS)
        .chain(mcp::EXPOSURE_SETTINGS)
}

/// Returns the setting specification for a documented configuration-file key.
pub(crate) fn spec_for_key(key: &str) -> Option<&'static SettingSpec> {
    settings().find(|spec| spec.key == key)
}

/// Returns the setting specification for a canonical environment variable or alias.
pub(crate) fn spec_for_env(name: &str) -> Option<&'static SettingSpec> {
    settings().find(|spec| spec.env == name || spec.aliases.contains(&name))
}
