// SPDX-License-Identifier: Apache-2.0

//! Environment loading and value parsing for runtime configuration.

use std::str::FromStr;

use secrecy::SecretString;

use super::*;

fn parse_log_format_value(value: Option<String>) -> Result<LogFormat, ConfigError> {
    match value.as_deref().map(str::trim) {
        None | Some("") => Ok(LogFormat::Text),
        Some(value) => LogFormat::parse(value),
    }
}

pub(crate) fn validate_public_url(
    name: &'static str,
    value: &str,
) -> Result<url::Url, ConfigError> {
    let parsed = url::Url::parse(value).map_err(|error| ConfigError::Invalid {
        name,
        reason: error.to_string(),
    })?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ConfigError::Invalid {
            name,
            reason: "expected an http or https URL without credentials, query, or fragment"
                .to_owned(),
        });
    }
    Ok(parsed)
}

/// Reads `MA_LOG_FORMAT` for early startup logging configuration.
#[allow(clippy::disallowed_methods)] // the single boundary allowed to read the environment
pub fn log_format_from_env() -> Result<LogFormat, ConfigError> {
    parse_log_format_value(std::env::var(ENV_LOG_FORMAT).ok())
}

/// Loads optional admin CLI defaults from the process environment.
#[allow(clippy::disallowed_methods)] // the single boundary allowed to read the environment
#[must_use]
pub fn admin_cli_defaults() -> (Option<String>, Option<String>) {
    admin_cli_defaults_from(|name| std::env::var(name).ok())
}

pub(super) fn admin_cli_defaults_from<F>(lookup: F) -> (Option<String>, Option<String>)
where
    F: Fn(&str) -> Option<String>,
{
    // Admin CLI credentials are Runtide-only: never fall back to model-provider
    // variables such as ANTHROPIC_BASE_URL or ANTHROPIC_API_KEY, which point at
    // third-party gateways and must not receive workspace admin keys.
    let base_url = lookup(ENV_CLI_BASE_URL)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    let api_key = lookup(ENV_CLI_API_KEY)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    (base_url, api_key)
}

impl Config {
    #[allow(clippy::too_many_lines)]
    pub(super) fn from_source<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let database_url = SecretString::from(
            lookup(ENV_DATABASE_URL)
                .filter(|value| !value.trim().is_empty())
                .ok_or(ConfigError::Missing(ENV_DATABASE_URL))?,
        );
        let database_background_url =
            optional(&lookup, ENV_DATABASE_BACKGROUND_URL).map(SecretString::from);
        let database_migrate_url =
            optional(&lookup, ENV_DATABASE_MIGRATE_URL).map(SecretString::from);
        let database_listen_url =
            optional(&lookup, ENV_DATABASE_LISTEN_URL).map(SecretString::from);
        let database_pool_mode = match optional(&lookup, ENV_DATABASE_POOL_MODE) {
            None => ma_store::DatabasePoolMode::Direct,
            Some(value) => {
                ma_store::DatabasePoolMode::parse(&value).map_err(|error| ConfigError::Invalid {
                    name: ENV_DATABASE_POOL_MODE,
                    reason: error.to_string(),
                })?
            }
        };
        let retention_interval_seconds = parse_positive::<u64>(
            ENV_RETENTION_INTERVAL_SECONDS,
            optional(&lookup, ENV_RETENTION_INTERVAL_SECONDS),
            DEFAULT_RETENTION_INTERVAL_SECONDS,
        )?;
        let bind_raw =
            optional(&lookup, ENV_BIND_ADDR).unwrap_or_else(|| DEFAULT_BIND_ADDR.to_owned());
        let bind_addr = SocketAddr::from_str(&bind_raw).map_err(|error| ConfigError::Invalid {
            name: ENV_BIND_ADDR,
            reason: error.to_string(),
        })?;
        let (server_base_url, server_base_url_env) = enrollment::parse_server_base_url(&lookup)?;
        let (enrollment_base_url, enrollment_base_url_env) =
            enrollment::parse_enrollment_base_url(&lookup, &server_base_url, server_base_url_env)?;
        let auto_migrate = match optional(&lookup, ENV_AUTO_MIGRATE) {
            None => false,
            Some(value) => parse_bool(ENV_AUTO_MIGRATE, &value)?,
        };
        let max_connections = parse_positive::<u32>(
            ENV_MAX_CONNECTIONS,
            optional(&lookup, ENV_MAX_CONNECTIONS),
            DEFAULT_MAX_CONNECTIONS,
        )?;
        let lock_connections = match optional(&lookup, ENV_LOCK_CONNECTIONS) {
            None => DEFAULT_LOCK_CONNECTIONS,
            Some(value) => parse_u32(ENV_LOCK_CONNECTIONS, &value)?,
        };
        if lock_connections == 0 {
            return Err(ConfigError::Invalid {
                name: ENV_LOCK_CONNECTIONS,
                reason: "must be greater than zero".to_owned(),
            });
        }
        let database_acquire_timeout_ms = parse_positive::<u64>(
            ENV_DATABASE_ACQUIRE_TIMEOUT_MS,
            optional(&lookup, ENV_DATABASE_ACQUIRE_TIMEOUT_MS),
            DEFAULT_DATABASE_ACQUIRE_TIMEOUT_MS,
        )?;
        let database_statement_timeout_ms = parse_bounded_positive::<u64>(
            ENV_DATABASE_STATEMENT_TIMEOUT_MS,
            optional(&lookup, ENV_DATABASE_STATEMENT_TIMEOUT_MS),
            ma_store::DEFAULT_STATEMENT_TIMEOUT_MS,
            ma_store::MAX_STATEMENT_TIMEOUT_MS,
        )?;
        let database_idle_in_transaction_session_timeout_ms = parse_bounded_positive::<u64>(
            ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
            optional(&lookup, ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS),
            ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
            ma_store::MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
        )?;
        let database_max_lifetime_ms = parse_bounded_positive::<u64>(
            ENV_DATABASE_MAX_LIFETIME_MS,
            optional(&lookup, ENV_DATABASE_MAX_LIFETIME_MS),
            ma_store::DEFAULT_MAX_LIFETIME_MS,
            ma_store::MAX_CONNECTION_LIFETIME_MS,
        )?;
        let max_body_bytes = match optional(&lookup, ENV_MAX_BODY_BYTES) {
            None => DEFAULT_MAX_BODY_BYTES,
            Some(value) => parse_usize(ENV_MAX_BODY_BYTES, &value)?,
        };
        if max_body_bytes == 0 {
            return Err(ConfigError::Invalid {
                name: ENV_MAX_BODY_BYTES,
                reason: "must be greater than zero".to_owned(),
            });
        }
        let deployment_profile =
            optional(&lookup, ENV_DEPLOYMENT_PROFILE).unwrap_or_else(|| "production".to_owned());
        if !matches!(deployment_profile.as_str(), "production" | "development") {
            return Err(ConfigError::Invalid {
                name: ENV_DEPLOYMENT_PROFILE,
                reason: "expected production or development".to_owned(),
            });
        }
        let blob_backend =
            optional(&lookup, ENV_BLOB_BACKEND).unwrap_or_else(|| DEFAULT_BLOB_BACKEND.to_owned());
        if !matches!(blob_backend.as_str(), "local" | "s3") {
            return Err(ConfigError::Invalid {
                name: ENV_BLOB_BACKEND,
                reason: "expected local or s3".to_owned(),
            });
        }
        let kms_provider =
            optional(&lookup, ENV_KMS_PROVIDER).unwrap_or_else(|| DEFAULT_KMS_PROVIDER.to_owned());
        if !matches!(kms_provider.as_str(), "local" | "vault") {
            return Err(ConfigError::Invalid {
                name: ENV_KMS_PROVIDER,
                reason: "expected local or vault".to_owned(),
            });
        }
        let log_format = parse_log_format_value(optional(&lookup, ENV_LOG_FORMAT))?;
        let metrics_token = optional(&lookup, ENV_METRICS_TOKEN).map(SecretString::from);
        let otel_exporter_otlp_endpoint = optional(&lookup, ENV_OTEL_EXPORTER_OTLP_ENDPOINT);
        if let Some(endpoint) = &otel_exporter_otlp_endpoint {
            validate_public_url(ENV_OTEL_EXPORTER_OTLP_ENDPOINT, endpoint)?;
        }
        let otel_service_name = optional(&lookup, ENV_OTEL_SERVICE_NAME)
            .unwrap_or_else(|| DEFAULT_OTEL_SERVICE_NAME.to_owned());
        let otel_sample_rate = match optional(&lookup, ENV_OTEL_SAMPLE_RATE) {
            None => DEFAULT_OTEL_SAMPLE_RATE,
            Some(value) => {
                let parsed = value.parse::<f64>().map_err(|error| ConfigError::Invalid {
                    name: ENV_OTEL_SAMPLE_RATE,
                    reason: error.to_string(),
                })?;
                if !parsed.is_finite() || !(0.0..=1.0).contains(&parsed) {
                    return Err(ConfigError::Invalid {
                        name: ENV_OTEL_SAMPLE_RATE,
                        reason: "must be between 0.0 and 1.0".to_owned(),
                    });
                }
                parsed
            }
        };
        let oidc_issuer = optional(&lookup, ENV_OIDC_ISSUER);
        let oidc_audience = optional(&lookup, ENV_OIDC_AUDIENCE);
        let oidc_jwks_uri = optional(&lookup, ENV_OIDC_JWKS_URI);
        let oidc = match (oidc_issuer, oidc_audience, oidc_jwks_uri) {
            (None, None, None) => None,
            (Some(issuer), Some(audience), Some(jwks_uri)) => {
                let issuer = oidc::validate_oidc_issuer(&issuer)?;
                validate_public_url(ENV_OIDC_JWKS_URI, &jwks_uri)?;
                Some(OidcConfig {
                    issuer,
                    audience,
                    jwks_uri,
                    workspace_claim: optional(&lookup, ENV_OIDC_WORKSPACE_CLAIM)
                        .unwrap_or_else(|| DEFAULT_OIDC_WORKSPACE_CLAIM.to_owned()),
                    roles_claim: optional(&lookup, ENV_OIDC_ROLES_CLAIM)
                        .unwrap_or_else(|| DEFAULT_OIDC_ROLES_CLAIM.to_owned()),
                    subject_claim: optional(&lookup, ENV_OIDC_SUBJECT_CLAIM)
                        .unwrap_or_else(|| DEFAULT_OIDC_SUBJECT_CLAIM.to_owned()),
                })
            }
            (issuer, audience, jwks_uri) => {
                let name = if issuer.is_none() {
                    ENV_OIDC_ISSUER
                } else if audience.is_none() {
                    ENV_OIDC_AUDIENCE
                } else {
                    let _ = jwks_uri;
                    ENV_OIDC_JWKS_URI
                };
                return Err(ConfigError::Invalid {
                    name,
                    reason: "MA_OIDC_ISSUER, MA_OIDC_AUDIENCE, and MA_OIDC_JWKS_URI must be set together"
                        .to_owned(),
                });
            }
        };
        let s3_endpoint = optional(&lookup, ENV_S3_ENDPOINT);
        if let Some(endpoint) = &s3_endpoint {
            validate_public_url(ENV_S3_ENDPOINT, endpoint)?;
        }
        let vault_addr = optional(&lookup, ENV_VAULT_ADDR);
        if let Some(address) = &vault_addr {
            validate_public_url(ENV_VAULT_ADDR, address)?;
        }
        let dek_cache_ttl_seconds = match optional(&lookup, ENV_DEK_CACHE_TTL_SECONDS) {
            None => DEFAULT_DEK_CACHE_TTL_SECONDS,
            Some(value) => value
                .trim()
                .parse::<u64>()
                .map_err(|error| ConfigError::Invalid {
                    name: ENV_DEK_CACHE_TTL_SECONDS,
                    reason: error.to_string(),
                })?,
        };
        let auth_rate_limit_per_minute = parse_positive::<u32>(
            ENV_AUTH_RATE_LIMIT_PER_MINUTE,
            optional(&lookup, ENV_AUTH_RATE_LIMIT_PER_MINUTE),
            DEFAULT_AUTH_RATE_LIMIT_PER_MINUTE,
        )?;
        let auth_max_concurrent = parse_positive::<u32>(
            ENV_AUTH_MAX_CONCURRENT,
            optional(&lookup, ENV_AUTH_MAX_CONCURRENT),
            DEFAULT_AUTH_MAX_CONCURRENT,
        )?;
        let acp_harnesses =
            acp::parse_acp_harnesses(optional(&lookup, ENV_ACP_HARNESSES_JSON), &lookup)?;
        let acp_allow_stdio_in_production =
            match optional(&lookup, ENV_ACP_ALLOW_STDIO_IN_PRODUCTION) {
                None => false,
                Some(value) => parse_bool(ENV_ACP_ALLOW_STDIO_IN_PRODUCTION, &value)?,
            };
        let web = web::parse(&lookup)?;
        let mcp_discovery = mcp::parse(&lookup)?;
        let mcp_exposure = mcp::parse_exposure(&lookup)?;
        let multiagent = multiagent::parse(&lookup)?;
        let (anthropic_base_url, anthropic_base_url_env) =
            match optional(&lookup, ENV_MA_ANTHROPIC_BASE_URL) {
                Some(value) => (value, ENV_MA_ANTHROPIC_BASE_URL),
                None => (
                    optional(&lookup, ENV_ANTHROPIC_BASE_URL)
                        .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE_URL.to_owned()),
                    ENV_ANTHROPIC_BASE_URL,
                ),
            };
        validate_public_url(anthropic_base_url_env, &anthropic_base_url)?;
        let (thinking_content_enabled, thinking_content_max_bytes) = thinking::parse(&lookup)?;
        let model_provider = optional(&lookup, ENV_MODEL_PROVIDER)
            .unwrap_or_else(|| DEFAULT_MODEL_PROVIDER.to_owned());
        let anthropic_api_key = optional(&lookup, ENV_MA_ANTHROPIC_API_KEY)
            .or_else(|| optional(&lookup, ENV_ANTHROPIC_API_KEY));
        let (model_providers, model_providers_explicit) = providers::parse(
            optional(&lookup, ENV_MODEL_PROVIDERS_JSON),
            &lookup,
            &deployment_profile,
            &model_provider,
            anthropic_api_key.as_deref(),
            &anthropic_base_url,
        )?;
        Ok(Self {
            bind_addr,
            server_base_url,
            server_base_url_env,
            enrollment_base_url,
            enrollment_base_url_env,
            database_url,
            database_background_url,
            database_migrate_url,
            database_listen_url,
            database_pool_mode,
            retention_interval_seconds,
            auto_migrate,
            max_connections,
            lock_connections,
            database_acquire_timeout_ms,
            database_statement_timeout_ms,
            database_idle_in_transaction_session_timeout_ms,
            database_max_lifetime_ms,
            max_body_bytes,
            kms_provider,
            kms_master_key: optional(&lookup, ENV_KMS_MASTER_KEY).map(SecretString::from),
            vault_addr,
            vault_token: optional(&lookup, ENV_VAULT_TOKEN).map(SecretString::from),
            vault_transit_key: optional(&lookup, ENV_VAULT_TRANSIT_KEY),
            vault_namespace: optional(&lookup, ENV_VAULT_NAMESPACE),
            dek_cache_ttl_seconds,
            deployment_profile,
            blob_backend,
            blob_dir: optional(&lookup, ENV_BLOB_DIR)
                .unwrap_or_else(|| DEFAULT_BLOB_DIR.to_owned()),
            s3_endpoint,
            s3_bucket: optional(&lookup, ENV_S3_BUCKET),
            s3_region: optional(&lookup, ENV_S3_REGION)
                .unwrap_or_else(|| DEFAULT_S3_REGION.to_owned()),
            s3_access_key_id: optional(&lookup, ENV_S3_ACCESS_KEY_ID),
            s3_secret_access_key: optional(&lookup, ENV_S3_SECRET_ACCESS_KEY)
                .map(SecretString::from),
            model_provider,
            model_providers,
            model_providers_explicit,
            anthropic_api_key: anthropic_api_key.map(SecretString::from),
            anthropic_base_url,
            anthropic_base_url_env,
            harness_lease_ttl_seconds: {
                let ttl = parse_positive::<i64>(
                    ENV_HARNESS_LEASE_TTL_SECONDS,
                    optional(&lookup, ENV_HARNESS_LEASE_TTL_SECONDS),
                    DEFAULT_HARNESS_LEASE_TTL_SECONDS,
                )?;
                if ttl < MIN_HARNESS_LEASE_TTL_SECONDS {
                    return Err(ConfigError::Invalid {
                        name: ENV_HARNESS_LEASE_TTL_SECONDS,
                        reason: format!("must be at least {MIN_HARNESS_LEASE_TTL_SECONDS} seconds"),
                    });
                }
                ttl
            },
            harness_max_model_attempts: parse_bounded_positive::<u32>(
                ENV_HARNESS_MAX_MODEL_ATTEMPTS,
                optional(&lookup, ENV_HARNESS_MAX_MODEL_ATTEMPTS),
                DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS,
                MAX_HARNESS_MAX_MODEL_ATTEMPTS,
            )?,
            harness_model_timeout_seconds: parse_bounded_positive::<u64>(
                ENV_HARNESS_MODEL_TIMEOUT_SECONDS,
                optional(&lookup, ENV_HARNESS_MODEL_TIMEOUT_SECONDS),
                DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS,
                MAX_HARNESS_MODEL_TIMEOUT_SECONDS,
            )?,
            harness_concurrency: parse_positive::<u32>(
                ENV_HARNESS_CONCURRENCY,
                optional(&lookup, ENV_HARNESS_CONCURRENCY),
                DEFAULT_HARNESS_CONCURRENCY,
            )?,
            thinking_content_enabled,
            thinking_content_max_bytes,
            mcp_allowed_hosts: optional(&lookup, ENV_MCP_ALLOWED_HOSTS)
                .map(|value| {
                    value
                        .split(',')
                        .map(str::trim)
                        .filter(|host| !host.is_empty())
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            mcp_discovery,
            mcp_exposure,
            oidc,
            log_format,
            metrics_token,
            otel_exporter_otlp_endpoint,
            otel_service_name,
            otel_sample_rate,
            auth_rate_limit_per_minute,
            auth_max_concurrent,
            acp_harnesses,
            acp_allow_stdio_in_production,
            web,
            multiagent,
        })
    }
}

pub(super) fn optional<F>(lookup: &F, name: &'static str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

pub(super) fn parse_bool(name: &'static str, value: &str) -> Result<bool, ConfigError> {
    match value.trim() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        other => Err(ConfigError::Invalid {
            name,
            reason: format!("expected true or false, got {other:?}"),
        }),
    }
}

fn parse_u32(name: &'static str, value: &str) -> Result<u32, ConfigError> {
    value
        .trim()
        .parse::<u32>()
        .map_err(|error| ConfigError::Invalid {
            name,
            reason: error.to_string(),
        })
}

pub(super) fn parse_positive<T>(
    name: &'static str,
    value: Option<String>,
    default: T,
) -> Result<T, ConfigError>
where
    T: FromStr + Ord + Default,
    T::Err: fmt::Display,
{
    match value {
        None => Ok(default),
        Some(value) => match value.trim().parse::<T>() {
            Ok(parsed) if parsed > T::default() => Ok(parsed),
            Ok(_) => Err(ConfigError::Invalid {
                name,
                reason: "must be greater than zero".to_owned(),
            }),
            Err(error) => Err(ConfigError::Invalid {
                name,
                reason: error.to_string(),
            }),
        },
    }
}

pub(super) fn parse_non_negative<T>(
    name: &'static str,
    value: Option<String>,
    default: T,
) -> Result<T, ConfigError>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    match value {
        None => Ok(default),
        Some(value) => value
            .trim()
            .parse::<T>()
            .map_err(|error| ConfigError::Invalid {
                name,
                reason: error.to_string(),
            }),
    }
}

pub(super) fn parse_usize(name: &'static str, value: &str) -> Result<usize, ConfigError> {
    value
        .trim()
        .parse::<usize>()
        .map_err(|error| ConfigError::Invalid {
            name,
            reason: error.to_string(),
        })
}
