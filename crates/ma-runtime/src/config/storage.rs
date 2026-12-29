// SPDX-License-Identifier: Apache-2.0

//! Typed KMS, DEK cache, and blob storage backend configuration.

use std::fmt;

use secrecy::SecretString;

use super::ConfigError;
use super::check::rows::{SettingRow, optional_secret, push_optional, push_plain, push_secret};
use super::env::{optional, validate_public_url};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};
use super::validate::require_https;

pub(crate) const ENV_KMS_PROVIDER: &str = "MA_KMS_PROVIDER";
pub(crate) const ENV_KMS_MASTER_KEY: &str = "MA_KMS_MASTER_KEY";
pub(crate) const ENV_VAULT_ADDR: &str = "MA_VAULT_ADDR";
pub(crate) const ENV_VAULT_TOKEN: &str = "MA_VAULT_TOKEN";
pub(crate) const ENV_VAULT_TRANSIT_KEY: &str = "MA_VAULT_TRANSIT_KEY";
pub(crate) const ENV_VAULT_NAMESPACE: &str = "MA_VAULT_NAMESPACE";
pub(crate) const ENV_DEK_CACHE_TTL_SECONDS: &str = "MA_DEK_CACHE_TTL_SECONDS";
pub(crate) const ENV_BLOB_BACKEND: &str = "MA_BLOB_BACKEND";
pub(crate) const ENV_BLOB_DIR: &str = "MA_BLOB_DIR";
pub(crate) const ENV_S3_ENDPOINT: &str = "MA_S3_ENDPOINT";
pub(crate) const ENV_S3_BUCKET: &str = "MA_S3_BUCKET";
pub(crate) const ENV_S3_REGION: &str = "MA_S3_REGION";
pub(crate) const ENV_S3_ACCESS_KEY_ID: &str = "MA_S3_ACCESS_KEY_ID";
pub(crate) const ENV_S3_SECRET_ACCESS_KEY: &str = "MA_S3_SECRET_ACCESS_KEY";

const DEFAULT_KMS_PROVIDER: &str = "local";
pub(super) const DEFAULT_DEK_CACHE_TTL_SECONDS: u64 = ma_store::DEFAULT_DEK_CACHE_TTL_SECONDS;
const DEFAULT_BLOB_BACKEND: &str = "local";
pub(super) const DEFAULT_BLOB_DIR: &str = "./data/blobs";
pub(super) const DEFAULT_S3_REGION: &str = "us-east-1";

/// KMS and object-storage backend configuration.
#[derive(Clone)]
pub struct StorageConfig {
    /// KMS provider: `local` or `vault`.
    pub kms_provider: String,
    /// Master secret for the development KMS implementation.
    pub kms_master_key: Option<SecretString>,
    /// HashiCorp Vault base URL for the Transit KMS adapter.
    pub vault_addr: Option<String>,
    /// HashiCorp Vault token for the Transit KMS adapter.
    pub vault_token: Option<SecretString>,
    /// HashiCorp Vault Transit key name.
    pub vault_transit_key: Option<String>,
    /// Optional HashiCorp Vault namespace.
    pub vault_namespace: Option<String>,
    /// TTL in seconds for the in-process zeroizing DEK cache (`0` disables caching;
    /// values above `MAX_DEK_CACHE_TTL_SECONDS` are clamped to that maximum).
    pub dek_cache_ttl_seconds: u64,
    /// Blob backend: `local` or `s3`.
    pub blob_backend: String,
    /// Local blob directory.
    pub blob_dir: String,
    /// S3-compatible endpoint.
    pub s3_endpoint: Option<String>,
    /// S3 bucket.
    pub s3_bucket: Option<String>,
    /// S3 region.
    pub s3_region: String,
    /// S3 access key id.
    pub s3_access_key_id: Option<String>,
    /// S3 secret access key.
    pub s3_secret_access_key: Option<SecretString>,
}

impl fmt::Debug for StorageConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageConfig")
            .field("kms_provider", &self.kms_provider)
            .field(
                "kms_master_key",
                &self.kms_master_key.as_ref().map(|_| "<redacted>"),
            )
            .field("vault_addr", &self.vault_addr)
            .field(
                "vault_token",
                &self.vault_token.as_ref().map(|_| "<redacted>"),
            )
            .field("vault_transit_key", &self.vault_transit_key)
            .field("vault_namespace", &self.vault_namespace)
            .field("dek_cache_ttl_seconds", &self.dek_cache_ttl_seconds)
            .field("blob_backend", &self.blob_backend)
            .field("blob_dir", &self.blob_dir)
            .field("s3_endpoint", &self.s3_endpoint)
            .field("s3_bucket", &self.s3_bucket)
            .field("s3_region", &self.s3_region)
            .field(
                "s3_access_key_id",
                &self.s3_access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "s3_secret_access_key",
                &self.s3_secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl StorageConfig {
    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let blob_backend =
            optional(lookup, ENV_BLOB_BACKEND).unwrap_or_else(|| DEFAULT_BLOB_BACKEND.to_owned());
        if !matches!(blob_backend.as_str(), "local" | "s3") {
            return Err(ConfigError::Invalid {
                name: ENV_BLOB_BACKEND,
                reason: "expected local or s3".to_owned(),
            });
        }
        let kms_provider =
            optional(lookup, ENV_KMS_PROVIDER).unwrap_or_else(|| DEFAULT_KMS_PROVIDER.to_owned());
        if !matches!(kms_provider.as_str(), "local" | "vault") {
            return Err(ConfigError::Invalid {
                name: ENV_KMS_PROVIDER,
                reason: "expected local or vault".to_owned(),
            });
        }
        let s3_endpoint = optional(lookup, ENV_S3_ENDPOINT);
        if let Some(endpoint) = &s3_endpoint {
            validate_public_url(ENV_S3_ENDPOINT, endpoint)?;
        }
        let vault_addr = optional(lookup, ENV_VAULT_ADDR);
        if let Some(address) = &vault_addr {
            validate_public_url(ENV_VAULT_ADDR, address)?;
        }
        let dek_cache_ttl_seconds = match optional(lookup, ENV_DEK_CACHE_TTL_SECONDS) {
            None => DEFAULT_DEK_CACHE_TTL_SECONDS,
            Some(value) => value
                .trim()
                .parse::<u64>()
                .map_err(|error| ConfigError::Invalid {
                    name: ENV_DEK_CACHE_TTL_SECONDS,
                    reason: error.to_string(),
                })?
                .min(ma_store::MAX_DEK_CACHE_TTL_SECONDS),
        };
        Ok(Self {
            kms_provider,
            kms_master_key: optional(lookup, ENV_KMS_MASTER_KEY).map(SecretString::from),
            vault_addr,
            vault_token: optional(lookup, ENV_VAULT_TOKEN).map(SecretString::from),
            vault_transit_key: optional(lookup, ENV_VAULT_TRANSIT_KEY),
            vault_namespace: optional(lookup, ENV_VAULT_NAMESPACE),
            dek_cache_ttl_seconds,
            blob_backend,
            blob_dir: optional(lookup, ENV_BLOB_DIR).unwrap_or_else(|| DEFAULT_BLOB_DIR.to_owned()),
            s3_endpoint,
            s3_bucket: optional(lookup, ENV_S3_BUCKET),
            s3_region: optional(lookup, ENV_S3_REGION)
                .unwrap_or_else(|| DEFAULT_S3_REGION.to_owned()),
            s3_access_key_id: optional(lookup, ENV_S3_ACCESS_KEY_ID),
            s3_secret_access_key: optional(lookup, ENV_S3_SECRET_ACCESS_KEY)
                .map(SecretString::from),
        })
    }

    /// Returns missing required environment variables for the configured KMS provider.
    #[must_use]
    pub(crate) fn missing_kms_env_vars(&self) -> Vec<&'static str> {
        match self.kms_provider.as_str() {
            "local" => missing_env_vars(&[(ENV_KMS_MASTER_KEY, self.kms_master_key.is_some())]),
            "vault" => missing_env_vars(&[
                (ENV_VAULT_ADDR, self.vault_addr.is_some()),
                (ENV_VAULT_TOKEN, self.vault_token.is_some()),
                (ENV_VAULT_TRANSIT_KEY, self.vault_transit_key.is_some()),
            ]),
            _ => Vec::new(),
        }
    }

    /// Returns missing required environment variables for the configured blob backend.
    #[must_use]
    pub(crate) fn missing_blob_env_vars(&self) -> Vec<&'static str> {
        match self.blob_backend.as_str() {
            "s3" => missing_env_vars(&[
                (ENV_S3_ENDPOINT, self.s3_endpoint.is_some()),
                (ENV_S3_BUCKET, self.s3_bucket.is_some()),
                (ENV_S3_ACCESS_KEY_ID, self.s3_access_key_id.is_some()),
                (
                    ENV_S3_SECRET_ACCESS_KEY,
                    self.s3_secret_access_key.is_some(),
                ),
            ]),
            _ => Vec::new(),
        }
    }

    pub(super) fn validate_runtime(&self, production: bool) -> Result<(), ConfigError> {
        if !production {
            return Ok(());
        }
        if self.kms_provider != "vault" {
            return Err(ConfigError::Invalid {
                name: ENV_KMS_PROVIDER,
                reason: "production deployment profile requires the vault KMS provider; set MA_KMS_PROVIDER=vault"
                    .to_owned(),
            });
        }
        if self.blob_backend != "s3" {
            return Err(ConfigError::Invalid {
                name: ENV_BLOB_BACKEND,
                reason: "production deployment profile requires the s3 blob backend; set MA_BLOB_BACKEND=s3"
                    .to_owned(),
            });
        }
        if self.kms_provider == "vault"
            && let Some(address) = self.vault_addr.as_deref()
        {
            require_https(ENV_VAULT_ADDR, address)?;
        }
        if let Some(endpoint) = self.s3_endpoint.as_deref() {
            require_https(ENV_S3_ENDPOINT, endpoint)?;
        } else if self.blob_backend == "s3" {
            return Err(ConfigError::Missing(ENV_S3_ENDPOINT));
        }
        Ok(())
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(rows, loaded, "kms_provider", self.kms_provider.clone());
        push_secret(
            rows,
            loaded,
            "kms_master_key",
            optional_secret(&self.kms_master_key),
        );
        push_optional(rows, loaded, "vault_addr", self.vault_addr.clone());
        push_secret(
            rows,
            loaded,
            "vault_token",
            optional_secret(&self.vault_token),
        );
        push_optional(
            rows,
            loaded,
            "vault_transit_key",
            self.vault_transit_key.clone(),
        );
        push_optional(
            rows,
            loaded,
            "vault_namespace",
            self.vault_namespace.clone(),
        );
        push_plain(
            rows,
            loaded,
            "dek_cache_ttl_seconds",
            self.dek_cache_ttl_seconds.to_string(),
        );
        push_plain(rows, loaded, "blob_backend", self.blob_backend.clone());
        push_plain(rows, loaded, "blob_dir", self.blob_dir.clone());
        push_optional(rows, loaded, "s3_endpoint", self.s3_endpoint.clone());
        push_optional(rows, loaded, "s3_bucket", self.s3_bucket.clone());
        push_plain(rows, loaded, "s3_region", self.s3_region.clone());
        push_secret(
            rows,
            loaded,
            "s3_access_key_id",
            self.s3_access_key_id.is_some(),
        );
        push_secret(
            rows,
            loaded,
            "s3_secret_access_key",
            optional_secret(&self.s3_secret_access_key),
        );
    }
}

fn missing_env_vars(entries: &[(&'static str, bool)]) -> Vec<&'static str> {
    entries
        .iter()
        .filter(|(_, present)| !*present)
        .map(|(name, _)| *name)
        .collect()
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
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
    plain(
        "vault_addr",
        ENV_VAULT_ADDR,
        "HashiCorp Vault base URL for the Transit KMS adapter.",
    ),
    SettingSpec {
        key: "vault_token",
        env: ENV_VAULT_TOKEN,
        aliases: &[],
        secret: true,
        description: "HashiCorp Vault token for the Transit KMS adapter.",
    },
    plain(
        "vault_transit_key",
        ENV_VAULT_TRANSIT_KEY,
        "HashiCorp Vault Transit key name.",
    ),
    plain(
        "vault_namespace",
        ENV_VAULT_NAMESPACE,
        "Optional HashiCorp Vault namespace header.",
    ),
    plain(
        "dek_cache_ttl_seconds",
        ENV_DEK_CACHE_TTL_SECONDS,
        "TTL in seconds for the in-process DEK cache (0 disables caching; clamped to 86400).",
    ),
    plain(
        "blob_backend",
        ENV_BLOB_BACKEND,
        "Blob backend: local or s3; s3 is required in production.",
    ),
    plain(
        "blob_dir",
        ENV_BLOB_DIR,
        "Local blob root directory used when blob_backend is local.",
    ),
    plain(
        "s3_endpoint",
        ENV_S3_ENDPOINT,
        "S3-compatible endpoint URL; https is required in production.",
    ),
    plain("s3_bucket", ENV_S3_BUCKET, "S3 bucket name."),
    plain("s3_region", ENV_S3_REGION, "S3 signing region."),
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
];
