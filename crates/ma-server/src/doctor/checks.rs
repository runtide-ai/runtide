// SPDX-License-Identifier: Apache-2.0

//! Individual doctor checks for local paths, blob/KMS settings, and Postgres.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ma_store::Store;
use ma_store::StoreConfig;
use ma_store::StoreError;
use ma_store::blob::{S3BlobStore, S3Config};
use ma_store::kms::{LocalKms, VaultTransitConfig, VaultTransitKms};
use secrecy::ExposeSecret;

use super::DoctorCheck;
use crate::config::Config;

pub(crate) async fn check_local_paths(config: &Config) -> DoctorCheck {
    if config.blob_backend != "local" {
        return DoctorCheck::pass(
            "local_paths",
            "no local blob directory is required for the configured blob backend",
        );
    }
    let dir = Path::new(&config.blob_dir);
    let display = dir.display();
    match tokio::fs::metadata(dir).await {
        Ok(metadata) => existing_path_check(dir, &metadata).await,
        Err(error) if error.kind() == ErrorKind::NotFound => missing_path_check(dir).await,
        Err(_) => DoctorCheck::fail(
            "local_paths",
            format!("cannot inspect blob directory {display}: permission denied or I/O error"),
            format!(
                "ensure `{display}` is accessible to ma-server or set MA_BLOB_DIR to a writable directory"
            ),
        ),
    }
}

fn directory_problem(metadata: &std::fs::Metadata) -> Option<&'static str> {
    if !metadata.is_dir() {
        return Some("not a directory");
    }
    if metadata.permissions().readonly() {
        return Some("directory is read-only");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode();
        if mode & 0o111 == 0 {
            return Some("directory lacks search (execute) permission");
        }
        if mode & 0o444 == 0 {
            return Some("directory is not readable");
        }
    }
    None
}

async fn existing_path_check(dir: &Path, metadata: &std::fs::Metadata) -> DoctorCheck {
    let display = dir.display();
    if let Some(problem) = directory_problem(metadata) {
        return DoctorCheck::fail(
            "local_paths",
            format!("blob directory {display}: {problem}"),
            format!(
                "set MA_BLOB_DIR to an existing writable directory or fix permissions on `{display}`"
            ),
        );
    }
    let readable = match tokio::fs::read_dir(dir).await {
        Ok(mut entries) => entries.next_entry().await.is_ok(),
        Err(_) => false,
    };
    if !readable {
        return DoctorCheck::fail(
            "local_paths",
            format!(
                "blob directory {display} is not readable by the ma-server process (check ownership and effective permissions)"
            ),
            format!(
                "give the ma-server process read/traverse access to `{display}` (for example the matching fsGroup on a PVC) or set MA_BLOB_DIR"
            ),
        );
    }
    DoctorCheck::pass(
        "local_paths",
        format!(
            "blob directory {display} exists and is readable/traversable by the ma-server process (write access was not probed)"
        ),
    )
}

async fn missing_path_check(dir: &Path) -> DoctorCheck {
    let display = dir.display();
    let Some((ancestor, metadata)) = find_existing_ancestor(dir).await else {
        return DoctorCheck::fail(
            "local_paths",
            format!("blob directory {display} does not exist and no existing ancestor was found"),
            format!(
                "create it with `mkdir -p {display}` and ensure ma-server can write there, or set MA_BLOB_DIR"
            ),
        );
    };
    if let Some(problem) = directory_problem(&metadata) {
        return DoctorCheck::fail(
            "local_paths",
            format!(
                "blob directory {display} does not exist and its ancestor {} is unusable: {problem}",
                ancestor.display()
            ),
            format!(
                "fix permissions on `{}` or set MA_BLOB_DIR to a writable directory",
                ancestor.display()
            ),
        );
    }
    DoctorCheck::warn(
        "local_paths",
        format!(
            "blob directory {display} does not exist yet; ma-server creates it on first blob write"
        ),
        format!(
            "pre-create it with `mkdir -p {display}` and ensure it is writable by ma-server, or set MA_BLOB_DIR"
        ),
    )
}

async fn find_existing_ancestor(path: &Path) -> Option<(PathBuf, std::fs::Metadata)> {
    let mut current = if path.is_absolute() {
        path.to_path_buf()
    } else {
        PathBuf::from(".").join(path)
    };
    loop {
        if let Ok(metadata) = tokio::fs::metadata(&current).await {
            return Some((current, metadata));
        }
        if !current.pop() {
            return None;
        }
    }
}

pub(crate) fn check_blob(config: &Config) -> DoctorCheck {
    match config.blob_backend.as_str() {
        "local" => DoctorCheck::pass(
            "blob",
            format!("local blob backend configured for {}", config.blob_dir),
        ),
        "s3" => check_s3_blob(config),
        other => DoctorCheck::fail(
            "blob",
            format!("unsupported blob backend {other:?}"),
            "set MA_BLOB_BACKEND to local or s3",
        ),
    }
}

fn check_s3_blob(config: &Config) -> DoctorCheck {
    let missing = missing_names(&[
        ("MA_S3_ENDPOINT", config.s3_endpoint.is_some()),
        ("MA_S3_BUCKET", config.s3_bucket.is_some()),
        ("MA_S3_ACCESS_KEY_ID", config.s3_access_key_id.is_some()),
        (
            "MA_S3_SECRET_ACCESS_KEY",
            config.s3_secret_access_key.is_some(),
        ),
    ]);
    if !missing.is_empty() {
        return DoctorCheck::fail(
            "blob",
            format!("s3 blob backend is missing {}", missing.join(", ")),
            "set the missing MA_S3_* variables or `s3_*` config keys, then re-run `ma-server doctor`",
        );
    }
    let (Some(endpoint), Some(bucket), Some(access_key_id), Some(secret_access_key)) = (
        &config.s3_endpoint,
        &config.s3_bucket,
        &config.s3_access_key_id,
        &config.s3_secret_access_key,
    ) else {
        return DoctorCheck::fail(
            "blob",
            "s3 blob backend configuration is incomplete",
            "set MA_S3_ENDPOINT, MA_S3_BUCKET, MA_S3_ACCESS_KEY_ID, and MA_S3_SECRET_ACCESS_KEY",
        );
    };
    let s3 = S3Config {
        endpoint: endpoint.clone(),
        bucket: bucket.clone(),
        region: config.s3_region.clone(),
        access_key_id: access_key_id.clone(),
        secret_access_key: secret_access_key.clone(),
    };
    match S3BlobStore::new(s3) {
        Ok(_) => DoctorCheck::pass("blob", "s3 blob backend configuration is valid"),
        Err(error) => DoctorCheck::fail(
            "blob",
            format!("s3 blob backend configuration was rejected: {error}"),
            "verify MA_S3_ENDPOINT uses https in production (http only for loopback development), and that bucket, region, and credentials are set",
        ),
    }
}

pub(crate) fn check_kms(config: &Config) -> DoctorCheck {
    match config.kms_provider.as_str() {
        "local" => match &config.kms_master_key {
            Some(master_key) => {
                let _kms = LocalKms::new(master_key.expose_secret());
                DoctorCheck::pass(
                    "kms",
                    "local KMS configuration is valid (development only; production requires MA_KMS_PROVIDER=vault)",
                )
            }
            None => DoctorCheck::fail(
                "kms",
                "MA_KMS_MASTER_KEY is required when MA_KMS_PROVIDER=local",
                "set MA_KMS_MASTER_KEY or `kms_master_key` in the config file, or switch to MA_KMS_PROVIDER=vault",
            ),
        },
        "vault" => check_vault_kms(config),
        other => DoctorCheck::fail(
            "kms",
            format!("unsupported KMS provider {other:?}"),
            "set MA_KMS_PROVIDER to local or vault",
        ),
    }
}

fn check_vault_kms(config: &Config) -> DoctorCheck {
    let missing = missing_names(&[
        ("MA_VAULT_ADDR", config.vault_addr.is_some()),
        ("MA_VAULT_TOKEN", config.vault_token.is_some()),
        ("MA_VAULT_TRANSIT_KEY", config.vault_transit_key.is_some()),
    ]);
    if !missing.is_empty() {
        return DoctorCheck::fail(
            "kms",
            format!("vault KMS is missing {}", missing.join(", ")),
            "set the missing MA_VAULT_* variables or `vault_*` config keys, then re-run `ma-server doctor`",
        );
    }
    let (Some(address), Some(token), Some(transit_key)) = (
        &config.vault_addr,
        &config.vault_token,
        &config.vault_transit_key,
    ) else {
        return DoctorCheck::fail(
            "kms",
            "vault KMS configuration is incomplete",
            "set MA_VAULT_ADDR, MA_VAULT_TOKEN, and MA_VAULT_TRANSIT_KEY",
        );
    };
    let vault_config = VaultTransitConfig {
        address: address.clone(),
        token: token.clone(),
        transit_key: transit_key.clone(),
        namespace: config.vault_namespace.clone(),
    };
    match VaultTransitKms::new(vault_config) {
        Ok(_) => DoctorCheck::pass("kms", "vault transit KMS configuration is valid"),
        Err(error) => DoctorCheck::fail(
            "kms",
            format!("vault transit KMS configuration was rejected: {error}"),
            "verify MA_VAULT_ADDR uses https in production (http only for loopback development), and that MA_VAULT_TOKEN and MA_VAULT_TRANSIT_KEY are non-empty",
        ),
    }
}

fn missing_names(entries: &[(&'static str, bool)]) -> Vec<&'static str> {
    entries
        .iter()
        .filter(|(_, present)| !*present)
        .map(|(name, _)| *name)
        .collect()
}

fn doctor_store_config(config: &Config) -> StoreConfig {
    let mut store_config = StoreConfig::new(config.database_url.expose_secret().to_owned());
    store_config.listen_database_url = config
        .database_listen_url
        .as_ref()
        .map(|url| url.expose_secret().to_owned());
    store_config.pool_mode = config.database_pool_mode;
    store_config.rls_pool_hooks = false;
    store_config.max_connections = 1;
    store_config.lock_connections = 1;
    store_config.acquire_timeout = Duration::from_millis(config.database_acquire_timeout_ms);
    store_config.statement_timeout = Duration::from_millis(config.database_statement_timeout_ms);
    store_config.idle_in_transaction_session_timeout =
        Duration::from_millis(config.database_idle_in_transaction_session_timeout_ms);
    store_config.max_lifetime = Duration::from_millis(config.database_max_lifetime_ms);
    store_config.dek_cache_ttl = Duration::ZERO;
    store_config
}

fn database_error_message(error: &StoreError) -> String {
    match error {
        StoreError::Config(_) => "database connection settings are invalid".to_owned(),
        StoreError::Database(_) => "could not connect to Postgres".to_owned(),
        _ => "database connectivity check failed".to_owned(),
    }
}

fn database_remediation() -> &'static str {
    "verify MA_DATABASE_URL is a valid postgres:// connection string and that the host, credentials, TLS settings, and network access allow connections"
}

pub(super) async fn check_database(config: &Config) -> (DoctorCheck, DoctorCheck) {
    let store = match Store::connect_with_config(doctor_store_config(config)).await {
        Ok(store) => store,
        Err(error) => {
            return (
                DoctorCheck::fail(
                    "database",
                    database_error_message(&error),
                    database_remediation(),
                ),
                DoctorCheck::skipped("schema", "skipped: database connection unavailable"),
            );
        }
    };
    if let Err(error) = store.ping().await {
        return (
            DoctorCheck::fail(
                "database",
                database_error_message(&error),
                database_remediation(),
            ),
            DoctorCheck::skipped("schema", "skipped: database connection unavailable"),
        );
    }
    let connectivity = DoctorCheck::pass(
        "database",
        format!(
            "connected to Postgres (pool mode: {})",
            config.database_pool_mode.as_str()
        ),
    );
    let schema = match store.schema_up_to_date().await {
        Ok(true) => DoctorCheck::pass("schema", "database schema is up to date"),
        Ok(false) => DoctorCheck::fail(
            "schema",
            "database schema is not up to date (missing, failed, out-of-order, or checksum-mismatched migrations)",
            "run `ma-server migrate` with MA_DATABASE_MIGRATE_URL, or set MA_AUTO_MIGRATE=true only in development",
        ),
        Err(_) => DoctorCheck::fail(
            "schema",
            "could not verify database schema readiness",
            "verify the application role can read _sqlx_migrations and that Postgres connectivity is healthy; run `ma-server migrate` if migrations were not applied",
        ),
    };
    (connectivity, schema)
}
