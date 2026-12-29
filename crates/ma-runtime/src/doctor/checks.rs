// SPDX-License-Identifier: Apache-2.0

//! Individual doctor checks for local paths, blob/KMS settings, and Postgres.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use ma_store::worker_launch::WorkerLaunchStats;
use ma_store::{Store, StoreError};

use super::{CheckStatus, DoctorCheck};
use crate::config::Config;
use crate::wiring::{
    BackendConfigError, StoreRole, build_blob_store, build_kms, build_store_config,
};

pub(crate) async fn check_local_paths(config: &Config) -> DoctorCheck {
    if config.storage.blob_backend != "local" {
        return DoctorCheck::pass(
            "local_paths",
            "no local blob directory is required for the configured blob backend",
        );
    }
    let dir = Path::new(&config.storage.blob_dir);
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
    match build_blob_store(&config.storage) {
        Ok(_) if config.storage.blob_backend == "local" => DoctorCheck::pass(
            "blob",
            format!(
                "local blob backend configured for {}",
                config.storage.blob_dir
            ),
        ),
        Ok(_) => DoctorCheck::pass("blob", "s3 blob backend configuration is valid"),
        Err(BackendConfigError::MissingSettings { backend, env_vars }) => DoctorCheck::fail(
            "blob",
            format!("{backend} is missing {}", env_vars.join(", ")),
            "set the missing MA_S3_* variables or `s3_*` config keys, then re-run `ma-server doctor`",
        ),
        Err(BackendConfigError::UnsupportedBackend { value, .. }) => DoctorCheck::fail(
            "blob",
            format!("unsupported blob backend {value:?}"),
            "set MA_BLOB_BACKEND to local or s3",
        ),
        Err(BackendConfigError::BlobInit(error)) => DoctorCheck::fail(
            "blob",
            format!("s3 blob backend configuration was rejected: {error}"),
            "verify MA_S3_ENDPOINT uses https in production (http only for loopback development), and that bucket, region, and credentials are set",
        ),
        Err(error) => DoctorCheck::fail(
            "blob",
            format!("blob backend configuration was rejected: {error}"),
            "verify MA_BLOB_BACKEND and storage settings",
        ),
    }
}

pub(crate) fn check_worker_launch(config: &Config) -> DoctorCheck {
    let worker_launch = &config.worker_launch;
    let state = if worker_launch.enabled {
        "enabled"
    } else {
        "disabled (manual-worker mode)"
    };
    let message = format!(
        "worker auto-launch plane is {state} (accepted launcher credentials: {}, default profile: {}, per-workspace cap: {}, global cap: {}, queue cap: {}, lease: {}s, presence timeout: {}s)",
        worker_launch.accepted_credential_count(),
        worker_launch.default_profile,
        worker_launch.max_active_per_workspace,
        worker_launch.global_cap,
        worker_launch.queue_cap,
        worker_launch.lease_seconds,
        worker_launch.presence_timeout_seconds,
    );
    if worker_launch.enabled && worker_launch.accepted_credential_count() == 0 {
        return DoctorCheck::fail(
            "worker_launch",
            message,
            "set MA_WORKER_LAUNCH_CREDENTIAL_FILE (or the development-only MA_WORKER_LAUNCH_CREDENTIAL) so the server accepts launcher credentials",
        );
    }
    DoctorCheck::pass("worker_launch", message)
}

pub(crate) fn append_worker_launch_stats(
    check: &mut DoctorCheck,
    stats: Option<&WorkerLaunchStats>,
) {
    let Some(stats) = stats else {
        check.message.push_str("; launch statistics unavailable");
        return;
    };
    check.message.push_str(&format!(
        "; launches: requested={}, provisioning={}, online={}, failed={}, stopped={}; stuck requested: {}; stuck cleanup: {}",
        stats.counts.requested,
        stats.counts.provisioning,
        stats.counts.online,
        stats.counts.failed,
        stats.counts.stopped,
        stats.stuck_requested,
        stats.stuck_cleanup,
    ));
    if matches!(check.status, CheckStatus::Pass)
        && (stats.stuck_requested > 0 || stats.stuck_cleanup > 0)
    {
        check.status = CheckStatus::Warn;
        check.remediation = Some(
            "confirm the launcher process is running and its bearer credential matches the server's MA_WORKER_LAUNCH_CREDENTIAL_FILE/MA_WORKER_LAUNCH_CREDENTIAL configuration; a persistent stuck cleanup count indicates sandbox or container cleanup failures"
                .to_owned(),
        );
    }
}

pub(crate) fn check_kms(config: &Config) -> DoctorCheck {
    match build_kms(&config.storage) {
        Ok(_) if config.storage.kms_provider == "local" => DoctorCheck::pass(
            "kms",
            "local KMS configuration is valid (development only; production requires MA_KMS_PROVIDER=vault)",
        ),
        Ok(_) => DoctorCheck::pass("kms", "vault transit KMS configuration is valid"),
        Err(BackendConfigError::MissingSettings { backend, env_vars }) => {
            if config.storage.kms_provider == "local" {
                DoctorCheck::fail(
                    "kms",
                    "MA_KMS_MASTER_KEY is required when MA_KMS_PROVIDER=local",
                    "set MA_KMS_MASTER_KEY or `kms_master_key` in the config file, or switch to MA_KMS_PROVIDER=vault",
                )
            } else {
                DoctorCheck::fail(
                    "kms",
                    format!("{backend} is missing {}", env_vars.join(", ")),
                    "set the missing MA_VAULT_* variables or `vault_*` config keys, then re-run `ma-server doctor`",
                )
            }
        }
        Err(BackendConfigError::UnsupportedBackend { value, .. }) => DoctorCheck::fail(
            "kms",
            format!("unsupported KMS provider {value:?}"),
            "set MA_KMS_PROVIDER to local or vault",
        ),
        Err(BackendConfigError::KmsInit(error)) => DoctorCheck::fail(
            "kms",
            format!("vault transit KMS configuration was rejected: {error}"),
            "verify MA_VAULT_ADDR uses https in production (http only for loopback development), and that MA_VAULT_TOKEN and MA_VAULT_TRANSIT_KEY are non-empty",
        ),
        Err(error) => DoctorCheck::fail(
            "kms",
            format!("KMS configuration was rejected: {error}"),
            "verify MA_KMS_PROVIDER and KMS settings",
        ),
    }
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

pub(super) async fn check_database(
    config: &Config,
) -> (DoctorCheck, DoctorCheck, Option<WorkerLaunchStats>) {
    let store = match Store::connect_with_config(build_store_config(config, StoreRole::DoctorProbe))
        .await
    {
        Ok(store) => store,
        Err(error) => {
            return (
                DoctorCheck::fail(
                    "database",
                    database_error_message(&error),
                    database_remediation(),
                ),
                DoctorCheck::skipped("schema", "skipped: database connection unavailable"),
                None,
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
            None,
        );
    }
    let connectivity = DoctorCheck::pass(
        "database",
        format!(
            "connected to Postgres (pool mode: {})",
            config.database.pool_mode.as_str()
        ),
    );
    let (schema, schema_ok) = match store.schema_up_to_date().await {
        Ok(true) => (
            DoctorCheck::pass("schema", "database schema is up to date"),
            true,
        ),
        Ok(false) => (
            DoctorCheck::fail(
                "schema",
                "database schema is not up to date (missing, failed, out-of-order, or checksum-mismatched migrations)",
                "run `ma-server migrate` with MA_DATABASE_MIGRATE_URL, or set MA_AUTO_MIGRATE=true only in development",
            ),
            false,
        ),
        Err(_) => (
            DoctorCheck::fail(
                "schema",
                "could not verify database schema readiness",
                "verify the application role can read _sqlx_migrations and that Postgres connectivity is healthy; run `ma-server migrate` if migrations were not applied",
            ),
            false,
        ),
    };
    let stats = if schema_ok {
        match store
            .worker_launch_stats("doctor", config.worker_launch.lease_seconds)
            .await
        {
            Ok(stats) => Some(stats),
            Err(error) => {
                tracing::debug!(%error, "doctor worker launch stats query failed");
                None
            }
        }
    } else {
        None
    };
    (connectivity, schema, stats)
}
