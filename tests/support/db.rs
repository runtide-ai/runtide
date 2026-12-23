// SPDX-License-Identifier: Apache-2.0

//! Temporary-database helpers shared by Postgres-backed integration tests.
//!
//! Every helper derives from `MA_DATABASE_URL` and works against a uniquely
//! named database created and dropped through an administrative connection.

use std::future::Future;
use std::path::{Path, PathBuf};

use ma_store::{Store, StoreError};

/// Returns `MA_DATABASE_URL`, panicking with an actionable message when the
/// integration-test database is not configured.
pub fn database_url() -> String {
    std::env::var("MA_DATABASE_URL").expect(
        "MA_DATABASE_URL must be set for database integration tests; set it (see .env.example) or \
         run `make test` for unit/contract-only mode",
    )
}

/// Appends a v7 UUID to `prefix` so concurrent test runs never collide.
pub fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::now_v7().simple())
}

/// Rewrites the database name in `base_url`, preserving scheme, credentials,
/// host, port, and query parameters.
pub fn database_with_name(base_url: &str, name: &str) -> String {
    let mut parsed = url::Url::parse(base_url).expect("parse database url");
    parsed.set_path(&format!("/{name}"));
    parsed.to_string()
}

/// Connects to the administrative database named by `MA_DATABASE_URL`.
pub async fn connect_admin() -> Store {
    Store::connect(&database_url())
        .await
        .expect("connect administrative database")
}

/// Creates a uniquely named temporary database derived from `MA_DATABASE_URL`
/// and returns `(name, url)`.
pub async fn create_temp_database(admin: &Store, prefix: &str) -> (String, String) {
    let name = unique(prefix);
    sqlx::query(&format!("CREATE DATABASE \"{name}\""))
        .execute(admin.pool())
        .await
        .expect("create database");
    let url = database_with_name(&database_url(), &name);
    (name, url)
}

/// Drops a temporary database created by [`create_temp_database`], forcing any
/// remaining connections closed. Failures are ignored so cleanup never masks
/// the test outcome.
pub async fn drop_temp_database(admin: &Store, name: &str) {
    let _ = sqlx::query(&format!("DROP DATABASE \"{name}\" WITH (FORCE)"))
        .execute(admin.pool())
        .await;
}

/// Connects to `url` and applies all migrations.
pub async fn connect_migrated(url: &str) -> Result<Store, StoreError> {
    let store = Store::connect(url).await?;
    store.migrate().await?;
    Ok(store)
}

/// Returns the repository `migrations/` directory for the compiled test crate.
pub fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../migrations")
}

/// Returns every migration file sorted by numeric version.
pub fn migration_paths() -> Vec<(i64, PathBuf)> {
    let mut paths: Vec<(i64, PathBuf)> = std::fs::read_dir(migrations_dir())
        .expect("read migrations directory")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?.to_owned();
            if !name.ends_with(".sql") {
                return None;
            }
            let version: i64 = name.split('_').next()?.parse().ok()?;
            Some((version, path))
        })
        .collect();
    paths.sort_by_key(|(version, _)| *version);
    paths
}

/// Applies raw migration SQL through `max_version` (inclusive) without
/// recording `_sqlx_migrations` rows, for legacy-upgrade fixtures.
pub async fn apply_migrations_through(store: &Store, max_version: i64) -> Result<(), String> {
    for (version, path) in migration_paths() {
        if version > max_version {
            continue;
        }
        let sql = std::fs::read_to_string(&path).map_err(|error| error.to_string())?;
        sqlx::raw_sql(&sql)
            .execute(store.pool())
            .await
            .map_err(|error| format!("migration {}: {error}", path.display()))?;
    }
    Ok(())
}

/// Applies one raw migration SQL file by numeric version.
pub async fn apply_migration(store: &Store, version: i64) -> Result<(), String> {
    let (_, path) = migration_paths()
        .into_iter()
        .find(|(candidate, _)| *candidate == version)
        .ok_or_else(|| format!("missing migration {version}"))?;
    let sql = std::fs::read_to_string(&path).map_err(|error| error.to_string())?;
    sqlx::raw_sql(&sql)
        .execute(store.pool())
        .await
        .map_err(|error| format!("apply migration {version}: {error}"))?;
    Ok(())
}

/// Runs `run` against a dedicated temporary database and always drops it.
///
/// The closure receives the fresh database URL. On error the temporary
/// database is dropped first and the error is surfaced as a panic named after
/// `prefix`.
pub async fn with_temp_database<T, E, F, Fut>(prefix: &str, run: F) -> T
where
    E: std::fmt::Display,
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let admin = connect_admin().await;
    let (name, fresh_url) = create_temp_database(&admin, prefix).await;
    let outcome = run(fresh_url).await;
    drop_temp_database(&admin, &name).await;
    drop(admin);
    match outcome {
        Ok(value) => value,
        Err(error) => panic!("{prefix} failed: {error}"),
    }
}
