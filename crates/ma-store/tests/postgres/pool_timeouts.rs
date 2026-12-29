// SPDX-License-Identifier: Apache-2.0

//! Integration tests verifying that statement, idle-in-transaction, and
//! connection-lifetime bounds are applied to both Postgres pools and observed
//! on real connections. Requires `MA_DATABASE_URL`.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::time::Duration;

use ma_store::{DEFAULT_MAX_LIFETIME_MS, DatabasePoolMode, Store, StoreConfig};
use sqlx::PgPool;

use super::support::db::with_temp_database;

async fn assert_pool_timeouts(
    pool: &PgPool,
    expected_statement: &str,
    expected_idle_in_transaction: &str,
) -> Result<(), String> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("acquire connection: {error}"))?;
    let statement: String = sqlx::query_scalar("SHOW statement_timeout")
        .fetch_one(&mut *connection)
        .await
        .map_err(|error| format!("show statement_timeout: {error}"))?;
    assert_eq!(statement, expected_statement);
    let idle: String = sqlx::query_scalar("SHOW idle_in_transaction_session_timeout")
        .fetch_one(&mut *connection)
        .await
        .map_err(|error| format!("show idle_in_transaction_session_timeout: {error}"))?;
    assert_eq!(idle, expected_idle_in_transaction);
    connection.return_to_pool().await;
    Ok(())
}

#[tokio::test]
async fn default_timeouts_apply_to_main_and_lock_pool_connections() {
    with_temp_database("runtide_pool_timeouts_default", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        store.migrate().await.map_err(|error| error.to_string())?;

        let expected_lifetime = Some(Duration::from_millis(DEFAULT_MAX_LIFETIME_MS));
        for pool in [store.pool(), store.lock_pool()] {
            assert_eq!(pool.options().get_max_lifetime(), expected_lifetime);
        }
        assert_pool_timeouts(store.pool(), "2min", "5min").await?;
        assert_pool_timeouts(store.lock_pool(), "2min", "5min").await?;

        store.pool().close().await;
        store.lock_pool().close().await;
        Ok::<(), String>(())
    })
    .await;
}

#[tokio::test]
async fn configured_timeouts_apply_to_both_pools_and_pooler_mode() {
    with_temp_database("runtide_pool_timeouts_custom", |url| async move {
        let mut config = StoreConfig::new(&url);
        config.max_connections = 1;
        config.lock_connections = 1;
        config.statement_timeout = Duration::from_secs(7);
        config.idle_in_transaction_session_timeout = Duration::from_secs(13);
        config.max_lifetime = Duration::from_secs(900);
        let store = Store::connect_with_config(config)
            .await
            .map_err(|error| error.to_string())?;
        store.migrate().await.map_err(|error| error.to_string())?;

        let expected_lifetime = Some(Duration::from_secs(900));
        for pool in [store.pool(), store.lock_pool()] {
            assert_eq!(pool.options().get_max_lifetime(), expected_lifetime);
        }
        assert_pool_timeouts(store.pool(), "7s", "13s").await?;
        assert_pool_timeouts(store.lock_pool(), "7s", "13s").await?;
        store.pool().close().await;
        store.lock_pool().close().await;

        let mut pooler_config = StoreConfig::new(&url);
        pooler_config.pool_mode = DatabasePoolMode::TransactionPooler;
        pooler_config.listen_database_url = Some(url.clone());
        pooler_config.max_connections = 1;
        pooler_config.lock_connections = 1;
        pooler_config.statement_timeout = Duration::from_secs(11);
        pooler_config.idle_in_transaction_session_timeout = Duration::from_secs(17);
        pooler_config.max_lifetime = Duration::from_secs(600);
        let pooler_store = Store::connect_with_config(pooler_config)
            .await
            .map_err(|error| error.to_string())?;
        let expected_lifetime = Some(Duration::from_secs(600));
        for pool in [pooler_store.pool(), pooler_store.lock_pool()] {
            assert_eq!(pool.options().get_max_lifetime(), expected_lifetime);
        }
        assert_pool_timeouts(pooler_store.pool(), "11s", "17s").await?;
        assert_pool_timeouts(pooler_store.lock_pool(), "11s", "17s").await?;
        pooler_store.pool().close().await;
        pooler_store.lock_pool().close().await;
        Ok::<(), String>(())
    })
    .await;
}

#[tokio::test]
async fn statement_timeout_cancels_runaway_queries_on_both_pools() {
    with_temp_database("runtide_pool_timeouts_enforce", |url| async move {
        let mut config = StoreConfig::new(&url);
        config.max_connections = 1;
        config.lock_connections = 1;
        config.statement_timeout = Duration::from_millis(100);
        config.idle_in_transaction_session_timeout = Duration::from_millis(500);
        config.max_lifetime = Duration::from_secs(60);
        let store = Store::connect_with_config(config)
            .await
            .map_err(|error| error.to_string())?;

        for pool in [store.pool(), store.lock_pool()] {
            let error = sqlx::query("SELECT pg_sleep(2)")
                .execute(pool)
                .await
                .expect_err("statement_timeout must cancel a runaway query");
            match error {
                sqlx::Error::Database(database_error) => {
                    assert_eq!(
                        database_error.code().as_deref(),
                        Some("57014"),
                        "expected query_canceled from statement_timeout: {database_error}"
                    );
                }
                other => return Err(format!("unexpected error: {other}")),
            }
        }

        store.pool().close().await;
        store.lock_pool().close().await;
        Ok::<(), String>(())
    })
    .await;
}

#[tokio::test]
async fn with_temp_database_drops_database_when_scenario_panics() {
    let admin = super::support::db::connect_admin().await;
    let name = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let captured = name.clone();
    let outcome = super::support::db::catch_unwind(async {
        with_temp_database::<(), String, _, _>("runtide_panic_cleanup", |url| async move {
            let database = url
                .rsplit('/')
                .next()
                .and_then(|rest| rest.split('?').next())
                .expect("database name in url")
                .to_owned();
            *captured.lock().expect("lock") = database;
            panic!("simulated scenario failure");
        })
        .await
    })
    .await;
    assert!(outcome.is_err(), "scenario panic must propagate");
    let database = name.lock().expect("lock").clone();
    assert!(!database.is_empty(), "scenario must capture database name");
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_database WHERE datname = $1")
        .bind(&database)
        .fetch_one(admin.pool())
        .await
        .expect("count databases");
    assert_eq!(
        remaining, 0,
        "temporary database {database} leaked after panic"
    );
}

#[tokio::test]
async fn guard_runs_cleanup_before_resuming_a_panic() {
    let admin = super::support::db::connect_admin().await;
    let (database, _url) =
        super::support::db::create_temp_database(&admin, "runtide_guard_cleanup").await;
    let outcome = super::support::db::guard(async {
        panic!("simulated scenario failure");
        #[allow(unreachable_code)]
        Ok::<(), String>(())
    })
    .await;
    super::support::db::drop_temp_database(&admin, &database).await;
    let resumed = super::support::db::catch_unwind(async move {
        outcome.expect("guard outcome");
    })
    .await;
    assert!(resumed.is_err(), "captured panic must resume after cleanup");
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_database WHERE datname = $1")
        .bind(&database)
        .fetch_one(admin.pool())
        .await
        .expect("count databases");
    assert_eq!(
        remaining, 0,
        "temporary database {database} leaked after panic"
    );
}
