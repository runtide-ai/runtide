// SPDX-License-Identifier: Apache-2.0

//! Focused tests for the PostgreSQL pool hooks that apply the task-local
//! workspace context. Requires `MA_DATABASE_URL` and creates a fresh temporary
//! database when checking statement accounting.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::{Store, StoreConfig};
use sqlx::Connection;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn single_connection_store(url: &str) -> Store {
    let mut config = StoreConfig::new(url);
    config.max_connections = 1;
    config.lock_connections = 1;
    Store::connect_with_config(config)
        .await
        .expect("connect store")
}

/// Runs one `current_setting` query in a single checkout and waits for the
/// connection to finish its release hooks.
async fn read_context(store: &Store, workspace: Option<&str>) -> Option<String> {
    let query = async {
        let mut connection = store.pool().acquire().await.expect("acquire");
        let value: Option<String> =
            sqlx::query_scalar("SELECT current_setting('app.workspace_id', true)")
                .fetch_one(&mut *connection)
                .await
                .expect("read context");
        connection.return_to_pool().await;
        value
    };
    match workspace {
        Some(workspace) => ma_store::rls::with_workspace_context(workspace, query).await,
        None => query.await,
    }
}

#[tokio::test]
async fn workspace_context_switches_and_clears_on_reused_connection() {
    let store = single_connection_store(&database_url()).await;
    let ws_a = unique("ws_rls_a");
    let ws_b = unique("ws_rls_b");

    assert_eq!(read_context(&store, None).await.as_deref(), Some(""));
    assert_eq!(
        read_context(&store, Some(&ws_a)).await.as_deref(),
        Some(ws_a.as_str())
    );
    assert_eq!(read_context(&store, None).await.as_deref(), Some(""));
    assert_eq!(
        read_context(&store, Some(&ws_b)).await.as_deref(),
        Some(ws_b.as_str())
    );
    assert_eq!(read_context(&store, Some("")).await.as_deref(), Some(""));
    assert_eq!(
        read_context(&store, Some(&ws_a)).await.as_deref(),
        Some(ws_a.as_str())
    );
    assert_eq!(read_context(&store, None).await.as_deref(), Some(""));

    store.pool().close().await;
    store.lock_pool().close().await;
}

#[tokio::test]
async fn release_does_not_spend_a_roundtrip_resetting_workspace_context() {
    let admin = Store::connect(&database_url()).await.expect("base connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_rls_pool_hooks").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let mut setup = sqlx::PgConnection::connect(&fresh_url)
            .await
            .map_err(|error| format!("connect setup: {error}"))?;
        for statement in [
            "CREATE SCHEMA rls_probe",
            "CREATE TABLE rls_probe.calls (setting text NOT NULL, value text NOT NULL)",
            "CREATE FUNCTION rls_probe.set_config(p_setting text, p_value text, p_local boolean) \
             RETURNS text LANGUAGE sql AS $$ \
             INSERT INTO rls_probe.calls (setting, value) VALUES (p_setting, p_value); \
             SELECT pg_catalog.set_config(p_setting, p_value, p_local); $$",
            &format!(
                "ALTER DATABASE \"{db_name}\" SET search_path = rls_probe, pg_catalog, public"
            ),
        ] {
            sqlx::query(statement)
                .execute(&mut setup)
                .await
                .map_err(|error| format!("setup `{statement}`: {error}"))?;
        }
        let store = single_connection_store(&fresh_url).await;
        // Establish and reuse the single pooled connection, then clear the
        // setup accounting from connection initialization.
        let _ = read_context(&store, None).await;
        sqlx::query("TRUNCATE rls_probe.calls")
            .execute(&mut setup)
            .await
            .map_err(|error| format!("truncate calls: {error}"))?;

        let ws = unique("ws_rls_count");
        let value = read_context(&store, Some(&ws)).await;
        if value.as_deref() != Some(ws.as_str()) {
            return Err(format!("unexpected workspace context: {value:?}"));
        }
        let calls: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM rls_probe.calls WHERE setting = 'app.workspace_id'",
        )
        .fetch_one(&mut setup)
        .await
        .map_err(|error| format!("count calls: {error}"))?;
        // One checkout with one query must apply the context once. A release
        // reset would add a second set_config roundtrip.
        if calls != 1 {
            return Err(format!(
                "expected one set_config call per checkout, observed {calls}"
            ));
        }

        // Reusing the same connection for the same workspace leaves the GUC
        // untouched while still observing the active workspace.
        let repeated = read_context(&store, Some(&ws)).await;
        if repeated.as_deref() != Some(ws.as_str()) {
            return Err(format!(
                "unexpected repeated workspace context: {repeated:?}"
            ));
        }
        let calls_after_repeat: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM rls_probe.calls WHERE setting = 'app.workspace_id'",
        )
        .fetch_one(&mut setup)
        .await
        .map_err(|error| format!("count repeated calls: {error}"))?;
        if calls_after_repeat != 1 {
            return Err(format!(
                "expected unchanged workspace reuse to skip set_config, observed {calls_after_repeat}"
            ));
        }

        // Clearing and switching each issue one write, and the cleared
        // connection never leaks the previous workspace into the next checkout.
        let cleared = read_context(&store, None).await;
        if cleared.as_deref() != Some("") {
            return Err(format!("unexpected cleared workspace context: {cleared:?}"));
        }
        let cleared_again = read_context(&store, None).await;
        if cleared_again.as_deref() != Some("") {
            return Err(format!(
                "unexpected repeated cleared workspace context: {cleared_again:?}"
            ));
        }
        let switched = read_context(&store, Some(&ws)).await;
        if switched.as_deref() != Some(ws.as_str()) {
            return Err(format!(
                "unexpected switched workspace context: {switched:?}"
            ));
        }
        let calls_after_switch: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM rls_probe.calls WHERE setting = 'app.workspace_id'",
        )
        .fetch_one(&mut setup)
        .await
        .map_err(|error| format!("count switched calls: {error}"))?;
        if calls_after_switch != 3 {
            return Err(format!(
                "expected one set_config per workspace change, observed {calls_after_switch}"
            ));
        }
        store.pool().close().await;
        store.lock_pool().close().await;
        drop(setup);
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("rls pool hook accounting");
}
