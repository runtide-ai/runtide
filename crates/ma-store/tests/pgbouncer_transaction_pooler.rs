// SPDX-License-Identifier: Apache-2.0

//! Integration tests verifying `DatabasePoolMode::TransactionPooler` (ADR 0034):
//! zero session-scoped `set_config(..., false)` calls, transaction-local RLS
//! enforcement under a non-owner non-BYPASSRLS role, zero connection-state
//! leakage across workspace switches on a 1-connection pool, and hook-free
//! direct background pools. Requires `MA_DATABASE_URL`.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::{DatabasePoolMode, Store, StoreConfig, StoreError};
use serde_json::json;
use sqlx::Connection;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn transaction_pooler_config(url: &str) -> StoreConfig {
    let mut config = StoreConfig::new(url);
    config.pool_mode = DatabasePoolMode::TransactionPooler;
    config.listen_database_url = Some(url.to_owned());
    config.max_connections = 1;
    config.lock_connections = 1;
    config
}

fn replace_url_credentials(url: &str, role: &str, password: &str) -> String {
    let mut parsed = url::Url::parse(url).expect("parse postgres url");
    parsed.set_username(role).expect("set username");
    parsed.set_password(Some(password)).expect("set password");
    parsed.to_string()
}

#[tokio::test]
async fn transaction_pooler_never_calls_session_scoped_set_config_and_enforces_rls() {
    let admin = Store::connect(&database_url()).await.expect("base connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_tx_pooler").await;
    let role_name = unique("runtide_txpool_app");
    let role_password = "txpool-test-password";

    let outcome = support::db::guard::<(), String, _>(async {
        // Apply migrations as owner first.
        let owner_store = Store::connect(&fresh_url)
            .await
            .map_err(|error| format!("connect owner store: {error}"))?;
        owner_store
            .migrate()
            .await
            .map_err(|error| format!("migrate: {error}"))?;

        let (ws_a, _) = owner_store
            .bootstrap_workspace(&unique("ws_a"), &unique("key_a"), &unique("tx-ws-a"), true)
            .await
            .map_err(|error| format!("bootstrap ws_a: {error}"))?;
        let (ws_b, _) = owner_store
            .bootstrap_workspace(&unique("ws_b"), &unique("key_b"), &unique("tx-ws-b"), true)
            .await
            .map_err(|error| format!("bootstrap ws_b: {error}"))?;
        owner_store.pool().close().await;
        owner_store.lock_pool().close().await;

        let mut setup = sqlx::PgConnection::connect(&fresh_url)
            .await
            .map_err(|error| format!("connect setup: {error}"))?;

        // Install a non-owner, non-BYPASSRLS application role + set_config probe.
        for statement in [
            format!(
                "CREATE ROLE \"{role_name}\" LOGIN PASSWORD '{role_password}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
            ),
            format!("GRANT USAGE ON SCHEMA public TO \"{role_name}\""),
            format!("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO \"{role_name}\""),
            format!("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO \"{role_name}\""),
            format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO \"{role_name}\""),
            "CREATE SCHEMA rls_probe".to_owned(),
            format!("GRANT USAGE ON SCHEMA rls_probe TO \"{role_name}\""),
            "CREATE TABLE rls_probe.calls (setting text NOT NULL, value text NOT NULL, is_local boolean NOT NULL)"
                .to_owned(),
            format!("GRANT INSERT, SELECT ON rls_probe.calls TO \"{role_name}\""),
            "CREATE FUNCTION rls_probe.set_config(p_setting text, p_value text, p_local boolean) \
             RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ \
             INSERT INTO rls_probe.calls (setting, value, is_local) VALUES (p_setting, p_value, p_local); \
             SELECT pg_catalog.set_config(p_setting, p_value, p_local); $$"
                .to_owned(),
            format!("GRANT EXECUTE ON FUNCTION rls_probe.set_config(text, text, boolean) TO \"{role_name}\""),
            format!(
                "ALTER DATABASE \"{db_name}\" SET search_path = rls_probe, public, pg_catalog"
            ),
        ] {
            sqlx::query(&statement)
                .execute(&mut setup)
                .await
                .map_err(|error| format!("setup `{statement}`: {error}"))?;
        }

        let app_url = replace_url_credentials(&fresh_url, &role_name, role_password);
        let pooler_store = Store::connect_with_config(transaction_pooler_config(&app_url))
            .await
            .map_err(|error| format!("connect pooler store: {error}"))?;

        // Create and read agents in workspace A and workspace B over the same
        // 1-connection pool without any task-local with_workspace_context wrapper.
        let agent_a = unique("agent_a");
        let agent_b = unique("agent_b");
        pooler_store
            .create_agent(
                &agent_a,
                &ws_a.id,
                &json!({"name": "Agent A", "model": {"id": "claude-sonnet-4-6"}}),
                "tester",
            )
            .await
            .map_err(|error| format!("create agent_a: {error}"))?;
        pooler_store
            .create_agent(
                &agent_b,
                &ws_b.id,
                &json!({"name": "Agent B", "model": {"id": "claude-sonnet-4-6"}}),
                "tester",
            )
            .await
            .map_err(|error| format!("create agent_b: {error}"))?;

        let fetched_a = pooler_store
            .get_agent(&ws_a.id, &agent_a)
            .await
            .map_err(|error| format!("get agent_a: {error}"))?;
        if fetched_a.workspace_id != ws_a.id {
            return Err("unexpected workspace on agent_a".to_owned());
        }

        // Cross-workspace fetch MUST fail with NotFound under RLS.
        let cross = pooler_store.get_agent(&ws_b.id, &agent_a).await;
        if !matches!(cross, Err(StoreError::NotFound)) {
            return Err(format!("expected NotFound for cross-workspace read, got {cross:?}"));
        }

        // Single-statement write through scoped_conn (workspace limits upsert)
        // must commit cleanly in TransactionPooler mode.
        pooler_store
            .set_workspace_limits(
                &ws_a.id,
                ma_store::usage::WorkspaceLimitsUpdate {
                    requests_per_minute: Some(42),
                    monthly_token_budget: None,
                    max_active_sessions: None,
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .map_err(|error| format!("set_workspace_limits: {error}"))?;
        let loaded_limits = pooler_store
            .get_workspace_limits(&ws_a.id)
            .await
            .map_err(|error| format!("get_workspace_limits: {error}"))?;
        if loaded_limits.and_then(|l| l.requests_per_minute) != Some(42) {
            return Err("workspace_limits write did not commit in transaction_pooler mode".to_owned());
        }

        // Idempotency lock + store + load on lock_pool must succeed under RLS.
        let mut lock_tx = pooler_store
            .lock_idempotency(
                &ws_a.id,
                "principal:tx-pooler",
                "idem-tx-pooler",
                "POST",
                "/v1/agents",
            )
            .await
            .map_err(|error| format!("lock_idempotency: {error}"))?;
        pooler_store
            .store_idempotency(
                &mut lock_tx,
                &ws_a.id,
                "principal:tx-pooler",
                "idem-tx-pooler",
                "POST",
                "/v1/agents",
                b"req-hash",
                200,
                &json!({"ok": true}),
            )
            .await
            .map_err(|error| format!("store_idempotency: {error}"))?;
        lock_tx
            .commit()
            .await
            .map_err(|error| format!("commit idempotency: {error}"))?;

        // After every operation finishes, the single pooled backend connection
        // must carry NO lingering session-level app.workspace_id GUC.
        let mut raw = pooler_store
            .pool()
            .acquire()
            .await
            .map_err(|error| format!("acquire raw: {error}"))?;
        let lingering: Option<String> =
            sqlx::query_scalar("SELECT current_setting('app.workspace_id', true)")
                .fetch_one(&mut *raw)
                .await
                .map_err(|error| format!("read lingering guc: {error}"))?;
        drop(raw);
        if lingering.as_deref().is_some_and(|v| !v.is_empty()) {
            return Err(format!(
                "lingering session-level app.workspace_id detected: {lingering:?}"
            ));
        }

        // Verify probe accounting: ZERO session-scoped set_config(..., false)
        // calls and >0 transaction-local set_config(..., true) calls.
        let session_scoped_calls: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM rls_probe.calls \
             WHERE setting = 'app.workspace_id' AND is_local = false",
        )
        .fetch_one(&mut setup)
        .await
        .map_err(|error| format!("count session_scoped_calls: {error}"))?;
        if session_scoped_calls != 0 {
            return Err(format!(
                "expected 0 session-scoped set_config(..., false) calls in transaction_pooler mode, observed {session_scoped_calls}"
            ));
        }
        let tx_local_calls: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM rls_probe.calls \
             WHERE setting = 'app.workspace_id' AND is_local = true",
        )
        .fetch_one(&mut setup)
        .await
        .map_err(|error| format!("count tx_local_calls: {error}"))?;
        if tx_local_calls == 0 {
            return Err("expected transaction-local set_config calls in transaction_pooler mode".to_owned());
        }

        // Verify Direct mode with rls_pool_hooks = false (background BYPASSRLS store)
        // performs zero before_acquire set_config calls.
        sqlx::query("TRUNCATE rls_probe.calls")
            .execute(&mut setup)
            .await
            .map_err(|error| format!("truncate calls: {error}"))?;
        let mut bg_config = StoreConfig::new(&fresh_url);
        bg_config.max_connections = 1;
        bg_config.lock_connections = 1;
        bg_config.rls_pool_hooks = false;
        let bg_store = Store::connect_with_config(bg_config)
            .await
            .map_err(|error| format!("connect bg_store: {error}"))?;
        let _ = bg_store
            .list_workspace_ids()
            .await
            .map_err(|error| format!("bg list_workspace_ids: {error}"))?;
        let bg_calls: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM rls_probe.calls WHERE setting = 'app.workspace_id'",
        )
        .fetch_one(&mut setup)
        .await
        .map_err(|error| format!("count bg_calls: {error}"))?;
        if bg_calls != 0 {
            return Err(format!(
                "expected 0 set_config calls on rls_pool_hooks=false direct store, observed {bg_calls}"
            ));
        }

        pooler_store.pool().close().await;
        pooler_store.lock_pool().close().await;
        bg_store.pool().close().await;
        bg_store.lock_pool().close().await;
        drop(setup);
        Ok(())
    })
    .await;

    drop_temp_database(&admin, &db_name).await;
    let _ = sqlx::query(&format!("DROP ROLE IF EXISTS \"{role_name}\""))
        .execute(admin.pool())
        .await;
    outcome.expect("transaction_pooler mode verification");
}
