// SPDX-License-Identifier: Apache-2.0

//! Behavior-level workspace RLS isolation for the core runtime tables
//! (sessions, session events, API keys, files, credentials, memories, harness
//! runs/tool calls, environment work, session tokens, rate windows, and the
//! event outbox) observed through a non-privileged application role: rows are
//! invisible without a workspace context, a context only matches its own
//! workspace's rows, and cross-workspace writes are rejected.

use ma_store::Store;
use ma_store::identity::hash_secret;
use ma_store::kms::LocalKms;
use ma_store::usage::WorkspaceLimitsUpdate;
use serde_json::json;

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};
use super::support::rls;

const CORE_TABLES: [&str; 16] = [
    "sessions",
    "session_events",
    "session_deleted_events",
    "api_keys",
    "files",
    "credentials",
    "memories",
    "harness_runs",
    "harness_tool_calls",
    "harness_mcp_tool_state",
    "environment_work",
    "session_tokens",
    "event_outbox",
    "workspace_rate_windows",
    "workspace_limits",
    "workspace_runtime_settings",
];

/// Counts each core table under the current connection context in one query.
async fn count_core_tables(store: &Store) -> Result<Vec<i64>, sqlx::Error> {
    let select = CORE_TABLES
        .iter()
        .map(|table| format!("(SELECT count(*) FROM {table})"))
        .collect::<Vec<_>>()
        .join(", ");
    sqlx::query_scalar(&format!("SELECT ARRAY[{select}]::bigint[]"))
        .fetch_one(store.pool())
        .await
}

/// One workspace's seeded rows, referenced by id for cross-context checks.
struct Seeded {
    session_id: String,
    env_id: String,
    work_id: String,
    token: String,
    run_id: String,
    thread_id: String,
    vault_id: String,
}

async fn seed_workspace_core_rows(
    admin: &Store,
    workspace_id: &str,
    label: &str,
) -> Result<Seeded, String> {
    let (agent_id, env_id) = seed_agent_and_environment(admin, workspace_id).await;
    let session_id = create_session(admin, workspace_id, &agent_id, &env_id).await;
    sqlx::query(
        "INSERT INTO session_deleted_events (workspace_id, session_id, seq, id, processed_at) \
         VALUES ($1, $2, 1, $3, now())",
    )
    .bind(workspace_id)
    .bind(&session_id)
    .bind(unique(&format!("sevt_core_del_{label}")))
    .execute(admin.pool())
    .await
    .map_err(|error| format!("seed session deleted event: {error}"))?;
    admin
        .create_file(
            &unique(&format!("file_{label}")),
            workspace_id,
            "core.txt",
            "text/plain",
            3,
            &"c".repeat(64),
            &unique(&format!("blob_{label}")),
            "test",
        )
        .await
        .map_err(|error| format!("seed file: {error}"))?;
    // Rate window and limits rows via the real limiter path, not raw inserts.
    admin
        .set_workspace_limits(
            workspace_id,
            WorkspaceLimitsUpdate {
                requests_per_minute: Some(5),
                ..Default::default()
            },
            "test",
        )
        .await
        .map_err(|error| format!("seed limits: {error}"))?;
    admin
        .check_rate_limit(workspace_id)
        .await
        .map_err(|error| format!("seed rate window: {error}"))?;
    admin
        .set_workspace_runtime_settings(
            workspace_id,
            &json!({"thinking_content_enabled": true}),
            "test",
        )
        .await
        .map_err(|error| format!("seed runtime settings override: {error}"))?;
    let vault_id = unique(&format!("vlt_{label}"));
    admin
        .create_vault(&vault_id, workspace_id, "core vault", &json!({}), "test")
        .await
        .map_err(|error| format!("seed vault: {error}"))?;
    admin
        .create_credential(
            &unique(&format!("cred_{label}")),
            workspace_id,
            &vault_id,
            Some("core credential"),
            &json!({}),
            "api_key",
            &json!({"location": "header", "name": "x-core"}),
            &json!({"value": "core-secret"}),
            &LocalKms::new("core-rls-test-secret"),
            "test",
        )
        .await
        .map_err(|error| format!("seed credential: {error}"))?;
    let store_id = unique(&format!("memstore_{label}"));
    admin
        .create_memory_store(
            &store_id,
            workspace_id,
            "core store",
            "",
            &json!({}),
            "test",
        )
        .await
        .map_err(|error| format!("seed memory store: {error}"))?;
    admin
        .create_memory(
            &unique(&format!("mem_{label}")),
            &unique(&format!("mver_{label}")),
            workspace_id,
            &store_id,
            "notes/core.md",
            "core note",
            "test",
            None,
        )
        .await
        .map_err(|error| format!("seed memory: {error}"))?;

    // Worker claim rows and one dispatched tool call for the seeded session.
    // create_session already queued the session work item for the self-hosted
    // environment; drive it to an active claim instead of inserting a second.
    let (work_id, claim_generation): (String, i64) = sqlx::query_as(
        "SELECT id, claim_generation FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(workspace_id)
    .bind(&session_id)
    .fetch_one(admin.pool())
    .await
    .map_err(|error| format!("load seeded work: {error}"))?;
    let token_id = unique(&format!("stok_{label}"));
    let token = format!("ma_st_test_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO session_tokens \
         (id, workspace_id, session_id, work_id, claim_generation, token_hash) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&token_id)
    .bind(workspace_id)
    .bind(&session_id)
    .bind(&work_id)
    .bind(claim_generation)
    .bind(hash_secret(&token))
    .execute(admin.pool())
    .await
    .map_err(|error| format!("seed session token: {error}"))?;
    let (run_id, thread_id): (String, String) = sqlx::query_as(
        "SELECT id, thread_id FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC LIMIT 1",
    )
    .bind(workspace_id)
    .bind(&session_id)
    .fetch_one(admin.pool())
    .await
    .map_err(|error| format!("load seeded run: {error}"))?;
    sqlx::query(
        "INSERT INTO harness_tool_calls \
         (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, \
          work_id, claim_generation) \
         VALUES ($1, $2, $3, $4, $5, 'builtin', 'core_tool', 'dispatched', $6, $7)",
    )
    .bind(unique(&format!("toolu_{label}")))
    .bind(workspace_id)
    .bind(&session_id)
    .bind(&thread_id)
    .bind(&run_id)
    .bind(&work_id)
    .bind(claim_generation)
    .execute(admin.pool())
    .await
    .map_err(|error| format!("seed tool call: {error}"))?;
    sqlx::query(
        "INSERT INTO harness_mcp_tool_state \
         (workspace_id, session_id, thread_id, mode, server_modes, deferred_summary, \
          active_tools, baseline_fingerprint) \
         VALUES ($1, $2, $3, 'deferred', '{\"docs\":\"deferred\"}'::jsonb, $4, \
                 '[\"docs_search\"]'::jsonb, $5)",
    )
    .bind(workspace_id)
    .bind(&session_id)
    .bind(&thread_id)
    .bind(format!("deferred summary {label}"))
    .bind(format!("core-fingerprint-{label}"))
    .execute(admin.pool())
    .await
    .map_err(|error| format!("seed mcp tool state: {error}"))?;
    Ok(Seeded {
        session_id,
        env_id,
        work_id,
        token,
        run_id,
        thread_id,
        vault_id,
    })
}

#[tokio::test]
async fn core_tables_enforce_workspace_rls_under_application_role() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_core_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_core_rls_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let app_store = rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?)
            .await?;

        let ws_a = unique("ws_core_rls_a");
        let ws_b = unique("ws_core_rls_b");
        app_store
            .bootstrap_workspace(&ws_a, &unique("key_core_rls_a"), &ws_a, true)
            .await
            .map_err(|error| format!("bootstrap workspace A: {error}"))?;
        app_store
            .bootstrap_workspace(&ws_b, &unique("key_core_rls_b"), &ws_b, true)
            .await
            .map_err(|error| format!("bootstrap workspace B: {error}"))?;

        let seeded_a = seed_workspace_core_rows(&temp_admin, &ws_a, "a").await?;
        let seeded_b = seed_workspace_core_rows(&temp_admin, &ws_b, "b").await?;
        temp_admin.pool().close().await;

        // Without a workspace context the application role matches no rows.
        let blind = count_core_tables(&app_store)
            .await
            .map_err(|error| format!("no-context counts: {error}"))?;
        if blind.iter().sum::<i64>() != 0 {
            return Err(format!("unset context must match no rows, got {blind:?}"));
        }

        // Each context sees exactly its own workspace's single row per table
        // and no rows addressed by the other workspace's ids.
        let expected: Vec<i64> = CORE_TABLES.iter().map(|_| 1_i64).collect();
        for (own, foreign) in [(&ws_a, &seeded_b), (&ws_b, &seeded_a)] {
            let (visible, foreign_hits) = app_store
                .with_workspace_context(own.as_str(), async {
                    let visible = count_core_tables(&app_store)
                        .await
                        .map_err(|error| error.to_string())?;
                    let foreign_sessions: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM sessions WHERE id = $1",
                    )
                    .bind(&foreign.session_id)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let foreign_events: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM session_events WHERE session_id = $1",
                    )
                    .bind(&foreign.session_id)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let foreign_deleted_events: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM session_deleted_events WHERE session_id = $1",
                    )
                    .bind(&foreign.session_id)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let foreign_work: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM environment_work WHERE id = $1",
                    )
                    .bind(&foreign.work_id)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let foreign_run: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM harness_runs WHERE id = $1",
                    )
                    .bind(&foreign.run_id)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let foreign_mcp_state: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM harness_mcp_tool_state WHERE session_id = $1",
                    )
                    .bind(&foreign.session_id)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    Ok::<_, String>((
                        visible,
                        vec![
                            foreign_sessions,
                            foreign_events,
                            foreign_deleted_events,
                            foreign_work,
                            foreign_run,
                            foreign_mcp_state,
                        ],
                    ))
                })
                .await
                .map_err(|error| format!("workspace {own} counts: {error}"))?;
            if visible != expected {
                return Err(format!(
                    "workspace {own} context must match exactly one row per core table, got {visible:?}"
                ));
            }
            if foreign_hits.iter().sum::<i64>() != 0 {
                return Err(format!(
                    "workspace {own} context must not see foreign rows, got {foreign_hits:?}"
                ));
            }
        }

        // Cross-workspace writes are rejected with RLS violations, not
        // silently dropped, for every core table shape.
        let mut rejected = 0usize;
        macro_rules! expect_rejected {
            ($label:expr, $bind:expr) => {{
                let result = app_store
                    .with_workspace_context(ws_b.as_str(), async {
                        $bind.execute(app_store.pool()).await
                    })
                    .await;
                match result {
                    Ok(_) => {
                        return Err(format!("{} cross-workspace insert must fail RLS", $label));
                    }
                    Err(error) if rls::is_rls_violation(&error) => rejected += 1,
                    Err(error) => {
                        return Err(format!(
                            "{} cross-workspace insert: expected RLS violation, got {error:?}",
                            $label
                        ));
                    }
                }
            }};
        }
        expect_rejected!(
            "api_keys",
            sqlx::query(
                "INSERT INTO api_keys (id, workspace_id, principal_id, key_prefix, key_hash, scopes) \
                 VALUES ($1, $2, NULL, 'ma_key_x', 'hash', '{}')"
            )
            .bind(unique("key_core_cross"))
            .bind(&ws_a)
        );
        expect_rejected!(
            "files",
            sqlx::query(
                "INSERT INTO files (id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key) \
                 VALUES ($1, $2, 'x.txt', 'text/plain', 1, $3, 'blob-cross')"
            )
            .bind(unique("file_core_cross"))
            .bind(&ws_a)
            .bind("d".repeat(64))
        );
        expect_rejected!(
            "session_events",
            sqlx::query(
                "INSERT INTO session_events (workspace_id, session_id, seq, id, thread_id, type, data) \
                 VALUES ($1, $2, 999, $3, NULL, 'user.message', '{}'::jsonb)"
            )
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(unique("sevt_core_cross"))
        );
        expect_rejected!(
            "session_deleted_events",
            sqlx::query(
                "INSERT INTO session_deleted_events (workspace_id, session_id, seq, id, processed_at) \
                 VALUES ($1, $2, 7, $3, now())"
            )
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(unique("sevt_core_del_cross"))
        );
        expect_rejected!(
            "harness_runs",
            sqlx::query(
                "INSERT INTO harness_runs \
                 (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, \
                  wake_reason, cursor_seq) \
                 VALUES ($1, $2, $3, $4, 1, 'queued', true, 'user.message', 0)"
            )
            .bind(unique("hrun_core_cross"))
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(&seeded_a.thread_id)
        );
        expect_rejected!(
            "harness_tool_calls",
            sqlx::query(
                "INSERT INTO harness_tool_calls \
                 (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state) \
                 VALUES ($1, $2, $3, $4, $5, 'builtin', 'cross_tool', 'pending_confirmation')"
            )
            .bind(unique("toolu_core_cross"))
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(&seeded_a.thread_id)
            .bind(&seeded_a.run_id)
        );
        expect_rejected!(
            "harness_mcp_tool_state",
            sqlx::query(
                "INSERT INTO harness_mcp_tool_state \
                 (workspace_id, session_id, thread_id, mode, baseline_fingerprint) \
                 VALUES ($1, $2, $3, 'deferred', 'cross')"
            )
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(&seeded_a.thread_id)
        );
        expect_rejected!(
            "environment_work",
            sqlx::query(
                "INSERT INTO environment_work \
                 (id, workspace_id, environment_id, data_type, data_id, state) \
                 VALUES ($1, $2, $3, 'session', $4, 'queued')"
            )
            .bind(unique("work_core_cross"))
            .bind(&ws_a)
            .bind(&seeded_a.env_id)
            .bind(&seeded_a.session_id)
        );
        expect_rejected!(
            "session_tokens",
            sqlx::query(
                "INSERT INTO session_tokens \
                 (id, workspace_id, session_id, work_id, claim_generation, token_hash) \
                 VALUES ($1, $2, $3, $4, 1, 'hash-cross')"
            )
            .bind(unique("stok_core_cross"))
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(&seeded_a.work_id)
        );
        expect_rejected!(
            "event_outbox",
            sqlx::query(
                "INSERT INTO event_outbox \
                 (workspace_id, session_id, event_id, event_seq, event_type) \
                 VALUES ($1, $2, $3, 42, 'user.message')"
            )
            .bind(&ws_a)
            .bind(&seeded_a.session_id)
            .bind(unique("evt_core_cross"))
        );
        expect_rejected!(
            "credentials",
            sqlx::query(
                "INSERT INTO credentials \
                 (id, workspace_id, vault_id, auth_type, auth_public, secret_nonce, \
                  secret_ciphertext, secret_dek_version) \
                 VALUES ($1, $2, $3, 'api_key', '{}'::jsonb, '\\x01'::bytea, '\\x02'::bytea, 1)"
            )
            .bind(unique("cred_core_cross"))
            .bind(&ws_a)
            .bind(&seeded_a.vault_id)
        );
        expect_rejected!(
            "memories",
            sqlx::query(
                "INSERT INTO memories \
                 (id, workspace_id, memory_store_id, path, content, content_sha256, \
                  content_size_bytes, version, memory_version_id) \
                 VALUES ($1, $2, 'memstore_missing', 'cross.md', 'x', $3, 1, 1, 'mver_missing')"
            )
            .bind(unique("mem_core_cross"))
            .bind(&ws_a)
            .bind("e".repeat(64))
        );
        expect_rejected!(
            "workspace_runtime_settings",
            sqlx::query(
                "INSERT INTO workspace_runtime_settings (workspace_id, settings) \
                 VALUES ($1, '{}'::jsonb)"
            )
            .bind(&ws_a)
        );
        if rejected != 13 {
            return Err(format!("expected 13 rejected cross-workspace inserts, got {rejected}"));
        }

        // Cross-workspace updates match zero rows instead of failing loudly.
        let cross_updates: Vec<(&str, u64)> = app_store
            .with_workspace_context(ws_b.as_str(), async {
                let session_update =
                    sqlx::query("UPDATE sessions SET title = 'hacked' WHERE id = $1")
                        .bind(&seeded_a.session_id)
                        .execute(app_store.pool())
                        .await
                        .map_err(|error| error.to_string())?;
                let work_update =
                    sqlx::query("UPDATE environment_work SET state = 'stopped' WHERE id = $1")
                        .bind(&seeded_a.work_id)
                        .execute(app_store.pool())
                        .await
                        .map_err(|error| error.to_string())?;
                let run_update =
                    sqlx::query("UPDATE harness_runs SET state = 'cancelled' WHERE id = $1")
                        .bind(&seeded_a.run_id)
                        .execute(app_store.pool())
                        .await
                        .map_err(|error| error.to_string())?;
                let runtime_settings_update = sqlx::query(
                    "UPDATE workspace_runtime_settings SET settings = '{}'::jsonb \
                     WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .execute(app_store.pool())
                .await
                .map_err(|error| error.to_string())?;
                Ok::<_, String>(vec![
                    ("sessions", session_update.rows_affected()),
                    ("environment_work", work_update.rows_affected()),
                    ("harness_runs", run_update.rows_affected()),
                    (
                        "workspace_runtime_settings",
                        runtime_settings_update.rows_affected(),
                    ),
                ])
            })
            .await?;
        if cross_updates.iter().any(|(_, rows)| *rows != 0) {
            return Err(format!(
                "cross-workspace updates must match no rows: {cross_updates:?}"
            ));
        }

        // Documented definer exception: the session-token lookup works before
        // any workspace context exists so workers can authenticate.
        let auth = app_store
            .authenticate_session_token(&seeded_a.token)
            .await
            .map_err(|error| format!("session token auth: {error}"))?
            .ok_or_else(|| "session token must authenticate without context".to_owned())?;
        if auth.workspace_id != ws_a || auth.session_id != seeded_a.session_id {
            return Err("session token auth returned wrong workspace/session".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("core table RLS isolation");
}
