// SPDX-License-Identifier: Apache-2.0

//! Operations store tests: limits, rate windows, token ledger, pricing,
//! cost reports, and RLS isolation. Requires `MA_DATABASE_URL` and creates a
//! fresh temporary database per test.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;
use ma_store::harness::{HarnessAttemptWrite, HarnessCommit};
use ma_store::kms::LocalKms;
use ma_store::sessions::{AgentSelection, NewSession, NewSessionEvent};
use ma_store::usage::{ModelPriceUpsert, RateLimitDecision, TokenUsage, WorkspaceLimitsUpdate};
use serde_json::json;
use time::OffsetDateTime;

#[path = "../../../tests/support/mod.rs"]
mod support;

#[path = "operations/batch_claims.rs"]
mod batch_claims;

#[path = "operations/limits_cache.rs"]
mod limits_cache;

#[path = "operations/core_rls.rs"]
mod core_rls;

#[path = "operations/rate_window.rs"]
mod rate_window;

#[path = "operations/worker_launch/mod.rs"]
mod worker_launch;

#[path = "operations/usage_ledger.rs"]
mod usage_ledger;

#[path = "operations/retention_sweep.rs"]
mod retention_sweep;
#[path = "operations/tier1_store_audit.rs"]
mod tier1_store_audit;
#[path = "operations/work_retention.rs"]
mod work_retention;

#[path = "operations/work_retention_plan.rs"]
mod work_retention_plan;

#[path = "operations/work_retention_rls.rs"]
mod work_retention_rls;

#[path = "operations/work_environment.rs"]
mod work_environment;

#[path = "operations/runtime_settings.rs"]
mod runtime_settings;

#[path = "operations/authorization_schema.rs"]
mod authorization_schema;

#[path = "operations/authorization_rls.rs"]
mod authorization_rls;

#[path = "operations/authorization_scope.rs"]
mod authorization_scope;

#[path = "operations/authorization_attribution.rs"]
mod authorization_attribution;

#[path = "operations/authorization_audit.rs"]
mod authorization_audit;

#[path = "operations/isolation_profile.rs"]
mod isolation_profile;

#[path = "operations/authorization_session_artifacts.rs"]
mod authorization_session_artifacts;
#[path = "operations/authorization_sessions_files.rs"]
mod authorization_sessions_files;

#[path = "operations/authorization_memory_dreams_deployments.rs"]
mod authorization_memory_dreams_deployments;

#[path = "operations/authorization_gate.rs"]
mod authorization_gate;

#[path = "operations/deployment_lifecycle.rs"]
mod deployment_lifecycle;
#[path = "operations/deployment_readiness.rs"]
mod deployment_readiness;
#[path = "operations/deployment_secrets.rs"]
mod deployment_secrets;

#[path = "operations/dream_execution_authz.rs"]
mod dream_execution_authz;

#[path = "operations/authorization_fixtures.rs"]
mod authorization_fixtures;

#[path = "operations/authorization_matrix.rs"]
mod authorization_matrix;
#[path = "operations/authorization_matrix_actions.rs"]
mod authorization_matrix_actions;
#[path = "operations/authorization_sharing.rs"]
mod authorization_sharing;
#[path = "operations/authorization_sharing_race.rs"]
mod authorization_sharing_race;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};
use support::rls;

async fn connect_migrated(url: &str) -> Result<Store, String> {
    support::db::connect_migrated(url)
        .await
        .map_err(|error| error.to_string())
}

async fn seed_agent_and_environment(store: &Store, workspace_id: &str) -> (String, String) {
    let agent_id = unique("agt");
    let env_id = unique("env");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(&agent_id)
    .bind(workspace_id)
    .bind(&agent_id)
    .execute(store.pool())
    .await
    .expect("seed agent");
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(&agent_id)
    .bind(workspace_id)
    .bind(json!({
        "name": "agent",
        "model": "mock-model",
        "tools": [],
        "mcp_servers": []
    }))
    .execute(store.pool())
    .await
    .expect("seed agent version");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) VALUES ($1, $2, $3, $4)",
    )
    .bind(&env_id)
    .bind(workspace_id)
    .bind(&env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await
    .expect("seed environment");
    (agent_id, env_id)
}

async fn create_session(store: &Store, workspace_id: &str, agent_id: &str, env_id: &str) -> String {
    let event_id = unique("sevt");
    let input = NewSession {
        id: unique("sesn"),
        primary_thread_id: unique("thrd"),
        workspace_id: workspace_id.to_owned(),
        agent: AgentSelection {
            id: agent_id.to_owned(),
            version: None,
            overrides: None,
        },
        environment_id: env_id.to_owned(),
        deployment_id: None,
        title: None,
        metadata: json!({}),
        vault_ids: Vec::new(),
        resources: Vec::new(),
        initial_events: vec![NewSessionEvent {
            payload: json!({
                "type": "user.message",
                "id": event_id,
                "content": [{"type": "text", "text": "hello"}]
            }),
            id: event_id,
            event_type: "user.message".to_owned(),
            thread_id: None,
            outcome: None,
        }],
    };
    let session_id = input.id.clone();
    store
        .create_session(&input, &LocalKms::new("p6-operations-test"), "test")
        .await
        .expect("create session");
    session_id
}

#[tokio::test]
async fn limits_rate_windows_usage_cost_and_reports_are_isolated() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_operations").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        if !store
            .schema_up_to_date()
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("fresh schema not up to date".to_owned());
        }

        // Workspace isolation for these tables is asserted behaviorally under
        // a non-privileged application role by
        // `new_operation_tables_enforce_rls_under_application_role` (same
        // file) and `core_rls::core_tables_enforce_workspace_rls_under_application_role`.
        let ws_a = unique("ws_ops_a");
        let (workspace_a, _) = store
            .bootstrap_workspace(&ws_a, &unique("key_ops_a"), &ws_a, true)
            .await
            .map_err(|error| error.to_string())?;
        let ws_b = unique("ws_ops_b");
        store
            .bootstrap_workspace(&ws_b, &unique("key_ops_b"), &ws_b, true)
            .await
            .map_err(|error| error.to_string())?;
        let workspace_a = workspace_a.id;

        if store
            .get_workspace_limits(&workspace_a)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("unexpected default limits".to_owned());
        }
        let limits = store
            .set_workspace_limits(
                &workspace_a,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(2),
                    monthly_token_budget: Some(1800),
                    max_active_sessions: Some(1),
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        if limits.requests_per_minute != Some(2)
            || limits.monthly_token_budget != Some(1800)
            || limits.max_active_sessions != Some(1)
        {
            return Err(format!("unexpected limits: {limits:?}"));
        }
        if store
            .get_workspace_limits(&ws_b)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("workspace B must not see workspace A limits".to_owned());
        }

        // Fixed-window rate limiter: two allowed, third rejected with retry hint.
        for expected_count in [1, 2] {
            let decision = store
                .check_rate_limit(&workspace_a)
                .await
                .map_err(|error| error.to_string())?;
            if !decision.allowed || decision.request_count != Some(expected_count) {
                return Err(format!("unexpected rate decision: {decision:?}"));
            }
        }
        let rejected = store
            .check_rate_limit(&workspace_a)
            .await
            .map_err(|error| error.to_string())?;
        if rejected.allowed
            || rejected.limit != Some(2)
            || !rejected
                .retry_after_seconds
                .is_some_and(|seconds| (1..=60).contains(&seconds))
        {
            return Err(format!("expected rate rejection: {rejected:?}"));
        }
        let unlimited = store
            .check_rate_limit(&ws_b)
            .await
            .map_err(|error| error.to_string())?;
        if unlimited != RateLimitDecision::unlimited() {
            return Err(format!("workspace B should be unlimited: {unlimited:?}"));
        }

        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_a).await;
        let session_id = create_session(&store, &workspace_a, &agent_id, &env_id).await;
        if store
            .active_session_count(&workspace_a)
            .await
            .map_err(|error| error.to_string())?
            != 1
        {
            return Err("expected one active session".to_owned());
        }
        if !store
            .session_quota_exceeded(&workspace_a)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("session quota should be reached".to_owned());
        }
        if store
            .session_quota_exceeded(&ws_b)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("workspace B should have no session quota".to_owned());
        }

        let price = store
            .upsert_model_price(
                &workspace_a,
                &ModelPriceUpsert {
                    provider_id: "mock".to_owned(),
                    model: "mock-model".to_owned(),
                    input_micros_per_million: 1_000_000,
                    output_micros_per_million: 2_000_000,
                    cache_read_micros_per_million: 100_000,
                    cache_creation_micros_per_million: 1_250_000,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        if price.input_micros_per_million != 1_000_000 {
            return Err(format!("unexpected price: {price:?}"));
        }
        if store
            .list_model_prices(&workspace_a)
            .await
            .map_err(|error| error.to_string())?
            .len()
            != 1
        {
            return Err("expected one workspace price".to_owned());
        }

        let claimed = store
            .claim_harness_run(Some(&workspace_a), "ops-owner", 30)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "expected runnable harness run".to_owned())?;
        let first_attempt = HarnessAttemptWrite {
            id: "matt_ops_priced".to_owned(),
            start_event_id: "sevt_ops_start".to_owned(),
            provider_id: "mock".to_owned(),
            wire_model: "mock-model".to_owned(),
            request_manifest: json!({}),
            state: "completed".to_owned(),
            provider_state: json!({}),
            usage: json!({
                "input_tokens": 1000,
                "output_tokens": 500,
                "cache_read_input_tokens": 200,
                "cache_creation_input_tokens": 100
            }),
            error: None,
        };
        let duplicate_attempt = HarnessAttemptWrite {
            usage: json!({
                "input_tokens": 999999,
                "output_tokens": 999999,
                "cache_read_input_tokens": 0,
                "cache_creation_input_tokens": 0
            }),
            ..first_attempt.clone()
        };
        let unpriced_attempt = HarnessAttemptWrite {
            id: "matt_ops_unpriced".to_owned(),
            start_event_id: "sevt_ops_start_2".to_owned(),
            provider_id: "mock".to_owned(),
            wire_model: "unpriced-model".to_owned(),
            request_manifest: json!({}),
            state: "completed".to_owned(),
            provider_state: json!({}),
            usage: json!({"input_tokens": 10, "output_tokens": 5}),
            error: None,
        };
        store
            .with_workspace_context(&workspace_a, async {
                store
                    .commit_harness(
                        &claimed.lease,
                        HarnessCommit {
                            attempts: vec![first_attempt.clone()],
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                // Re-committing the same attempt must not duplicate ledger rows or cost.
                store
                    .commit_harness(
                        &claimed.lease,
                        HarnessCommit {
                            attempts: vec![duplicate_attempt, unpriced_attempt],
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                Ok::<(), String>(())
            })
            .await?;

        let ledger: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT attempt_id, cost_micros, \
                    input_tokens + output_tokens + cache_read_input_tokens + cache_creation_input_tokens \
             FROM usage_ledger WHERE workspace_id = $1 ORDER BY attempt_id ASC",
        )
        .bind(&workspace_a)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if ledger
            != vec![
                ("matt_ops_priced".to_owned(), 2145, 1800),
                ("matt_ops_unpriced".to_owned(), 0, 15),
            ]
        {
            return Err(format!("unexpected usage ledger: {ledger:?}"));
        }

        let budget = store
            .token_budget_status(&workspace_a)
            .await
            .map_err(|error| error.to_string())?;
        if budget.monthly_token_budget != Some(1800) || budget.tokens_used != 1815 || !budget.exceeded() {
            return Err(format!("unexpected budget status: {budget:?}"));
        }

        let report = store
            .usage_cost_report(&workspace_a, None, None)
            .await
            .map_err(|error| error.to_string())?;
        if report.totals.requests != 2
            || report.totals.input_tokens != 1010
            || report.totals.output_tokens != 505
            || report.totals.cache_read_input_tokens != 200
            || report.totals.cache_creation_input_tokens != 100
            || report.totals.total_tokens() != 1815
            || report.totals.cost_micros != 2145
        {
            return Err(format!("unexpected report totals: {:?}", report.totals));
        }
        if report.by_model.len() != 2
            || report.by_model[0].model != "mock-model"
            || report.by_model[0].totals.cost_micros != 2145
            || report.by_model[1].model != "unpriced-model"
            || report.by_model[1].totals.cost_micros != 0
        {
            return Err(format!("unexpected by_model: {:?}", report.by_model));
        }
        if report.by_session.len() != 1 || report.by_session[0].session_id != session_id {
            return Err(format!("unexpected by_session: {:?}", report.by_session));
        }
        if report.by_day.len() != 1 || report.by_day[0].totals.cost_micros != 2145 {
            return Err(format!("unexpected by_day: {:?}", report.by_day));
        }
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        let empty_report = store
            .usage_cost_report(&workspace_a, Some(future), None)
            .await
            .map_err(|error| error.to_string())?;
        if empty_report.totals.requests != 0 || !empty_report.by_model.is_empty() {
            return Err(format!("future filter should be empty: {:?}", empty_report.totals));
        }
        let workspace_b_report = store
            .usage_cost_report(&ws_b, None, None)
            .await
            .map_err(|error| error.to_string())?;
        if workspace_b_report.totals.requests != 0 || !workspace_b_report.by_model.is_empty() {
            return Err("workspace B must not see workspace A usage".to_owned());
        }
        let token_usage = TokenUsage::from_json(&json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_read_input_tokens": 2,
            "cache_creation_input_tokens": 3
        }));
        if token_usage.total() != 20 {
            return Err("unexpected token total".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("operations store behavior");
}

#[tokio::test]
async fn poll_throttles_worker_last_polled_at_upsert() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_poll_throttle").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_poll_throttle");
        let (workspace, _) = store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_poll_throttle"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = workspace.id;
        let (_agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let worker_id = "worker-throttle";
        let read_last_polled = |store: Store,
                                workspace_id: String,
                                env_id: String,
                                worker_id: &'static str| async move {
            let mut conn = store
                .scoped_conn(&workspace_id)
                .await
                .map_err(|error| error.to_string())?;
            let value: OffsetDateTime = sqlx::query_scalar(
                "SELECT last_polled_at FROM environment_work_workers \
                 WHERE workspace_id = $1 AND environment_id = $2 AND worker_id = $3",
            )
            .bind(&workspace_id)
            .bind(&env_id)
            .bind(worker_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(|error| error.to_string())?;
            conn.finish().await.map_err(|error| error.to_string())?;
            Ok::<_, String>(value)
        };

        store
            .poll_environment_work(&workspace_id, &env_id, Some(worker_id), 5000)
            .await
            .map_err(|error| error.to_string())?;
        let first = read_last_polled(
            store.clone(),
            workspace_id.clone(),
            env_id.clone(),
            worker_id,
        )
        .await?;
        store
            .poll_environment_work(&workspace_id, &env_id, Some(worker_id), 5000)
            .await
            .map_err(|error| error.to_string())?;
        let second = read_last_polled(
            store.clone(),
            workspace_id.clone(),
            env_id.clone(),
            worker_id,
        )
        .await?;
        if second != first {
            return Err(format!(
                "poll should throttle last_polled_at writes: first={first} second={second}"
            ));
        }

        let mut conn = store
            .scoped_conn(&workspace_id)
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE environment_work_workers SET last_polled_at = now() - interval '10 seconds' \
             WHERE workspace_id = $1 AND environment_id = $2 AND worker_id = $3",
        )
        .bind(&workspace_id)
        .bind(&env_id)
        .bind(worker_id)
        .execute(&mut *conn)
        .await
        .map_err(|error| error.to_string())?;
        conn.finish().await.map_err(|error| error.to_string())?;

        store
            .poll_environment_work(&workspace_id, &env_id, Some(worker_id), 5000)
            .await
            .map_err(|error| error.to_string())?;
        let third = read_last_polled(
            store.clone(),
            workspace_id.clone(),
            env_id.clone(),
            worker_id,
        )
        .await?;
        if third <= second {
            return Err(format!(
                "stale poll timestamp should refresh: second={second} third={third}"
            ));
        }
        let stats = store
            .environment_work_stats(&workspace_id, &env_id)
            .await
            .map_err(|error| error.to_string())?;
        if stats.workers_total != 1 || stats.workers_active != 1 {
            return Err(format!("unexpected worker stats: {stats:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("poll timestamp throttle");
}

#[tokio::test]
async fn new_operation_tables_enforce_rls_under_application_role() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_p6_ops_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_ops_app");
    let outcome = support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        temp_admin.pool().close().await;
        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        let ws_a = unique("ws_ops_rls_a");
        let (workspace_a, _) = app_store
            .bootstrap_workspace(&ws_a, &unique("key_ops_rls_a"), &ws_a, true)
            .await
            .map_err(|error| error.to_string())?;
        let ws_b = unique("ws_ops_rls_b");
        app_store
            .bootstrap_workspace(&ws_b, &unique("key_ops_rls_b"), &ws_b, true)
            .await
            .map_err(|error| error.to_string())?;
        let ws_a = workspace_a.id;
        app_store
            .set_workspace_limits(
                &ws_a,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(5),
                    monthly_token_budget: Some(500),
                    max_active_sessions: Some(3),
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        app_store
            .upsert_model_price(
                &ws_a,
                &ModelPriceUpsert {
                    provider_id: "mock".to_owned(),
                    model: "mock-model".to_owned(),
                    input_micros_per_million: 10,
                    output_micros_per_million: 20,
                    cache_read_micros_per_million: 1,
                    cache_creation_micros_per_million: 2,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;

        let no_context_limits: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace_limits")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let no_context_ledger: i64 = sqlx::query_scalar("SELECT count(*) FROM usage_ledger")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if no_context_limits != 0 || no_context_ledger != 0 {
            return Err(format!(
                "unset context must match no rows: limits={no_context_limits} ledger={no_context_ledger}"
            ));
        }
        let contexts: (i64, i64) = app_store
            .with_workspace_context(&ws_a, async {
                let a: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM workspace_limits WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .fetch_one(app_store.pool())
                .await?;
                let b: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM workspace_rate_windows WHERE workspace_id = $1",
                )
                .bind(&ws_b)
                .fetch_one(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>((a, b))
            })
            .await
            .map_err(|error| error.to_string())?;
        if contexts != (1, 0) {
            return Err(format!("unexpected RLS context counts: {contexts:?}"));
        }
        let attempt_id = unique("compl_rls");
        app_store
            .record_usage(
                &ws_a,
                "sys:v1/complete",
                &attempt_id,
                "mock",
                "mock-model",
                TokenUsage {
                    input_tokens: 100_000,
                    output_tokens: 50_000,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        let report_a = app_store
            .usage_cost_report(&ws_a, None, None)
            .await
            .map_err(|error| error.to_string())?;
        let report_b = app_store
            .usage_cost_report(&ws_b, None, None)
            .await
            .map_err(|error| error.to_string())?;
        if report_a.totals.requests != 1
            || report_a.totals.total_tokens() != 150_000
            || report_a.totals.cost_micros != 2
            || report_b.totals.requests != 0
        {
            return Err(format!(
                "record_usage must price and isolate under RLS: a={:?} b={:?}",
                report_a.totals, report_b.totals
            ));
        }
        let leaked_ledger: i64 = sqlx::query_scalar("SELECT count(*) FROM usage_ledger")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if leaked_ledger != 0 {
            return Err("record_usage must not leak session workspace context".to_owned());
        }
        let cross_write = app_store
            .with_workspace_context(&ws_b, async {
                sqlx::query(
                    "INSERT INTO usage_ledger \
                     (workspace_id, session_id, attempt_id, provider_id, model) \
                     VALUES ($1, 'sesn_x', $2, 'mock', 'mock-model')",
                )
                .bind(&ws_a)
                .bind(unique("matt_rls"))
                .execute(app_store.pool())
                .await
            })
            .await;
        if cross_write.is_ok() {
            return Err("cross-workspace usage insert must be rejected by RLS".to_owned());
        }
        if app_store
            .get_workspace_limits(&ws_b)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("workspace B limits must be invisible".to_owned());
        }
        if app_store
            .list_model_prices(&ws_a)
            .await
            .map_err(|error| error.to_string())?
            .len()
            != 1
        {
            return Err("workspace A model price missing".to_owned());
        }
        if !app_store
            .list_model_prices(&ws_b)
            .await
            .map_err(|error| error.to_string())?
            .is_empty()
        {
            return Err("workspace B must not see workspace A model prices".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("operations RLS isolation");
}
