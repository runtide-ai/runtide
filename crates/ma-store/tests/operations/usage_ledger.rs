// SPDX-License-Identifier: Apache-2.0

//! Billing path for nested Anthropic-style cache creation usage: a terminal
//! model attempt commits through `commit_harness` into `usage_ledger` with the
//! nested `cache_creation` buckets summed, flat fields taking precedence,
//! negative counters clamped, non-terminal attempts unbilled, and the
//! persisted ledger driving cost and the monthly token budget.

use ma_store::Store;
use ma_store::harness::{HarnessAttemptWrite, HarnessCommit, HarnessToolCallWrite};
use ma_store::usage::{ModelPriceUpsert, USAGE_REPORT_SESSION_LIMIT};
use serde_json::json;
use time::OffsetDateTime;

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn attempt(id: &str, state: &str, usage: serde_json::Value) -> HarnessAttemptWrite {
    HarnessAttemptWrite {
        id: id.to_owned(),
        start_event_id: format!("sevt_start_{id}"),
        provider_id: "mock".to_owned(),
        wire_model: "mock-model".to_owned(),
        request_manifest: json!({}),
        state: state.to_owned(),
        provider_state: json!({}),
        usage,
        error: None,
    }
}

#[tokio::test]
async fn nested_cache_creation_usage_is_ledgered_priced_and_budgeted() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_usage_ledger").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_usage_ledger");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_usage_ledger"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let session_id = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        store
            .upsert_model_price(
                &workspace_id,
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

        let claimed = store
            .claim_harness_run(Some(&workspace_id), "ledger-owner", 300)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "expected runnable harness run".to_owned())?;
        if claimed.lease.session_id != session_id {
            return Err("claimed lease references the wrong session".to_owned());
        }

        // Non-terminal attempts must not reach the ledger at all.
        store
            .with_workspace_context(&workspace_id, async {
                store
                    .commit_harness(
                        &claimed.lease,
                        HarnessCommit {
                            attempts: vec![attempt(
                                "matt_open",
                                "started",
                                json!({"input_tokens": 7_000_000}),
                            )],
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())
            })
            .await?;
        let early: i64 =
            sqlx::query_scalar("SELECT count(*) FROM usage_ledger WHERE workspace_id = $1")
                .bind(&workspace_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if early != 0 {
            return Err(format!(
                "started attempt must not be ledgered, got {early} rows"
            ));
        }

        store
            .with_workspace_context(&workspace_id, async {
                store
                    .commit_harness(
                        &claimed.lease,
                        HarnessCommit {
                            attempts: vec![
                                // Nested buckets sum: 300k + 200k cache creation.
                                attempt(
                                    "matt_nested",
                                    "completed",
                                    json!({
                                        "input_tokens": 1_000_000,
                                        "output_tokens": 100,
                                        "cache_read_input_tokens": 1_000,
                                        "cache_creation": {
                                            "ephemeral_5m_input_tokens": 300_000,
                                            "ephemeral_1h_input_tokens": 200_000
                                        }
                                    }),
                                ),
                                // Flat field wins over nested buckets; negatives clamp.
                                attempt(
                                    "matt_flat",
                                    "completed",
                                    json!({
                                        "input_tokens": -50,
                                        "cache_creation_input_tokens": 100,
                                        "cache_creation": {"ephemeral_5m_input_tokens": 999_999}
                                    }),
                                ),
                                // Now terminal: the ledger row finally appears.
                                attempt("matt_open", "completed", json!({"input_tokens": 3})),
                            ],
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())
            })
            .await?;

        let ledger: Vec<(String, i64, i64, i64, i64, i64)> = sqlx::query_as(
            "SELECT attempt_id, input_tokens, output_tokens, cache_read_input_tokens, \
                    cache_creation_input_tokens, cost_micros \
             FROM usage_ledger WHERE workspace_id = $1 ORDER BY attempt_id ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        // nested: 1_000_000*1.00 + 100*2.00 + 1_000*0.10 + 500_000*1.25 = 1_625_300 micro-USD
        // flat:   100*1.25 = 125 micro-USD
        // open:   3*1.00 = 3 micro-USD
        let expected = vec![
            ("matt_flat".to_owned(), 0, 0, 0, 100, 125),
            (
                "matt_nested".to_owned(),
                1_000_000,
                100,
                1_000,
                500_000,
                1_625_300,
            ),
            ("matt_open".to_owned(), 3, 0, 0, 0, 3),
        ];
        if ledger != expected {
            return Err(format!(
                "unexpected ledger:\n got {ledger:?}\nwant {expected:?}"
            ));
        }

        // The monthly budget counts the nested cache-creation total: every
        // ledgered token, including the 500_000 nested cache-creation tokens.
        let tokens_used: i64 = sqlx::query_scalar::<_, i64>(
            "SELECT input_tokens + output_tokens + cache_read_input_tokens \
                    + cache_creation_input_tokens \
             FROM usage_ledger WHERE workspace_id = $1",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .sum();
        if tokens_used != 1_501_203 {
            return Err(format!("unexpected ledgered token total: {tokens_used}"));
        }
        store
            .set_workspace_limits(
                &workspace_id,
                ma_store::usage::WorkspaceLimitsUpdate {
                    monthly_token_budget: Some(tokens_used),
                    ..Default::default()
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        let budget = store
            .token_budget_status(&workspace_id)
            .await
            .map_err(|error| error.to_string())?;
        if !budget.exceeded() || budget.tokens_used != tokens_used {
            return Err(format!(
                "nested cache usage must count into the budget: {budget:?}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("nested cache creation ledgering");
}

#[tokio::test]
async fn batch_commit_harness_preserves_duplicate_attempt_and_tool_call_semantics() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_harness_batch").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_harness_batch");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_harness_batch"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let session_id = create_session(&store, &workspace_id, &agent_id, &env_id).await;
        store
            .upsert_model_price(
                &workspace_id,
                &ModelPriceUpsert {
                    provider_id: "mock".to_owned(),
                    model: "mock-model".to_owned(),
                    input_micros_per_million: 1_000_000,
                    output_micros_per_million: 0,
                    cache_read_micros_per_million: 0,
                    cache_creation_micros_per_million: 0,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        let claimed = store
            .claim_harness_run(Some(&workspace_id), "batch-owner", 300)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "expected runnable harness run".to_owned())?;
        let session_thread_id: String = sqlx::query_scalar(
            "SELECT id FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 \
             ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let mut first_completed =
            attempt("matt_dup_both", "completed", json!({"input_tokens": 10}));
        first_completed.request_manifest = json!({"first": true});
        let mut second_completed =
            attempt("matt_dup_both", "completed", json!({"input_tokens": 999}));
        second_completed.request_manifest = json!({"second": true});
        let first_started = attempt("matt_dup_state", "started", json!({"input_tokens": 1}));
        let second_state_completed =
            attempt("matt_dup_state", "completed", json!({"input_tokens": 20}));

        let call = |id: &str,
                    family: &str,
                    name: &str,
                    state: &str,
                    work_id: Option<&str>,
                    claim_generation: Option<i64>| HarnessToolCallWrite {
            tool_use_id: id.to_owned(),
            family: family.to_owned(),
            name: name.to_owned(),
            state: state.to_owned(),
            work_id: work_id.map(str::to_owned),
            claim_generation,
            result_event_id: None,
            mcp_snapshot_sha256: Some("snap".to_owned()),
            child_thread_id: None,
        };
        let mut duplicate_call = call("tool_dup", "mcp", "renamed", "dispatched", None, Some(7));
        duplicate_call.result_event_id = Some("evt_result".to_owned());
        duplicate_call.mcp_snapshot_sha256 = None;
        duplicate_call.child_thread_id = Some(session_thread_id.clone());
        let calls = vec![
            call(
                "tool_dup",
                "builtin",
                "first_name",
                "pending_confirmation",
                Some("work_initial"),
                None,
            ),
            call(
                "tool_second",
                "builtin",
                "second_name",
                "dispatched",
                Some("work_second"),
                Some(1),
            ),
            duplicate_call,
        ];

        store
            .with_workspace_context(&workspace_id, async {
                store
                    .commit_harness(
                        &claimed.lease,
                        HarnessCommit {
                            attempts: vec![
                                first_completed,
                                second_completed,
                                first_started,
                                second_state_completed,
                            ],
                            tool_calls: calls,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                Ok::<(), String>(())
            })
            .await?;

        let attempts = store
            .list_harness_attempts(&workspace_id, &session_id)
            .await
            .map_err(|error| error.to_string())?;
        if attempts.len() != 2 {
            return Err(format!("expected two deduped attempts, got {attempts:?}"));
        }
        let both = attempts
            .iter()
            .find(|row| row.id == "matt_dup_both")
            .ok_or_else(|| "missing matt_dup_both".to_owned())?;
        if both.state != "completed"
            || both.provider_id != "mock"
            || both.wire_model != "mock-model"
            || both.request_manifest != json!({"first": true})
            || both.usage != json!({"input_tokens": 999})
            || both.ended_at.is_none()
        {
            return Err(format!("unexpected duplicate attempt row: {both:?}"));
        }
        let state_row = attempts
            .iter()
            .find(|row| row.id == "matt_dup_state")
            .ok_or_else(|| "missing matt_dup_state".to_owned())?;
        if state_row.state != "completed"
            || state_row.usage != json!({"input_tokens": 20})
            || state_row.start_event_id != "sevt_start_matt_dup_state"
            || state_row.ended_at.is_none()
        {
            return Err(format!(
                "unexpected state transition attempt row: {state_row:?}"
            ));
        }

        let ledger: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT attempt_id, input_tokens, cost_micros \
             FROM usage_ledger WHERE workspace_id = $1 ORDER BY attempt_id ASC",
        )
        .bind(&workspace_id)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let expected_ledger = vec![
            ("matt_dup_both".to_owned(), 10, 10),
            ("matt_dup_state".to_owned(), 20, 20),
        ];
        if ledger != expected_ledger {
            return Err(format!(
                "duplicate terminal attempts must bill the first occurrence only: {ledger:?}"
            ));
        }

        let tool_calls = store
            .list_session_tool_calls(&workspace_id, &session_id)
            .await
            .map_err(|error| error.to_string())?;
        if tool_calls.len() != 2 {
            return Err(format!("expected two tool calls, got {tool_calls:?}"));
        }
        let dup = tool_calls
            .iter()
            .find(|row| row.tool_use_id == "tool_dup")
            .ok_or_else(|| "missing tool_dup".to_owned())?;
        if dup.family != "builtin"
            || dup.name != "first_name"
            || dup.state != "dispatched"
            || dup.work_id.as_deref() != Some("work_initial")
            || dup.claim_generation != Some(7)
            || dup.result_event_id.as_deref() != Some("evt_result")
            || dup.mcp_snapshot_sha256.as_deref() != Some("snap")
            || dup.child_thread_id.as_deref() != Some(session_thread_id.as_str())
        {
            return Err(format!("unexpected deduped tool call row: {dup:?}"));
        }
        let second = tool_calls
            .iter()
            .find(|row| row.tool_use_id == "tool_second")
            .ok_or_else(|| "missing tool_second".to_owned())?;
        if second.name != "second_name"
            || second.state != "dispatched"
            || second.work_id.as_deref() != Some("work_second")
            || second.claim_generation != Some(1)
            || second.result_event_id.is_some()
            || second.mcp_snapshot_sha256.as_deref() != Some("snap")
        {
            return Err(format!("unexpected second tool call row: {second:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("batched harness commit semantics");
}

#[tokio::test]
async fn usage_cost_report_aggregates_once_and_bounds_top_sessions() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_usage_report").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_usage_report");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_usage_report"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let limit = i32::try_from(USAGE_REPORT_SESSION_LIMIT).map_err(|error| error.to_string())?;
        let count = limit + 2;
        store
            .with_workspace_context(&workspace_id, async {
                sqlx::query(
                    "INSERT INTO usage_ledger \
                     (workspace_id, session_id, attempt_id, provider_id, model, \
                      input_tokens, output_tokens, cost_micros) \
                     SELECT $1, 'ses_' || lpad(i::text, 3, '0'), 'att_' || i, \
                            'mock', 'mock-model', i * 10, i, i * 10 \
                     FROM generate_series(1, $2::int) AS i",
                )
                .bind(&workspace_id)
                .bind(count)
                .execute(store.pool())
                .await
                .map_err(|error| error.to_string())
            })
            .await?;

        let sum = i64::from(count) * i64::from(count + 1) / 2;
        let report = store
            .usage_cost_report(&workspace_id, None, None)
            .await
            .map_err(|error| error.to_string())?;
        if report.totals.requests != i64::from(count)
            || report.totals.input_tokens != sum * 10
            || report.totals.output_tokens != sum
            || report.totals.cache_read_input_tokens != 0
            || report.totals.cache_creation_input_tokens != 0
            || report.totals.cost_micros != sum * 10
        {
            return Err(format!("unexpected report totals: {:?}", report.totals));
        }
        if report.by_model.len() != 1 || report.by_model[0].totals != report.totals {
            return Err(format!("unexpected by_model: {:?}", report.by_model));
        }
        if report.by_day.len() != 1 || report.by_day[0].totals != report.totals {
            return Err(format!("unexpected by_day: {:?}", report.by_day));
        }
        let limit_usize = usize::try_from(limit).map_err(|error| error.to_string())?;
        if report.by_session.len() != limit_usize {
            return Err(format!(
                "by_session must be capped at {limit}, got {}",
                report.by_session.len()
            ));
        }
        let first = &report.by_session[0];
        if first.session_id != format!("ses_{count:03}")
            || first.totals.cost_micros != i64::from(count) * 10
        {
            return Err(format!("unexpected first session row: {first:?}"));
        }
        let last = &report.by_session[limit_usize - 1];
        let expected_last = count - limit + 1;
        if last.session_id != format!("ses_{expected_last:03}")
            || last.totals.cost_micros != i64::from(expected_last) * 10
        {
            return Err(format!("unexpected last bounded session row: {last:?}"));
        }
        if report
            .by_session
            .windows(2)
            .any(|pair| pair[0].totals.cost_micros < pair[1].totals.cost_micros)
        {
            return Err("by_session must stay ordered by cost descending".to_owned());
        }

        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        let empty = store
            .usage_cost_report(&workspace_id, Some(future), None)
            .await
            .map_err(|error| error.to_string())?;
        if empty.totals.requests != 0
            || empty.totals.cost_micros != 0
            || !empty.by_model.is_empty()
            || !empty.by_session.is_empty()
            || !empty.by_day.is_empty()
        {
            return Err(format!("empty window must report zeros: {empty:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("usage report aggregation and session bound");
}
