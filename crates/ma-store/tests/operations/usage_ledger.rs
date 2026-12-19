// SPDX-License-Identifier: Apache-2.0

//! Billing path for nested Anthropic-style cache creation usage: a terminal
//! model attempt commits through `commit_harness` into `usage_ledger` with the
//! nested `cache_creation` buckets summed, flat fields taking precedence,
//! negative counters clamped, non-terminal attempts unbilled, and the
//! persisted ledger driving cost and the monthly token budget.

use ma_store::Store;
use ma_store::harness::{HarnessAttemptWrite, HarnessCommit};
use ma_store::usage::ModelPriceUpsert;
use serde_json::json;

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
    let outcome: Result<(), String> = async {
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
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("nested cache creation ledgering");
}
