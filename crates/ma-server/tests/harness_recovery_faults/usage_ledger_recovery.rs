// SPDX-License-Identifier: Apache-2.0

//! Recovery × billing: every terminal model attempt is written to
//! `usage_ledger` exactly once, an abandoned stream is billed at zero tokens,
//! and a repeated terminal commit of one attempt may never bill it twice. The
//! ledger must stay joinable to its attempt and sum to the session cumulative
//! usage the control plane reports.

use std::error::Error;

use serde_json::{Value, json};

use super::{
    Auth, Env, HarnessAttemptWrite, HarnessCommit, HarnessRunUpdate, HarnessRuntime, IdPrefix,
    MockReply, MockRoute, TestResult, builtin_toolset, claim_work, count_type, create_agent,
    create_env_key, create_environment, create_session, data_of, event_rows,
    model_request_start_event, new_id, post_session_events, runtime, seed_crashed_model_stream,
    session_row, with_env,
};

/// Fails the case with a readable message instead of a bare panic.
macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn std::error::Error>::from(format!($($arg)*)));
        }
    };
}

/// Prices the scripted `mock`/`mock-model` route so ledger cost is observable:
/// 1 micro per input token and 2 micros per output token.
async fn price_mock_model(env: &Env) -> TestResult {
    sqlx::query(
        "INSERT INTO model_prices \
         (workspace_id, provider_id, model, input_micros_per_million, \
          output_micros_per_million, cache_read_micros_per_million, \
          cache_creation_micros_per_million) \
         VALUES ($1, 'mock', 'mock-model', 1000000, 2000000, 0, 0)",
    )
    .bind(&env.workspace_id)
    .execute(env.store.pool())
    .await?;
    Ok(())
}

/// One row of the ledger joined with its attempt, for failure messages.
async fn ledger_detail(env: &Env, session_id: &str) -> TestResult<String> {
    let rows: Vec<(String, String, i64, i64, i64)> = sqlx::query_as(
        "SELECT coalesce(a.state, '<orphan>'), l.attempt_id, l.input_tokens, l.output_tokens, \
                l.cost_micros \
         FROM usage_ledger l \
         LEFT JOIN harness_model_attempts a ON a.id = l.attempt_id \
         WHERE l.workspace_id = $1 AND l.session_id = $2 \
         ORDER BY l.recorded_at ASC, l.id ASC",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .fetch_all(env.store.pool())
    .await?;
    Ok(rows
        .iter()
        .map(|(state, attempt, input, output, cost)| {
            format!("{state} {attempt} in={input} out={output} cost={cost}")
        })
        .collect::<Vec<_>>()
        .join(" | "))
}

/// `(rows, input_tokens, output_tokens, cost_micros)` of one session's ledger.
async fn ledger(env: &Env, session_id: &str) -> TestResult<(i64, i64, i64, i64)> {
    Ok(sqlx::query_as::<_, (i64, i64, i64, i64)>(
        "SELECT count(*)::bigint, \
                coalesce(sum(input_tokens), 0)::bigint, \
                coalesce(sum(output_tokens), 0)::bigint, \
                coalesce(sum(cost_micros), 0)::bigint \
         FROM usage_ledger WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .fetch_one(env.store.pool())
    .await?)
}

/// Ledger rows that are not joined by exactly one attempt row.
async fn orphaned_ledger_rows(env: &Env, session_id: &str) -> TestResult<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM usage_ledger l \
         LEFT JOIN harness_model_attempts a ON a.id = l.attempt_id \
         WHERE l.workspace_id = $1 AND l.session_id = $2 AND a.id IS NULL",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .fetch_one(env.store.pool())
    .await?)
}

async fn session_usage(env: &Env, session_id: &str) -> TestResult<Value> {
    let raw: String =
        sqlx::query_scalar("SELECT usage::text FROM sessions WHERE workspace_id = $1 AND id = $2")
            .bind(&env.workspace_id)
            .bind(session_id)
            .fetch_one(env.store.pool())
            .await?;
    Ok(serde_json::from_str(&raw)?)
}

/// Drives `run_once` until the session goes quiet, bounded so a stuck run fails
/// the test instead of hanging it.
async fn drain(env: &Env, harness: &HarnessRuntime) -> TestResult<usize> {
    let mut passes = 0usize;
    while harness.run_once(Some(&env.workspace_id)).await? {
        passes += 1;
        if passes > 6 {
            return Err(Box::<dyn Error>::from("the run loop must terminate"));
        }
    }
    Ok(passes)
}

/// A crashed model stream is booked once at zero tokens, the round that takes
/// over for it is booked once at its real usage, and each later turn adds
/// exactly one priced row.
#[tokio::test]
async fn recovery_bills_the_abandoned_stream_at_zero_and_each_round_once() {
    with_env("runtide_hrf_usage", |env| async move {
        price_mock_model(&env).await?;
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let crashed =
            seed_crashed_model_stream(&env.store, &env.workspace_id, &session_id, "dead").await?;

        // A model attempt that never reached a terminal state bills nothing.
        ensure!(
            ledger(&env, &session_id).await?.0 == 0,
            "an in-flight attempt must not be booked before it terminates"
        );

        let route = MockRoute::new(vec![MockReply::Text("recovered".to_owned())]);
        let harness = runtime(&env.store, &route, "recoverer");
        ensure!(
            harness
                .run_once(Some(&env.workspace_id))
                .await
                .is_ok_and(|claimed| claimed),
            "recovery must claim the abandoned run"
        );
        drain(&env, &harness).await?;

        let detail = ledger_detail(&env, &session_id).await?;
        let (rows, input, output, cost) = ledger(&env, &session_id).await?;
        ensure!(
            (rows, input, output, cost) == (2, 10, 5, 20),
            "recovery must book the abandoned attempt plus its own round exactly once: {detail}"
        );
        let (abandoned_state, abandoned_tokens): (String, i64) = sqlx::query_as(
            "SELECT a.state, l.input_tokens + l.output_tokens \
             FROM harness_model_attempts a JOIN usage_ledger l ON l.attempt_id = a.id \
             WHERE a.workspace_id = $1 AND a.id = $2",
        )
        .bind(&env.workspace_id)
        .bind(&crashed.attempt_id)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            abandoned_state == "aborted" && abandoned_tokens == 0,
            "a stream that produced no output must be terminal and billed at zero: \
             {abandoned_state} / {abandoned_tokens} tokens"
        );
        ensure!(
            orphaned_ledger_rows(&env, &session_id).await? == 0,
            "every ledger row must belong to a model attempt"
        );
        let usage = session_usage(&env, &session_id).await?;
        ensure!(
            usage["input_tokens"] == 10 && usage["output_tokens"] == 5,
            "session cumulative usage must equal the ledger sum: {usage}"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle"
                && stop_reason
                    .as_ref()
                    .and_then(Value::as_object)
                    .and_then(|reason| reason.get("type"))
                    .and_then(Value::as_str)
                    == Some("end_turn"),
            "the recovered turn must close normally: {status} {stop_reason:?}"
        );

        // The user's next turn is booked once, at the configured price.
        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([{"type": "user.message", "content": [{"type": "text", "text": "again"}]}]),
        )
        .await?;
        let route = MockRoute::new(vec![MockReply::Text("second turn".to_owned())]);
        let harness = runtime(&env.store, &route, "next-owner");
        drain(&env, &harness).await?;
        let detail = ledger_detail(&env, &session_id).await?;
        ensure!(
            ledger(&env, &session_id).await? == (3, 20, 10, 40),
            "a follow-up turn adds exactly one priced row: {detail}"
        );
        let usage = session_usage(&env, &session_id).await?;
        ensure!(
            usage["input_tokens"] == 20 && usage["output_tokens"] == 10,
            "session cumulative usage must keep equaling the ledger sum: {usage}"
        );

        // An extra pass over the quiet session books nothing more.
        ensure!(
            !harness.run_once(Some(&env.workspace_id)).await?,
            "a finished session must not be claimable again"
        );
        ensure!(
            ledger(&env, &session_id).await? == (3, 20, 10, 40),
            "a quiescent session must not be re-billed"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// Repeated terminal commits of one attempt update the attempt but book it once;
/// the ledger key is the attempt, not the commit.
#[tokio::test]
async fn settling_the_same_attempt_twice_books_usage_once() {
    with_env("runtide_hrf_ledger_key", |env| async move {
        price_mock_model(&env).await?;
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;

        // Own the run the way a live owner does, so commits are lease-valid.
        sqlx::query(
            "UPDATE harness_runs SET runnable = true, wake_reason = 'user.message' \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .execute(env.store.pool())
        .await?;
        let claimed = env
            .store
            .claim_harness_run(Some(&env.workspace_id), "live-owner", 60)
            .await?
            .expect("the woken run must be claimable");
        let start_id = new_id(IdPrefix::Event);
        let attempt_id = format!("matt_{}", uuid::Uuid::now_v7().simple());
        let attempt = |state: &str, input: i64, output: i64| HarnessAttemptWrite {
            id: attempt_id.clone(),
            start_event_id: start_id.clone(),
            provider_id: "mock".to_owned(),
            wire_model: "mock-model".to_owned(),
            request_manifest: json!({"provider_id": "mock", "wire_model": "mock-model"}),
            state: state.to_owned(),
            provider_state: json!({}),
            usage: json!({
                "input_tokens": input,
                "output_tokens": output,
                "cache_read_input_tokens": 0,
                "cache_creation_input_tokens": 0,
            }),
            error: None,
        };
        let commit = |state: &str, input: i64, output: i64| HarnessCommit {
            events: vec![model_request_start_event(&start_id)],
            session: None,
            run: HarnessRunUpdate::default(),
            attempts: vec![attempt(state, input, output)],
            tool_calls: Vec::new(),
        };

        env.store
            .commit_harness(&claimed.lease, commit("started", 0, 0))
            .await?;
        ensure!(
            ledger(&env, &session_id).await?.0 == 0,
            "a started attempt is not billable"
        );

        env.store
            .commit_harness(&claimed.lease, commit("completed", 10, 5))
            .await?;
        ensure!(
            ledger(&env, &session_id).await? == (1, 10, 5, 20),
            "the first terminal commit books the attempt"
        );

        // A retry of the terminal commit for the same attempt must not move the
        // money, even though the attempt row itself is refreshed.
        env.store
            .commit_harness(&claimed.lease, commit("completed", 999, 999))
            .await?;
        ensure!(
            ledger(&env, &session_id).await? == (1, 10, 5, 20),
            "a repeated terminal commit must not double-bill one attempt"
        );
        let (attempt_state, attempt_usage): (String, String) = sqlx::query_as(
            "SELECT state, usage::text FROM harness_model_attempts WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&env.workspace_id)
        .bind(&attempt_id)
        .fetch_one(env.store.pool())
        .await?;
        let usage: Value = serde_json::from_str(&attempt_usage)?;
        ensure!(
            attempt_state == "completed" && usage["input_tokens"] == 999,
            "the attempt row keeps the latest terminal snapshot: {attempt_state} {usage}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A multi-round turn books one priced row per model attempt, and recovery of
/// the settled tool round adds nothing.
#[tokio::test]
async fn every_model_round_of_a_tool_turn_is_booked_once() {
    with_env("runtide_hrf_multiround", |env| async move {
        price_mock_model(&env).await?;
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let route = MockRoute::new(vec![
            MockReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            MockReply::Text("done".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "rounds-owner");
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the first pass must dispatch the tool call"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let tool_use_id = data_of(&rows, "agent.tool_use")[0]["id"]
            .as_str()
            .expect("tool use id")
            .to_owned();
        ensure!(
            ledger(&env, &session_id).await? == (1, 10, 5, 20),
            "the dispatching round is already billable"
        );

        let (_work_id, token) = claim_work(&env.router, &env_key, &env_id).await?;
        post_session_events(
            &env.router,
            Auth::Bearer(&token),
            &session_id,
            json!([{
                "type": "user.tool_result",
                "tool_use_id": tool_use_id,
                "content": [{"type": "text", "text": "worker-output"}],
                "is_error": false
            }]),
        )
        .await?;
        drain(&env, &harness).await?;

        // Two model rounds: one priced row each, and the session total is their
        // sum rather than a per-turn double count.
        let (rows, input, output, cost) = ledger(&env, &session_id).await?;
        ensure!(
            (rows, input, output, cost) == (2, 20, 10, 40),
            "one priced row per model round: {rows} rows / {input} in / {output} out / {cost} micros"
        );
        let attempt_count = env
            .store
            .list_harness_attempts(&env.workspace_id, &session_id)
            .await?
            .len();
        ensure!(
            i64::try_from(attempt_count)? == rows,
            "each attempt contributes exactly one ledger row"
        );
        ensure!(
            orphaned_ledger_rows(&env, &session_id).await? == 0,
            "every ledger row must belong to a model attempt"
        );
        let usage = session_usage(&env, &session_id).await?;
        ensure!(
            usage["input_tokens"] == 20 && usage["output_tokens"] == 10,
            "session cumulative usage must equal the ledger sum: {usage}"
        );
        let final_rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&final_rows, "agent.tool_result") == 1,
            "the settled tool round must materialize one result"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
