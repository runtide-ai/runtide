// SPDX-License-Identifier: Apache-2.0

//! Legacy `/v1/complete` proxy against a recorded upstream fixture.

use super::*;

#[derive(Debug, Clone)]
struct RecordedComplete {
    path: String,
    x_api_key: Option<String>,
    anthropic_version: Option<String>,
    body: Value,
}

#[derive(Clone)]
struct MockCompleteState {
    recorded: Arc<Mutex<Vec<RecordedComplete>>>,
}

async fn mock_complete_handler(
    AxumState(state): AxumState<MockCompleteState>,
    uri: Uri,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    state.recorded.lock().expect("lock").push(RecordedComplete {
        path: uri.path().to_owned(),
        x_api_key: headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        anthropic_version: headers
            .get("anthropic-version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        body: body.clone(),
    });
    if body.get("prompt").and_then(Value::as_str) == Some("invalid-shape") {
        return (
            StatusCode::OK,
            axum::Json(json!({
                "completion": "x",
                "id": "compl_bad",
                "model": "claude-2.1",
                "type": "completion"
            })),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        axum::Json(json!({
            "completion": " Hello!",
            "id": "compl_1",
            "model": "claude-2.1",
            "stop_reason": "stop_sequence",
            "type": "completion"
        })),
    )
        .into_response()
}

async fn start_complete_mock() -> (
    SocketAddr,
    Arc<Mutex<Vec<RecordedComplete>>>,
    JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = MockCompleteState {
        recorded: recorded.clone(),
    };
    let app = Router::new()
        .route("/v1/complete", post(mock_complete_handler))
        .with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

#[tokio::test]
async fn complete_proxies_configured_provider_and_validates_requests() {
    let (addr, recorded, mock_server) = start_complete_mock().await;
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    state.models = Arc::new(ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some(format!("http://{addr}")),
    )));
    let router = ma_server::build_router(state);
    let key = context.admin_key.clone();

    let (status, response) = common::send(
        &router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(&key),
        Some(json!({
            "model": "claude-2.1",
            "prompt": "\n\nHuman: hi\n\nAssistant:",
            "max_tokens_to_sample": 32,
            "stop_sequences": ["\n\nHuman:"],
            "temperature": 0.5,
            "top_p": 0.9,
            "top_k": 5,
            "metadata": {"user_id": "user_1"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["type"], "completion");
    assert_eq!(response["completion"], " Hello!");
    assert_eq!(response["stop_reason"], "stop_sequence");
    {
        let requests = recorded.lock().expect("lock");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.path, "/v1/complete");
        assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
        assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
        assert_eq!(request.body["model"], "claude-2.1");
        assert_eq!(request.body["max_tokens_to_sample"], 32);
        assert_eq!(request.body["metadata"]["user_id"], "user_1");
        assert!(!response.to_string().contains("provider-secret-key"));
    }

    for body in [
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "extra": true}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 0}),
        json!({"model": "m", "prompt": "", "max_tokens_to_sample": 1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "stream": true}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "metadata": {"user_id": "x".repeat(513)}}),
    ] {
        let (status, invalid) = common::send(
            &router,
            "POST",
            "/v1/complete",
            Auth::ApiKey(&key),
            Some(body),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    }
    assert_eq!(recorded.lock().expect("lock").len(), 1);

    let (status, invalid_response) = common::send(
        &router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(&key),
        Some(json!({"model": "m", "prompt": "invalid-shape", "max_tokens_to_sample": 1})),
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{invalid_response}"
    );
    assert_eq!(invalid_response["error"]["type"], "api_error");

    // Unconfigured provider returns a typed server error without secrets.
    let unconfigured = setup().await;
    let (status, unconfigured_response) = send(
        &unconfigured,
        "POST",
        "/v1/complete",
        Some(json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{unconfigured_response}"
    );
    assert_eq!(unconfigured_response["error"]["type"], "api_error");

    mock_server.abort();
}

#[path = "../../../../tests/support/mod.rs"]
mod support;

use ma_harness::budget::estimate_text_tokens;
use ma_server::AppState;
use ma_store::Store;
use ma_store::usage::{ModelPriceUpsert, WorkspaceLimitsUpdate};
use support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn usage_mock_response(prompt: &str) -> Value {
    match prompt {
        "usage-present" => json!({
            "completion": "reported completion",
            "id": "usage_present",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {
                "input_tokens": 1000,
                "output_tokens": 500,
                "cache_read_input_tokens": 200,
                "cache_creation_input_tokens": 100
            }
        }),
        "usage-missing" => json!({
            "completion": "response text",
            "id": "usage_missing",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion"
        }),
        "usage-malformed" => json!({
            "completion": "response text",
            "id": "usage_malformed",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": "not-an-object"
        }),
        "usage-malformed-field" => json!({
            "completion": "response text",
            "id": "usage_malformed_field",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {"input_tokens": "many"}
        }),
        "usage-partial" => json!({
            "completion": "partial completion", "id": "usage_partial", "model": "claude-2.1",
            "stop_reason": "end_turn", "type": "completion", "usage": {"input_tokens": 5}
        }),
        "idempotent" => json!({
            "completion": "idempotent completion",
            "id": "idempotent",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {"input_tokens": 10, "output_tokens": 5}
        }),
        "duplicate-id" => json!({
            "completion": "duplicate completion",
            "id": "usage_present",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {"input_tokens": 9999, "output_tokens": 9999}
        }),
        "budget-denied" => json!({
            "completion": "never returned",
            "id": "budget_denied",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {"input_tokens": 1, "output_tokens": 1}
        }),
        "ledger-failure" => json!({
            "completion": "still returned",
            "id": "ledger_failure",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {"input_tokens": 3, "output_tokens": 2}
        }),
        "workspace-b-ok" => json!({
            "completion": "b ok",
            "id": "usage_present",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion",
            "usage": {"input_tokens": 4, "output_tokens": 1}
        }),
        _ => json!({
            "completion": "default",
            "id": "default",
            "model": "claude-2.1",
            "stop_reason": "end_turn",
            "type": "completion"
        }),
    }
}

async fn usage_mock_handler(
    AxumState(state): AxumState<MockCompleteState>,
    uri: Uri,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    state.recorded.lock().expect("lock").push(RecordedComplete {
        path: uri.path().to_owned(),
        x_api_key: headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        anthropic_version: headers
            .get("anthropic-version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        body: body.clone(),
    });
    let prompt = body.get("prompt").and_then(Value::as_str).unwrap_or("");
    (StatusCode::OK, axum::Json(usage_mock_response(prompt))).into_response()
}

async fn start_usage_mock() -> (
    SocketAddr,
    Arc<Mutex<Vec<RecordedComplete>>>,
    JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = MockCompleteState {
        recorded: recorded.clone(),
    };
    let app = Router::new()
        .route("/v1/complete", post(usage_mock_handler))
        .with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

fn usage_router(store: &Store, addr: SocketAddr) -> Router {
    let mut state = AppState::for_tests(store.clone());
    state.models = Arc::new(ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some(format!("http://{addr}")),
    )));
    ma_server::build_router(state)
}

async fn bootstrap_complete_workspace(
    store: &Store,
    prefix: &str,
) -> Result<(String, String), String> {
    let workspace_id = unique(prefix);
    let key_id = unique("key");
    let (workspace, issued) = store
        .bootstrap_workspace(&workspace_id, &key_id, &workspace_id, true)
        .await
        .map_err(|error| error.to_string())?;
    Ok((workspace.id, issued.key))
}

async fn complete_prompt(
    router: &Router,
    key: &str,
    prompt: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(
        router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(key),
        Some(json!({
            "model": "claude-2.1",
            "prompt": prompt,
            "max_tokens_to_sample": 16
        })),
        headers,
    )
    .await
}

type LedgerRow = (String, String, String, i64, i64, i64, i64, i64);

async fn ledger_row(
    store: &Store,
    workspace_id: &str,
    completion_id: &str,
) -> Result<Option<LedgerRow>, String> {
    let attempt_id = format!("compl_{workspace_id}_{completion_id}");
    sqlx::query_as(
        "SELECT session_id, provider_id, model, input_tokens, output_tokens, \
                cache_read_input_tokens, cache_creation_input_tokens, cost_micros \
         FROM usage_ledger WHERE workspace_id = $1 AND attempt_id = $2",
    )
    .bind(workspace_id)
    .bind(&attempt_id)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())
}

async fn ledger_count(store: &Store, workspace_id: &str) -> Result<i64, String> {
    sqlx::query_scalar("SELECT count(*)::bigint FROM usage_ledger WHERE workspace_id = $1")
        .bind(workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())
}

fn response_keys(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value
        .as_object()
        .map(|object| object.keys().cloned().collect())
        .unwrap_or_default();
    keys.sort();
    keys
}

const COMPLETE_RESPONSE_KEYS: [&str; 5] = ["completion", "id", "model", "stop_reason", "type"];

#[tokio::test]
async fn complete_usage_ledger_estimates_budget_and_idempotency() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_complete_usage").await;
    let outcome: Result<(), String> = async {
        let store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        store.migrate().await.map_err(|error| error.to_string())?;
        let (ws_a, key_a) = bootstrap_complete_workspace(&store, "ws_complete_a").await?;
        let (ws_b, key_b) = bootstrap_complete_workspace(&store, "ws_complete_b").await?;
        let (addr, recorded, mock_server) = start_usage_mock().await;
        let router_a = usage_router(&store, addr);
        let router_b = usage_router(&store, addr);

        store
            .upsert_model_price(
                &ws_a,
                &ModelPriceUpsert {
                    provider_id: "anthropic".to_owned(),
                    model: "claude-2.1".to_owned(),
                    input_micros_per_million: 1_000_000,
                    output_micros_per_million: 2_000_000,
                    cache_read_micros_per_million: 100_000,
                    cache_creation_micros_per_million: 1_250_000,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;

        // Reported usage is ledgered, priced from model_prices, and never
        // exposed in the response.
        let (status, present) = complete_prompt(&router_a, &key_a, "usage-present", &[]).await;
        if status != StatusCode::OK {
            return Err(format!("usage-present failed: {status} {present}"));
        }
        if response_keys(&present) != COMPLETE_RESPONSE_KEYS {
            return Err(format!("complete response keys changed: {present}"));
        }
        let expected_present = Some((
            "sys:v1/complete".to_owned(),
            "anthropic".to_owned(),
            "claude-2.1".to_owned(),
            1000,
            500,
            200,
            100,
            2145,
        ));
        if ledger_row(&store, &ws_a, "usage_present").await? != expected_present {
            return Err(format!(
                "unexpected reported usage ledger row: {:?}",
                ledger_row(&store, &ws_a, "usage_present").await?
            ));
        }

        // Missing and malformed usage fall back to the shared text estimator.
        for (prompt, completion_id) in [
            ("usage-missing", "usage_missing"),
            ("usage-malformed", "usage_malformed"),
            ("usage-malformed-field", "usage_malformed_field"),
        ] {
            let (status, body) = complete_prompt(&router_a, &key_a, prompt, &[]).await;
            if status != StatusCode::OK {
                return Err(format!("{prompt} failed: {status} {body}"));
            }
            if response_keys(&body) != COMPLETE_RESPONSE_KEYS {
                return Err(format!("{prompt} response keys changed: {body}"));
            }
            let input = i64::try_from(estimate_text_tokens(prompt))
                .map_err(|_| "estimated input overflow".to_owned())?;
            let output = i64::try_from(estimate_text_tokens("response text"))
                .map_err(|_| "estimated output overflow".to_owned())?;
            let expected = Some((
                "sys:v1/complete".to_owned(),
                "anthropic".to_owned(),
                "claude-2.1".to_owned(),
                input,
                output,
                0,
                0,
                input + output * 2,
            ));
            let row = ledger_row(&store, &ws_a, completion_id).await?;
            if row != expected {
                return Err(format!(
                    "unexpected estimated ledger row for {prompt}: got {row:?} want {expected:?}"
                ));
            }
        }

        // A partial reported usage object records omitted fields as zero.
        let (status, partial) =
            complete_prompt(&router_a, &key_a, "usage-partial", &[]).await;
        if status != StatusCode::OK {
            return Err(format!("usage-partial failed: {status} {partial}"));
        }
        let expected_partial = Some((
            "sys:v1/complete".to_owned(),
            "anthropic".to_owned(),
            "claude-2.1".to_owned(),
            5,
            0,
            0,
            0,
            5,
        ));
        if ledger_row(&store, &ws_a, "usage_partial").await? != expected_partial {
            return Err("partial usage must record omitted fields as zero".to_owned());
        }

        // Idempotency-Key replay returns the stored response without calling
        // the provider or recording a second ledger row.
        let replay_headers = [("idempotency-key", "complete-ledger-replay")];
        let calls_before_replay = recorded.lock().expect("lock").len();
        let rows_before_replay = ledger_count(&store, &ws_a).await?;
        let (status, first) =
            complete_prompt(&router_a, &key_a, "idempotent", &replay_headers).await;
        if status != StatusCode::OK {
            return Err(format!("idempotent first call failed: {status} {first}"));
        }
        let calls_after_first = recorded.lock().expect("lock").len();
        let rows_after_first = ledger_count(&store, &ws_a).await?;
        if calls_after_first != calls_before_replay + 1
            || rows_after_first != rows_before_replay + 1
        {
            return Err(format!(
                "first idempotent call must call provider and record once: calls {calls_before_replay}->{calls_after_first}, rows {rows_before_replay}->{rows_after_first}"
            ));
        }
        let expected_idempotent = Some((
            "sys:v1/complete".to_owned(),
            "anthropic".to_owned(),
            "claude-2.1".to_owned(),
            10,
            5,
            0,
            0,
            20,
        ));
        if ledger_row(&store, &ws_a, "idempotent").await? != expected_idempotent {
            return Err(format!(
                "unexpected idempotent ledger row: {:?}",
                ledger_row(&store, &ws_a, "idempotent").await?
            ));
        }
        let (status, second) =
            complete_prompt(&router_a, &key_a, "idempotent", &replay_headers).await;
        if status != StatusCode::OK || second != first {
            return Err(format!(
                "idempotency replay must return the stored response: {status} {second}"
            ));
        }
        if recorded.lock().expect("lock").len() != calls_after_first {
            return Err("idempotency replay must not call the provider again".to_owned());
        }
        if ledger_count(&store, &ws_a).await? != rows_after_first {
            return Err("idempotency replay must not record usage again".to_owned());
        }

        // A repeated upstream completion id is an idempotent ledger conflict.
        let rows_before_duplicate = ledger_count(&store, &ws_a).await?;
        let (status, duplicate) =
            complete_prompt(&router_a, &key_a, "duplicate-id", &[]).await;
        if status != StatusCode::OK {
            return Err(format!("duplicate-id call failed: {status} {duplicate}"));
        }
        if ledger_count(&store, &ws_a).await? != rows_before_duplicate {
            return Err("duplicate attempt id must not add a ledger row".to_owned());
        }
        if ledger_row(&store, &ws_a, "usage_present").await? != expected_present {
            return Err("duplicate attempt id must not overwrite the original row".to_owned());
        }

        // The usage report groups all legacy completion rows under the
        // sentinel session id, and another workspace sees none of them.
        let (status, report_a) = common::send(
            &router_a,
            "GET",
            "/v1/runtide/admin/usage",
            Auth::ApiKey(&key_a),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("workspace A usage report failed: {status} {report_a}"));
        }
        let a_rows = ledger_count(&store, &ws_a).await?;
        if report_a["totals"]["requests"] != a_rows
            || report_a["by_session"].as_array().map(Vec::len) != Some(1)
            || report_a["by_session"][0]["session_id"] != "sys:v1/complete"
            || report_a["by_session"][0]["requests"] != a_rows
        {
            return Err(format!(
                "unexpected workspace A usage report: {a_rows} {report_a}"
            ));
        }
        let (status, report_b) = common::send(
            &router_b,
            "GET",
            "/v1/runtide/admin/usage",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK
            || report_b["totals"]["requests"] != 0
            || report_b["by_session"].as_array().map(Vec::len) != Some(0)
        {
            return Err(format!(
                "workspace B must not see workspace A usage: {status} {report_b}"
            ));
        }
        let store_report_b = store
            .usage_cost_report(&ws_b, None, None)
            .await
            .map_err(|error| error.to_string())?;
        if store_report_b.totals.requests != 0 {
            return Err(format!(
                "workspace B store report must be empty: {:?}",
                store_report_b.totals
            ));
        }

        // Reaching the workspace monthly budget rejects before the provider
        // call; request validation still wins over the budget check.
        let total_tokens: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(input_tokens + output_tokens + \
                    cache_read_input_tokens + cache_creation_input_tokens), 0)::bigint \
             FROM usage_ledger WHERE workspace_id = $1",
        )
        .bind(&ws_a)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        store
            .set_workspace_limits(
                &ws_a,
                WorkspaceLimitsUpdate {
                    monthly_token_budget: Some(total_tokens),
                    ..Default::default()
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        let calls_before_budget = recorded.lock().expect("lock").len();
        let rows_before_budget = ledger_count(&store, &ws_a).await?;
        let (status, denied) = complete_prompt(&router_a, &key_a, "budget-denied", &[]).await;
        common::assert_error(
            status,
            StatusCode::TOO_MANY_REQUESTS,
            &denied,
            "rate_limit_error",
            "workspace monthly token budget exceeded",
        );
        if recorded.lock().expect("lock").len() != calls_before_budget {
            return Err("budget rejection must not call the provider".to_owned());
        }
        if ledger_count(&store, &ws_a).await? != rows_before_budget {
            return Err("budget rejection must not record usage".to_owned());
        }
        let (status, invalid) = common::send(
            &router_a,
            "POST",
            "/v1/complete",
            Auth::ApiKey(&key_a),
            Some(json!({
                "model": "claude-2.1",
                "prompt": "",
                "max_tokens_to_sample": 16
            })),
            &[],
        )
        .await;
        if status != StatusCode::BAD_REQUEST || invalid["error"]["type"] != "invalid_request_error"
        {
            return Err(format!(
                "request validation must run before budget check: {status} {invalid}"
            ));
        }
        if recorded.lock().expect("lock").len() != calls_before_budget {
            return Err("invalid budgeted request must not call the provider".to_owned());
        }

        // A ledger write failure is logged but the completed response is kept.
        sqlx::query(
            "CREATE FUNCTION complete_usage_fail() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'usage ledger unavailable'; END; $$",
        )
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        sqlx::query(&format!(
            "CREATE TRIGGER complete_usage_fail_trigger BEFORE INSERT ON usage_ledger \
             FOR EACH ROW WHEN (NEW.workspace_id = '{ws_b}') \
             EXECUTE FUNCTION complete_usage_fail()"
        ))
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let (status, survived) =
            complete_prompt(&router_b, &key_b, "ledger-failure", &[]).await;
        if status != StatusCode::OK || response_keys(&survived) != COMPLETE_RESPONSE_KEYS {
            return Err(format!(
                "ledger failure must preserve the complete response: {status} {survived}"
            ));
        }
        if ledger_row(&store, &ws_b, "ledger_failure").await?.is_some() {
            return Err("failed ledger write must not leave a row".to_owned());
        }
        sqlx::query("DROP TRIGGER complete_usage_fail_trigger ON usage_ledger")
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query("DROP FUNCTION complete_usage_fail()")
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;

        // Workspace B reuses workspace A's upstream completion id: the
        // workspace-scoped attempt id must keep both rows, priced at zero for
        // unpriced workspace B, without touching workspace A.
        let (status, ok_b) = complete_prompt(&router_b, &key_b, "workspace-b-ok", &[]).await;
        if status != StatusCode::OK {
            return Err(format!("workspace B success failed: {status} {ok_b}"));
        }
        let expected_b = Some((
            "sys:v1/complete".to_owned(),
            "anthropic".to_owned(),
            "claude-2.1".to_owned(),
            4,
            1,
            0,
            0,
            0,
        ));
        if ledger_row(&store, &ws_b, "usage_present").await? != expected_b {
            return Err(format!(
                "unexpected workspace B ledger row: {:?}",
                ledger_row(&store, &ws_b, "usage_present").await?
            ));
        }
        if ledger_row(&store, &ws_a, "usage_present").await? != expected_present {
            return Err("workspace B write must not alter workspace A's row".to_owned());
        }
        if ledger_count(&store, &ws_a).await? != a_rows {
            return Err("workspace B write must not add workspace A rows".to_owned());
        }

        mock_server.abort();
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("complete usage ledger/budget");
}
