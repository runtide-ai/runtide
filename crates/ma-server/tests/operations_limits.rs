// SPDX-License-Identifier: Apache-2.0

//! Operations HTTP tests: per-workspace limits, rate limiting, session
//! quotas, model prices, usage/cost reports, harness token budgets, and
//! `/metrics`. Database tests create a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

#[path = "operations_limits/helpers.rs"]
mod helpers;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::StatusCode;
use common::{Auth, send, send_with_headers};
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, TextDeltaEvent, TextEndEvent,
    TextStartEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use serde_json::{Value, json};
use support::db::{create_temp_database, database_url, drop_temp_database, unique};

use helpers::{
    bootstrap_workspace, connect_migrated, create_agent, create_environment, create_session,
    events, router_for,
};

#[derive(Debug)]
struct OpsUsageRoute {
    requests: Mutex<Vec<ModelRequest>>,
}

impl OpsUsageRoute {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().expect("route lock").clone()
    }
}

#[async_trait]
impl ModelProviderRoute for OpsUsageRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        self.requests.lock().expect("lock").push((*request).clone());
        let usage = Usage {
            input_tokens: Some(10),
            output_tokens: Some(5),
            cache_read_input_tokens: Some(2),
            cache_write_input_tokens: Some(3),
        };
        let events: Vec<Result<StreamEvent, ProviderFailure>> = vec![
            Ok(StreamEvent::TextStart(TextStartEvent {
                id: "text_1".to_owned(),
                native: None,
            })),
            Ok(StreamEvent::TextDelta(TextDeltaEvent {
                id: "text_1".to_owned(),
                text: "done".to_owned(),
                native: None,
            })),
            Ok(StreamEvent::TextEnd(TextEndEvent {
                id: "text_1".to_owned(),
                text: None,
                native: None,
            })),
            Ok(StreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::Stop),
                usage: Some(usage),
                message: None,
                native: None,
            })),
        ];
        Ok(EventStream::new(tokio_stream::iter(events)))
    }
}

struct OpsResolver(Arc<OpsUsageRoute>);

impl ModelRouteResolver for OpsResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn runtime_for(store: &Store, route: &Arc<OpsUsageRoute>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(OpsResolver(route.clone())),
        "ops-test-owner".to_owned(),
        30,
        3,
        10,
    )
}

#[tokio::test]
async fn admin_limits_rate_limit_quota_prices_and_metrics() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_ops_http").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let router = router_for(&store);
        let (ws_a, key_a) = bootstrap_workspace(&store, true).await?;
        let (ws_b, key_b) = bootstrap_workspace(&store, true).await?;
        let (ws_c, key_c) = bootstrap_workspace(&store, false).await?;
        let (_ws_d, key_d) = bootstrap_workspace(&store, true).await?;

        let (status, body) = send(
            &router,
            "GET",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_a),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK
            || body["requests_per_minute"] != Value::Null
            || body["monthly_token_budget"] != Value::Null
            || body["max_active_sessions"] != Value::Null
        {
            return Err(format!(
                "unexpected default limits response: {status} {body}"
            ));
        }
        for path in [
            "/v1/runtide/admin/limits",
            "/v1/runtide/admin/model_prices",
            "/v1/runtide/admin/usage",
        ] {
            let (status, body) = send(&router, "GET", path, Auth::ApiKey(&key_c), None, &[]).await;
            if status != StatusCode::FORBIDDEN || body["error"]["type"] != "permission_error" {
                return Err(format!("non-admin must be denied {path}: {status} {body}"));
            }
        }

        let (status, limits) = send(
            &router,
            "PUT",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_a),
            Some(json!({
                "requests_per_minute": 2,
                "monthly_token_budget": 1000,
                "max_active_sessions": 5
            })),
            &[],
        )
        .await;
        if status != StatusCode::OK
            || limits["requests_per_minute"] != 2
            || limits["monthly_token_budget"] != 1000
            || limits["max_active_sessions"] != 5
        {
            return Err(format!("unexpected limits update: {status} {limits}"));
        }
        for _ in 0..2 {
            let (status, body) = send(
                &router,
                "GET",
                "/v1/runtide/admin/limits",
                Auth::ApiKey(&key_a),
                None,
                &[],
            )
            .await;
            if status != StatusCode::OK {
                return Err(format!("request should be allowed: {status} {body}"));
            }
        }
        let (status, headers, body) = send_with_headers(
            &router,
            "GET",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_a),
            None,
            &[],
        )
        .await;
        if status != StatusCode::TOO_MANY_REQUESTS
            || body["error"]["type"] != "rate_limit_error"
            || headers.get("retry-after").is_none()
        {
            return Err(format!(
                "expected 429 with Retry-After: {status} {headers:?} {body}"
            ));
        }
        let retry_after = headers["retry-after"]
            .to_str()
            .map_err(|error| error.to_string())?
            .parse::<i64>()
            .map_err(|error| error.to_string())?;
        if !(1..=60).contains(&retry_after) {
            return Err(format!("unexpected Retry-After {retry_after}"));
        }

        // Workspace B is unaffected by workspace A's limits.
        let (status, body) = send(
            &router,
            "GET",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || body["workspace_id"] != ws_b.as_str() {
            return Err(format!("workspace B should be allowed: {status} {body}"));
        }
        let (status, body) = send(
            &router,
            "GET",
            &format!("/v1/runtide/admin/workspaces/{ws_a}/limits"),
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::NOT_FOUND || body["error"]["type"] != "not_found_error" {
            return Err(format!(
                "cross-workspace limits must be 404: {status} {body}"
            ));
        }
        let (status, body) = send(
            &router,
            "GET",
            &format!("/v1/runtide/admin/workspaces/{ws_b}/limits"),
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("own workspace limits failed: {status} {body}"));
        }
        // Workspace C admin-less key still gets 403 even against another workspace path.
        let (status, body) = send(
            &router,
            "GET",
            &format!("/v1/runtide/admin/workspaces/{ws_c}/limits"),
            Auth::ApiKey(&key_c),
            None,
            &[],
        )
        .await;
        if status != StatusCode::FORBIDDEN {
            return Err(format!(
                "non-admin workspace limits must be 403: {status} {body}"
            ));
        }

        // Session quota: one active session allowed on workspace B.
        let (status, body) = send(
            &router,
            "PUT",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_b),
            Some(json!({"max_active_sessions": 1})),
            &[],
        )
        .await;
        if status != StatusCode::OK
            || body["max_active_sessions"] != 1
            || body["requests_per_minute"] != Value::Null
        {
            return Err(format!("unexpected B limits: {status} {body}"));
        }
        let agent_b = create_agent(&router, &key_b).await;
        let env_b = create_environment(&router, &key_b).await;
        let session_one = create_session(&router, &key_b, &agent_b, &env_b).await;
        let (status, body) = send(
            &router,
            "POST",
            "/v1/sessions",
            Auth::ApiKey(&key_b),
            Some(json!({"agent": agent_b, "environment_id": env_b})),
            &[],
        )
        .await;
        if status != StatusCode::TOO_MANY_REQUESTS
            || body["error"]["type"] != "rate_limit_error"
            || !body["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("active session limit"))
        {
            return Err(format!("expected session quota 429: {status} {body}"));
        }
        let (status, archived) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_one}/archive"),
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || archived["archived_at"].is_null() {
            return Err(format!("archive failed: {status} {archived}"));
        }
        let _session_two = create_session(&router, &key_b, &agent_b, &env_b).await;

        // Concurrent session creation must not exceed the quota.
        let (status, body) = send(
            &router,
            "PUT",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_d),
            Some(json!({"max_active_sessions": 1})),
            &[],
        )
        .await;
        if status != StatusCode::OK || body["max_active_sessions"] != 1 {
            return Err(format!("unexpected D limits: {status} {body}"));
        }
        let agent_d = create_agent(&router, &key_d).await;
        let env_d = create_environment(&router, &key_d).await;
        let session_body = Some(json!({"agent": agent_d, "environment_id": env_d}));
        let (first, second) = tokio::join!(
            send(
                &router,
                "POST",
                "/v1/sessions",
                Auth::ApiKey(&key_d),
                session_body.clone(),
                &[],
            ),
            send(
                &router,
                "POST",
                "/v1/sessions",
                Auth::ApiKey(&key_d),
                session_body,
                &[],
            )
        );
        let mut statuses = [first.0, second.0];
        statuses.sort();
        if statuses != [StatusCode::OK, StatusCode::TOO_MANY_REQUESTS] {
            return Err(format!(
                "concurrent quota must allow exactly one session: {first:?} {second:?}"
            ));
        }

        // Per-workspace model price CRUD via admin routes.
        let price_body = json!({
            "provider_id": "mock",
            "model": "mock-model",
            "input_micros_per_million": 1_000_000,
            "output_micros_per_million": 2_000_000,
            "cache_read_micros_per_million": 100_000,
            "cache_creation_micros_per_million": 1_250_000
        });
        let (status, price) = send(
            &router,
            "POST",
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(&key_b),
            Some(price_body),
            &[],
        )
        .await;
        if status != StatusCode::OK
            || price["provider_id"] != "mock"
            || price["input_micros_per_million"] != 1_000_000
        {
            return Err(format!("model price upsert failed: {status} {price}"));
        }
        let (status, empty_error) = send(
            &router,
            "POST",
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::BAD_REQUEST
            || empty_error["error"]["type"] != "invalid_request_error"
        {
            return Err(format!(
                "empty model price body must be rejected: {status} {empty_error}"
            ));
        }
        let (status, listed) = send(
            &router,
            "GET",
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || listed["data"].as_array().map(Vec::len) != Some(1) {
            return Err(format!("model price list failed: {status} {listed}"));
        }
        let (status, other_list) = send(
            &router,
            "GET",
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(&key_d),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || other_list["data"].as_array().map(Vec::len) != Some(0) {
            return Err(format!(
                "model prices must be workspace isolated: {status} {other_list}"
            ));
        }
        let (status, fetched) = send(
            &router,
            "GET",
            "/v1/runtide/admin/model_prices/mock/mock-model",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || fetched["model"] != "mock-model" {
            return Err(format!("model price get failed: {status} {fetched}"));
        }
        let (status, error) = send(
            &router,
            "POST",
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(&key_b),
            Some(json!({
                "provider_id": "mock",
                "model": "bad-model",
                "input_micros_per_million": -1
            })),
            &[],
        )
        .await;
        if status != StatusCode::BAD_REQUEST || error["error"]["type"] != "invalid_request_error" {
            return Err(format!("negative price must be rejected: {status} {error}"));
        }
        let (status, deleted) = send(
            &router,
            "DELETE",
            "/v1/runtide/admin/model_prices/mock/mock-model",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || deleted["type"] != "model_price_deleted" {
            return Err(format!("model price delete failed: {status} {deleted}"));
        }
        for action in [
            "workspace.limits.update",
            "model_price.upsert",
            "model_price.delete",
        ] {
            let (status, audit) = send(
                &router,
                "GET",
                &format!("/v1/runtide/admin/audit_log?action={action}&limit=20"),
                Auth::ApiKey(&key_b),
                None,
                &[],
            )
            .await;
            let rows = audit["data"].as_array().map(Vec::as_slice).unwrap_or(&[]);
            if status != StatusCode::OK
                || rows.is_empty()
                || rows.iter().any(|row| {
                    row["action"] != action
                        || row["outcome"] != "success"
                        || !row["actor"]
                            .as_str()
                            .is_some_and(|actor| actor.starts_with("api_key:"))
                })
            {
                return Err(format!(
                    "missing audit records for {action}: {status} {audit}"
                ));
            }
        }
        let (status, missing) = send(
            &router,
            "GET",
            "/v1/runtide/admin/model_prices/mock/mock-model",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::NOT_FOUND || missing["error"]["type"] != "not_found_error" {
            return Err(format!("deleted price must be 404: {status} {missing}"));
        }
        let (status, error) = send(
            &router,
            "GET",
            "/v1/runtide/admin/usage?bogus=1",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::BAD_REQUEST {
            return Err(format!("unknown usage query must be 400: {status} {error}"));
        }

        let response = common::raw_send(
            &router,
            "GET",
            "/metrics",
            Auth::ApiKey("unused"),
            None,
            &[],
        )
        .await;
        if response.status() != StatusCode::OK {
            return Err(format!("/metrics returned {}", response.status()));
        }
        if !response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/plain"))
        {
            return Err("/metrics content-type must be text/plain".to_owned());
        }
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .map_err(|error| error.to_string())?;
        let text = String::from_utf8(bytes.to_vec()).map_err(|error| error.to_string())?;
        for metric in [
            "runtide_http_requests_total",
            "runtide_http_errors_total",
            "runtide_http_rate_limited_total",
            "runtide_http_requests_in_flight",
            "runtide_sse_streams_active",
            "runtide_http_request_duration_seconds_count",
        ] {
            if !text.contains(metric) {
                return Err(format!("/metrics missing {metric}: {text}"));
            }
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("admin limits/rate/quota/prices/metrics");
}

#[tokio::test]
async fn harness_usage_ledger_cost_report_and_budget_enforcement() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_ops_usage").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let router = router_for(&store);
        let (ws_a, key_a) = bootstrap_workspace(&store, true).await?;
        let (ws_b, key_b) = bootstrap_workspace(&store, true).await?;

        let (status, price) = send(
            &router,
            "POST",
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(&key_a),
            Some(json!({
                "provider_id": "mock",
                "model": "mock-model",
                "input_micros_per_million": 1_000_000,
                "output_micros_per_million": 2_000_000,
                "cache_read_micros_per_million": 100_000,
                "cache_creation_micros_per_million": 1_250_000
            })),
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("price setup failed: {status} {price}"));
        }

        let agent_a = create_agent(&router, &key_a).await;
        let env_a = create_environment(&router, &key_a).await;
        let session_a = create_session(&router, &key_a, &agent_a, &env_a).await;
        let route_a = OpsUsageRoute::new();
        let runtime_a = runtime_for(&store, &route_a);
        if !runtime_a
            .run_once(Some(&ws_a))
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("workspace A run was not processed".to_owned());
        }
        if route_a.requests().len() != 1 {
            return Err(format!(
                "expected one provider call, got {}",
                route_a.requests().len()
            ));
        }

        let ledger: Vec<(String, String, i64, i64, i64, i64, i64)> = sqlx::query_as(
            "SELECT provider_id, model, input_tokens, output_tokens, \
                    cache_read_input_tokens, cache_creation_input_tokens, cost_micros \
             FROM usage_ledger WHERE workspace_id = $1",
        )
        .bind(&ws_a)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if ledger != vec![("mock".to_owned(), "mock-model".to_owned(), 10, 5, 2, 3, 24)] {
            return Err(format!("unexpected usage ledger: {ledger:?}"));
        }

        let (status, report) = send(
            &router,
            "GET",
            "/v1/runtide/admin/usage",
            Auth::ApiKey(&key_a),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK
            || report["type"] != "usage_report"
            || report["totals"]["requests"] != 1
            || report["totals"]["input_tokens"] != 10
            || report["totals"]["output_tokens"] != 5
            || report["totals"]["cache_read_input_tokens"] != 2
            || report["totals"]["cache_creation_input_tokens"] != 3
            || report["totals"]["total_tokens"] != 20
            || report["totals"]["cost_micros"] != 24
        {
            return Err(format!("unexpected usage report totals: {status} {report}"));
        }
        let by_model = report["by_model"].as_array().expect("by_model");
        if by_model.len() != 1
            || by_model[0]["provider_id"] != "mock"
            || by_model[0]["model"] != "mock-model"
            || by_model[0]["cost_micros"] != 24
        {
            return Err(format!("unexpected by_model: {by_model:?}"));
        }
        let by_session = report["by_session"].as_array().expect("by_session");
        if by_session.len() != 1 || by_session[0]["session_id"] != session_a.as_str() {
            return Err(format!("unexpected by_session: {by_session:?}"));
        }
        let by_day = report["by_day"].as_array().expect("by_day");
        if by_day.len() != 1 || by_day[0]["cost_micros"] != 24 {
            return Err(format!("unexpected by_day: {by_day:?}"));
        }
        let (status, report_b) = send(
            &router,
            "GET",
            "/v1/runtide/admin/usage",
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK
            || report_b["totals"]["requests"] != 0
            || report_b["by_model"].as_array().map(Vec::len) != Some(0)
        {
            return Err(format!(
                "workspace B usage must be empty: {status} {report_b}"
            ));
        }

        // Budget enforcement: workspace B budget covers exactly one 20-token turn.
        let (status, body) = send(
            &router,
            "PUT",
            "/v1/runtide/admin/limits",
            Auth::ApiKey(&key_b),
            Some(json!({"monthly_token_budget": 20})),
            &[],
        )
        .await;
        if status != StatusCode::OK || body["monthly_token_budget"] != 20 {
            return Err(format!("budget setup failed: {status} {body}"));
        }
        let agent_b = create_agent(&router, &key_b).await;
        let env_b = create_environment(&router, &key_b).await;
        let session_b = create_session(&router, &key_b, &agent_b, &env_b).await;
        let route_b = OpsUsageRoute::new();
        let runtime_b = runtime_for(&store, &route_b);
        if !runtime_b
            .run_once(Some(&ws_b))
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("workspace B first run was not processed".to_owned());
        }
        if route_b.requests().len() != 1 {
            return Err("first budgeted turn should call the provider once".to_owned());
        }
        let (status, sent) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_b}/events"),
            Auth::ApiKey(&key_b),
            Some(json!({
                "events": [{
                    "id": unique("sevt"),
                    "type": "user.message",
                    "content": [{"type": "text", "text": "more"}]
                }]
            })),
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("second user.message failed: {status} {sent}"));
        }
        if !runtime_b
            .run_once(Some(&ws_b))
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("workspace B second run was not processed".to_owned());
        }
        if route_b.requests().len() != 1 {
            return Err("provider must not be called after budget is reached".to_owned());
        }
        let (status, session) = send(
            &router,
            "GET",
            &format!("/v1/sessions/{session_b}"),
            Auth::ApiKey(&key_b),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || session["status"] != "idle" {
            return Err(format!(
                "unexpected budget session state: {status} {session}"
            ));
        }
        let stored_stop_reason: Option<Value> = sqlx::query_scalar(
            "SELECT stop_reason FROM sessions WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&ws_b)
        .bind(&session_b)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if stored_stop_reason
            .as_ref()
            .and_then(|value| value.get("type"))
            != Some(&Value::String("budget_reached".to_owned()))
        {
            return Err(format!(
                "unexpected stored stop_reason: {stored_stop_reason:?}"
            ));
        }
        let events = events(&router, &key_b, &session_b).await;
        let model_starts = events
            .iter()
            .filter(|event| event["type"] == "span.model_request_start")
            .count();
        if model_starts != 1 {
            return Err(format!(
                "expected only the first model request start: {events:?}"
            ));
        }
        if !events.iter().any(|event| {
            event["type"] == "session.status_idle"
                && event["stop_reason"]["type"] == "budget_reached"
        }) {
            return Err(format!("missing budget_reached idle event: {events:?}"));
        }
        let budget_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM usage_ledger WHERE workspace_id = $1")
                .bind(&ws_b)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if budget_rows != 1 {
            return Err("budget-blocked run must not write second usage".to_owned());
        }
        let (status, rejected) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_b}/events"),
            Auth::ApiKey(&key_b),
            Some(json!({
                "events": [{
                    "id": unique("sevt"),
                    "type": "user.message",
                    "content": [{"type": "text", "text": "again"}]
                }]
            })),
            &[],
        )
        .await;
        if status != StatusCode::BAD_REQUEST || rejected["error"]["type"] != "invalid_request_error"
        {
            return Err(format!(
                "user.message in budget_reached must be rejected: {status} {rejected}"
            ));
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("harness usage/cost/budget");
}
