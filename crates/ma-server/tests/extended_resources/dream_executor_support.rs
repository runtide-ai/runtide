// SPDX-License-Identifier: Apache-2.0

//! Mock provider routes and database/HTTP helpers for dream executor tests.

use async_trait::async_trait;
use ma_domain::authorization::IsolationProfile;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    TextDeltaEvent, TextEndEvent, TextStartEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_runtime::isolation::IsolationGuard;
use ma_server::dream_executor::{DreamExecutor, DreamExecutorSettings};
use tokio::sync::Notify;

use super::*;

/// Gate that lets a test hold a mock provider call and release it later.
#[derive(Clone, Default)]
pub(super) struct Gate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Gate {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) async fn wait_entered(&self) {
        self.entered.notified().await;
    }

    pub(super) fn release(&self) {
        self.release.notify_one();
    }
}

#[derive(Clone)]
enum RouteReply {
    Events(Vec<Result<ModelStreamEvent, ProviderFailure>>),
    Failure(ProviderFailure),
    Gated {
        gate: Gate,
        events: Vec<Result<ModelStreamEvent, ProviderFailure>>,
    },
}

#[derive(Clone)]
struct ScriptedRoute {
    reply: RouteReply,
    calls: Arc<Mutex<Vec<Arc<ModelRequest>>>>,
}

fn stream_from(events: Vec<Result<ModelStreamEvent, ProviderFailure>>) -> ModelEventStream {
    ModelEventStream::new(tokio_stream::iter(events))
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        "anthropic"
    }

    fn route(&self) -> &str {
        "test://mock-provider"
    }

    fn wire_model(&self) -> &str {
        "test-dream-model"
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.lock().expect("calls").push(request);
        match &self.reply {
            RouteReply::Events(events) => Ok(stream_from(events.clone())),
            RouteReply::Failure(failure) => Err(failure.clone()),
            RouteReply::Gated { gate, events } => {
                gate.entered.notify_one();
                gate.release.notified().await;
                Ok(stream_from(events.clone()))
            }
        }
    }
}

#[derive(Clone)]
enum ResolveReply {
    Route(ScriptedRoute),
    Failure(ProviderFailure),
}

struct ScriptedResolver {
    reply: ResolveReply,
    resolutions: Arc<Mutex<Vec<Value>>>,
}

impl ModelRouteResolver for ScriptedResolver {
    fn resolve(&self, model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        self.resolutions
            .lock()
            .expect("resolutions")
            .push(model.clone());
        match &self.reply {
            ResolveReply::Route(route) => Ok(Arc::new(route.clone())),
            ResolveReply::Failure(failure) => Err(failure.clone()),
        }
    }
}

/// Scripted provider resolver paired with captured requests.
pub(super) struct MockProvider {
    resolver: Arc<dyn ModelRouteResolver>,
    calls: Arc<Mutex<Vec<Arc<ModelRequest>>>>,
    resolutions: Arc<Mutex<Vec<Value>>>,
}

impl MockProvider {
    pub(super) fn scripted(events: Vec<Result<ModelStreamEvent, ProviderFailure>>) -> Self {
        Self::with_route(RouteReply::Events(events))
    }

    pub(super) fn gated(
        gate: Gate,
        events: Vec<Result<ModelStreamEvent, ProviderFailure>>,
    ) -> Self {
        Self::with_route(RouteReply::Gated { gate, events })
    }

    pub(super) fn failure(failure: ProviderFailure) -> Self {
        Self::with_route(RouteReply::Failure(failure))
    }

    pub(super) fn unresolved(failure: ProviderFailure) -> Self {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let resolutions = Arc::new(Mutex::new(Vec::new()));
        let resolver = ScriptedResolver {
            reply: ResolveReply::Failure(failure),
            resolutions: Arc::clone(&resolutions),
        };
        Self {
            resolver: Arc::new(resolver),
            calls,
            resolutions,
        }
    }

    fn with_route(reply: RouteReply) -> Self {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let resolutions = Arc::new(Mutex::new(Vec::new()));
        let route = ScriptedRoute {
            reply,
            calls: Arc::clone(&calls),
        };
        let resolver = ScriptedResolver {
            reply: ResolveReply::Route(route),
            resolutions: Arc::clone(&resolutions),
        };
        Self {
            resolver: Arc::new(resolver),
            calls,
            resolutions,
        }
    }

    pub(super) fn resolver(&self) -> Arc<dyn ModelRouteResolver> {
        Arc::clone(&self.resolver)
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.lock().expect("calls").len()
    }

    pub(super) fn requests(&self) -> Vec<Arc<ModelRequest>> {
        self.calls.lock().expect("calls").clone()
    }

    pub(super) fn resolutions(&self) -> usize {
        self.resolutions.lock().expect("resolutions").len()
    }
}

pub(super) fn dream_settings(max_attempts: u32) -> DreamExecutorSettings {
    DreamExecutorSettings::new(30, std::time::Duration::from_secs(5), max_attempts, 4)
}

pub(super) fn dream_executor(
    server: &TestServer,
    provider: &MockProvider,
    settings: DreamExecutorSettings,
) -> DreamExecutor {
    dream_executor_for_profile(
        server,
        provider,
        settings,
        IsolationProfile::WorkspaceShared,
    )
}

pub(super) fn dream_executor_for_profile(
    server: &TestServer,
    provider: &MockProvider,
    settings: DreamExecutorSettings,
    profile: IsolationProfile,
) -> DreamExecutor {
    DreamExecutor::new(
        server.store.clone(),
        provider.resolver(),
        "test-dream-executor",
        settings,
        Arc::new(IsolationGuard::new(profile)),
    )
}

pub(super) fn successful_events(text: &str) -> Vec<Result<ModelStreamEvent, ProviderFailure>> {
    events_with_finish(text, FinishReason::Stop)
}

pub(super) fn events_with_finish(
    text: &str,
    reason: FinishReason,
) -> Vec<Result<ModelStreamEvent, ProviderFailure>> {
    vec![
        Ok(ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: text.to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t1".to_owned(),
            text: None,
            native: None,
        })),
        Ok(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(reason),
            usage: Some(ModelUsage {
                input_tokens: Some(12),
                output_tokens: Some(5),
                cache_read_input_tokens: Some(2),
                cache_write_input_tokens: Some(1),
            }),
            message: None,
            native: None,
        })),
    ]
}

pub(super) fn provider_failure(message: &str) -> ProviderFailure {
    ProviderFailure {
        message: message.to_owned(),
        retryable: true,
        retry_after: None,
        error_type: "api_error".to_owned(),
        context_overflow: false,
    }
}

pub(super) fn zero_usage() -> Value {
    json!({
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 0
    })
}

pub(super) async fn create_dream(
    server: &TestServer,
    inputs: Value,
    model: Value,
    instructions: Option<&str>,
) -> String {
    let mut body = json!({"inputs": inputs, "model": model});
    if let Some(text) = instructions {
        body["instructions"] = json!(text);
    }
    let (status, created) = srv_send(server, "POST", "/v1/dreams?beta=true", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    created["id"].as_str().expect("dream id").to_owned()
}

pub(super) async fn fetch_dream(server: &TestServer, dream_id: &str) -> Value {
    let (status, body) = srv_send(
        server,
        "GET",
        &format!("/v1/dreams/{dream_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

pub(super) async fn add_memory(server: &TestServer, store_id: &str, path: &str, content: &str) {
    let (status, body) = srv_send(
        server,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        Some(json!({"path": path, "content": content})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

pub(super) async fn add_user_message(server: &TestServer, session_id: &str, text: &str) {
    let (status, body) = srv_send(
        server,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Some(json!({
            "events": [{"type": "user.message", "content": [{"type": "text", "text": text}]}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[derive(Debug, sqlx::FromRow)]
pub(super) struct DreamExecutionState {
    pub(super) status: String,
    pub(super) lease_owner: Option<String>,
    pub(super) lease_expires_at: Option<OffsetDateTime>,
    pub(super) claim_generation: i64,
    pub(super) attempt_count: i32,
    pub(super) started_at: Option<OffsetDateTime>,
}

pub(super) async fn dream_state(
    server: &TestServer,
    workspace_id: &str,
    dream_id: &str,
) -> DreamExecutionState {
    let store = server.store.clone();
    let query_store = store.clone();
    let ws = workspace_id.to_owned();
    let id = dream_id.to_owned();
    store
        .with_workspace_context(workspace_id, async move {
            sqlx::query_as::<_, DreamExecutionState>(
                "SELECT status, lease_owner, lease_expires_at, claim_generation, \
                        attempt_count, started_at \
                 FROM dreams WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&ws)
            .bind(&id)
            .fetch_one(query_store.pool())
            .await
            .expect("dream execution state")
        })
        .await
}

pub(super) async fn memory_store_count(server: &TestServer, workspace_id: &str) -> i64 {
    let store = server.store.clone();
    let query_store = store.clone();
    let ws = workspace_id.to_owned();
    store
        .with_workspace_context(workspace_id, async move {
            sqlx::query_scalar("SELECT count(*) FROM memory_stores WHERE workspace_id = $1")
                .bind(&ws)
                .fetch_one(query_store.pool())
                .await
                .expect("memory store count")
        })
        .await
}

pub(super) async fn ledger_count(server: &TestServer, workspace_id: &str) -> i64 {
    let store = server.store.clone();
    let query_store = store.clone();
    let ws = workspace_id.to_owned();
    store
        .with_workspace_context(workspace_id, async move {
            sqlx::query_scalar("SELECT count(*) FROM usage_ledger WHERE workspace_id = $1")
                .bind(&ws)
                .fetch_one(query_store.pool())
                .await
                .expect("usage ledger count")
        })
        .await
}

pub(super) type LedgerRow = (String, String, String, String, i64, i64, i64, i64);

pub(super) async fn ledger_rows(server: &TestServer, workspace_id: &str) -> Vec<LedgerRow> {
    let store = server.store.clone();
    let query_store = store.clone();
    let ws = workspace_id.to_owned();
    store
        .with_workspace_context(workspace_id, async move {
            sqlx::query_as::<_, LedgerRow>(
                "SELECT session_id, attempt_id, provider_id, model, \
                        input_tokens, output_tokens, cache_read_input_tokens, \
                        cache_creation_input_tokens \
                 FROM usage_ledger WHERE workspace_id = $1 ORDER BY id ASC",
            )
            .bind(&ws)
            .fetch_all(query_store.pool())
            .await
            .expect("usage ledger rows")
        })
        .await
}

pub(super) async fn audit_actor(
    server: &TestServer,
    workspace_id: &str,
    action: &str,
    resource_id: Option<&str>,
) -> Option<String> {
    let store = server.store.clone();
    let query_store = store.clone();
    let ws = workspace_id.to_owned();
    let action = action.to_owned();
    let resource_id = resource_id.map(str::to_owned);
    store
        .with_workspace_context(workspace_id, async move {
            sqlx::query_scalar::<_, String>(
                "SELECT actor FROM audit_log \
                 WHERE workspace_id = $1 AND action = $2 \
                   AND ($3::text IS NULL OR resource_id = $3) \
                 ORDER BY id DESC LIMIT 1",
            )
            .bind(&ws)
            .bind(&action)
            .bind(resource_id.as_deref())
            .fetch_optional(query_store.pool())
            .await
            .expect("audit actor")
        })
        .await
}

pub(super) async fn audit_count(
    server: &TestServer,
    workspace_id: &str,
    action: &str,
    resource_id: Option<&str>,
) -> i64 {
    let store = server.store.clone();
    let query_store = store.clone();
    let ws = workspace_id.to_owned();
    let action = action.to_owned();
    let resource_id = resource_id.map(str::to_owned);
    store
        .with_workspace_context(workspace_id, async move {
            sqlx::query_scalar(
                "SELECT count(*) FROM audit_log \
                 WHERE workspace_id = $1 AND action = $2 \
                   AND ($3::text IS NULL OR resource_id = $3)",
            )
            .bind(&ws)
            .bind(&action)
            .bind(resource_id.as_deref())
            .fetch_one(query_store.pool())
            .await
            .expect("audit count")
        })
        .await
}
