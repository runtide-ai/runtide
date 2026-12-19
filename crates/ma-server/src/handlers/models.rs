// SPDX-License-Identifier: Apache-2.0

//! Models endpoints proxying the configured Anthropic-compatible provider.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_domain::AuthContext;
use ma_provider::{DEFAULT_MODEL_LIST_LIMIT, MAX_MODEL_LIST_LIMIT, ModelListQuery, ModelsError};
use serde_json::Value;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiRawQuery;
use crate::handlers::require_read;
use crate::state::AppState;

impl From<ModelsError> for ApiFailure {
    fn from(error: ModelsError) -> Self {
        let api_error = match error {
            ModelsError::InvalidRequest(message) => ApiError::InvalidRequest(message),
            ModelsError::Authentication(message) => ApiError::Authentication(message),
            ModelsError::Permission(message) => ApiError::Permission(message),
            ModelsError::NotFound(message) => ApiError::NotFound(message),
            ModelsError::RateLimit(message) => ApiError::RateLimit(message),
            ModelsError::Api(message) => ApiError::Api(message),
            ModelsError::Unavailable(message) => ApiError::Unavailable(message),
            ModelsError::Overloaded(message) => ApiError::Overloaded(message),
        };
        Self(api_error)
    }
}

fn invalid_request(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn set_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), ApiFailure> {
    if slot.is_some() {
        return Err(invalid_request(format!(
            "duplicate query parameter {name:?}"
        )));
    }
    *slot = Some(value);
    Ok(())
}

fn parse_beta_value(value: &str) -> Result<bool, ApiFailure> {
    match value {
        "true" => Ok(true),
        _ => Err(invalid_request("beta must be true")),
    }
}

fn parse_list_query(pairs: &[(String, String)]) -> Result<ModelListQuery, ApiFailure> {
    let mut before_id = None;
    let mut after_id = None;
    let mut limit = None;
    let mut beta = None;
    for (key, value) in pairs {
        match key.as_str() {
            "before_id" => set_once(&mut before_id, value.clone(), key)?,
            "after_id" => set_once(&mut after_id, value.clone(), key)?,
            "limit" => {
                if limit.is_some() {
                    return Err(invalid_request("duplicate query parameter \"limit\""));
                }
                let parsed = value.parse::<u32>().map_err(|_| {
                    invalid_request(format!(
                        "limit must be an integer between 1 and {MAX_MODEL_LIST_LIMIT}"
                    ))
                })?;
                if parsed == 0 || parsed > MAX_MODEL_LIST_LIMIT {
                    return Err(invalid_request(format!(
                        "limit must be between 1 and {MAX_MODEL_LIST_LIMIT}"
                    )));
                }
                limit = Some(parsed);
            }
            "beta" => {
                if beta.is_some() {
                    return Err(invalid_request("duplicate query parameter \"beta\""));
                }
                beta = Some(parse_beta_value(value)?);
            }
            other => {
                return Err(invalid_request(format!(
                    "unknown query parameter {other:?}"
                )));
            }
        }
    }
    let query = ModelListQuery {
        before_id,
        after_id,
        limit: limit.unwrap_or(DEFAULT_MODEL_LIST_LIMIT),
        beta: beta.unwrap_or(false),
    };
    query.validate().map_err(ApiFailure::from)?;
    Ok(query)
}

fn parse_get_query(pairs: &[(String, String)]) -> Result<bool, ApiFailure> {
    let mut beta = None;
    for (key, value) in pairs {
        match key.as_str() {
            "beta" => {
                if beta.is_some() {
                    return Err(invalid_request("duplicate query parameter \"beta\""));
                }
                beta = Some(parse_beta_value(value)?);
            }
            other => {
                return Err(invalid_request(format!(
                    "unknown query parameter {other:?}"
                )));
            }
        }
    }
    Ok(beta.unwrap_or(false))
}

/// `GET /v1/models` (including `?beta=true`).
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(pairs): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let query = parse_list_query(&pairs)?;
    let body = state.models.list_models(&query).await?;
    Ok(Json(body))
}

/// `GET /v1/models/{model_id}` (including `?beta=true`).
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(model_id): Path<String>,
    ApiRawQuery(pairs): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    if model_id.trim().is_empty() {
        return Err(invalid_request("model_id must not be empty"));
    }
    let beta = parse_get_query(&pairs)?;
    let body = state.models.get_model(&model_id, beta).await?;
    Ok(Json(body))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::Body;
    use axum::extract::State as AxumState;
    use axum::http::{HeaderMap, Request, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get as axum_get;
    use ma_domain::identity::Role;
    use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
    use ma_provider::{ModelsClient, ProviderConfig};
    use ma_store::Store;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tower::ServiceExt;

    use super::*;

    #[derive(Debug, Clone)]
    struct Recorded {
        path: String,
        query: Option<String>,
        x_api_key: Option<String>,
        anthropic_version: Option<String>,
    }

    #[derive(Clone)]
    struct MockState {
        status: StatusCode,
        body: Value,
        recorded: Arc<Mutex<Vec<Recorded>>>,
    }

    async fn mock_handler(
        AxumState(state): AxumState<MockState>,
        uri: Uri,
        headers: HeaderMap,
    ) -> Response {
        state.recorded.lock().expect("lock").push(Recorded {
            path: uri.path().to_owned(),
            query: uri.query().map(str::to_owned),
            x_api_key: headers
                .get("x-api-key")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            anthropic_version: headers
                .get("anthropic-version")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        });
        (state.status, Json(state.body.clone())).into_response()
    }

    async fn start_mock(
        status: StatusCode,
        body: Value,
    ) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let state = MockState {
            status,
            body,
            recorded: recorded.clone(),
        };
        let app = Router::new().fallback(mock_handler).with_state(state);
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, recorded, server)
    }

    fn models_client(addr: SocketAddr) -> ModelsClient {
        ModelsClient::new(ProviderConfig::new(
            None,
            Some("provider-secret-key".to_owned()),
            Some(format!("http://{addr}")),
        ))
    }

    fn auth_context() -> AuthContext {
        AuthContext {
            workspace_id: WorkspaceId::new("ws_models_test"),
            principal: Principal::ApiKey {
                id: "key_test".to_owned(),
                principal_id: Some("prin_test".to_owned()),
                role: Role::Viewer,
            },
            scopes: vec![Scope::WorkspaceRead],
            binding: Binding::Workspace,
        }
    }

    fn app(client: ModelsClient) -> Router {
        let mut state = crate::test_state(
            Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
                .expect("lazy store"),
        );
        state.models = Arc::new(client);
        Router::new()
            .route("/v1/models", axum_get(list))
            .route("/v1/models/{model_id}", axum_get(get))
            .layer(Extension(auth_context()))
            .with_state(state)
    }

    async fn call(app: &Router, uri: &str) -> (StatusCode, Value) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let body = serde_json::from_slice(&bytes).expect("json");
        (status, body)
    }

    fn list_fixture() -> Value {
        json!({
            "data": [{
                "id": "claude-opus-4-6",
                "type": "model",
                "display_name": "Claude Opus 4.6",
                "created_at": "2026-02-04T00:00:00Z",
                "max_input_tokens": 200000,
                "max_tokens": 64000,
                "capabilities": null,
                "allowed_fallback_models": null
            }],
            "first_id": "claude-opus-4-6",
            "last_id": "claude-opus-4-6",
            "has_more": false
        })
    }

    fn model_fixture() -> Value {
        json!({
            "id": "claude-sonnet-4-6",
            "type": "model",
            "display_name": "Claude Sonnet 4.6",
            "created_at": "2026-02-04T00:00:00Z",
            "max_input_tokens": 200000,
            "max_tokens": 64000,
            "capabilities": null,
            "allowed_fallback_models": null
        })
    }

    #[tokio::test]
    async fn list_forwards_pagination_beta_and_auth() {
        let body = list_fixture();
        let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
        let app = app(models_client(addr));
        let (status, response) = call(
            &app,
            "/v1/models?after_id=claude-sonnet-4-6&limit=5&beta=true",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response, body);
        assert!(response.get("next_page").is_none());
        let requests = recorded.lock().expect("lock");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.path, "/v1/models");
        let query = request.query.as_deref().unwrap_or("");
        assert!(query.contains("after_id=claude-sonnet-4-6"), "{query}");
        assert!(query.contains("limit=5"), "{query}");
        assert!(query.contains("beta=true"), "{query}");
        assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
        assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
        server.abort();
    }

    #[tokio::test]
    async fn list_applies_default_limit() {
        let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
        let app = app(models_client(addr));
        let (status, _body) = call(&app, "/v1/models").await;
        assert_eq!(status, StatusCode::OK);
        let requests = recorded.lock().expect("lock");
        let query = requests[0].query.as_deref().unwrap_or("");
        assert!(query.contains("limit=20"), "{query}");
        assert!(!query.contains("beta="), "{query}");
        server.abort();
    }

    #[tokio::test]
    async fn get_forwards_path_and_beta() {
        let body = model_fixture();
        let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
        let app = app(models_client(addr));
        let (status, response) = call(&app, "/v1/models/claude-sonnet-4-6?beta=true").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response, body);
        let requests = recorded.lock().expect("lock");
        assert_eq!(requests[0].path, "/v1/models/claude-sonnet-4-6");
        assert_eq!(requests[0].query.as_deref(), Some("beta=true"));
        assert_eq!(
            requests[0].x_api_key.as_deref(),
            Some("provider-secret-key")
        );
        server.abort();
    }

    #[tokio::test]
    async fn maps_upstream_errors_to_envelopes_without_leaking_details() {
        let leaky = json!({
            "error": {
                "type": "authentication_error",
                "message": "http://127.0.0.1 provider-secret-key"
            }
        });
        for (upstream_status, expected_status, expected_kind) in [
            (StatusCode::NOT_FOUND, 404, "not_found_error"),
            (StatusCode::UNAUTHORIZED, 401, "authentication_error"),
            (StatusCode::INTERNAL_SERVER_ERROR, 500, "api_error"),
        ] {
            let (addr, _recorded, server) = start_mock(upstream_status, leaky.clone()).await;
            let app = app(models_client(addr));
            let (status, body) = call(&app, "/v1/models/claude-missing").await;
            assert_eq!(status.as_u16(), expected_status);
            assert_eq!(body["type"], "error");
            assert_eq!(body["error"]["type"], expected_kind);
            let text = body.to_string();
            assert!(!text.contains("provider-secret-key"), "{text}");
            assert!(!text.contains("127.0.0.1"), "{text}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn rejects_invalid_queries_before_upstream() {
        let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
        let app = app(models_client(addr));
        for uri in [
            "/v1/models?limit=0",
            "/v1/models?limit=1001",
            "/v1/models?limit=abc",
            "/v1/models?before_id=a&after_id=b",
            "/v1/models?unknown=1",
            "/v1/models?beta=false",
            "/v1/models?beta=true&beta=true",
            "/v1/models/claude-sonnet-4-6?limit=1",
            "/v1/models/claude-sonnet-4-6?unknown=1",
        ] {
            let (status, body) = call(&app, uri).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body["type"], "error", "{uri}");
            assert_eq!(body["error"]["type"], "invalid_request_error", "{uri}");
        }
        assert!(recorded.lock().expect("lock").is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn maps_network_failure_to_service_unavailable_envelope() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        drop(listener);
        let app = app(models_client(addr));
        let (status, body) = call(&app, "/v1/models").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "api_error");
        let text = body.to_string();
        assert!(!text.contains("provider-secret-key"), "{text}");
        assert!(!text.contains("127.0.0.1"), "{text}");
    }
}
