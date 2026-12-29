// SPDX-License-Identifier: Apache-2.0

//! Tests for the shared request-path parse behind every route decision.

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::{Next, from_fn_with_state};
use axum::routing::get;
use ma_domain::identity::Role;
use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
use tower::ServiceExt;

use crate::authz::AuthenticatedRequest;
use crate::middleware::api_path::ApiPath;
use crate::middleware::auth::{is_secret_issuance_path, worker_git_credential_resource};
use crate::middleware::authenticated_pipeline;
use crate::middleware::identity_lane::{IdentityLane, lane_for, reject_unsupported_idempotency};

fn keyed_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("idempotency-key", HeaderValue::from_static("idem_1"));
    headers
}

#[test]
fn api_path_strips_one_version_prefix_and_empty_segments() {
    let api = ApiPath::new("/v1/memory_stores/mem_1");
    assert_eq!(api.segments(), ["memory_stores", "mem_1"]);
    assert_eq!(api.last_segment(), Some("mem_1"));
    assert_eq!(api.path(), "/v1/memory_stores/mem_1");

    let nested = ApiPath::new("/v1/v1/agents");
    assert_eq!(nested.segments(), ["v1", "agents"]);
    assert!(ApiPath::new("/v1").segments().is_empty());
    assert_eq!(
        ApiPath::new("/runtide/admin/api_keys").segments(),
        ["runtide", "admin", "api_keys"]
    );
    assert_eq!(ApiPath::new("//v1//agents//").segments(), ["agents"]);
    assert_eq!(ApiPath::new("").last_segment(), None);
}

#[test]
fn one_api_path_drives_every_route_decision() {
    let git_credential = ApiPath::new("/v1/runtide/session-resources/sesrsc_1/git-credential");
    assert_eq!(
        worker_git_credential_resource(&git_credential),
        Some("sesrsc_1")
    );
    assert!(is_secret_issuance_path(&git_credential, "POST"));
    assert!(!is_secret_issuance_path(&git_credential, "GET"));

    let context = ApiPath::new("/v1/runtide/context");
    assert_eq!(lane_for("GET", &context), Some(IdentityLane::Context));
    assert_eq!(lane_for("POST", &context), None);

    let workspaces = ApiPath::new("/v1/runtide/workspaces");
    assert_eq!(lane_for("POST", &workspaces), Some(IdentityLane::User));
    assert!(reject_unsupported_idempotency(&keyed_headers(), "POST", &workspaces).is_err());

    let admin_invitations = ApiPath::new("/v1/runtide/admin/invitations");
    assert_eq!(lane_for("POST", &admin_invitations), None);
    assert!(reject_unsupported_idempotency(&keyed_headers(), "POST", &admin_invitations).is_err());
    assert!(reject_unsupported_idempotency(&HeaderMap::new(), "POST", &admin_invitations).is_ok());
    let agents = ApiPath::new("/v1/agents");
    assert!(reject_unsupported_idempotency(&keyed_headers(), "POST", &agents).is_ok());

    let heartbeat = ApiPath::new("/v1/environments/env_1/work/wk_1/heartbeat");
    assert_eq!(
        heartbeat.segments(),
        ["environments", "env_1", "work", "wk_1", "heartbeat"]
    );
    assert_eq!(heartbeat.last_segment(), Some("heartbeat"));
    assert_eq!(
        ApiPath::new("/v1/environments/env_1/work/wk_1/stop").last_segment(),
        Some("stop")
    );
}

async fn run_authenticated_pipeline(
    State((state, auth)): State<(crate::state::AppState, AuthContext)>,
    request: Request<Body>,
    next: Next,
) -> axum::response::Response {
    let path = request.uri().path().to_owned();
    let api = ApiPath::new(&path);
    let (parts, body) = request.into_parts();
    authenticated_pipeline(
        state,
        parts,
        body,
        AuthenticatedRequest::credential(auth),
        next,
        &api,
    )
    .await
}

#[tokio::test]
async fn admin_paths_bypass_workspace_rate_limit_checks() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let state = crate::test_state(store);
    let auth = AuthContext {
        workspace_id: WorkspaceId::new("ws_rate_limit_admin"),
        principal: Principal::Oidc {
            id: "prin_admin".to_owned(),
            identity_provider: "https://issuer.test".to_owned(),
            external_subject: "admin".to_owned(),
            role: Role::Admin,
        },
        scopes: vec![
            Scope::WorkspaceAdmin,
            Scope::WorkspaceRead,
            Scope::WorkspaceWrite,
        ],
        binding: Binding::Workspace,
    };
    let router = Router::new()
        .route("/v1/runtide/admin/limits", get(|| async { StatusCode::OK }))
        .route("/v1/files", get(|| async { StatusCode::OK }))
        .layer(from_fn_with_state(
            (state, auth),
            run_authenticated_pipeline,
        ));

    let admin = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/runtide/admin/limits")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(
        admin.status(),
        StatusCode::OK,
        "admin recovery routes must bypass workspace rate limits"
    );

    let business = router
        .oneshot(
            Request::builder()
                .uri("/v1/files")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert!(
        business.status().is_server_error(),
        "non-admin routes still consult the workspace rate limiter"
    );
}
