// SPDX-License-Identifier: Apache-2.0

//! Tests for the shared request-path parse behind every route decision.

use axum::http::{HeaderMap, HeaderValue};

use crate::middleware::api_path::ApiPath;
use crate::middleware::auth::{is_secret_issuance_path, worker_git_credential_resource};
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
