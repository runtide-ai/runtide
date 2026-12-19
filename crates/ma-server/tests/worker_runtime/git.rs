// SPDX-License-Identifier: Apache-2.0

//! Worker git credential route tests.

use super::support::*;

#[tokio::test]
async fn git_credential_route_requires_session_token_and_tracks_rotation() {
    let server = setup().await;
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "github_repository",
                "url": "https://github.com/example/repo.git",
                "authorization_token": "ghp_initial",
                "mount_path": "/workspace/repo"
            }]
        }),
    )
    .await;
    let (status, resources) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resources}");
    let resource_id = resources["data"][0]["id"]
        .as_str()
        .expect("resource id")
        .to_owned();
    let (status, rotated) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources/{resource_id}"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({"authorization_token": "ghp_rotated"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    let _work = server
        .store
        .ensure_harness_work(&server.workspace_id, &session_id, &env_id)
        .await
        .expect("work")
        .expect("work row");
    let worker = ma_worker::WorkerClient::new(&server.base_url).expect("client");
    let claimed = worker
        .poll_work(&env_id, &env_key, "p5-credential-worker", 0, 5000)
        .await
        .expect("poll")
        .expect("work item");
    worker
        .ack_work(&env_id, &env_key, "p5-credential-worker", &claimed.id)
        .await
        .expect("ack");
    worker
        .heartbeat_work(
            &env_id,
            &claimed.id,
            claimed.session_token.expose_secret(),
            30,
        )
        .await
        .expect("heartbeat");
    let uri = format!("/v1/runtide/session-resources/{resource_id}/git-credential");
    let (status, credential) = send(
        &server.router,
        "POST",
        &uri,
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    assert_eq!(credential["username"], "x-access-token");
    assert_eq!(credential["password"], "ghp_rotated");

    let (status, _) = send(
        &server.router,
        "POST",
        &uri,
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, blocked) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources/{resource_id}"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({"authorization_token": "ghp_blocked"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{blocked}");
    let (status, credential) = send(
        &server.router,
        "POST",
        &uri,
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    assert_eq!(credential["password"], "ghp_rotated");

    let (status, _) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &server.router,
        "POST",
        &uri,
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert!(
        matches!(
            status,
            StatusCode::NOT_FOUND | StatusCode::PRECONDITION_FAILED
        ),
        "archived session credential route must fail, got {status}"
    );
    server.stop().await;
}

#[tokio::test]
async fn git_credential_route_enforces_scope_headers_and_redacts_resource_token() {
    let server = setup().await;
    let secret = "ghp_scope_secret_token";
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "github_repository",
                "url": "https://github.com/example/repo.git",
                "authorization_token": secret,
                "mount_path": "/workspace/repo"
            }]
        }),
    )
    .await;
    let (status, resources) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resources}");
    assert!(!resources.to_string().contains(secret));
    let resource_id = resources["data"][0]["id"]
        .as_str()
        .expect("resource id")
        .to_owned();
    let _work = server
        .store
        .ensure_harness_work(&server.workspace_id, &session_id, &env_id)
        .await
        .expect("work")
        .expect("work row");
    let worker = ma_worker::WorkerClient::new(&server.base_url).expect("client");
    let claimed = worker
        .poll_work(&env_id, &env_key, "p5-scope-worker", 0, 5000)
        .await
        .expect("poll")
        .expect("work item");
    assert!(!format!("{claimed:?}").contains(secret));
    worker
        .ack_work(&env_id, &env_key, "p5-scope-worker", &claimed.id)
        .await
        .expect("ack");
    worker
        .heartbeat_work(
            &env_id,
            &claimed.id,
            claimed.session_token.expose_secret(),
            30,
        )
        .await
        .expect("heartbeat");

    let uri = format!("/v1/runtide/session-resources/{resource_id}/git-credential");
    let (status, headers, credential) = send_with_headers(
        &server.router,
        "POST",
        &uri,
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    assert_eq!(credential["password"], secret);
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        headers.get("pragma").and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    assert!(
        !listing
            .iter()
            .any(|event| event.to_string().contains(secret))
    );

    // A session token cannot read another session's resource in the same workspace.
    let other_session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "github_repository",
                "url": "https://github.com/example/other.git",
                "authorization_token": secret,
                "mount_path": "/workspace/other"
            }]
        }),
    )
    .await;
    let (status, other_resources) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{other_session_id}/resources"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_resources}");
    let other_resource_id = other_resources["data"][0]["id"]
        .as_str()
        .expect("other resource id")
        .to_owned();
    let (status, body) = send(
        &server.router,
        "POST",
        &format!("/v1/runtide/session-resources/{other_resource_id}/git-credential"),
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(!body.to_string().contains(secret));

    // A session token cannot read a resource in another workspace.
    let other_workspace_id = new_id(IdPrefix::Workspace);
    let (_, other_key) = server
        .store
        .bootstrap_workspace(
            &other_workspace_id,
            &new_id(IdPrefix::ApiKey),
            &other_workspace_id,
            false,
        )
        .await
        .expect("bootstrap other workspace");
    let other_agent = create_agent(
        &server.router,
        &other_key.key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let other_env = create_environment(&server.router, &other_key.key).await;
    let other_workspace_session = create_session(
        &server.router,
        &other_key.key,
        json!({
            "agent": other_agent,
            "environment_id": other_env,
            "resources": [{
                "type": "github_repository",
                "url": "https://github.com/example/workspace.git",
                "authorization_token": secret,
                "mount_path": "/workspace/workspace"
            }]
        }),
    )
    .await;
    let (status, other_workspace_resources) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{other_workspace_session}/resources"),
        Auth::ApiKey(&other_key.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_workspace_resources}");
    let other_workspace_resource_id = other_workspace_resources["data"][0]["id"]
        .as_str()
        .expect("workspace resource id")
        .to_owned();
    let (status, body) = send(
        &server.router,
        "POST",
        &format!("/v1/runtide/session-resources/{other_workspace_resource_id}/git-credential"),
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(!body.to_string().contains(secret));

    // Resource mutations are rejected while the session's work is active.
    let (status, blocked_add) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "type": "github_repository",
            "url": "https://github.com/example/blocked.git",
            "authorization_token": secret,
            "mount_path": "/workspace/blocked"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{blocked_add}");
    let (status, blocked_delete) = send(
        &server.router,
        "DELETE",
        &format!("/v1/sessions/{session_id}/resources/{resource_id}"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{blocked_delete}");
    let (status, credential) = send(
        &server.router,
        "POST",
        &uri,
        Auth::Bearer(claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    assert_eq!(credential["password"], secret);

    // A deleted resource is no longer readable by a live session token.
    let deleted_session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "github_repository",
                "url": "https://github.com/example/deleted.git",
                "authorization_token": secret,
                "mount_path": "/workspace/deleted"
            }]
        }),
    )
    .await;
    let (status, deleted_resources) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{deleted_session_id}/resources"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted_resources}");
    let deleted_resource_id = deleted_resources["data"][0]["id"]
        .as_str()
        .expect("deleted resource id")
        .to_owned();
    let (status, _) = send(
        &server.router,
        "DELETE",
        &format!("/v1/sessions/{deleted_session_id}/resources/{deleted_resource_id}"),
        Auth::ApiKey(&server.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let _deleted_work = server
        .store
        .ensure_harness_work(&server.workspace_id, &deleted_session_id, &env_id)
        .await
        .expect("work")
        .expect("work row");
    let deleted_claimed = worker
        .poll_work(&env_id, &env_key, "p5-deleted-worker", 0, 5000)
        .await
        .expect("poll")
        .expect("work item");
    worker
        .ack_work(&env_id, &env_key, "p5-deleted-worker", &deleted_claimed.id)
        .await
        .expect("ack");
    worker
        .heartbeat_work(
            &env_id,
            &deleted_claimed.id,
            deleted_claimed.session_token.expose_secret(),
            30,
        )
        .await
        .expect("heartbeat");
    let (status, body) = send(
        &server.router,
        "POST",
        &format!("/v1/runtide/session-resources/{deleted_resource_id}/git-credential"),
        Auth::Bearer(deleted_claimed.session_token.expose_secret()),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(!body.to_string().contains(secret));
    server.stop().await;
}
