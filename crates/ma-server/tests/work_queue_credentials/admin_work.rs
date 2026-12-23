// SPDX-License-Identifier: Apache-2.0

//! Read-only admin work-queue routes: authorization, pagination, stats shape,
//! workspace isolation, and secret redaction.

use super::*;

async fn enqueue_sessions(router: &Router, key: &str, agent_id: &str, env_id: &str, count: usize) {
    for index in 0..count {
        let (status, session) = create_session(
            router,
            key,
            json!({
                "agent": agent_id,
                "environment_id": env_id,
                "initial_events": [{
                    "type": "user.message",
                    "content": [{"type": "text", "text": format!("message-{index}")}]
                }]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
    }
}

fn assert_work_list_item(work: &Value, env_id: &str) {
    assert_eq!(work["type"], "work");
    assert_eq!(work["environment_id"], env_id);
    assert_eq!(work["data"]["type"], "session");
    assert!(
        work["secret"].is_null(),
        "admin list must not expose secret"
    );
}

#[tokio::test]
async fn admin_work_queue_reads_are_admin_only_paginated_and_secret_safe() {
    let (router, _store, _workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _env_key_id) = create_env_key(&router, &admin_key, &env_id).await;
    enqueue_sessions(&router, &admin_key, &agent_id, &env_id, 3).await;

    let (status, first_page) = send(
        &router,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_id}/work?limit=2"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first_page}");
    let first_data = first_page["data"].as_array().expect("data");
    assert_eq!(first_data.len(), 2);
    for work in first_data {
        assert_work_list_item(work, &env_id);
    }
    let next_page = first_page["next_page"]
        .as_str()
        .expect("next page")
        .to_owned();
    let rendered = first_page.to_string();
    assert!(!rendered.contains("sessions_token"));
    assert!(!rendered.contains(&env_key));

    let (status, second_page) = send(
        &router,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_id}/work?limit=2&page={next_page}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second_page}");
    let second_data = second_page["data"].as_array().expect("data");
    assert_eq!(second_data.len(), 1);
    assert_work_list_item(&second_data[0], &env_id);
    assert_eq!(second_page["next_page"], Value::Null);

    let (status, clamped) = send(
        &router,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_id}/work?limit=5000"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{clamped}");
    assert_eq!(clamped["data"].as_array().expect("data").len(), 3);

    for query in ["limit=0", "limit=not-a-number", "unknown=1"] {
        let (status, response) = send(
            &router,
            "GET",
            &format!("/v1/runtide/admin/environments/{env_id}/work?{query}"),
            Auth::ApiKey(&admin_key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {response}");
    }

    let (status, stats) = send(
        &router,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_id}/work/stats"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    assert_eq!(stats["type"], "work_queue_stats");
    assert_eq!(stats["depth"], 3);
    assert_eq!(stats["pending"], 0);
    assert!(stats["oldest_queued_at"].is_string());
    assert_eq!(stats["workers_polling"], Value::Null);
    assert!(!stats.to_string().contains("sessions_token"));

    let (status, issued) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let read_key = issued["key"].as_str().expect("read key").to_owned();

    for path in [
        format!("/v1/runtide/admin/environments/{env_id}/work"),
        format!("/v1/runtide/admin/environments/{env_id}/work/stats"),
    ] {
        let (status, response) =
            send(&router, "GET", &path, Auth::ApiKey(&read_key), None, &[]).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {response}");
        let (status, response) =
            send(&router, "GET", &path, Auth::Bearer(&env_key), None, &[]).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {response}");
    }

    let (status, worker_list) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{worker_list}");
    assert_eq!(worker_list["data"].as_array().expect("data").len(), 3);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn admin_work_routes_hide_cross_workspace_control_planes() {
    let (router_a, _store_a, _workspace_a, key_a) = setup().await;
    let (router_b, _store_b, _workspace_b, key_b) = setup().await;
    let env_a = create_environment(&router_a, &key_a, true).await;
    let env_b = create_environment(&router_b, &key_b, true).await;
    let missing_env = new_id(IdPrefix::Environment);

    for env_id in [&env_b, &missing_env] {
        for path in [
            format!("/v1/runtide/admin/environments/{env_id}/work"),
            format!("/v1/runtide/admin/environments/{env_id}/work/stats"),
        ] {
            let (status, response) =
                send(&router_a, "GET", &path, Auth::ApiKey(&key_a), None, &[]).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {response}");
        }
    }

    let (status, response) = send(
        &router_a,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_a}/work"),
        Auth::ApiKey(&key_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");

    let (status, response) = send(
        &router_a,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_a}/work/poll"),
        Auth::ApiKey(&key_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");

    let (status, response) = send(
        &router_a,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_a}/work"),
        Auth::ApiKey(&key_a),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{response}");

    let (status, response) = send(
        &router_a,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_a}/work/stats"),
        Auth::ApiKey(&key_a),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{response}");
}

#[tokio::test]
async fn canonical_admin_removed_aliases_and_methods_are_rejected() {
    let (router, _store, workspace_id, admin_key) = setup().await;
    let (router_b, _store_b, workspace_b, key_b) = setup().await;
    let env_b = create_environment(&router_b, &key_b, true).await;

    let (status, issued) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let key_id = issued["id"].as_str().expect("key id");
    let (status, response) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/api_keys/{key_id}/revoke"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");

    let env_a = create_environment(&router, &admin_key, true).await;
    let (_env_key, env_key_id) = create_env_key(&router, &admin_key, &env_a).await;
    let (status, response) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_a}/keys/{env_key_id}/revoke"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");

    for (method, path, body) in [
        (
            "POST",
            format!("/v1/runtide/admin/workspaces/{workspace_b}"),
            Some(json!({"name": "renamed"})),
        ),
        (
            "PATCH",
            format!("/v1/runtide/admin/workspaces/{workspace_b}"),
            Some(json!({"name": "renamed"})),
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_b}/api-keys"),
            None,
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_b}/audit_log"),
            None,
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_b}/principals"),
            None,
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_b}/limits"),
            None,
        ),
        (
            "GET",
            format!("/v1/runtide/admin/environments/{env_b}/keys"),
            None,
        ),
        (
            "DELETE",
            format!("/v1/runtide/admin/workspaces/{workspace_id}/api-keys/{key_id}"),
            None,
        ),
    ] {
        let (status, response) =
            send(&router, method, &path, Auth::ApiKey(&admin_key), body, &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {response}");
    }

    for (method, path, body) in [
        (
            "POST",
            "/v1/runtide/admin/workspaces",
            Some(json!({"name": "removed-alias"})),
        ),
        ("PATCH", "/v1/runtide/admin/limits", Some(json!({}))),
    ] {
        let (status, response) =
            send(&router, method, path, Auth::ApiKey(&admin_key), body, &[]).await;
        assert_eq!(
            status,
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {path}: {response}"
        );
    }
}
