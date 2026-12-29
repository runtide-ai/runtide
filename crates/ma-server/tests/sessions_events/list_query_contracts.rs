// SPDX-License-Identifier: Apache-2.0

//! `GET /v1/sessions` filter/ordering semantics and the typed rejection of
//! malformed query parameters on the session list and its sub-lists.

use super::*;

/// Collapses the primary sort key so page ordering is deterministic.
async fn backdate_session(store: &Store, session_id: &str, timestamp: &str) {
    sqlx::query(&format!(
        "UPDATE sessions SET created_at = '{timestamp}' WHERE id = $1"
    ))
    .bind(session_id)
    .execute(store.pool())
    .await
    .unwrap_or_else(|error| panic!("backdate {session_id}: {error}"));
}

fn ids(body: &Value) -> Vec<String> {
    body["data"]
        .as_array()
        .expect("data")
        .iter()
        .map(|session| session["id"].as_str().expect("id").to_owned())
        .collect()
}

#[tokio::test]
async fn sessions_list_rejects_malformed_query_parameters_with_typed_envelopes() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    assert!(!session_id.is_empty());

    for (query, message) in [
        ("limit=0", "limit must be at least 1"),
        ("limit=many", "invalid limit"),
        ("limit=-1", "invalid limit"),
        ("order=sideways", "order must be asc or desc"),
        ("statuses%5B%5D=exploding", "invalid status filter"),
        ("agent_version=0", "agent_version must be >= 1"),
        ("agent_version=-3", "agent_version must be >= 1"),
        ("agent_version=latest", "agent_version must be an integer"),
        (
            "include_archived=maybe",
            "include_archived must be a boolean",
        ),
        ("created_at%5Bgte%5D=yesterday", "invalid timestamp"),
        (
            "created_at%5Blt%5D=2026-13-45T99:99:99Z",
            "invalid timestamp",
        ),
        ("page=%2A%2Anot-base64%2A%2A", "invalid page cursor"),
        ("sort=newest", "unknown query parameter"),
        ("statuses%5B0%5D=idle", "unknown query parameter"),
    ] {
        let (status, body) = key_send(
            &router,
            "GET",
            &format!("/v1/sessions?beta=true&{query}"),
            &key,
            None,
        )
        .await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            message,
        );
    }

    // Valid spellings of the same parameters are accepted.
    for query in [
        "limit=1",
        "order=asc",
        "order=desc",
        "statuses%5B%5D=idle&statuses%5B%5D=running",
        "agent_version=1",
        "include_archived=true",
        "include_archived=0",
        "created_at%5Bgte%5D=2000-01-01T00:00:00Z&created_at%5Blte%5D=2999-01-01T00:00:00Z",
        "beta=true",
    ] {
        let (status, body) =
            key_send(&router, "GET", &format!("/v1/sessions?{query}"), &key, None).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
    }
}

#[tokio::test]
async fn sessions_list_filters_by_status_archival_agent_and_window() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;

    let (status, memory_store) = key_send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "list-filter-notes"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory_store}");
    let memory_store_id = memory_store["id"]
        .as_str()
        .expect("memory store id")
        .to_owned();

    let (status, mounted) = key_send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "title": "mounted",
            "resources": [{"type": "memory_store", "memory_store_id": memory_store_id}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{mounted}");
    let mounted_id = mounted["id"].as_str().expect("session id").to_owned();

    let idle_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let archived_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let (status, _) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{archived_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    store
        .set_session_status(&workspace, &idle_id, "terminated", None, "test")
        .await
        .expect("terminate");

    let (status, listed) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&include_archived=true",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(ids(&listed).len(), 3, "{listed}");

    let (status, without_archived) =
        key_send(&router, "GET", "/v1/sessions?beta=true", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{without_archived}");
    let visible = ids(&without_archived);
    assert_eq!(visible.len(), 2, "{without_archived}");
    assert!(!visible.contains(&archived_id), "{without_archived}");

    let (status, terminated) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&statuses%5B%5D=terminated",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{terminated}");
    assert_eq!(ids(&terminated), vec![idle_id.clone()], "{terminated}");

    let (status, idle_only) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&statuses%5B%5D=idle",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{idle_only}");
    let idle_ids = ids(&idle_only);
    assert!(idle_ids.contains(&mounted_id), "{idle_only}");
    assert!(!idle_ids.contains(&idle_id), "{idle_only}");

    let (status, by_agent) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions?beta=true&agent_id={agent_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{by_agent}");
    assert_eq!(ids(&by_agent).len(), 2, "{by_agent}");

    let (status, unknown_agent) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&agent_id=agent_000000000000000000000000",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unknown_agent}");
    assert_eq!(ids(&unknown_agent), Vec::<String>::new(), "{unknown_agent}");

    let (status, by_store) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions?beta=true&memory_store_id={memory_store_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{by_store}");
    assert_eq!(ids(&by_store), vec![mounted_id.clone()], "{by_store}");

    // A pinned agent version filter only matches sessions that snapshotted it.
    let (status, bumped) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({"version": 1, "name": "list-filter-agent-v2"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bumped}");
    let version_two_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let (status, v1_only) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions?beta=true&agent_id={agent_id}&agent_version=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v1_only}");
    let v1_ids = ids(&v1_only);
    assert!(v1_ids.contains(&mounted_id), "{v1_only}");
    assert!(!v1_ids.contains(&version_two_id), "{v1_only}");
    let (status, v2_only) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&agent_version=2",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v2_only}");
    assert_eq!(ids(&v2_only), vec![version_two_id.clone()], "{v2_only}");

    // Created-at windows are half-open bounds on the session row.
    let (status, future) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&created_at%5Bgte%5D=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future}");
    assert_eq!(ids(&future), Vec::<String>::new(), "{future}");
    let (status, windowed) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&include_archived=true&created_at%5Bgte%5D=2000-01-01T00:00:00Z&created_at%5Blt%5D=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{windowed}");
    assert_eq!(ids(&windowed).len(), 4, "{windowed}");
}

#[tokio::test]
async fn sessions_list_orders_and_pages_through_opaque_cursors() {
    let (router, store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let mut expected = Vec::new();
    for (index, timestamp) in [
        "2026-01-01 00:00:00+00",
        "2026-01-02 00:00:00+00",
        "2026-01-03 00:00:00+00",
    ]
    .into_iter()
    .enumerate()
    {
        let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
        backdate_session(&store, &session_id, timestamp).await;
        expected.push((index, session_id));
    }
    expected.sort_by_key(|(index, _)| *index);
    let ascending: Vec<String> = expected.iter().map(|(_, id)| id.clone()).collect();

    for (order, want) in [
        ("asc", ascending.clone()),
        ("desc", ascending.iter().rev().cloned().collect()),
    ] {
        let mut seen = Vec::new();
        let mut uri = format!("/v1/sessions?beta=true&order={order}&limit=1");
        loop {
            let (status, page) = key_send(&router, "GET", &uri, &key, None).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {page}");
            assert!(
                page.get("prev_page").is_some_and(Value::is_null),
                "sessions list must emit prev_page: {page}"
            );
            seen.extend(ids(&page));
            let Some(next) = page["next_page"].as_str() else {
                assert!(page["next_page"].is_null(), "{page}");
                break;
            };
            assert!(seen.len() <= 8, "pagination did not terminate: {seen:?}");
            uri = format!("/v1/sessions?beta=true&order={order}&limit=1&page={next}");
        }
        assert_eq!(seen, want, "order={order}");
    }

    // An out-of-range limit is clamped to the documented maximum page size.
    let (status, clamped) = key_send(
        &router,
        "GET",
        "/v1/sessions?beta=true&limit=5000",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{clamped}");
    assert_eq!(ids(&clamped).len(), 3, "{clamped}");
}

#[tokio::test]
async fn session_sublists_reject_malformed_query_parameters() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let (status, thread_page) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads?beta=true"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{thread_page}");
    let thread_id = thread_page["data"][0]["id"]
        .as_str()
        .expect("primary thread id")
        .to_owned();

    let sublists = [
        format!("/v1/sessions/{session_id}/threads"),
        format!("/v1/sessions/{session_id}/resources"),
        format!("/v1/sessions/{session_id}/events"),
        format!("/v1/sessions/{session_id}/threads/{thread_id}/events"),
    ];
    for base in &sublists {
        for (query, message) in [
            ("limit=0", "limit must be at least 1"),
            ("limit=lots", "invalid limit"),
            ("page=%2A%2Anot-base64%2A%2A", "invalid page cursor"),
            ("offset=10", "unknown query parameter"),
        ] {
            let (status, body) =
                key_send(&router, "GET", &format!("{base}?{query}"), &key, None).await;
            common::assert_error(
                status,
                StatusCode::BAD_REQUEST,
                &body,
                "invalid_request_error",
                message,
            );
        }
    }

    // `order` and created-at bounds are session-event parameters only.
    for (query, message) in [
        ("order=sideways", "order must be asc or desc"),
        ("created_at%5Bgte%5D=soon", "invalid timestamp"),
    ] {
        let (status, body) = key_send(
            &router,
            "GET",
            &format!("/v1/sessions/{session_id}/events?{query}"),
            &key,
            None,
        )
        .await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            message,
        );
        for base in [
            format!("/v1/sessions/{session_id}/threads"),
            format!("/v1/sessions/{session_id}/resources"),
        ] {
            let (status, body) =
                key_send(&router, "GET", &format!("{base}?{query}"), &key, None).await;
            common::assert_error(
                status,
                StatusCode::BAD_REQUEST,
                &body,
                "invalid_request_error",
                "unknown query parameter",
            );
        }
    }

    // Thread event cursors are sequence numbers, so a decodable non-number is rejected.
    let (status, body) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/events?page=bm90LWEtbnVtYmVy"),
        &key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &body,
        "invalid_request_error",
        "invalid page cursor",
    );
    // Empty cursors mean "from the start" rather than an error.
    let (status, body) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?page="),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Event filters return only matching rows, so a bad filter value cannot be
    // confused with an empty result set.
    let (status, appended) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [
            {"type": "user.interrupt"},
            {"type": "user.interrupt"}
        ]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{appended}");
    assert_eq!(
        appended["data"].as_array().expect("data").len(),
        2,
        "{appended}"
    );
    let (status, filtered) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types%5B%5D=user.interrupt&limit=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["data"].as_array().expect("data").len(), 1);
    assert!(filtered["next_page"].is_string(), "{filtered}");
    let next = filtered["next_page"].as_str().expect("next_page");
    let (status, second_page) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types%5B%5D=user.interrupt&limit=1&page={next}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second_page}");
    assert_eq!(
        second_page["data"].as_array().expect("data").len(),
        1,
        "{second_page}"
    );
    assert_ne!(
        filtered["data"][0]["id"], second_page["data"][0]["id"],
        "{filtered} / {second_page}"
    );

    // Resource listing pages over attached resources with the same cursor shape.
    for label in ["alpha", "beta"] {
        let (status, store_body) = key_send(
            &router,
            "POST",
            "/v1/memory_stores",
            &key,
            Some(json!({"name": format!("paging-{label}")})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{store_body}");
        let (status, attached) = key_send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}/resources"),
            &key,
            Some(json!({
                "type": "memory_store",
                "memory_store_id": store_body["id"].as_str().expect("store id")
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{attached}");
    }
    let (status, first) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources?limit=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["data"].as_array().expect("data").len(), 1, "{first}");
    let resource_next = first["next_page"].as_str().expect("next_page").to_owned();
    let (status, second) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources?limit=1&page={resource_next}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(
        second["data"].as_array().expect("data").len(),
        1,
        "{second}"
    );
    assert_ne!(
        first["data"][0]["memory_store_id"], second["data"][0]["memory_store_id"],
        "{first} / {second}"
    );

    // The session stays queryable after the cursor walks.
    let (status, session) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["id"], session_id);
    assert_eq!(
        session["resources"].as_array().expect("resources").len(),
        2,
        "{session}"
    );
}

#[tokio::test]
async fn session_updates_are_workspace_isolated() {
    let (router_a, _store_a, _workspace_a, key_a) = setup().await;
    let (router_b, _store_b, _workspace_b, key_b) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router_a, &key_a).await;
    let (status, session) = key_send(
        &router_a,
        "POST",
        "/v1/sessions",
        &key_a,
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let (status, response) = key_send(
        &router_b,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key_b,
        Some(json!({"title": "cross-workspace"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");
    let (status, hidden_events) = key_send(
        &router_b,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types%5B%5D=session.updated"),
        &key_b,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{hidden_events}");
    let (status, updated_events) = key_send(
        &router_a,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types%5B%5D=session.updated"),
        &key_a,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_events}");
    assert!(
        updated_events["data"].as_array().expect("data").is_empty(),
        "{updated_events}"
    );
    let (status, current) = key_send(
        &router_a,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key_a,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{current}");
    assert!(current["title"].is_null(), "{current}");
}
