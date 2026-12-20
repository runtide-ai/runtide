// SPDX-License-Identifier: Apache-2.0

//! Sub-thread stream scoping: a thread stream must carry only its own thread's
//! events, and thread routes must reject thread ids from another session.

use super::*;

fn new_thread_id() -> String {
    ma_api::ids::new_id(ma_api::ids::IdPrefix::Thread)
}

/// Creates a sub-thread of the session's primary thread, as a coordinator would.
async fn add_subthread(harness: &Harness, session_id: &str) -> String {
    let id = new_thread_id();
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_seq, status, agent_snapshot) \
         SELECT $1, $2, $3, id, \
                COALESCE((SELECT MAX(spawn_seq) FROM session_threads WHERE session_id = $3), 0) + 1, \
                'idle', agent_snapshot \
         FROM session_threads \
         WHERE session_id = $3 AND parent_thread_id IS NULL",
    )
    .bind(&id)
    .bind(&harness.workspace_id)
    .bind(session_id)
    .execute(harness.store.pool())
    .await
    .unwrap_or_else(|error| panic!("insert sub-thread: {error}"));
    id
}

async fn primary_thread(harness: &Harness, session_id: &str) -> String {
    let (status, page) = send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads?beta=true"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    page["data"][0]["id"]
        .as_str()
        .expect("primary thread")
        .to_owned()
}

async fn append_raw_event(
    harness: &Harness,
    session_id: &str,
    thread_id: &str,
    event_id: &str,
    event_type: &str,
    payload: Value,
    primary_visible: bool,
) {
    let next_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM session_events WHERE session_id = $1",
    )
    .bind(session_id)
    .fetch_one(harness.store.pool())
    .await
    .expect("next seq");
    sqlx::query(
        "INSERT INTO session_events \
         (workspace_id, session_id, seq, id, thread_id, type, data, primary_visible) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(&harness.workspace_id)
    .bind(session_id)
    .bind(next_seq)
    .bind(event_id)
    .bind(thread_id)
    .bind(event_type)
    .bind(payload)
    .bind(primary_visible)
    .execute(harness.store.pool())
    .await
    .unwrap_or_else(|error| panic!("insert {event_id}: {error}"));
    let notice = serde_json::json!({
        "workspace_id": harness.workspace_id,
        "session_id": session_id,
    })
    .to_string();
    sqlx::query("SELECT pg_notify('session_events', $1)")
        .bind(notice)
        .execute(harness.store.pool())
        .await
        .expect("notify");
}

async fn append_to_thread(harness: &Harness, session_id: &str, thread_id: &str, marker: &str) {
    harness
        .store
        .append_events(
            &harness.workspace_id,
            session_id,
            &[NewSessionEvent {
                id: format!("sevt_{marker}"),
                event_type: "user.message".to_owned(),
                payload: json!({
                    "id": format!("sevt_{marker}"),
                    "type": "user.message",
                    "content": [{"type": "text", "text": marker}]
                }),
                thread_id: Some(thread_id.to_owned()),
                outcome: None,
            }],
            None,
            None,
            "thread-filter-test",
        )
        .await
        .unwrap_or_else(|error| panic!("append {marker}: {error}"));
}

async fn open(harness: &Harness, uri: &str) -> axum::response::Response {
    common::raw_send(
        &harness.router,
        "GET",
        uri,
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await
}

fn delivered(frames: &[common::SseFrame]) -> Vec<String> {
    frames
        .iter()
        .map(|frame| frame.data["id"].as_str().unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn thread_streams_deliver_only_their_own_thread_events() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    let primary = primary_thread(&harness, &session_id).await;
    let subthread = add_subthread(&harness, &session_id).await;
    assert_ne!(primary, subthread);

    append_to_thread(&harness, &session_id, &primary, "primary-1").await;
    append_raw_event(
        &harness,
        &session_id,
        &subthread,
        "sevt_sub-msg-1",
        "agent.message",
        json!({
            "id": "sevt_sub-msg-1",
            "type": "agent.message",
            "processed_at": "2026-12-19T00:00:00Z",
            "content": [{"type": "text", "text": "hidden-child-msg"}]
        }),
        false,
    )
    .await;
    append_raw_event(
        &harness,
        &session_id,
        &subthread,
        "sevt_sub-tool-1",
        "agent.tool_use",
        json!({
            "id": "sevt_sub-tool-1",
            "type": "agent.tool_use",
            "processed_at": "2026-12-19T00:00:01Z",
            "name": "bash",
            "input": {"command": "echo hi"},
            "evaluated_permission": "allow"
        }),
        true,
    )
    .await;
    append_to_thread(&harness, &session_id, &primary, "primary-2").await;

    let session_response = open(
        &harness,
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
    )
    .await;
    assert_eq!(session_response.status(), StatusCode::OK);
    let thread_response = open(
        &harness,
        &format!("/v1/sessions/{session_id}/threads/{subthread}/stream?replay=1"),
    )
    .await;
    assert_eq!(thread_response.status(), StatusCode::OK);

    let mut session_stream = common::SseReader::new(session_response, FRAME_TIMEOUT);
    let mut thread_stream = common::SseReader::new(thread_response, FRAME_TIMEOUT);

    let replayed = thread_stream
        .read_until(FRAME_TIMEOUT, |frame| frame.data["id"] == "sevt_sub-tool-1")
        .await;
    assert_eq!(
        delivered(&replayed),
        vec!["sevt_sub-msg-1".to_owned(), "sevt_sub-tool-1".to_owned()],
        "thread replay must carry only that thread's events"
    );
    assert!(
        replayed[1].data.get("session_thread_id").is_none(),
        "child stream omits session_thread_id on its own tool_use"
    );

    let primary_replayed = session_stream
        .read_until(FRAME_TIMEOUT, |frame| frame.data["id"] == "sevt_primary-2")
        .await;
    assert_eq!(
        delivered(&primary_replayed),
        vec![
            "sevt_primary-1".to_owned(),
            "sevt_sub-tool-1".to_owned(),
            "sevt_primary-2".to_owned(),
        ],
        "session stream hides primary_visible=false child messages and cross-posts tool_use"
    );
    assert_eq!(
        primary_replayed[1].data["session_thread_id"], subthread,
        "session stream injects session_thread_id on cross-posted child tool_use"
    );

    // Live filtering must match the replay filtering.
    append_raw_event(
        &harness,
        &session_id,
        &subthread,
        "sevt_sub-msg-2",
        "agent.message",
        json!({
            "id": "sevt_sub-msg-2",
            "type": "agent.message",
            "processed_at": "2026-12-19T00:00:02Z",
            "content": [{"type": "text", "text": "hidden-live"}]
        }),
        false,
    )
    .await;
    append_raw_event(
        &harness,
        &session_id,
        &subthread,
        "sevt_sub-tool-2",
        "agent.tool_use",
        json!({
            "id": "sevt_sub-tool-2",
            "type": "agent.tool_use",
            "processed_at": "2026-12-19T00:00:03Z",
            "name": "read",
            "input": {"file_path": "README.md"},
            "evaluated_permission": "allow"
        }),
        true,
    )
    .await;
    append_to_thread(&harness, &session_id, &primary, "primary-3").await;

    let live_thread_frames = thread_stream
        .read_until(FRAME_TIMEOUT, |frame| frame.data["id"] == "sevt_sub-tool-2")
        .await;
    assert_eq!(
        delivered(&live_thread_frames),
        vec!["sevt_sub-msg-2".to_owned(), "sevt_sub-tool-2".to_owned()],
        "a live push for another thread must not reach the child thread stream"
    );
    assert!(
        live_thread_frames[1]
            .data
            .get("session_thread_id")
            .is_none()
    );
    thread_stream
        .assert_no_frame(common::SSE_ABSENCE_WINDOW, "thread stream")
        .await;

    let live_session_frames = session_stream
        .read_until(FRAME_TIMEOUT, |frame| frame.data["id"] == "sevt_primary-3")
        .await;
    assert_eq!(
        delivered(&live_session_frames),
        vec!["sevt_sub-tool-2".to_owned(), "sevt_primary-3".to_owned()],
        "live session stream must match primary_visible projection"
    );
    assert_eq!(live_session_frames[0].data["session_thread_id"], subthread);

    // Thread event listing is scoped the same way as the stream.
    let (status, listed) = send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{subthread}/events"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let listed_ids: Vec<&str> = listed["data"]
        .as_array()
        .expect("data")
        .iter()
        .map(|event| event["id"].as_str().expect("id"))
        .collect();
    assert_eq!(
        listed_ids,
        vec![
            "sevt_sub-msg-1",
            "sevt_sub-tool-1",
            "sevt_sub-msg-2",
            "sevt_sub-tool-2",
        ],
        "{listed}"
    );
    assert!(listed["data"][1].get("session_thread_id").is_none());
    let (status, primary_list) = send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{primary}/events"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{primary_list}");
    let primary_ids: Vec<&str> = primary_list["data"]
        .as_array()
        .expect("data")
        .iter()
        .map(|event| event["id"].as_str().expect("id"))
        .collect();
    assert_eq!(
        primary_ids,
        vec![
            "sevt_primary-1",
            "sevt_sub-tool-1",
            "sevt_primary-2",
            "sevt_sub-tool-2",
            "sevt_primary-3",
        ],
        "{primary_list}"
    );
    assert_eq!(primary_list["data"][1]["session_thread_id"], subthread);
}

#[tokio::test]
async fn thread_routes_reject_thread_ids_from_other_sessions_and_workspaces() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_a = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    let session_b = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    let primary_a = primary_thread(&harness, &session_a).await;
    let thread_a = add_subthread(&harness, &session_a).await;
    let thread_b = add_subthread(&harness, &session_b).await;
    let primary_b = primary_thread(&harness, &session_b).await;

    let other = setup().await;
    let foreign_workspace_session = create_session(
        &other.router,
        &other.admin_key,
        &create_agent(&other.router, &other.admin_key).await,
        &create_environment(&other.router, &other.admin_key).await,
        None,
    )
    .await;

    for (uri, message) in [
        (
            format!("/v1/sessions/{session_a}/threads/{thread_b}"),
            "sibling session",
        ),
        (
            format!("/v1/sessions/{session_a}/threads/{thread_b}/events"),
            "sibling session events",
        ),
        (
            format!("/v1/sessions/{session_a}/threads/{primary_b}"),
            "sibling primary",
        ),
        (
            format!("/v1/sessions/{session_a}/threads/{thread_a}"),
            "own sub-thread is visible",
        ),
    ] {
        let (status, body) = send(
            &harness.router,
            "GET",
            &uri,
            Auth::ApiKey(&harness.admin_key),
            None,
            &[],
        )
        .await;
        if message.contains("own") {
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            assert_eq!(body["id"], thread_a, "{body}");
            assert_eq!(body["session_id"], session_a, "{body}");
            assert_eq!(
                body["parent_thread_id"], primary_a,
                "a sub-thread must name its parent thread"
            );
            continue;
        }
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &body,
            "not_found_error",
            "resource not found",
        );
    }

    for uri in [
        format!("/v1/sessions/{session_a}/threads/{thread_b}/stream?replay=1"),
        format!("/v1/sessions/{session_a}/threads/{thread_b}/stream"),
    ] {
        let response = open(&harness, &uri).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("json envelope");
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &body,
            "not_found_error",
            "resource not found",
        );
    }

    // Archiving is refused for a thread that is not part of the session, and a
    // thread id from another workspace is indistinguishable from a missing one.
    let (status, foreign_archive) = send(
        &harness.router,
        "POST",
        &format!("/v1/sessions/{session_a}/threads/{thread_b}/archive"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &foreign_archive,
        "not_found_error",
        "resource not found",
    );
    for uri in [
        format!("/v1/sessions/{foreign_workspace_session}/threads/{thread_a}"),
        format!("/v1/sessions/{foreign_workspace_session}/threads/{thread_a}/events"),
    ] {
        let (status, body) = send(
            &other.router,
            "GET",
            &uri,
            Auth::ApiKey(&other.admin_key),
            None,
            &[],
        )
        .await;
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &body,
            "not_found_error",
            "resource not found",
        );
    }
    let (status, foreign_stream_body) = send(
        &other.router,
        "GET",
        &format!("/v1/sessions/{foreign_workspace_session}/threads/{thread_a}/stream?replay=1"),
        Auth::ApiKey(&other.admin_key),
        None,
        &[],
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &foreign_stream_body,
        "not_found_error",
        "resource not found",
    );

    // The legitimate sub-thread still archives.
    let (status, archived) = send(
        &harness.router,
        "POST",
        &format!("/v1/sessions/{session_a}/threads/{thread_a}/archive"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string(), "{archived}");
    // Session B's own thread is untouched by the rejected writes.
    let (status, untouched) = send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_b}/threads/{thread_b}"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{untouched}");
    assert!(untouched["archived_at"].is_null(), "{untouched}");
}
