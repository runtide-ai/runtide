// SPDX-License-Identifier: Apache-2.0

//! Minimal dream executor behavior: completion, bounded inputs, errors, and budget.

use ma_api::resources::MAX_MEMORY_CONTENT_BYTES;
use ma_harness::model::{Message, UserContentPart};
use ma_harness::provider::ModelRequest;
use ma_store::usage::WorkspaceLimitsUpdate;

use super::dream_executor_support::*;
use super::*;

fn request_prompt(request: &ModelRequest) -> String {
    match request.messages.first() {
        Some(Message::User(user)) => user
            .content
            .iter()
            .filter_map(|part| match part {
                UserContentPart::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
        other => panic!("unexpected dream request message {other:?}"),
    }
}

#[tokio::test]
async fn dream_executor_completes_with_memory_output_usage_and_audit() {
    let server = setup().await;
    let memory_store_id = seed_memory_store(&server, "dream-source").await;
    add_memory(&server, &memory_store_id, "/notes.md", "Remember the milk").await;
    let dream_id = create_dream(
        &server,
        json!([{"type": "memory_store", "memory_store_id": memory_store_id}]),
        json!({"id": "claude-sonnet-4-6", "speed": "fast"}),
        Some("consolidate notes"),
    )
    .await;
    let provider = MockProvider::scripted(successful_events("# Consolidated\n\nNotes"));
    let executor = dream_executor(&server, &provider, dream_settings(2));
    let before_stores = memory_store_count(&server, &server.workspace_id).await;

    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("dream tick");
    assert_eq!(summary.claimed, 1, "{summary:?}");
    assert_eq!(summary.completed, 1, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    assert_eq!(summary.abandoned, 0, "{summary:?}");
    assert_eq!(summary.errors, 0, "{summary:?}");

    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "completed", "{dream}");
    assert!(dream["ended_at"].is_string(), "{dream}");
    assert!(dream["error"].is_null(), "{dream}");
    assert!(dream["session_id"].is_null(), "{dream}");
    assert_eq!(
        dream["usage"],
        json!({
            "input_tokens": 12,
            "output_tokens": 5,
            "cache_read_input_tokens": 2,
            "cache_creation_input_tokens": 1
        }),
        "{dream}"
    );
    let outputs = dream["outputs"].as_array().expect("outputs");
    assert_eq!(outputs.len(), 1, "{dream}");
    assert_eq!(outputs[0]["type"], "memory_store", "{dream}");
    let output_store_id = outputs[0]["memory_store_id"]
        .as_str()
        .expect("output memory store id")
        .to_owned();
    assert_eq!(
        memory_store_count(&server, &server.workspace_id).await,
        before_stores + 1
    );

    let (status, output_store) = srv_send(
        &server,
        "GET",
        &format!("/v1/memory_stores/{output_store_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{output_store}");
    assert_eq!(output_store["name"], format!("Dream {dream_id}"));
    assert_eq!(
        output_store["description"],
        format!("Consolidated output of dream {dream_id}")
    );
    assert_eq!(output_store["metadata"], json!({"dream_id": dream_id}));
    let (status, memories) = srv_send(
        &server,
        "GET",
        &format!("/v1/memory_stores/{output_store_id}/memories?view=full"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memories}");
    let memories = memories["data"].as_array().expect("memories");
    assert_eq!(memories.len(), 1, "{memories:?}");
    assert_eq!(memories[0]["path"], "/dream.md");
    assert_eq!(memories[0]["content"], "# Consolidated\n\nNotes");
    let memory_id = memories[0]["id"].as_str().expect("memory id").to_owned();
    let (status, versions) = srv_send(
        &server,
        "GET",
        &format!("/v1/memory_stores/{output_store_id}/memory_versions?view=full"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    let versions = versions["data"].as_array().expect("versions");
    assert_eq!(versions.len(), 1, "{versions:?}");
    assert_eq!(versions[0]["operation"], "created");
    assert_eq!(versions[0]["path"], "/dream.md");
    assert_eq!(versions[0]["content"], "# Consolidated\n\nNotes");

    assert_eq!(provider.calls(), 1);
    assert_eq!(provider.resolutions(), 1);
    let requests = provider.requests();
    let request = requests.first().expect("request");
    assert!(request.system.contains("untrusted data"), "{request:?}");
    assert!(request.tools.is_empty());
    assert_eq!(request.max_tokens, Some(4096));
    assert!(request.session_id.is_none());
    let prompt = request_prompt(request);
    assert!(prompt.contains("consolidate notes"), "{prompt}");
    assert!(prompt.contains("Remember the milk"), "{prompt}");
    assert!(prompt.contains("/notes.md"), "{prompt}");

    let ledger = ledger_rows(&server, &server.workspace_id).await;
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(ledger[0].0, "sys:v1/dreams");
    assert_eq!(ledger[0].1, format!("dream_{dream_id}_1"));
    assert_eq!(ledger[0].2, "anthropic");
    assert_eq!(ledger[0].3, "test-dream-model");
    assert_eq!(ledger[0].4, 12);
    assert_eq!(ledger[0].5, 5);
    assert_eq!(ledger[0].6, 2);
    assert_eq!(ledger[0].7, 1);

    assert_eq!(
        audit_count(
            &server,
            &server.workspace_id,
            "dream.complete",
            Some(&dream_id)
        )
        .await,
        1
    );
    assert_eq!(
        audit_actor(
            &server,
            &server.workspace_id,
            "dream.complete",
            Some(&dream_id)
        )
        .await,
        Some("system:dream_executor".to_owned())
    );
    assert_eq!(
        audit_actor(
            &server,
            &server.workspace_id,
            "memory_store.create",
            Some(&output_store_id)
        )
        .await,
        Some("system:dream_executor".to_owned())
    );
    assert_eq!(
        audit_actor(
            &server,
            &server.workspace_id,
            "memory.create",
            Some(&memory_id)
        )
        .await,
        Some("system:dream_executor".to_owned())
    );
    let state = dream_state(&server, &server.workspace_id, &dream_id).await;
    assert_eq!(state.status, "completed");
    assert!(state.started_at.is_some());
    assert!(state.lease_owner.is_none());
    assert!(state.lease_expires_at.is_none());
    assert_eq!(state.claim_generation, 1);
    assert_eq!(state.attempt_count, 1);
}

#[tokio::test]
async fn dream_executor_reads_bounded_memory_and_session_inputs() {
    let server = setup().await;
    let oversize_store = seed_memory_store(&server, "oversize-source").await;
    add_memory(
        &server,
        &oversize_store,
        "/oversize.md",
        &format!("START_MARKER{}END_UNIQUE", "a".repeat(5000)),
    )
    .await;
    let _first_dream = create_dream(
        &server,
        json!([{"type": "memory_store", "memory_store_id": oversize_store}]),
        json!("dream-model"),
        None,
    )
    .await;
    let provider = MockProvider::scripted(successful_events("first result"));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("first tick");
    assert_eq!(summary.completed, 1, "{summary:?}");
    let prompt = request_prompt(provider.requests().first().expect("request"));
    assert!(prompt.contains("START_MARKER"), "{prompt}");
    assert!(prompt.contains("[truncated]"), "{prompt}");
    assert!(!prompt.contains("END_UNIQUE"), "item should be truncated");
    assert!(prompt.chars().count() < 6_000, "prompt was not bounded");

    let session_id = seed_session(&server).await;
    add_user_message(&server, &session_id, "SESSION_CONTENT_MARKER").await;
    let source_store = seed_memory_store(&server, "bounded-source").await;
    for index in 0..14 {
        add_memory(
            &server,
            &source_store,
            &format!("/m{index:02}.md"),
            &format!("{}TAILUNIQUE", "z".repeat(3900)),
        )
        .await;
    }
    let _second_dream = create_dream(
        &server,
        json!([
            {"type": "sessions", "session_ids": [session_id]},
            {"type": "memory_store", "memory_store_id": source_store}
        ]),
        json!("dream-model"),
        None,
    )
    .await;
    let provider = MockProvider::scripted(successful_events("second result"));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("second tick");
    assert_eq!(summary.completed, 1, "{summary:?}");
    let prompt = request_prompt(provider.requests().first().expect("request"));
    assert!(prompt.contains("## session"), "{prompt}");
    assert!(prompt.contains("user.message"), "{prompt}");
    assert!(prompt.contains("SESSION_CONTENT_MARKER"), "{prompt}");
    assert!(prompt.contains("## memory_store"), "{prompt}");
    assert!(prompt.contains("[input truncated]"), "{prompt}");
    assert!(
        prompt.chars().count() <= 51_000,
        "prompt exceeds input budget"
    );
    let tail_count = prompt.matches("TAILUNIQUE").count();
    assert!(tail_count > 0 && tail_count < 14, "tail count {tail_count}");
}

#[tokio::test]
async fn dream_executor_fails_missing_or_archived_inputs() {
    let server = setup().await;
    let provider = MockProvider::scripted(successful_events("unused"));
    let executor = dream_executor(&server, &provider, dream_settings(2));

    // Memory store deleted after dream creation.
    let deleted_store = seed_memory_store(&server, "deleted-source").await;
    let missing_dream = create_dream(
        &server,
        json!([{"type": "memory_store", "memory_store_id": deleted_store}]),
        json!("dream-model"),
        None,
    )
    .await;
    let (status, body) = srv_send(
        &server,
        "DELETE",
        &format!("/v1/memory_stores/{deleted_store}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("missing memory tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    let dream = fetch_dream(&server, &missing_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_input_missing", "{dream}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(dream["usage"], zero_usage());
    common::assert_no_secret_leak(&dream, &[]);

    // Memory store archived after dream creation.
    let archived_store = seed_memory_store(&server, "archived-source").await;
    let archived_dream = create_dream(
        &server,
        json!([{"type": "memory_store", "memory_store_id": archived_store}]),
        json!("dream-model"),
        None,
    )
    .await;
    let (status, body) = srv_send(
        &server,
        "POST",
        &format!("/v1/memory_stores/{archived_store}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("archived memory tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    let dream = fetch_dream(&server, &archived_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_input_archived", "{dream}");
    assert_eq!(dream["outputs"], json!([]));

    // Session deleted after dream creation.
    let deleted_session = seed_session(&server).await;
    let missing_session_dream = create_dream(
        &server,
        json!([{"type": "sessions", "session_ids": [deleted_session]}]),
        json!("dream-model"),
        None,
    )
    .await;
    let access = support::access::SharedAccessFixture::new(&server.workspace_id, "test");
    server
        .store
        .authorized_delete_session(&access.as_access(), &deleted_session)
        .await
        .expect("delete session");
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("missing session tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    let dream = fetch_dream(&server, &missing_session_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_input_missing", "{dream}");

    // Session archived after dream creation.
    let archived_session = seed_session(&server).await;
    let archived_session_dream = create_dream(
        &server,
        json!([{"type": "sessions", "session_ids": [archived_session]}]),
        json!("dream-model"),
        None,
    )
    .await;
    let (status, body) = srv_send(
        &server,
        "POST",
        &format!("/v1/sessions/{archived_session}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("archived session tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    let dream = fetch_dream(&server, &archived_session_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_input_archived", "{dream}");
    assert_eq!(provider.calls(), 0);
    assert_eq!(
        audit_actor(
            &server,
            &server.workspace_id,
            "dream.fail",
            Some(&archived_session_dream)
        )
        .await,
        Some("system:dream_executor".to_owned())
    );
}

#[tokio::test]
async fn dream_executor_fails_empty_and_oversized_outputs() {
    let server = setup().await;
    let empty_dream = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let provider = MockProvider::scripted(successful_events(" \n\t "));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("empty output tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    let dream = fetch_dream(&server, &empty_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_output_empty", "{dream}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(dream["usage"]["input_tokens"], 12, "{dream}");
    assert_eq!(memory_store_count(&server, &server.workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &server.workspace_id).await, 1);

    let oversize_dream = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let text = "a".repeat(MAX_MEMORY_CONTENT_BYTES + 1);
    let provider = MockProvider::scripted(successful_events(&text));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("oversize output tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    let dream = fetch_dream(&server, &oversize_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_output_too_large", "{dream}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(memory_store_count(&server, &server.workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &server.workspace_id).await, 2);
    assert_eq!(
        audit_actor(
            &server,
            &server.workspace_id,
            "dream.fail",
            Some(&oversize_dream)
        )
        .await,
        Some("system:dream_executor".to_owned())
    );
}

#[tokio::test]
async fn dream_executor_fails_output_truncated_by_output_limit() {
    let server = setup().await;
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let provider = MockProvider::scripted(events_with_finish(
        "partial consolidated document",
        ma_harness::model::FinishReason::Length,
    ));
    let executor = dream_executor(&server, &provider, dream_settings(2));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("truncated output tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(provider.calls(), 1, "truncated output must not be retried");
    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_output_incomplete", "{dream}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(dream["usage"]["input_tokens"], 12, "{dream}");
    assert_eq!(memory_store_count(&server, &server.workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &server.workspace_id).await, 1);
}

#[tokio::test]
async fn dream_executor_fails_provider_retries_and_unresolved_model() {
    let server = setup().await;
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let raw_message = format!("upstream error\n{}", "x".repeat(700));
    let provider = MockProvider::failure(provider_failure(&raw_message));
    let executor = dream_executor(&server, &provider, dream_settings(2));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("provider failure tick");
    assert_eq!(summary.claimed, 1, "{summary:?}");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(provider.calls(), 2);
    assert_eq!(provider.resolutions(), 1);
    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_model_error", "{dream}");
    let message = dream["error"]["message"]
        .as_str()
        .expect("error message")
        .to_owned();
    assert!(message.contains("dream model request failed"), "{message}");
    assert!(message.contains("upstream error"), "{message}");
    assert!(!message.contains('\n'), "{message}");
    assert!(message.chars().count() <= 512, "{message}");
    assert!(message.ends_with("..."), "{message}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(dream["usage"], zero_usage());
    assert_eq!(memory_store_count(&server, &server.workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &server.workspace_id).await, 0);

    let unresolved_dream = create_dream(&server, json!([]), json!("missing-model"), None).await;
    let provider = MockProvider::unresolved(provider_failure("model is not configured"));
    let executor = dream_executor(&server, &provider, dream_settings(2));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("unresolved model tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(provider.calls(), 0);
    assert_eq!(provider.resolutions(), 1);
    let dream = fetch_dream(&server, &unresolved_dream).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_model_error", "{dream}");
    let message = dream["error"]["message"].as_str().expect("message");
    assert!(message.contains("model is not configured"), "{message}");
}

#[tokio::test]
async fn dream_executor_checks_workspace_budget_before_model_call() {
    let server = setup().await;
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    server
        .store
        .set_workspace_limits(
            &server.workspace_id,
            WorkspaceLimitsUpdate {
                monthly_token_budget: Some(0),
                ..WorkspaceLimitsUpdate::default()
            },
            "test",
        )
        .await
        .expect("set limits");
    let provider = MockProvider::scripted(successful_events("should not run"));
    let executor = dream_executor(&server, &provider, dream_settings(2));
    let summary = executor
        .run_workspace_tick(&server.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("budget tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(provider.calls(), 0);
    assert_eq!(provider.resolutions(), 0);
    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_budget_exceeded", "{dream}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(dream["usage"], zero_usage());
    assert_eq!(memory_store_count(&server, &server.workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &server.workspace_id).await, 0);
}
