// SPDX-License-Identifier: Apache-2.0

//! Harness unit tests: runtime error mapping plus the interrupt hub and the
//! single-task dispatcher collaborators.

mod dispatcher;
mod history;
mod interrupt_hub;
mod mcp_cache;
mod mcp_exposure;
mod mcp_meta;
mod mcp_retry_gate;
mod mcp_runtime;
mod recovery_confirmations;
mod runtime_settings;
mod subagent;
mod thinking;
mod transitions;
mod web_runtime;

use super::HarnessError;
use ma_store::StoreError;

#[test]
fn store_errors_convert_to_harness_errors() {
    let error = HarnessError::from(StoreError::Conflict("conflict".to_owned()));
    match &error {
        HarnessError::Store(StoreError::Conflict(message)) => assert_eq!(message, "conflict"),
        other => panic!("unexpected error variant: {other:?}"),
    }
    assert_eq!(error.to_string(), "conflict");
}

#[test]
fn lease_lost_errors_preserve_display_message() {
    let error = HarnessError::LeaseLost {
        stage: "while streaming",
    };
    assert_eq!(error.to_string(), "harness lease lost while streaming");
}

#[test]
fn add_usage_accumulates_compaction_and_turn_usage() {
    let initial = serde_json::json!({
        "input_tokens": 10,
        "output_tokens": 5,
        "cache_read_input_tokens": 2,
    });
    let compaction = ma_harness::model::ModelUsage {
        input_tokens: Some(900),
        output_tokens: Some(42),
        cache_read_input_tokens: Some(100),
        cache_write_input_tokens: Some(50),
    };
    let after_compaction = super::support::add_usage(&initial, Some(&compaction));
    let turn = ma_harness::model::ModelUsage {
        input_tokens: Some(6),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(4),
        cache_write_input_tokens: Some(7),
    };
    let final_usage = super::support::add_usage(&after_compaction, Some(&turn));
    assert_eq!(final_usage["input_tokens"], 916);
    assert_eq!(final_usage["output_tokens"], 50);
    assert_eq!(final_usage["cache_read_input_tokens"], 106);
    assert_eq!(
        final_usage["cache_creation"]["ephemeral_5m_input_tokens"],
        57
    );
}

#[test]
fn model_usage_and_ledger_count_cache_tokens_once() {
    use ma_store::usage::{ModelRates, TokenUsage, compute_cost_micros};

    let usage = ma_harness::model::ModelUsage {
        input_tokens: Some(10),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(5),
        cache_write_input_tokens: Some(7),
    };
    let value = super::support::model_usage(Some(&usage));
    assert_eq!(value["input_tokens"], 10);
    assert_eq!(value["output_tokens"], 3);
    assert_eq!(value["cache_read_input_tokens"], 5);
    assert_eq!(value["cache_creation_input_tokens"], 7);

    let token_usage = TokenUsage::from_json(&value);
    assert_eq!(token_usage.input_tokens, 10);
    assert_eq!(token_usage.cache_read_input_tokens, 5);
    assert_eq!(token_usage.cache_creation_input_tokens, 7);
    assert_eq!(token_usage.total(), 25);
    let rates = ModelRates {
        input_micros_per_million: 1_000_000,
        output_micros_per_million: 2_000_000,
        cache_read_micros_per_million: 100_000,
        cache_creation_micros_per_million: 1_250_000,
    };
    assert_eq!(compute_cost_micros(token_usage, Some(rates)), 25);
}

#[tokio::test]
async fn media_file_resolution_degrades_unavailable_rows_and_blobs() {
    use ma_api::ids::{IdPrefix, new_id};
    use ma_store::blob::{BlobStore, LocalBlobStore};
    use sha2::Digest;

    let dir = std::env::temp_dir().join(format!(
        "runtide-host-media-{}",
        new_id(IdPrefix::Workspace)
    ));
    let blob = LocalBlobStore::new(&dir);
    let bytes = b"hello";
    let digest = hex::encode(sha2::Sha256::digest(bytes));
    blob.put("ws/ok", bytes::Bytes::from_static(bytes))
        .await
        .expect("put blob");
    let row = |id: &str, blob_key: &str, size_bytes: i64, sha256: &str, downloadable: bool| {
        ma_store::files::FileRow {
            id: id.to_owned(),
            workspace_id: "ws".to_owned(),
            filename: "image.png".to_owned(),
            mime_type: "image/png".to_owned(),
            size_bytes,
            sha256: sha256.to_owned(),
            blob_key: blob_key.to_owned(),
            downloadable,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
        }
    };

    let resolved =
        super::host::resolve_media_row(&blob, "file_ok", row("file_ok", "ws/ok", 5, &digest, true))
            .await
            .expect("resolved media");
    assert_eq!(resolved.media_type, "image/png");
    assert_eq!(resolved.data, ma_api::media::encode_base64(bytes));
    assert_eq!(resolved.size_bytes, 5);

    assert!(
        super::host::resolve_media_row(
            &blob,
            "file_hidden",
            row("file_hidden", "ws/ok", 5, &digest, false),
        )
        .await
        .is_none()
    );
    assert!(
        super::host::resolve_media_row(
            &blob,
            "file_size",
            row("file_size", "ws/ok", 6, &digest, true),
        )
        .await
        .is_none()
    );
    assert!(
        super::host::resolve_media_row(
            &blob,
            "file_sha",
            row("file_sha", "ws/ok", 5, &"0".repeat(64), true),
        )
        .await
        .is_none()
    );
    assert!(
        super::host::resolve_media_row(
            &blob,
            "file_blob_missing",
            row("file_blob_missing", "ws/missing", 5, &digest, true),
        )
        .await
        .is_none()
    );
    let oversized = i64::try_from(ma_harness::media::MAX_MEDIA_DOCUMENT_BYTES)
        .expect("document limit fits i64")
        + 1;
    assert!(
        super::host::resolve_media_row(
            &blob,
            "file_large",
            row("file_large", "ws/ok", oversized, &digest, true),
        )
        .await
        .is_none()
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn user_tool_result_materialization_preserves_rich_media_blocks() {
    let call = ma_store::harness::HarnessToolCallRow {
        tool_use_id: "sevt_call".to_owned(),
        workspace_id: "ws".to_owned(),
        session_id: "sesn_1".to_owned(),
        thread_id: "sthr_1".to_owned(),
        run_id: "hrun_1".to_owned(),
        family: "builtin".to_owned(),
        name: "bash".to_owned(),
        state: "dispatched".to_owned(),
        work_id: None,
        claim_generation: None,
        result_event_id: None,
        mcp_snapshot_sha256: None,
        child_thread_id: None,
        created_at: time::OffsetDateTime::UNIX_EPOCH,
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
    };
    let text_only = serde_json::json!([
        {"type": "text", "text": "first"},
        {"type": "text", "text": "second"}
    ]);
    let legacy = super::support::tool_result_event_from_content(
        &call,
        Some(&text_only),
        false,
        "2026-01-02T03:04:05.678Z",
    );
    assert_eq!(legacy.event_type, "agent.tool_result");
    assert_eq!(
        legacy.payload["content"],
        serde_json::json!([{"type": "text", "text": "first\nsecond"}])
    );

    let rich = serde_json::json!([
        {"type": "text", "text": "look"},
        {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}},
        {"type": "document", "source": {"type": "text", "data": "log", "media_type": "text/plain"}}
    ]);
    let materialized = super::support::tool_result_event_from_content(
        &call,
        Some(&rich),
        true,
        "2026-01-02T03:04:05.678Z",
    );
    assert_eq!(materialized.payload["content"], rich);
    assert_eq!(materialized.payload["is_error"], true);

    let mut mcp_call = call;
    mcp_call.family = "mcp".to_owned();
    let mcp_result = super::support::tool_result_event_from_content(
        &mcp_call,
        Some(&rich),
        false,
        "2026-01-02T03:04:05.678Z",
    );
    assert_eq!(mcp_result.event_type, "agent.mcp_tool_result");
    assert_eq!(mcp_result.payload["content"], rich);
}
