// SPDX-License-Identifier: Apache-2.0

//! DB-gated coverage for `ServerHarnessHost::commit_compaction`: checkpoint
//! event persistence, public wire stripping, the completed `context_compaction`
//! attempt row, and its `usage_ledger` entry.

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::StatusCode;
use ma_harness::driver::{
    AttemptStartOutcome, CompactionTrigger, DriverAttemptStart, DriverCompaction, DriverError,
    DriverStepInput, DriverStepOutcome, DriverStepOutput, HarnessCapabilities, HarnessDescriptor,
    HarnessDriver, HarnessHost, HarnessLane,
};
use ma_harness::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, FinishReason, ModelUsage as Usage,
    TextPart,
};
use ma_harness::provider::extract_model_output;
use ma_harness::registry::HarnessRegistry;
use ma_server::harness::HarnessRuntime;
use serde_json::{Value, json};

use super::common::{self, Auth, SetupOptions};
use super::{
    ScriptedResolver, ScriptedRoute, create_agent, create_environment, create_session, events, send,
};

/// Internal values handed to `HarnessHost::commit_compaction` by [`CompactingDriver`];
/// asserted against the stored checkpoint row, the public event projection, the
/// `harness_model_attempts` row, and the joined `usage_ledger` entry below.
const COMPACTION_SUMMARY: &str = "## Compacted context\nUser asked for a single echo turn.";
const COMPACTION_BOUNDARY_SEQ: i64 = 1;
const COMPACTION_BOUNDARY_EVENT_ID: &str = "evt_compaction_boundary";
const COMPACTION_TOKENS_BEFORE: i64 = 4_096;
const COMPACTION_INPUT_TOKENS: i64 = 900;
const COMPACTION_OUTPUT_TOKENS: i64 = 42;

struct CompactingDriver;

#[async_trait::async_trait]
impl HarnessDriver for CompactingDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: "compacting".to_owned(),
            version: 1,
            lane: HarnessLane::ServerLoop,
            description: "Driver that commits a context-compaction checkpoint before its turn"
                .to_owned(),
            capabilities: HarnessCapabilities::native_v1(),
        }
    }

    fn id(&self) -> &str {
        "compacting"
    }

    fn version(&self) -> i32 {
        1
    }

    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        host.commit_compaction(DriverCompaction {
            summary: COMPACTION_SUMMARY.to_owned(),
            boundary_seq: COMPACTION_BOUNDARY_SEQ,
            boundary_event_id: Some(COMPACTION_BOUNDARY_EVENT_ID.to_owned()),
            tokens_before: COMPACTION_TOKENS_BEFORE as u64,
            trigger: CompactionTrigger::Threshold,
            provider_id: "compact-provider".to_owned(),
            wire_model: "compact-v1".to_owned(),
            usage: Usage {
                input_tokens: Some(COMPACTION_INPUT_TOKENS as u64),
                output_tokens: Some(COMPACTION_OUTPUT_TOKENS as u64),
                ..Default::default()
            },
        })
        .await?;
        let attempt = match host
            .begin_attempt(DriverAttemptStart {
                provider_id: "compact-provider".to_owned(),
                wire_model: "compact-v1".to_owned(),
                system_prompt: String::new(),
                message_count: input.events.len(),
                tool_count: 0,
                tools_sha256: ma_harness::manifest::tools_sha256(&[]),
            })
            .await?
        {
            AttemptStartOutcome::Started(attempt) => attempt,
            AttemptStartOutcome::Interrupted => {
                return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
            }
        };
        let message = AssistantMessage::new(vec![AssistantContentPart::Text(TextPart::new(
            "post-compaction hello",
        ))]);
        let output = extract_model_output(
            message,
            Some(Usage {
                input_tokens: Some(6),
                output_tokens: Some(3),
                ..Default::default()
            }),
            FinishDetails::new(FinishReason::Stop),
        );
        Ok(DriverStepOutcome::Completed(Box::new(DriverStepOutput {
            attempt,
            output,
            thinking_event_id: None,
            thinking_blocks: Vec::new(),
            message_event_id: None,
            invalid_tool_inputs: HashMap::new(),
        })))
    }
}

#[tokio::test]
async fn pluggable_harness_commit_compaction_records_checkpoint_attempt_and_usage() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(CompactingDriver))
        .expect("register compacting driver");
    let registry = Arc::new(registry);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let admin_key = ctx.admin_key.clone();
    let workspace_id = ctx.workspace_id.clone();

    let agent_id = create_agent(&router, &admin_key).await;
    let (status, bound) = send(
        &router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{agent_id}/harness"),
        Auth::ApiKey(&admin_key),
        Some(json!({"harness_id": "compacting", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bound}");

    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(&ctx.store, &workspace_id, &session_id, vec![], None);
    let runtime = HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(route)),
        "compaction-owner".to_owned(),
        30,
        3,
        10,
    )
    .with_registry(registry);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    // Public projection: the checkpoint event exposes only the official
    // `type`/`id`/`processed_at` envelope; internal checkpoint fields stay server-side.
    let listing = events(&router, &admin_key, &session_id).await;
    let checkpoint = listing
        .iter()
        .find(|event| event["type"] == "agent.thread_context_compacted")
        .expect("public checkpoint event");
    let checkpoint_event_id = checkpoint["id"]
        .as_str()
        .expect("checkpoint event id")
        .to_owned();
    assert!(
        checkpoint["processed_at"]
            .as_str()
            .is_some_and(|stamp| !stamp.is_empty()),
        "{checkpoint}"
    );
    let leaked: Vec<&str> = checkpoint
        .as_object()
        .expect("checkpoint object")
        .keys()
        .filter(|key| !["type", "id", "processed_at"].contains(&key.as_str()))
        .map(String::as_str)
        .collect();
    assert!(
        leaked.is_empty(),
        "public checkpoint leaked internal fields {leaked:?}: {checkpoint}"
    );

    // Stored row: the internal checkpoint payload is persisted unchanged.
    let stored_raw: String = sqlx::query_scalar(
        "SELECT data::text FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 \
           AND type = 'agent.thread_context_compacted'",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(ctx.store.pool())
    .await
    .expect("stored checkpoint row");
    let stored: Value = serde_json::from_str(&stored_raw).expect("stored checkpoint payload");
    assert_eq!(stored["type"], "agent.thread_context_compacted");
    assert_eq!(stored["id"], checkpoint_event_id.as_str());
    assert_eq!(stored["summary"], COMPACTION_SUMMARY);
    assert_eq!(stored["boundary_seq"], COMPACTION_BOUNDARY_SEQ);
    assert_eq!(stored["boundary_event_id"], COMPACTION_BOUNDARY_EVENT_ID);
    assert_eq!(stored["tokens_before"], COMPACTION_TOKENS_BEFORE);
    assert_eq!(stored["trigger"], "threshold");

    // Terminal attempt row: `state='completed'`, manifest kind `context_compaction`,
    // `start_event_id` = checkpoint event id, joined with its `usage_ledger` entry
    // keyed by the attempt id carrying the compaction model-call usage.
    let (
        attempt_state,
        start_event_id,
        manifest_kind,
        manifest_trigger,
        ledger_provider,
        ledger_model,
        ledger_input_tokens,
        ledger_output_tokens,
    ) = sqlx::query_as::<_, (String, String, String, String, String, String, i64, i64)>(
        "SELECT a.state, a.start_event_id, a.request_manifest->>'kind', \
                a.request_manifest->>'trigger', l.provider_id, l.model, \
                l.input_tokens, l.output_tokens \
         FROM harness_model_attempts a \
         JOIN usage_ledger l ON l.attempt_id = a.id \
         WHERE a.workspace_id = $1 AND a.session_id = $2 \
           AND a.request_manifest->>'kind' = 'context_compaction'",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(ctx.store.pool())
    .await
    .expect("completed context_compaction attempt joined with its usage_ledger entry");
    assert_eq!(attempt_state, "completed");
    assert_eq!(start_event_id, checkpoint_event_id);
    assert_eq!(manifest_kind, "context_compaction");
    assert_eq!(manifest_trigger, "threshold");
    assert_eq!(ledger_provider, "compact-provider");
    assert_eq!(ledger_model, "compact-v1");
    assert_eq!(ledger_input_tokens, COMPACTION_INPUT_TOKENS);
    assert_eq!(ledger_output_tokens, COMPACTION_OUTPUT_TOKENS);

    // Session cumulative usage includes both the compaction call and the
    // follow-up conversation turn without clobbering the mid-step update.
    let (status, session_view) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session_view}");
    assert_eq!(
        session_view["usage"]["input_tokens"],
        COMPACTION_INPUT_TOKENS + 6,
        "{session_view}"
    );
    assert_eq!(
        session_view["usage"]["output_tokens"],
        COMPACTION_OUTPUT_TOKENS + 3,
        "{session_view}"
    );
}
