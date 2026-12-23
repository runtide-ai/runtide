// SPDX-License-Identifier: Apache-2.0

//! Embedded `local-runner` loop: multi-turn tool execution, permission gates, HITL
//! confirmation, cancellation, durable replay, and compaction checkpoints.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};

use crate::StoredEvent;
use crate::driver::{CompactionTrigger, DriverCompaction, HarnessHost};
use crate::local_runner::confirmation::{ToolFamily, revalidate_confirmed_tool};
use crate::local_runner::{
    AgentRunner, ConfirmationDecision, ConfirmationHandler, InMemoryHost, RunOutcome,
    ToolConfirmationRequest, ToolExecutionResult, ToolExecutor, UsageKind,
};
use crate::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    TextDeltaEvent, TextEndEvent, TextStartEvent, ToolCallEvent,
};
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure, ToolCallOutput};

mod confirmations;
#[path = "local_runner/orphan_tools.rs"]
mod orphan_tools;

const THREAD: &str = "thread_local";

/// One scripted assistant reply for the local loop.
#[derive(Clone)]
enum Reply {
    /// Text-only assistant turn.
    Text(String),
    /// Assistant turn that calls one tool.
    Tool { name: String, input: Value },
    /// Terminal provider failure.
    Fail(ProviderFailure),
}

fn tool(name: &str, input: Value) -> Reply {
    Reply::Tool {
        name: name.to_owned(),
        input,
    }
}

fn text(body: &str) -> Reply {
    Reply::Text(body.to_owned())
}

struct ScriptedRoute {
    replies: Mutex<VecDeque<Reply>>,
    calls: AtomicUsize,
    requests: Mutex<Vec<Arc<ModelRequest>>>,
}

impl ScriptedRoute {
    fn new(replies: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Arc<ModelRequest>> {
        self.requests.lock().expect("requests lock").clone()
    }
}

fn exhausted() -> ProviderFailure {
    ProviderFailure {
        message: "scripted route has no remaining replies".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://local"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().expect("requests lock").push(request);
        let reply = self
            .replies
            .lock()
            .expect("replies lock")
            .pop_front()
            .ok_or_else(exhausted)?;
        let mut events = Vec::new();
        let mut tool_calls = false;
        match reply {
            Reply::Fail(failure) => return Err(failure),
            Reply::Text(body) => events.extend([
                ModelStreamEvent::TextStart(TextStartEvent {
                    id: "t0".to_owned(),
                    native: None,
                }),
                ModelStreamEvent::TextDelta(TextDeltaEvent {
                    id: "t0".to_owned(),
                    text: body,
                    native: None,
                }),
                ModelStreamEvent::TextEnd(TextEndEvent {
                    id: "t0".to_owned(),
                    text: None,
                    native: None,
                }),
            ]),
            Reply::Tool { name, input } => {
                tool_calls = true;
                events.push(ModelStreamEvent::ToolCall(ToolCallEvent {
                    id: "call_0".to_owned(),
                    name,
                    namespace: None,
                    input,
                    provider_executed: None,
                    native: None,
                }));
            }
        }
        events.push(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(if tool_calls {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            }),
            usage: Some(ModelUsage {
                input_tokens: Some(20),
                output_tokens: Some(5),
                cache_read_input_tokens: Some(0),
                cache_write_input_tokens: Some(0),
            }),
            message: None,
            native: None,
        }));
        Ok(ModelEventStream::new(stream::iter(
            events.into_iter().map(Ok),
        )))
    }
}

/// Executor that records every executed call name.
struct RecordingExecutor {
    calls: Mutex<Vec<String>>,
}

impl RecordingExecutor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("calls lock").clone()
    }
}

#[async_trait]
impl ToolExecutor for RecordingExecutor {
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult {
        self.calls
            .lock()
            .expect("calls lock")
            .push(call.name.clone());
        ToolExecutionResult::success(format!("{} executed", call.name))
    }
}

/// Confirmation handler that records requests and answers with a fixed decision.
struct RecordingConfirmation {
    requests: Mutex<Vec<ToolConfirmationRequest>>,
    decision: ConfirmationDecision,
}

impl RecordingConfirmation {
    fn new(decision: ConfirmationDecision) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            decision,
        })
    }

    fn requests(&self) -> Vec<ToolConfirmationRequest> {
        self.requests.lock().expect("requests lock").clone()
    }
}

#[async_trait]
impl ConfirmationHandler for RecordingConfirmation {
    async fn confirm(&self, request: &ToolConfirmationRequest) -> ConfirmationDecision {
        self.requests
            .lock()
            .expect("requests lock")
            .push(request.clone());
        self.decision.clone()
    }
}

fn snapshot_with(configs: Vec<Value>) -> Value {
    json!({
        "name": "local-agent",
        "model": "scripted-model",
        "system": "You are a local agent.",
        "tools": [{
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}},
            "configs": configs,
        }]
    })
}

fn count_type(events: &[StoredEvent], event_type: &str) -> usize {
    events
        .iter()
        .filter(|event| event.event_type == event_type)
        .count()
}

fn only(events: &[StoredEvent], event_type: &str) -> StoredEvent {
    events
        .iter()
        .find(|event| event.event_type == event_type)
        .unwrap_or_else(|| panic!("no {} event in {:?}", event_type, event_types(events)))
        .clone()
}

fn event_types(events: &[StoredEvent]) -> Vec<String> {
    events
        .iter()
        .map(|event| event.event_type.clone())
        .collect()
}

fn model_usage_entries(host: &InMemoryHost) -> Vec<UsageKind> {
    host.usage_ledger()
        .into_iter()
        .map(|entry| entry.kind)
        .collect()
}

#[tokio::test]
async fn multi_turn_run_executes_tools_then_completes() {
    let route = ScriptedRoute::new(vec![
        tool("read", json!({"file_path": "notes.txt"})),
        text("notes.txt read complete"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();

    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .run(snapshot_with(Vec::new()), THREAD, "Read notes.txt")
    .await
    .expect("run");

    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("notes.txt read complete".to_owned()),
        }
    );
    assert_eq!(route.calls(), 2);
    assert_eq!(executor.calls(), vec!["read".to_owned()]);

    let events = host.events();
    assert_eq!(count_type(&events, "user.message"), 1);
    assert_eq!(count_type(&events, "span.model_request_start"), 2);
    assert_eq!(count_type(&events, "span.model_request_end"), 2);
    assert_eq!(count_type(&events, "agent.tool_use"), 1);
    assert_eq!(count_type(&events, "agent.tool_result"), 1);
    assert_eq!(count_type(&events, "session.status_idle"), 1);

    let tool_use = only(&events, "agent.tool_use");
    assert_eq!(tool_use.data["name"], "read");
    assert_eq!(tool_use.data["evaluated_permission"], "allow");
    let result = only(&events, "agent.tool_result");
    assert_eq!(result.data["tool_use_id"], tool_use.id.as_str());
    assert_eq!(result.data["is_error"], false);
    assert_eq!(result.data["content"][0]["text"], "read executed");

    let message = only(&events, "agent.message");
    assert_eq!(
        message.data["content"][0]["text"],
        "notes.txt read complete"
    );
    assert_eq!(
        only(&events, "session.status_idle").data["stop_reason"]["type"],
        "end_turn"
    );
    assert_eq!(
        model_usage_entries(&host),
        vec![UsageKind::Model, UsageKind::Model]
    );
}

#[tokio::test]
async fn disabled_tool_is_denied_without_reaching_the_executor() {
    let route = ScriptedRoute::new(vec![
        tool("read", json!({"file_path": "notes.txt"})),
        text("read is unavailable"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();
    let snapshot = snapshot_with(vec![json!({"name": "read", "enabled": false})]);

    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .run(snapshot, THREAD, "Read notes.txt")
    .await
    .expect("run");

    assert!(
        matches!(outcome, RunOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        executor.calls(),
        Vec::<String>::new(),
        "denied tool must not execute"
    );
    assert_eq!(route.calls(), 2);

    let events = host.events();
    let tool_use = only(&events, "agent.tool_use");
    assert_eq!(tool_use.data["evaluated_permission"], "deny");
    let result = only(&events, "agent.tool_result");
    assert_eq!(result.data["tool_use_id"], tool_use.id.as_str());
    assert_eq!(result.data["is_error"], true);
    let denial = result.data["content"][0]["text"]
        .as_str()
        .expect("denial text")
        .to_owned();
    assert!(denial.contains("not enabled"), "{denial}");
}

#[tokio::test]
async fn cancellation_before_run_and_resume_interrupts_the_loop() {
    let executor = RecordingExecutor::new();

    // Fresh run.
    let route = ScriptedRoute::new(vec![tool("read", json!({"file_path": "a"}))]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let _preview = host.subscribe_previews();
    host.cancel_token().cancel();
    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .run(snapshot_with(Vec::new()), THREAD, "Read a")
    .await
    .expect("run");
    assert_eq!(outcome, RunOutcome::Interrupted);
    assert_eq!(route.calls(), 0, "cancelled run must not call the model");
    assert_eq!(executor.calls(), Vec::<String>::new());
    assert_eq!(event_types(&host.events()), vec!["user.message".to_owned()]);

    // Resume over a persisted log with output still pending.
    let route = ScriptedRoute::new(vec![tool("read", json!({"file_path": "a"})), text("done")]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let stopper = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .with_max_turns(1);
    let outcome = stopper
        .run(snapshot_with(Vec::new()), THREAD, "Read a")
        .await
        .expect("run");
    assert_eq!(outcome, RunOutcome::MaxTurnsExceeded);
    let persisted = host.events();

    let resumed_host = Arc::new(InMemoryHost::with_events(
        persisted,
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>,
    ));
    resumed_host.cancel_token().cancel();
    let outcome = AgentRunner::new(
        Arc::clone(&resumed_host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .resume(snapshot_with(Vec::new()), THREAD)
    .await
    .expect("resume");
    assert_eq!(outcome, RunOutcome::Interrupted);
}

#[tokio::test]
async fn failed_run_closes_the_event_state_machine_and_resume_continues() {
    let failure = ProviderFailure {
        message: "provider rejected the request".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    };
    let route = ScriptedRoute::new(vec![
        Reply::Fail(failure.clone()),
        text("recovered after failure"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();
    let runner = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    );
    let snapshot = snapshot_with(Vec::new());

    let outcome = runner
        .run(snapshot.clone(), THREAD, "Say something")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Failed {
            message: failure.message.clone(),
        }
    );
    let events = host.events();
    assert_eq!(
        event_types(&events),
        vec![
            "user.message".to_owned(),
            "session.status_running".to_owned(),
            "span.model_request_start".to_owned(),
            "span.model_request_end".to_owned(),
            "session.status_idle".to_owned(),
        ]
    );
    let start = only(&events, "span.model_request_start");
    let end = only(&events, "span.model_request_end");
    assert_eq!(end.data["is_error"], true);
    assert_eq!(end.data["model_request_start_id"], start.id.as_str());
    assert_eq!(end.data["model_usage"]["input_tokens"], 0);
    assert_eq!(
        only(&events, "session.status_idle").data["stop_reason"]["type"],
        "retries_exhausted"
    );

    let outcome = runner.resume(snapshot, THREAD).await.expect("resume");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("recovered after failure".to_owned()),
        }
    );
    let events = host.events();
    assert_eq!(
        event_types(&events),
        vec![
            "user.message".to_owned(),
            "session.status_running".to_owned(),
            "span.model_request_start".to_owned(),
            "span.model_request_end".to_owned(),
            "session.status_idle".to_owned(),
            "session.status_running".to_owned(),
            "span.model_request_start".to_owned(),
            "agent.message".to_owned(),
            "span.model_request_end".to_owned(),
            "session.status_idle".to_owned(),
        ]
    );
    let ends: Vec<&StoredEvent> = events
        .iter()
        .filter(|event| event.event_type == "span.model_request_end")
        .collect();
    assert_eq!(ends[0].data["is_error"], true);
    assert_eq!(ends[1].data["is_error"], false);
    let idles: Vec<&StoredEvent> = events
        .iter()
        .filter(|event| event.event_type == "session.status_idle")
        .collect();
    assert_eq!(idles[0].data["stop_reason"]["type"], "retries_exhausted");
    assert_eq!(idles[1].data["stop_reason"]["type"], "end_turn");
    assert_eq!(route.calls(), 2);
}

#[tokio::test]
async fn preview_frames_stream_during_a_normal_run() {
    let route = ScriptedRoute::new(vec![text("streamed answer")]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let mut previews = host.subscribe_previews();

    let outcome = AgentRunner::new(
        Arc::clone(&host),
        RecordingExecutor::new() as Arc<dyn ToolExecutor>,
    )
    .run(snapshot_with(Vec::new()), THREAD, "Say something")
    .await
    .expect("run");
    assert!(
        matches!(outcome, RunOutcome::Completed { .. }),
        "{outcome:?}"
    );

    let mut frames = Vec::new();
    while let Ok(frame) = previews.try_recv() {
        frames.push(frame.event);
    }
    assert!(
        frames.iter().any(|event| event == "event_start"),
        "expected at least one event_start frame, got {frames:?}"
    );
    assert!(
        frames.iter().any(|event| event == "event_delta"),
        "expected at least one event_delta frame, got {frames:?}"
    );
}

#[tokio::test]
async fn durable_replay_resumes_from_the_persisted_event_log() {
    let executor = RecordingExecutor::new();
    let first_route = ScriptedRoute::new(vec![tool("read", json!({"file_path": "notes.txt"}))]);
    let first_host = Arc::new(InMemoryHost::new(
        Arc::clone(&first_route) as Arc<dyn ModelProviderRoute>
    ));
    let snapshot = snapshot_with(Vec::new());

    let outcome = AgentRunner::new(
        Arc::clone(&first_host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .with_max_turns(1)
    .run(snapshot.clone(), THREAD, "Read notes.txt")
    .await
    .expect("first run");
    assert_eq!(outcome, RunOutcome::MaxTurnsExceeded);

    // The tool result was committed before the process "crashed".
    let persisted = first_host.events();
    assert_eq!(count_type(&persisted, "agent.tool_use"), 1);
    assert_eq!(count_type(&persisted, "agent.tool_result"), 1);
    assert_eq!(
        count_type(&persisted, "session.status_idle"),
        1,
        "a max-turn stop closes the idle state machine"
    );

    // A fresh host over the restored log finishes without repeating the tool call.
    let second_route = ScriptedRoute::new(vec![text("notes.txt read complete")]);
    let second_host = Arc::new(InMemoryHost::with_events(
        persisted.clone(),
        Arc::clone(&second_route) as Arc<dyn ModelProviderRoute>,
    ));
    let outcome = AgentRunner::new(
        Arc::clone(&second_host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .resume(snapshot, THREAD)
    .await
    .expect("resume");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("notes.txt read complete".to_owned()),
        }
    );
    assert_eq!(
        executor.calls(),
        vec!["read".to_owned()],
        "tool must not run twice"
    );
    assert_eq!(second_route.calls(), 1);

    let restored = second_host.events();
    assert!(restored.len() > persisted.len());
    let restored_ids: Vec<&str> = restored[..persisted.len()]
        .iter()
        .map(|event| event.id.as_str())
        .collect();
    let persisted_ids: Vec<&str> = persisted.iter().map(|event| event.id.as_str()).collect();
    assert_eq!(
        restored_ids, persisted_ids,
        "persisted prefix must stay intact"
    );
    assert_eq!(count_type(&restored, "agent.tool_result"), 1);
}

#[tokio::test]
async fn in_memory_host_persists_compaction_checkpoint_and_usage() {
    let route = ScriptedRoute::new(Vec::new());
    let host = InMemoryHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>);

    host.commit_compaction(DriverCompaction {
        summary: "## Goal\ncompact this thread".to_owned(),
        boundary_seq: 4,
        boundary_event_id: Some("evt_4".to_owned()),
        tokens_before: 7_200,
        trigger: CompactionTrigger::ContextOverflow,
        provider_id: "scripted".to_owned(),
        wire_model: "scripted-model".to_owned(),
        usage: ModelUsage {
            input_tokens: Some(7_000),
            output_tokens: Some(64),
            cache_read_input_tokens: Some(0),
            cache_write_input_tokens: Some(0),
        },
    })
    .await
    .expect("commit checkpoint");

    let events = host.events();
    let checkpoint = only(&events, "agent.thread_context_compacted");
    assert_eq!(checkpoint.data["type"], "agent.thread_context_compacted");
    assert_eq!(checkpoint.data["summary"], "## Goal\ncompact this thread");
    assert_eq!(checkpoint.data["boundary_seq"], 4);
    assert_eq!(checkpoint.data["boundary_event_id"], "evt_4");
    assert_eq!(checkpoint.data["tokens_before"], 7_200);
    assert_eq!(checkpoint.data["trigger"], "context_overflow");

    let ledger = host.usage_ledger();
    assert_eq!(ledger.len(), 1);
    assert_eq!(ledger[0].kind, UsageKind::Compaction);
    assert_eq!(ledger[0].provider_id, "scripted");
    assert_eq!(ledger[0].usage.input_tokens, Some(7_000));
    assert_eq!(route.calls(), 0);
}
