// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use ma_harness::EventDraft;
use ma_harness::events;
use ma_harness::policy::{EvaluatedPermission, McpToolBinding, ToolCatalog};
use ma_harness::provider::{ModelOutput, ToolCallOutput};
use ma_store::harness::{
    HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessSessionUpdate,
    HarnessToolCallWrite,
};
use ma_store::sessions::{NewSessionEvent, SessionRow};
use serde_json::{Value, json};

use super::support::{
    add_usage, apply_event_id, completed_call, mcp_text_content, model_usage, new_event,
    requires_action_reason, snapshot_sha256,
};
use super::{ENVIRONMENT_UNAVAILABLE, HarnessError, HarnessRuntime};

impl HarnessRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn commit_model_output(
        &self,
        lease: &HarnessLease,
        session: &SessionRow,
        tools: &ToolCatalog,
        route: &(&str, &str),
        start_id: &str,
        attempt_id: &str,
        manifest: &Value,
        output: ModelOutput,
        thinking_event_id: Option<String>,
        message_event_id: Option<String>,
        invalid_tool_inputs: &HashMap<String, String>,
    ) -> Result<bool, HarnessError> {
        let commit = ModelOutputCommit {
            lease,
            session,
            tools,
            provider_id: route.0,
            wire_model: route.1,
            start_id,
            attempt_id,
            manifest,
            output,
            thinking_event_id,
            message_event_id,
            invalid_tool_inputs,
        };
        Box::pin(self.commit_output(&commit)).await
    }

    async fn commit_output(&self, commit: &ModelOutputCommit<'_>) -> Result<bool, HarnessError> {
        let ts = events::now_timestamp();
        let mut evs = output_events(
            &commit.output,
            commit.thinking_event_id.as_deref(),
            commit.message_event_id.as_deref(),
            &ts,
        );
        let mut state = collect_tool_calls(commit, &mut evs, &ts);
        self.dispatch_allowed_builtin_calls(commit, &mut evs, &mut state, &ts)
            .await?;
        let has_dispatched_builtin = state
            .writes
            .iter()
            .any(|call| call.family == "builtin" && call.state == "dispatched");
        if !state.allow_mcp.is_empty() {
            let future = self.commit_mcp_output(commit, evs, state, has_dispatched_builtin, &ts);
            return Box::pin(future).await;
        }
        Box::pin(self.commit_terminal_output(commit, evs, state, has_dispatched_builtin, &ts)).await
    }

    async fn dispatch_allowed_builtin_calls(
        &self,
        commit: &ModelOutputCommit<'_>,
        evs: &mut Vec<NewSessionEvent>,
        state: &mut ToolCallState,
        ts: &str,
    ) -> Result<(), HarnessError> {
        if state.allow_builtin.is_empty() {
            return Ok(());
        }
        let work = self
            .store
            .ensure_harness_work(
                &commit.lease.workspace_id,
                &commit.lease.session_id,
                &commit.session.environment_id,
            )
            .await?;
        for pending in std::mem::take(&mut state.allow_builtin) {
            evs.push(new_event(pending.draft));
            if let Some(work) = &work {
                state.writes.push(HarnessToolCallWrite {
                    tool_use_id: pending.id,
                    family: "builtin".to_owned(),
                    name: pending.name,
                    state: "dispatched".to_owned(),
                    work_id: Some(work.id.clone()),
                    claim_generation: Some(work.claim_generation),
                    result_event_id: None,
                    mcp_snapshot_sha256: None,
                });
            } else {
                let result =
                    events::agent_tool_result(&pending.id, ENVIRONMENT_UNAVAILABLE, true, ts);
                let result_id = result.id.clone();
                evs.push(new_event(result));
                state.writes.push(completed_call(
                    &pending.id,
                    "builtin",
                    &pending.name,
                    result_id,
                ));
            }
        }
        Ok(())
    }

    async fn commit_mcp_output(
        &self,
        commit: &ModelOutputCommit<'_>,
        mut evs: Vec<NewSessionEvent>,
        state: ToolCallState,
        has_dispatched_builtin: bool,
        ts: &str,
    ) -> Result<bool, HarnessError> {
        let ToolCallState {
            writes,
            blocking_ids,
            has_pending_confirmation,
            has_custom,
            allow_mcp,
            ..
        } = state;
        let usage_value = model_usage(commit.output.usage.as_ref());
        let end = events::model_request_end(commit.start_id, false, &usage_value, ts);
        evs.push(new_event(end));
        let attempt = completed_attempt(commit, usage_value);
        let session_update = Some(HarnessSessionUpdate {
            status: None,
            stop_reason: None,
            usage: Some(add_usage(
                &commit.session.usage,
                commit.output.usage.as_ref(),
            )),
        });
        self.commit(
            commit.lease,
            HarnessCommit {
                events: evs,
                session: session_update,
                run: HarnessRunUpdate {
                    state: Some("running".to_owned()),
                    release_lease: false,
                    ..Default::default()
                },
                attempts: vec![attempt],
                tool_calls: writes,
            },
        )
        .await?;
        for call in allow_mcp {
            let outcome = Box::pin(self.execute_mcp_call_fenced(
                commit.lease,
                commit.session,
                &call.server_name,
                &call.tool_name,
                call.input,
            ))
            .await?;
            let Some((content, is_error)) = outcome else {
                self.cancel_after_interrupt(commit.lease, commit.session)
                    .await?;
                return Ok(false);
            };
            let result = events::agent_mcp_tool_result(
                &call.id,
                &content,
                is_error,
                &events::now_timestamp(),
            );
            let result_id = result.id.clone();
            self.commit(
                commit.lease,
                HarnessCommit {
                    events: vec![new_event(result)],
                    tool_calls: vec![completed_call(
                        &call.id,
                        "mcp",
                        &call.composed_name,
                        result_id,
                    )],
                    ..Default::default()
                },
            )
            .await?;
        }
        if !blocking_ids.is_empty() {
            let reason = requires_action_reason(&blocking_ids);
            let run_state = waiting_run_state(has_pending_confirmation, has_custom);
            self.commit(
                commit.lease,
                HarnessCommit {
                    events: vec![new_event(events::status_idle(reason.clone(), ts))],
                    session: Some(HarnessSessionUpdate {
                        status: Some("idle".to_owned()),
                        stop_reason: Some(reason),
                        usage: None,
                    }),
                    run: HarnessRunUpdate {
                        state: Some(run_state.to_owned()),
                        release_lease: true,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await?;
            return Ok(false);
        }
        if has_dispatched_builtin {
            self.commit(
                commit.lease,
                HarnessCommit {
                    run: HarnessRunUpdate {
                        state: Some("waiting_worker".to_owned()),
                        release_lease: true,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await?;
            return Ok(false);
        }
        Ok(true)
    }

    async fn commit_terminal_output(
        &self,
        commit: &ModelOutputCommit<'_>,
        mut evs: Vec<NewSessionEvent>,
        state: ToolCallState,
        has_dispatched_builtin: bool,
        ts: &str,
    ) -> Result<bool, HarnessError> {
        let ToolCallState {
            writes: call_writes,
            blocking_ids,
            has_pending_confirmation,
            has_custom,
            ..
        } = state;
        let mut run_state = "completed";
        let mut release = true;
        let mut should_continue = false;
        let mut session_update = Some(HarnessSessionUpdate {
            status: Some("idle".to_owned()),
            stop_reason: Some(events::stop_reason("end_turn")),
            usage: None,
        });
        if !blocking_ids.is_empty() {
            let reason = requires_action_reason(&blocking_ids);
            evs.push(new_event(events::status_idle(reason.clone(), ts)));
            session_update = Some(HarnessSessionUpdate {
                status: Some("idle".to_owned()),
                stop_reason: Some(reason),
                usage: None,
            });
            run_state = waiting_run_state(has_pending_confirmation, has_custom);
            release = true;
        } else if has_dispatched_builtin {
            // Auto-allowed built-in calls were dispatched; keep the session running.
            session_update = None;
            run_state = "waiting_worker";
            release = true;
        } else if !call_writes.is_empty() {
            // All auto-allowed calls were settled immediately; continue the model loop.
            session_update = None;
            run_state = "running";
            release = false;
            should_continue = true;
        } else {
            evs.push(new_event(events::status_idle(
                events::stop_reason("end_turn"),
                ts,
            )));
        }
        let usage_value = model_usage(commit.output.usage.as_ref());
        insert_model_request_end(&mut evs, commit.start_id, &usage_value, ts);
        let attempt = completed_attempt(commit, usage_value);
        let session_update = session_update.map(|mut update| {
            update.usage = Some(add_usage(
                &commit.session.usage,
                commit.output.usage.as_ref(),
            ));
            update
        });
        let session_update = session_update.or_else(|| {
            Some(HarnessSessionUpdate {
                status: None,
                stop_reason: None,
                usage: Some(add_usage(
                    &commit.session.usage,
                    commit.output.usage.as_ref(),
                )),
            })
        });
        self.commit(
            commit.lease,
            HarnessCommit {
                events: evs,
                session: session_update,
                run: HarnessRunUpdate {
                    state: Some(run_state.to_owned()),
                    release_lease: release,
                    ..Default::default()
                },
                attempts: vec![attempt],
                tool_calls: call_writes,
            },
        )
        .await?;
        Ok(should_continue)
    }
}

struct ModelOutputCommit<'a> {
    lease: &'a HarnessLease,
    session: &'a SessionRow,
    tools: &'a ToolCatalog,
    provider_id: &'a str,
    wire_model: &'a str,
    start_id: &'a str,
    attempt_id: &'a str,
    manifest: &'a Value,
    output: ModelOutput,
    thinking_event_id: Option<String>,
    message_event_id: Option<String>,
    invalid_tool_inputs: &'a HashMap<String, String>,
}

struct PendingBuiltinCall {
    id: String,
    name: String,
    draft: EventDraft,
}

struct PendingMcpCall {
    id: String,
    composed_name: String,
    server_name: String,
    tool_name: String,
    input: Value,
}

#[derive(Default)]
struct ToolCallState {
    writes: Vec<HarnessToolCallWrite>,
    blocking_ids: Vec<String>,
    has_pending_confirmation: bool,
    has_custom: bool,
    allow_builtin: Vec<PendingBuiltinCall>,
    allow_mcp: Vec<PendingMcpCall>,
}

struct ToolCallCollector<'a> {
    context: &'a ToolCatalog,
    session: &'a SessionRow,
    invalid_tool_inputs: &'a HashMap<String, String>,
    ts: &'a str,
    state: ToolCallState,
}

impl ToolCallCollector<'_> {
    fn collect_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let mcp_binding = self.context.mcp_binding(&tool_call.name).cloned();
        let invalid_tool_inputs = self.invalid_tool_inputs;
        if let Some(error) = invalid_tool_inputs.get(&tool_call.raw_id) {
            self.record_invalid_tool_input(tool_call, mcp_binding.as_ref(), error, evs);
        } else if let Some(binding) = mcp_binding {
            self.record_mcp_call(tool_call, &binding, evs);
        } else if self.context.is_custom(&tool_call.name) {
            self.record_custom_call(tool_call, evs);
        } else {
            self.record_builtin_call(tool_call, evs);
        }
    }

    fn record_invalid_tool_input(
        &mut self,
        tool_call: &ToolCallOutput,
        mcp_binding: Option<&McpToolBinding>,
        error: &str,
        evs: &mut Vec<NewSessionEvent>,
    ) {
        let is_custom = self.context.is_custom(&tool_call.name);
        let family = if mcp_binding.is_some() {
            "mcp"
        } else if is_custom {
            "custom"
        } else {
            "builtin"
        };
        let draft = if let Some(binding) = mcp_binding {
            events::agent_mcp_tool_use(
                &binding.tool_name,
                &binding.server_name,
                &tool_call.input,
                Some("deny"),
                self.ts,
            )
        } else if is_custom {
            events::agent_custom_tool_use(&tool_call.name, &tool_call.input, self.ts)
        } else {
            events::agent_tool_use(&tool_call.name, &tool_call.input, Some("deny"), self.ts)
        };
        let id = draft.id.clone();
        evs.push(new_event(draft));
        let result = if family == "mcp" {
            events::agent_mcp_tool_result(&id, &mcp_text_content(error), true, self.ts)
        } else {
            events::agent_tool_result(&id, error, true, self.ts)
        };
        let result_id = result.id.clone();
        evs.push(new_event(result));
        self.state
            .writes
            .push(completed_call(&id, family, &tool_call.name, result_id));
    }

    fn record_mcp_call(
        &mut self,
        tool_call: &ToolCallOutput,
        binding: &McpToolBinding,
        evs: &mut Vec<NewSessionEvent>,
    ) {
        let permission = self.context.permission(&tool_call.name);
        let draft = events::agent_mcp_tool_use(
            &binding.tool_name,
            &binding.server_name,
            &tool_call.input,
            Some(permission.as_str()),
            self.ts,
        );
        let id = draft.id.clone();
        match permission {
            EvaluatedPermission::Ask => {
                evs.push(new_event(draft));
                self.state.writes.push(open_call(
                    &id,
                    "mcp",
                    &tool_call.name,
                    "pending_confirmation",
                    Some(snapshot_sha256(&self.session.agent_snapshot)),
                ));
                self.state.blocking_ids.push(id);
                self.state.has_pending_confirmation = true;
            }
            EvaluatedPermission::Deny => {
                evs.push(new_event(draft));
                let result = events::agent_mcp_tool_result(
                    &id,
                    &mcp_text_content(&tool_not_enabled(&tool_call.name)),
                    true,
                    self.ts,
                );
                let result_id = result.id.clone();
                evs.push(new_event(result));
                self.state
                    .writes
                    .push(completed_call(&id, "mcp", &tool_call.name, result_id));
            }
            EvaluatedPermission::Allow => {
                evs.push(new_event(draft));
                self.state
                    .writes
                    .push(open_call(&id, "mcp", &tool_call.name, "dispatched", None));
                self.state.allow_mcp.push(PendingMcpCall {
                    id,
                    composed_name: tool_call.name.clone(),
                    server_name: binding.server_name.clone(),
                    tool_name: binding.tool_name.clone(),
                    input: tool_call.input.clone(),
                });
            }
        }
    }

    fn record_custom_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let draft = events::agent_custom_tool_use(&tool_call.name, &tool_call.input, self.ts);
        let id = draft.id.clone();
        evs.push(new_event(draft));
        self.state.writes.push(open_call(
            &id,
            "custom",
            &tool_call.name,
            "waiting_custom_result",
            None,
        ));
        self.state.blocking_ids.push(id);
        self.state.has_custom = true;
    }

    fn record_builtin_call(&mut self, tool_call: &ToolCallOutput, evs: &mut Vec<NewSessionEvent>) {
        let permission = self.context.permission(&tool_call.name);
        let draft = events::agent_tool_use(
            &tool_call.name,
            &tool_call.input,
            Some(permission.as_str()),
            self.ts,
        );
        let id = draft.id.clone();
        match permission {
            EvaluatedPermission::Ask => {
                evs.push(new_event(draft));
                self.state.writes.push(open_call(
                    &id,
                    "builtin",
                    &tool_call.name,
                    "pending_confirmation",
                    None,
                ));
                self.state.blocking_ids.push(id);
                self.state.has_pending_confirmation = true;
            }
            EvaluatedPermission::Deny => {
                evs.push(new_event(draft));
                let result = events::agent_tool_result(
                    &id,
                    &tool_not_enabled(&tool_call.name),
                    true,
                    self.ts,
                );
                let result_id = result.id.clone();
                evs.push(new_event(result));
                self.state
                    .writes
                    .push(completed_call(&id, "builtin", &tool_call.name, result_id));
            }
            EvaluatedPermission::Allow => {
                self.state.allow_builtin.push(PendingBuiltinCall {
                    id,
                    name: tool_call.name.clone(),
                    draft,
                });
            }
        }
    }
}

fn output_events(
    output: &ModelOutput,
    thinking_event_id: Option<&str>,
    message_event_id: Option<&str>,
    ts: &str,
) -> Vec<NewSessionEvent> {
    let mut evs = Vec::new();
    if output.has_reasoning {
        let mut draft = events::agent_thinking(ts);
        apply_event_id(&mut draft, thinking_event_id);
        evs.push(new_event(draft));
    }
    if !output.texts.is_empty() {
        let mut draft = events::agent_message(&output.texts, ts);
        apply_event_id(&mut draft, message_event_id);
        evs.push(new_event(draft));
    }
    evs
}

fn collect_tool_calls(
    commit: &ModelOutputCommit<'_>,
    evs: &mut Vec<NewSessionEvent>,
    ts: &str,
) -> ToolCallState {
    let mut collector = ToolCallCollector {
        context: commit.tools,
        session: commit.session,
        invalid_tool_inputs: commit.invalid_tool_inputs,
        ts,
        state: ToolCallState::default(),
    };
    for tool_call in &commit.output.tool_calls {
        collector.collect_call(tool_call, evs);
    }
    collector.state
}

fn insert_model_request_end(
    evs: &mut Vec<NewSessionEvent>,
    start_id: &str,
    usage: &Value,
    ts: &str,
) {
    let end = events::model_request_end(start_id, false, usage, ts);
    // Insert the span end after output events but before status events.
    let status_events_start = evs.iter().position(|event| {
        matches!(
            event.event_type.as_str(),
            "session.status_idle" | "session.status_rescheduled"
        )
    });
    let end_event = new_event(end);
    if let Some(index) = status_events_start {
        evs.insert(index, end_event);
    } else {
        evs.push(end_event);
    }
}

fn completed_attempt(commit: &ModelOutputCommit<'_>, usage_value: Value) -> HarnessAttemptWrite {
    let provider_state = serde_json::to_value(&commit.output.provider_message)
        .map(|message| json!({"message": message}))
        .unwrap_or_else(|_| json!({}));
    HarnessAttemptWrite {
        id: commit.attempt_id.to_owned(),
        start_event_id: commit.start_id.to_owned(),
        provider_id: commit.provider_id.to_owned(),
        wire_model: commit.wire_model.to_owned(),
        request_manifest: commit.manifest.clone(),
        state: "completed".to_owned(),
        provider_state,
        usage: usage_value,
        error: None,
    }
}

fn open_call(
    tool_use_id: &str,
    family: &str,
    name: &str,
    state: &str,
    mcp_snapshot_sha256: Option<String>,
) -> HarnessToolCallWrite {
    HarnessToolCallWrite {
        tool_use_id: tool_use_id.to_owned(),
        family: family.to_owned(),
        name: name.to_owned(),
        state: state.to_owned(),
        work_id: None,
        claim_generation: None,
        result_event_id: None,
        mcp_snapshot_sha256,
    }
}

fn waiting_run_state(has_pending_confirmation: bool, has_custom: bool) -> &'static str {
    if has_pending_confirmation {
        "waiting_confirmation"
    } else if has_custom {
        "waiting_custom_tool"
    } else {
        "waiting_worker"
    }
}

fn tool_not_enabled(name: &str) -> String {
    format!("Tool {name:?} is not enabled for this agent.")
}
