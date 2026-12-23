// SPDX-License-Identifier: Apache-2.0

//! Multi-step local agent loop over [`NativeHarnessDriver`] and [`InMemoryHost`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use thiserror::Error;

use crate::driver::{
    DriverError, DriverStepFailure, DriverStepInput, DriverStepOutcome, DriverStepOutput,
    HarnessCapabilities, HarnessDriver,
};
use crate::events;
use crate::mcp_types::McpDiscoveredTool;
use crate::native::NativeHarnessDriver;
use crate::policy::{EvaluatedPermission, ToolCatalog};
use crate::provider::ToolCallOutput;
use crate::{EventDraft, HarnessError};

use super::confirmation::{ToolFamily, revalidate_confirmed_tool, tool_family};
use super::host::{InMemoryHost, model_usage_json};

/// Result returned by a local [`ToolExecutor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecutionResult {
    /// Result text shown to the model.
    pub content: String,
    /// Whether execution failed.
    pub is_error: bool,
}

impl ToolExecutionResult {
    /// Creates a successful tool result.
    #[must_use]
    pub fn success(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
        }
    }

    /// Creates an error tool result.
    #[must_use]
    pub fn error(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
        }
    }
}

/// Executes one tool call locally.
#[async_trait]
pub trait ToolExecutor: Send + Sync {
    /// Executes `call` and returns its text result.
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult;
}

/// Human-in-the-loop confirmation request for an `always_ask` tool call.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolConfirmationRequest {
    /// Canonical tool-use event id.
    pub tool_use_id: String,
    /// Tool name.
    pub name: String,
    /// Parsed tool input.
    pub input: Value,
}

/// Decision returned by a [`ConfirmationHandler`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmationDecision {
    /// Allow the tool call to execute.
    Allow,
    /// Deny the tool call with an optional message.
    Deny {
        /// Optional denial message shown to the model.
        message: Option<String>,
    },
}

/// Handles `always_ask` tool confirmations for a local run.
#[async_trait]
pub trait ConfirmationHandler: Send + Sync {
    /// Decides whether a pending tool call may execute.
    async fn confirm(&self, request: &ToolConfirmationRequest) -> ConfirmationDecision;
}

/// Errors returned by [`AgentRunner`] outside normal model failures.
#[derive(Debug, Error)]
pub enum RunnerError {
    /// The harness driver or host failed.
    #[error(transparent)]
    Driver(#[from] DriverError),
    /// Context projection or tool catalog derivation failed.
    #[error(transparent)]
    Harness(#[from] HarnessError),
}

/// Terminal outcome of a local run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOutcome {
    /// The model finished a turn with no pending tool calls.
    Completed {
        /// Final assistant message text, when present.
        final_message: Option<String>,
    },
    /// The run was cancelled.
    Interrupted,
    /// The driver reported a terminal model failure.
    Failed {
        /// Failure message.
        message: String,
    },
    /// The configured turn cap was reached before `end_turn`.
    MaxTurnsExceeded,
}

/// Complete multi-step local agent loop using canonical session events.
pub struct AgentRunner {
    host: Arc<InMemoryHost>,
    executor: Arc<dyn ToolExecutor>,
    confirmation: Option<Arc<dyn ConfirmationHandler>>,
    discovered_mcp: BTreeMap<String, Vec<McpDiscoveredTool>>,
    driver: NativeHarnessDriver,
    max_turns: usize,
    max_attempts: u32,
    step_timeout: Duration,
}

impl std::fmt::Debug for AgentRunner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AgentRunner")
            .field("max_turns", &self.max_turns)
            .field("max_attempts", &self.max_attempts)
            .field("step_timeout", &self.step_timeout)
            .finish_non_exhaustive()
    }
}

impl AgentRunner {
    /// Creates a runner over `host` using `executor` for allowed tool calls.
    #[must_use]
    pub fn new(host: Arc<InMemoryHost>, executor: Arc<dyn ToolExecutor>) -> Self {
        Self {
            host,
            executor,
            confirmation: None,
            discovered_mcp: BTreeMap::new(),
            driver: NativeHarnessDriver::default(),
            max_turns: 32,
            max_attempts: 3,
            step_timeout: Duration::from_secs(60),
        }
    }

    /// Registers the human-in-the-loop confirmation handler.
    #[must_use]
    pub fn with_confirmation(mut self, handler: Arc<dyn ConfirmationHandler>) -> Self {
        self.confirmation = Some(handler);
        self
    }

    /// Registers pre-discovered MCP tools for the authoritative tool catalog.
    #[must_use]
    pub fn with_discovered_mcp(
        mut self,
        discovered_mcp: BTreeMap<String, Vec<McpDiscoveredTool>>,
    ) -> Self {
        self.discovered_mcp = discovered_mcp;
        self
    }

    /// Sets the maximum number of model steps before returning [`RunOutcome::MaxTurnsExceeded`].
    #[must_use]
    pub fn with_max_turns(mut self, max_turns: usize) -> Self {
        self.max_turns = max_turns.max(1);
        self
    }

    /// Sets the per-attempt timeout.
    #[must_use]
    pub fn with_step_timeout(mut self, step_timeout: Duration) -> Self {
        self.step_timeout = step_timeout;
        self
    }

    /// Appends a `user.message` and drives the loop until `end_turn`.
    pub async fn run(
        &self,
        agent_snapshot: Value,
        thread_id: &str,
        prompt: &str,
    ) -> Result<RunOutcome, RunnerError> {
        let timestamp = events::now_timestamp();
        let draft = events::user_message(&[prompt.to_owned()], &timestamp);
        self.host.append_draft(draft);
        self.drive(agent_snapshot, thread_id).await
    }

    /// Resumes driving from the existing persisted event log without adding input.
    pub async fn resume(
        &self,
        agent_snapshot: Value,
        thread_id: &str,
    ) -> Result<RunOutcome, RunnerError> {
        self.drive(agent_snapshot, thread_id).await
    }

    async fn drive(
        &self,
        agent_snapshot: Value,
        thread_id: &str,
    ) -> Result<RunOutcome, RunnerError> {
        super::recovery::settle_orphan_tool_uses(&self.host, thread_id);
        let catalog = HarnessCapabilities::native_v1()
            .authoritative_tool_catalog(&agent_snapshot, &self.discovered_mcp)?;
        for _turn in 0..self.max_turns {
            let events = self.host.events();
            let input = DriverStepInput {
                workspace_id: "local".to_owned(),
                session_id: "local-session".to_owned(),
                thread_id: thread_id.to_owned(),
                session_status: "running".to_owned(),
                idle_requires_action: false,
                agent_snapshot: agent_snapshot.clone(),
                events: Arc::from(events.into_boxed_slice()),
                attempts: self.host.attempts(),
                discovered_mcp: self.discovered_mcp.clone(),
                mcp_exposure: crate::policy::McpExposurePlan::default(),
                memory_stores: Vec::new(),
                skills: Vec::new(),
                max_attempts: self.max_attempts,
                step_timeout: self.step_timeout,
            };
            let outcome = self.driver.execute_step(self.host.as_ref(), &input).await?;
            match outcome {
                DriverStepOutcome::Completed(step) => {
                    if let Some(outcome) = self
                        .handle_completed(*step, &catalog, &agent_snapshot)
                        .await
                    {
                        return Ok(outcome);
                    }
                }
                DriverStepOutcome::InterruptedBeforeAttempt => {
                    return Ok(RunOutcome::Interrupted);
                }
                DriverStepOutcome::InterruptedAttempt(attempt) => {
                    let ts = events::now_timestamp();
                    let usage = model_usage_json(None);
                    let end = events::model_request_end(&attempt.start_id, true, &usage, &ts);
                    self.host.append_draft(end);
                    let idle = events::status_idle(events::stop_reason("end_turn"), &ts);
                    self.host.append_draft(idle);
                    return Ok(RunOutcome::Interrupted);
                }
                DriverStepOutcome::Failed(failed) => {
                    self.close_failed_run(&failed);
                    return Ok(RunOutcome::Failed {
                        message: failed.failure.message,
                    });
                }
            }
        }
        self.close_max_turns();
        Ok(RunOutcome::MaxTurnsExceeded)
    }

    fn close_failed_run(&self, failed: &DriverStepFailure) {
        let ts = events::now_timestamp();
        if let Some(attempt) = &failed.attempt {
            let end =
                events::model_request_end(&attempt.start_id, true, &model_usage_json(None), &ts);
            self.host.append_draft(end);
        }
        let idle = events::status_idle(events::stop_reason("retries_exhausted"), &ts);
        self.host.append_draft(idle);
    }

    fn close_max_turns(&self) {
        let ts = events::now_timestamp();
        let idle = events::status_idle(events::stop_reason("end_turn"), &ts);
        self.host.append_draft(idle);
    }

    async fn handle_completed(
        &self,
        step: DriverStepOutput,
        catalog: &ToolCatalog,
        agent_snapshot: &Value,
    ) -> Option<RunOutcome> {
        self.host.complete_attempt(&step.attempt, &step.output);
        let ts = events::now_timestamp();
        let has_calls = !step.output.tool_calls.is_empty();
        let final_message = if step.output.texts.is_empty() {
            None
        } else {
            Some(step.output.texts.join("\n"))
        };
        let mut drafts = Vec::new();
        if step.output.has_reasoning {
            let mut draft = events::agent_thinking(&ts);
            if let Some(id) = &step.thinking_event_id {
                apply_event_id(&mut draft, id);
            }
            drafts.push(draft);
        }
        super::thinking::append_drafts(&mut drafts, &step, &self.host, &ts);
        if !step.output.texts.is_empty() {
            let mut draft = events::agent_message(&step.output.texts, &ts);
            if let Some(id) = &step.message_event_id {
                apply_event_id(&mut draft, id);
            }
            drafts.push(draft);
        }
        let planned = plan_tool_calls(&step, catalog, &ts);
        for call in &planned {
            drafts.push(call.draft.clone());
        }
        for draft in drafts {
            self.host.append_draft(draft);
        }
        let usage = model_usage_json(step.output.usage.as_ref());
        let end = events::model_request_end(&step.attempt.start_id, false, &usage, &ts);
        self.host.append_draft(end);
        for call in planned {
            self.settle_call(call, agent_snapshot).await;
        }
        if has_calls {
            return None;
        }
        let idle = events::status_idle(events::stop_reason("end_turn"), &ts);
        self.host.append_draft(idle);
        Some(RunOutcome::Completed { final_message })
    }

    async fn settle_call(&self, call: PlannedCall, agent_snapshot: &Value) {
        let result = match &call.action {
            CallAction::Deny { message } => ToolExecutionResult::error(message.clone()),
            CallAction::Allow => self.executor.execute(&call.call).await,
            CallAction::Ask => self.confirm_and_execute(&call, agent_snapshot).await,
        };
        let ts = events::now_timestamp();
        let draft = result_draft(&call.family, &call.tool_use_id, &result, &ts);
        self.host.append_draft(draft);
    }

    async fn confirm_and_execute(
        &self,
        call: &PlannedCall,
        agent_snapshot: &Value,
    ) -> ToolExecutionResult {
        let Some(handler) = &self.confirmation else {
            return ToolExecutionResult::error("Tool use was denied by the user.");
        };
        let request = ToolConfirmationRequest {
            tool_use_id: call.tool_use_id.clone(),
            name: call.call.name.clone(),
            input: call.call.input.clone(),
        };
        match handler.confirm(&request).await {
            ConfirmationDecision::Allow => {
                match revalidate_confirmed_tool(
                    agent_snapshot,
                    &self.discovered_mcp,
                    &call.family,
                    &call.call,
                ) {
                    Ok(()) => self.executor.execute(&call.call).await,
                    Err(reason) => ToolExecutionResult::error(reason),
                }
            }
            ConfirmationDecision::Deny { message } => ToolExecutionResult::error(
                message.unwrap_or_else(|| "Tool use was denied by the user.".to_owned()),
            ),
        }
    }
}

enum CallAction {
    Allow,
    Ask,
    Deny { message: String },
}

struct PlannedCall {
    tool_use_id: String,
    call: ToolCallOutput,
    family: ToolFamily,
    action: CallAction,
    draft: EventDraft,
}

fn plan_tool_calls(step: &DriverStepOutput, catalog: &ToolCatalog, ts: &str) -> Vec<PlannedCall> {
    step.output
        .tool_calls
        .iter()
        .map(|call| plan_tool_call(step, catalog, call, ts))
        .collect()
}

fn tool_use_draft(
    family: &ToolFamily,
    name: &str,
    input: &Value,
    permission: Option<&str>,
    ts: &str,
) -> EventDraft {
    match family {
        ToolFamily::Mcp {
            server_name,
            tool_name,
        } => events::agent_mcp_tool_use(tool_name, server_name, input, permission, ts),
        ToolFamily::Custom => events::agent_custom_tool_use(name, input, ts),
        ToolFamily::Builtin => events::agent_tool_use(name, input, permission, ts),
    }
}

fn plan_tool_call(
    step: &DriverStepOutput,
    catalog: &ToolCatalog,
    call: &ToolCallOutput,
    ts: &str,
) -> PlannedCall {
    let family = tool_family(catalog, &call.name);
    if let Some(error) = step.invalid_tool_inputs.get(&call.raw_id) {
        let draft = tool_use_draft(&family, &call.name, &call.input, Some("deny"), ts);
        let tool_use_id = draft.id.clone();
        return PlannedCall {
            tool_use_id,
            call: call.clone(),
            family,
            action: CallAction::Deny {
                message: error.clone(),
            },
            draft,
        };
    }
    let permission = catalog.permission(&call.name);
    let draft = tool_use_draft(
        &family,
        &call.name,
        &call.input,
        Some(permission.as_str()),
        ts,
    );
    let tool_use_id = draft.id.clone();
    let action = match permission {
        EvaluatedPermission::Allow => CallAction::Allow,
        EvaluatedPermission::Ask => CallAction::Ask,
        EvaluatedPermission::Deny => CallAction::Deny {
            message: format!("Tool {:?} is not enabled for this agent.", call.name),
        },
    };
    PlannedCall {
        tool_use_id,
        call: call.clone(),
        family,
        action,
        draft,
    }
}

fn result_draft(
    family: &ToolFamily,
    tool_use_id: &str,
    result: &ToolExecutionResult,
    ts: &str,
) -> EventDraft {
    match family {
        ToolFamily::Mcp { .. } => events::agent_mcp_tool_result(
            tool_use_id,
            &json!([{"type": "text", "text": result.content}]),
            result.is_error,
            ts,
        ),
        ToolFamily::Custom => {
            events::user_custom_tool_result(tool_use_id, &result.content, result.is_error, ts)
        }
        ToolFamily::Builtin => {
            events::agent_tool_result(tool_use_id, &result.content, result.is_error, ts)
        }
    }
}

pub(super) fn apply_event_id(draft: &mut EventDraft, id: &str) {
    draft.id = id.to_owned();
    if let Some(payload) = draft.payload.as_object_mut() {
        payload.insert("id".to_owned(), Value::String(id.to_owned()));
    }
}
