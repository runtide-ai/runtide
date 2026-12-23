// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::policy::{EvaluatedPermission, ToolCatalog, active_mcp_server_names};
use ma_store::harness::{
    CancelChildrenMode, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessSessionUpdate,
    HarnessToolCallRow,
};
use ma_store::sessions::SessionRow;

use super::history::{HarnessHistory, stored_event};
use super::subagent::ThreadContext;
use serde_json::{Value, json};

use super::mcp_runtime::McpRuntimeFailure;
use super::support::{
    completed_call, find_canonical_result, find_user_result, is_open_call, mcp_text_content,
    new_event, snapshot_sha256, tool_result_event, tool_result_event_from_content,
};
use super::{
    ConfirmedMcpCall, FencedOutcome, HarnessError, HarnessRuntime, INTERRUPTED_RESULT,
    McpDiscoveryOutcome, UNKNOWN_TOOL_RESULT,
};
use crate::runtime_settings::RuntimeSettingsOverrides;

impl HarnessRuntime {
    pub(super) async fn run_with_lease<T>(
        &self,
        lease: &HarnessLease,
        future: impl Future<Output = T>,
    ) -> Result<FencedOutcome<T>, HarnessError> {
        tokio::pin!(future);
        if !self
            .store
            .renew_harness_lease(lease, self.lease_ttl_seconds)
            .await?
        {
            return Err(HarnessError::LeaseLost {
                stage: "before MCP operation",
            });
        }
        crate::metrics::global().record_interrupt_check(true);
        if self
            .store
            .has_unhandled_interrupt_for_thread(
                &lease.workspace_id,
                &lease.session_id,
                &lease.thread_id,
                lease.turn_start_seq,
            )
            .await?
        {
            return Ok(FencedOutcome::Interrupted);
        }
        let mut interrupt_check = tokio::time::interval(Duration::from_millis(250));
        interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interrupt_check.tick().await;
        let mut lease_renew = tokio::time::interval(self.lease_renew_interval());
        lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        lease_renew.tick().await;
        loop {
            tokio::select! {
                output = &mut future => return Ok(FencedOutcome::Completed(output)),
                _ = interrupt_check.tick() => {
                    crate::metrics::global().record_interrupt_check(true);
                    if self
                        .store
                        .has_unhandled_interrupt_for_thread(
                            &lease.workspace_id,
                            &lease.session_id,
                            &lease.thread_id,
                            lease.turn_start_seq,
                        )
                        .await?
                    {
                        return Ok(FencedOutcome::Interrupted);
                    }
                }
                _ = lease_renew.tick() => {
                    if !self
                        .store
                        .renew_harness_lease(lease, self.lease_ttl_seconds)
                        .await?
                    {
                        return Err(HarnessError::LeaseLost {
                stage: "during MCP operation",
            });
                    }
                }
            }
        }
    }

    pub(super) async fn discover_mcp_tools(
        &self,
        lease: &HarnessLease,
        session: &SessionRow,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<McpDiscoveryOutcome, HarnessError> {
        let active_servers = active_mcp_server_names(&session.agent_snapshot);
        if active_servers.is_empty() {
            return Ok(McpDiscoveryOutcome::Ready {
                tools: BTreeMap::new(),
                degraded: Vec::new(),
            });
        }
        let Some(runtime) = &self.mcp else {
            return Ok(McpDiscoveryOutcome::Failed(McpRuntimeFailure {
                server_name: active_servers
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "mcp".to_owned()),
                error_type: "mcp_connection_failed_error".to_owned(),
                message: "MCP runtime is not configured".to_owned(),
                transient: false,
                outcome_unknown: false,
            }));
        };
        match Box::pin(self.run_with_lease(lease, runtime.discover(session, overrides))).await? {
            FencedOutcome::Completed(Ok(batch)) => Ok(McpDiscoveryOutcome::Ready {
                tools: batch.tools,
                degraded: batch.degraded,
            }),
            FencedOutcome::Completed(Err(failure)) => Ok(McpDiscoveryOutcome::Failed(failure)),
            FencedOutcome::Interrupted => Ok(McpDiscoveryOutcome::Interrupted),
        }
    }

    /// Commits one non-terminal `session.error` per transiently degraded MCP server.
    ///
    /// The session and run stay active so the current step continues with the
    /// remaining servers and the next discovery attempt can recover tools.
    pub(super) async fn report_mcp_degraded(
        &self,
        lease: &HarnessLease,
        degraded: &[McpRuntimeFailure],
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let events = degraded
            .iter()
            .map(|failure| {
                new_event(events::session_mcp_error(
                    &failure.error_type,
                    &failure.message,
                    "retrying",
                    &failure.server_name,
                    &ts,
                ))
            })
            .collect();
        self.commit(
            lease,
            HarnessCommit {
                events,
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    async fn execute_mcp_call(
        &self,
        session: &SessionRow,
        server_name: &str,
        tool_name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> (Value, bool) {
        let Some(runtime) = &self.mcp else {
            return (
                mcp_text_content("mcp_connection_failed_error: MCP runtime is not configured"),
                true,
            );
        };
        match runtime
            .call_tool(session, server_name, tool_name, input, overrides)
            .await
        {
            Ok(result) => (Value::Array(result.content), result.is_error),
            Err(failure) if failure.outcome_unknown => {
                (mcp_text_content(UNKNOWN_TOOL_RESULT), true)
            }
            Err(failure) => (
                mcp_text_content(&format!("{}: {}", failure.error_type, failure.message)),
                true,
            ),
        }
    }

    pub(super) async fn execute_mcp_call_fenced(
        &self,
        lease: &HarnessLease,
        session: &SessionRow,
        server_name: &str,
        tool_name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<Option<(Value, bool)>, HarnessError> {
        let future = self.execute_mcp_call(session, server_name, tool_name, input, overrides);
        match Box::pin(self.run_with_lease(lease, future)).await? {
            FencedOutcome::Completed(result) => Ok(Some(result)),
            FencedOutcome::Interrupted => Ok(None),
        }
    }

    pub(super) async fn cancel_after_interrupt(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
    ) -> Result<(), HarnessError> {
        let event_rows: Vec<StoredEvent> = self
            .store
            .load_all_session_events(&lease.workspace_id, &lease.session_id)
            .await?
            .into_iter()
            .map(stored_event)
            .collect();
        let all_calls = self
            .store
            .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
            .await?;
        let open_calls: Vec<HarnessToolCallRow> = all_calls
            .into_iter()
            .filter(|call| call.thread_id == lease.thread_id && is_open_call(&call.state))
            .collect();
        self.cancel_for_interrupt(lease, ctx, &open_calls, &event_rows)
            .await
    }

    pub(super) async fn cancel_after_interrupt_from_history(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        history: &mut HarnessHistory,
    ) -> Result<(), HarnessError> {
        history.refresh_events(&self.store, lease).await?;
        let open_calls: Vec<HarnessToolCallRow> = self
            .store
            .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
            .await?
            .into_iter()
            .filter(|call| call.thread_id == lease.thread_id && is_open_call(&call.state))
            .collect();
        self.cancel_for_interrupt(lease, ctx, &open_calls, history.events())
            .await
    }

    pub(super) fn revalidate_confirmed_mcp(
        &self,
        session: &SessionRow,
        call: &HarnessToolCallRow,
        event_row: Option<&StoredEvent>,
    ) -> Result<ConfirmedMcpCall, String> {
        let event_row = event_row.ok_or_else(|| "MCP tool use event is missing".to_owned())?;
        let server_name = event_row
            .data
            .get("mcp_server_name")
            .and_then(Value::as_str)
            .ok_or_else(|| "MCP server metadata is missing".to_owned())?
            .to_owned();
        let tool_name = event_row
            .data
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| "MCP tool metadata is missing".to_owned())?
            .to_owned();
        let input = event_row
            .data
            .get("input")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let expected_digest = call
            .mcp_snapshot_sha256
            .as_deref()
            .ok_or_else(|| "MCP tool snapshot metadata is missing".to_owned())?;
        let current_digest = snapshot_sha256(&session.agent_snapshot);
        if expected_digest != current_digest {
            return Err("agent snapshot changed while awaiting confirmation".to_owned());
        }
        let catalog = ToolCatalog::from_snapshot(&session.agent_snapshot);
        let (composed, permission) = catalog
            .mcp_tool_evaluation(&server_name, &tool_name)
            .ok_or_else(|| "MCP tool is no longer enabled".to_owned())?;
        if composed != call.name {
            return Err("MCP tool binding changed while awaiting confirmation".to_owned());
        }
        if permission == EvaluatedPermission::Deny {
            return Err("MCP tool permission was denied".to_owned());
        }
        let Some(runtime) = &self.mcp else {
            return Err("MCP runtime is not configured".to_owned());
        };
        runtime
            .resolve_server_url(session, &server_name)
            .map_err(|failure| format!("{}: {}", failure.error_type, failure.message))?;
        Ok(ConfirmedMcpCall {
            tool_use_id: call.tool_use_id.clone(),
            composed_name: call.name.clone(),
            server_name,
            tool_name,
            input,
        })
    }

    pub(super) async fn fail_mcp_terminal(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        failure: &McpRuntimeFailure,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let (next_status, stop_reason) = if ctx.is_child {
            ("idle", Some(events::stop_reason("retries_exhausted")))
        } else {
            ("terminated", Some(Value::Null))
        };
        let evs = vec![
            new_event(events::session_mcp_error(
                &failure.error_type,
                &failure.message,
                "terminal",
                &failure.server_name,
                &ts,
            )),
            ctx.status_event(next_status, stop_reason.clone(), &ts),
        ];
        let mut commit = HarnessCommit {
            events: evs,
            run: HarnessRunUpdate {
                state: Some("failed".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            wake_parent_run: ctx.is_child,
            cancel_children: if !ctx.is_child && ctx.is_multiagent {
                CancelChildrenMode::AllActive
            } else {
                CancelChildrenMode::None
            },
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
        if !ctx.is_child && ctx.is_multiagent {
            commit.session = Some(HarnessSessionUpdate {
                status: Some("terminated".to_owned()),
                stop_reason: Some(Value::Null),
                usage: None,
            });
        }
        self.commit(lease, commit).await?;
        Ok(())
    }

    pub(super) async fn cancel_for_interrupt(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        event_rows: &[StoredEvent],
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let mut evs = Vec::new();
        let mut call_writes = Vec::new();
        let mut cancel_child_ids = Vec::new();
        let mut work_to_stop: Option<String> = None;
        for call in open_calls {
            if let Some(result_id) = find_canonical_result(event_rows, &call.tool_use_id) {
                call_writes.push(completed_call(
                    &call.tool_use_id,
                    &call.family,
                    &call.name,
                    result_id.to_owned(),
                ));
                continue;
            }
            if call.state != "pending_confirmation"
                && call.family != "subagent"
                && let Some(result) = find_user_result(event_rows, call)
            {
                let is_error = result
                    .data
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let draft =
                    tool_result_event_from_content(call, result.data.get("content"), is_error, &ts);
                let id = draft.id.clone();
                evs.push(new_event(draft));
                call_writes.push(completed_call(
                    &call.tool_use_id,
                    &call.family,
                    &call.name,
                    id,
                ));
                continue;
            }
            if let Some(child_id) = &call.child_thread_id {
                cancel_child_ids.push(child_id.clone());
            }
            if let Some(work_id) = &call.work_id {
                work_to_stop = Some(work_id.clone());
            }
            let result_text = if call.family == "mcp" && call.state == "dispatched" {
                UNKNOWN_TOOL_RESULT
            } else {
                INTERRUPTED_RESULT
            };
            let draft = tool_result_event(call, result_text, true, &ts);
            let id = draft.id.clone();
            evs.push(new_event(draft));
            call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                id,
            ));
        }
        if let Some(work_id) = work_to_stop {
            let needed_elsewhere = self
                .store
                .other_threads_need_work(&lease.workspace_id, &lease.session_id, &lease.thread_id)
                .await?;
            if !needed_elsewhere {
                let _ = self
                    .store
                    .stop_environment_work(
                        &lease.workspace_id,
                        &ctx.session.environment_id,
                        &work_id,
                        true,
                        None,
                    )
                    .await;
            }
        }
        let (next_status, stop_reason) = if ctx.is_child {
            ("terminated", Some(Value::Null))
        } else {
            ("idle", Some(events::stop_reason("end_turn")))
        };
        evs.push(ctx.status_event(next_status, stop_reason.clone(), &ts));
        let mut commit = HarnessCommit {
            events: evs,
            run: HarnessRunUpdate {
                state: Some("cancelled".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            tool_calls: call_writes,
            wake_parent_run: ctx.is_child,
            cancel_children: if !ctx.is_child && !cancel_child_ids.is_empty() {
                CancelChildrenMode::UnsettledFromTurn
            } else {
                CancelChildrenMode::None
            },
            cancel_child_thread_ids: cancel_child_ids,
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
        self.commit(lease, commit).await?;
        Ok(())
    }
}
