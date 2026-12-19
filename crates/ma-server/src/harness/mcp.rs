// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::policy::{EvaluatedPermission, ToolCatalog, active_mcp_server_names};
use ma_store::harness::{
    HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessSessionUpdate, HarnessToolCallRow,
};
use ma_store::sessions::SessionRow;

use super::history::stored_event;
use serde_json::{Value, json};

use super::mcp_runtime::McpRuntimeFailure;
use super::support::{
    completed_call, find_canonical_result, find_user_result, is_open_call, mcp_text_content,
    new_event, snapshot_sha256, tool_result_event,
};
use super::{
    ConfirmedMcpCall, FencedOutcome, HarnessError, HarnessRuntime, INTERRUPTED_RESULT,
    McpDiscoveryOutcome,
};

impl HarnessRuntime {
    async fn run_with_lease<T>(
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
            .has_unhandled_interrupt(&lease.workspace_id, &lease.session_id, lease.turn_start_seq)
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
                        .has_unhandled_interrupt(
                            &lease.workspace_id,
                            &lease.session_id,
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
    ) -> Result<McpDiscoveryOutcome, HarnessError> {
        let active_servers = active_mcp_server_names(&session.agent_snapshot);
        if active_servers.is_empty() {
            return Ok(McpDiscoveryOutcome::Ready(BTreeMap::new()));
        }
        let Some(runtime) = &self.mcp else {
            return Ok(McpDiscoveryOutcome::Failed(McpRuntimeFailure {
                server_name: active_servers
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "mcp".to_owned()),
                error_type: "mcp_connection_failed_error".to_owned(),
                message: "MCP runtime is not configured".to_owned(),
            }));
        };
        match Box::pin(self.run_with_lease(lease, runtime.discover(session))).await? {
            FencedOutcome::Completed(Ok(tools)) => Ok(McpDiscoveryOutcome::Ready(tools)),
            FencedOutcome::Completed(Err(failure)) => Ok(McpDiscoveryOutcome::Failed(failure)),
            FencedOutcome::Interrupted => Ok(McpDiscoveryOutcome::Interrupted),
        }
    }

    async fn execute_mcp_call(
        &self,
        session: &SessionRow,
        server_name: &str,
        tool_name: &str,
        input: Value,
    ) -> (Value, bool) {
        let Some(runtime) = &self.mcp else {
            return (
                mcp_text_content("mcp_connection_failed_error: MCP runtime is not configured"),
                true,
            );
        };
        match runtime
            .call_tool(session, server_name, tool_name, input)
            .await
        {
            Ok(result) => (Value::Array(result.content), result.is_error),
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
    ) -> Result<Option<(Value, bool)>, HarnessError> {
        let future = self.execute_mcp_call(session, server_name, tool_name, input);
        match Box::pin(self.run_with_lease(lease, future)).await? {
            FencedOutcome::Completed(result) => Ok(Some(result)),
            FencedOutcome::Interrupted => Ok(None),
        }
    }

    pub(super) async fn cancel_after_interrupt(
        &self,
        lease: &HarnessLease,
        session: &SessionRow,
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
            .filter(|call| is_open_call(&call.state))
            .collect();
        self.cancel_for_interrupt(lease, session, &open_calls, &event_rows)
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
        failure: &McpRuntimeFailure,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let evs = vec![
            new_event(events::session_mcp_error(
                &failure.error_type,
                &failure.message,
                "terminal",
                &failure.server_name,
                &ts,
            )),
            new_event(events::status_terminated(&ts)),
        ];
        self.commit(
            lease,
            HarnessCommit {
                events: evs,
                session: Some(HarnessSessionUpdate {
                    status: Some("terminated".to_owned()),
                    stop_reason: Some(Value::Null),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("failed".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    pub(super) async fn cancel_for_interrupt(
        &self,
        lease: &HarnessLease,
        session: &SessionRow,
        open_calls: &[HarnessToolCallRow],
        event_rows: &[StoredEvent],
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let mut evs = Vec::new();
        let mut call_writes = Vec::new();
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
                && let Some(result) = find_user_result(event_rows, call)
            {
                let text = events::content_text(result.data.get("content"));
                let is_error = result
                    .data
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let draft = tool_result_event(call, &text, is_error, &ts);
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
            if let Some(work_id) = &call.work_id {
                let _ = self
                    .store
                    .stop_environment_work(
                        &lease.workspace_id,
                        &session.environment_id,
                        work_id,
                        true,
                        None,
                    )
                    .await;
            }
            let draft = tool_result_event(call, INTERRUPTED_RESULT, true, &ts);
            let id = draft.id.clone();
            evs.push(new_event(draft));
            call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                id,
            ));
        }
        evs.push(new_event(events::status_idle(
            events::stop_reason("end_turn"),
            &ts,
        )));
        self.commit(
            lease,
            HarnessCommit {
                events: evs,
                session: Some(HarnessSessionUpdate {
                    status: Some("idle".to_owned()),
                    stop_reason: Some(events::stop_reason("end_turn")),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("cancelled".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                tool_calls: call_writes,
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }
}
