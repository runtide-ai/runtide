// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::policy::{EvaluatedPermission, ToolCatalog, active_mcp_server_names};
use ma_store::harness::{HarnessCommit, HarnessLease, HarnessToolCallRow};
use ma_store::sessions::SessionRow;
use serde_json::{Value, json};

use super::mcp_runtime::McpRuntimeFailure;
use super::subagent::ThreadContext;
use super::support::{completed_call, mcp_text_content, new_event, snapshot_sha256};
use super::transitions::build_terminal_failure_commit;
use super::{
    ConfirmedMcpCall, FencedOutcome, HarnessError, HarnessRuntime, McpDiscoveryOutcome,
    UNKNOWN_TOOL_RESULT,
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

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_and_commit_mcp_call(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        tool_use_id: &str,
        composed_name: &str,
        server_name: &str,
        tool_name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<bool, HarnessError> {
        let effective_session = ctx.effective_session_for_thread();
        let outcome = Box::pin(self.execute_mcp_call_fenced(
            lease,
            &effective_session,
            server_name,
            tool_name,
            input,
            overrides,
        ))
        .await?;
        let Some((content, is_error)) = outcome else {
            self.cancel_after_interrupt(lease, ctx).await?;
            return Ok(false);
        };
        let result = events::agent_mcp_tool_result(
            tool_use_id,
            &content,
            is_error,
            &events::now_timestamp(),
        );
        let result_id = result.id.clone();
        self.commit(
            lease,
            HarnessCommit {
                events: vec![new_event(result)],
                tool_calls: vec![completed_call(tool_use_id, "mcp", composed_name, result_id)],
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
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
        let error = events::session_mcp_error(
            &failure.error_type,
            &failure.message,
            "terminal",
            &failure.server_name,
            &ts,
        );
        let commit = build_terminal_failure_commit(ctx, error, None, None, false, &ts);
        self.commit(lease, commit).await?;
        Ok(())
    }
}
