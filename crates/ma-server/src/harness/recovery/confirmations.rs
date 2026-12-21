// SPDX-License-Identifier: Apache-2.0

//! Settlement of `pending_confirmation` tool calls after a user decision.

use ma_harness::StoredEvent;
use ma_harness::policy::{
    EvaluatedPermission, ToolCatalog, is_delegation_tool_name, is_web_tool_name,
};
use ma_store::harness::{HarnessLease, HarnessToolCallRow};
use ma_store::sessions::SessionRow;
use serde_json::Value;

use super::super::subagent::ThreadContext;
use super::super::support::{find_tool_confirmation, snapshot_sha256};
use super::super::{DEFAULT_DENY_MESSAGE, ENVIRONMENT_UNAVAILABLE, HarnessError, HarnessRuntime};
use super::open_calls::{OpenCallSettlement, dispatched_call, record_completed_result};

impl HarnessRuntime {
    pub(super) async fn settle_pending_confirmation(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        call: &HarnessToolCallRow,
        event_rows: &[StoredEvent],
        settlement: &mut OpenCallSettlement,
        ts: &str,
    ) -> Result<(), HarnessError> {
        let Some(confirm) = find_tool_confirmation(event_rows, &call.tool_use_id) else {
            settlement.blocking_remaining.push(call.tool_use_id.clone());
            return Ok(());
        };
        let result = confirm
            .data
            .get("result")
            .and_then(Value::as_str)
            .unwrap_or("deny");
        if result != "allow" {
            let message = confirm
                .data
                .get("deny_message")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .unwrap_or(DEFAULT_DENY_MESSAGE);
            record_completed_result(call, message, true, ts, settlement);
            return Ok(());
        }
        let effective = ctx.effective_session_for_thread();
        match call.family.as_str() {
            "mcp" => self.confirm_mcp(&effective, call, event_rows, settlement, ts),
            "web" => self.confirm_web(&effective, call, event_rows, settlement, ts),
            _ => {
                let event_row = event_rows.iter().find(|event| event.id == call.tool_use_id);
                if let Err(reason) =
                    revalidate_confirmed_builtin(&effective.agent_snapshot, call, event_row)
                {
                    record_completed_result(
                        call,
                        &format!("Builtin tool call refused: {reason}"),
                        true,
                        ts,
                        settlement,
                    );
                    return Ok(());
                }
                let work = self
                    .store
                    .ensure_harness_work(
                        &lease.workspace_id,
                        &lease.session_id,
                        &ctx.session.environment_id,
                    )
                    .await?;
                if let Some(work) = work {
                    let mut dispatched = dispatched_call(call);
                    dispatched.work_id = Some(work.id);
                    dispatched.claim_generation = Some(work.claim_generation);
                    settlement.call_writes.push(dispatched);
                } else {
                    record_completed_result(call, ENVIRONMENT_UNAVAILABLE, true, ts, settlement);
                }
            }
        }
        Ok(())
    }

    fn confirm_mcp(
        &self,
        session: &SessionRow,
        call: &HarnessToolCallRow,
        event_rows: &[StoredEvent],
        settlement: &mut OpenCallSettlement,
        ts: &str,
    ) {
        let event_row = event_rows.iter().find(|event| event.id == call.tool_use_id);
        match self.revalidate_confirmed_mcp(session, call, event_row) {
            Ok(confirmed) => {
                settlement.call_writes.push(dispatched_call(call));
                settlement.confirmed_mcp.push(confirmed);
            }
            Err(reason) => record_completed_result(
                call,
                &format!("MCP tool call refused: {reason}"),
                true,
                ts,
                settlement,
            ),
        }
    }

    fn confirm_web(
        &self,
        session: &SessionRow,
        call: &HarnessToolCallRow,
        event_rows: &[StoredEvent],
        settlement: &mut OpenCallSettlement,
        ts: &str,
    ) {
        let event_row = event_rows.iter().find(|event| event.id == call.tool_use_id);
        match self.revalidate_confirmed_web(session, call, event_row) {
            Ok(confirmed) => {
                settlement.call_writes.push(dispatched_call(call));
                settlement.confirmed_web.push(confirmed);
            }
            Err(reason) => record_completed_result(
                call,
                &format!("Web tool call refused: {reason}"),
                true,
                ts,
                settlement,
            ),
        }
    }
}

/// Revalidates a confirmed builtin tool call against the authoritative snapshot
/// and canonical tool-use event.
///
/// The row-family check and the catalog-family check in
/// [`revalidate_builtin_catalog`] are defense in depth: the planner only parks
/// builtin calls in `pending_confirmation`, but recovery must fail closed if a
/// persisted row or updated snapshot disagrees.
pub(in crate::harness) fn revalidate_confirmed_builtin(
    snapshot: &Value,
    call: &HarnessToolCallRow,
    event_row: Option<&StoredEvent>,
) -> Result<(), String> {
    if call.family != "builtin" {
        return Err("tool family is not eligible for builtin confirmation".to_owned());
    }
    let event_row = event_row.ok_or_else(|| "tool use event is missing".to_owned())?;
    let name = event_row
        .data
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| "tool metadata is missing".to_owned())?;
    if name != call.name {
        return Err("tool binding changed while awaiting confirmation".to_owned());
    }
    if event_row.data.get("input").is_none() {
        return Err("tool input is missing".to_owned());
    }
    let expected_digest = call
        .mcp_snapshot_sha256
        .as_deref()
        .ok_or_else(|| "tool snapshot metadata is missing".to_owned())?;
    let current_digest = snapshot_sha256(snapshot);
    if expected_digest != current_digest {
        return Err("agent snapshot changed while awaiting confirmation".to_owned());
    }
    let catalog = ToolCatalog::from_snapshot(snapshot);
    revalidate_builtin_catalog(&catalog, name)
}

/// Checks that a tool name is still a builtin tool enabled in `catalog`.
///
/// `ToolCatalog::from_snapshot` does not register MCP tools, so the `is_mcp`
/// check is defense in depth for catalogs that carry MCP bindings.
pub(in crate::harness) fn revalidate_builtin_catalog(
    catalog: &ToolCatalog,
    name: &str,
) -> Result<(), String> {
    if catalog.is_custom(name)
        || catalog.is_mcp(name)
        || is_web_tool_name(name)
        || is_delegation_tool_name(name)
    {
        return Err("tool family changed while awaiting confirmation".to_owned());
    }
    if catalog.permission(name) == EvaluatedPermission::Deny {
        return Err("tool is no longer enabled".to_owned());
    }
    Ok(())
}
