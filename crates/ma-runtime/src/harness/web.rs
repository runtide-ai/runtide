// SPDX-License-Identifier: Apache-2.0

//! Lease-fenced web tool execution and confirmation revalidation.

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::policy::{EvaluatedPermission, ToolCatalog, is_web_tool_name};
use ma_store::harness::{HarnessCommit, HarnessLease, HarnessToolCallRow};
use serde_json::Value;

use super::subagent::ThreadContext;
use super::support::{completed_call, new_event};
use super::web_runtime::{
    WebCallResult, WebDomainFilter, WebToolError, WebToolErrorCode, error_result,
};
use super::{ConfirmedWebCall, FencedOutcome, HarnessError, HarnessRuntime};
use crate::runtime_settings::RuntimeSettingsOverrides;

impl HarnessRuntime {
    pub(super) async fn execute_web_call_fenced(
        &self,
        lease: &HarnessLease,
        primary_snapshot: &Value,
        child_snapshot: Option<&Value>,
        name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<Option<WebCallResult>, HarnessError> {
        let future = async {
            match &self.web {
                Some(runtime) => {
                    let mut limits = runtime.effective_limits(overrides);
                    limits.domain_filter = WebDomainFilter::from_thread_snapshots(
                        primary_snapshot,
                        child_snapshot,
                        name,
                    );
                    runtime.execute_with_limits(name, &input, &limits).await
                }
                None => error_result(
                    name,
                    WebToolError::new(
                        WebToolErrorCode::Unavailable,
                        "web tools runtime is not configured",
                    ),
                ),
            }
        };
        match Box::pin(self.run_with_lease(lease, future)).await? {
            FencedOutcome::Completed(result) => Ok(Some(result)),
            FencedOutcome::Interrupted => Ok(None),
        }
    }

    pub(super) fn revalidate_confirmed_web(
        &self,
        snapshot: &Value,
        call: &HarnessToolCallRow,
        event_row: Option<&StoredEvent>,
    ) -> Result<ConfirmedWebCall, String> {
        let event_row = event_row.ok_or_else(|| "web tool use event is missing".to_owned())?;
        let name = event_row
            .data
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| "web tool metadata is missing".to_owned())?
            .to_owned();
        if !is_web_tool_name(&name) {
            return Err("web tool name is no longer valid".to_owned());
        }
        let catalog = ToolCatalog::from_snapshot(snapshot);
        if catalog.permission(&name) == EvaluatedPermission::Deny {
            return Err("web tool is no longer enabled".to_owned());
        }
        let input = event_row
            .data
            .get("input")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        Ok(ConfirmedWebCall {
            tool_use_id: call.tool_use_id.clone(),
            name,
            input,
        })
    }

    pub(super) async fn execute_and_commit_web_call(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        tool_use_id: &str,
        name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<bool, HarnessError> {
        let outcome = Box::pin(self.execute_web_call_fenced(
            lease,
            &ctx.session.agent_snapshot,
            ctx.is_child.then_some(ctx.effective_agent_snapshot()),
            name,
            input,
            overrides,
        ))
        .await?;
        let Some(execution) = outcome else {
            self.cancel_after_interrupt(lease, ctx).await?;
            return Ok(false);
        };
        let result = events::agent_tool_result_blocks(
            tool_use_id,
            &execution.content,
            execution.is_error,
            &events::now_timestamp(),
        );
        let result_id = result.id.clone();
        self.commit(
            lease,
            HarnessCommit {
                events: vec![new_event(result)],
                tool_calls: vec![completed_call(tool_use_id, "web", name, result_id)],
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
    }
}
