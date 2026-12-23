// SPDX-License-Identifier: Apache-2.0

//! Lease-fenced web tool execution and confirmation revalidation.

use ma_harness::StoredEvent;
use ma_harness::policy::{EvaluatedPermission, ToolCatalog, is_web_tool_name};
use ma_store::harness::{HarnessLease, HarnessToolCallRow};
use ma_store::sessions::SessionRow;
use serde_json::Value;

use super::web_runtime::{WebCallResult, WebToolError, WebToolErrorCode, error_result};
use super::{ConfirmedWebCall, FencedOutcome, HarnessError, HarnessRuntime};
use crate::runtime_settings::RuntimeSettingsOverrides;

impl HarnessRuntime {
    pub(super) async fn execute_web_call_fenced(
        &self,
        lease: &HarnessLease,
        name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<Option<WebCallResult>, HarnessError> {
        let future = async {
            match &self.web {
                Some(runtime) => {
                    let limits = runtime.effective_limits(overrides);
                    runtime.execute_with_limits(name, &input, limits).await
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
        session: &SessionRow,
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
        let catalog = ToolCatalog::from_snapshot(&session.agent_snapshot);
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
}
