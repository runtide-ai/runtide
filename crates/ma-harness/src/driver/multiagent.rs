// SPDX-License-Identifier: Apache-2.0

//! Multiagent snapshot validation for agent CRUD, session admission, and child thread admission
//! (ADR 0072).

use crate::policy::{EvaluatedPermission, ToolCatalog};
use ma_domain::multiagent::{ResolvedAgentMultiagent, SessionMultiagent, ThreadAgent};
use serde_json::Value;

/// Returns whether a snapshot enables any tool with `always_ask` confirmation policy.
pub(super) fn snapshot_requires_confirmation(snapshot: &Value, catalog: &ToolCatalog) -> bool {
    if catalog
        .policies
        .keys()
        .any(|name| catalog.permission(name) == EvaluatedPermission::Ask)
    {
        return true;
    }
    let Some(entries) = snapshot.get("tools").and_then(Value::as_array) else {
        return false;
    };
    for entry in entries {
        if entry.get("type").and_then(Value::as_str) != Some("mcp_toolset") {
            continue;
        }
        let default_ask = entry
            .get("default_config")
            .and_then(|cfg| cfg.get("permission_policy"))
            .and_then(|pol| pol.get("type"))
            .and_then(Value::as_str)
            == Some("always_ask");
        if default_ask {
            return true;
        }
        if entry
            .get("configs")
            .and_then(Value::as_array)
            .is_some_and(|configs| {
                configs.iter().any(|cfg| {
                    cfg.get("permission_policy")
                        .and_then(|pol| pol.get("type"))
                        .and_then(Value::as_str)
                        == Some("always_ask")
                })
            })
        {
            return true;
        }
    }
    false
}

/// Returns whether a snapshot carries a non-null `multiagent` configuration.
pub(super) fn snapshot_has_multiagent(snapshot: &Value) -> bool {
    snapshot
        .get("multiagent")
        .is_some_and(|value| !value.is_null())
}

/// Validates a persisted agent config's `multiagent` field (`ResolvedAgentMultiagent` shape).
pub(super) fn validate_resolved_agent_multiagent(snapshot: &Value) -> Result<(), String> {
    let Some(multiagent) = snapshot.get("multiagent").filter(|value| !value.is_null()) else {
        return Ok(());
    };
    ResolvedAgentMultiagent::from_json(multiagent)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// Validates a materialized session snapshot's `multiagent` field (`SessionMultiagent` shape)
/// and returns the parsed configuration so callers can also validate predefined member snapshots.
pub(super) fn validate_resolved_multiagent_snapshot(
    snapshot: &Value,
) -> Result<Option<SessionMultiagent>, String> {
    let Some(multiagent) = snapshot.get("multiagent").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    SessionMultiagent::from_json(multiagent)
        .map(Some)
        .map_err(|error| error.to_string())
}

/// Validates a child thread's `agent_snapshot` (`multiagent` key omitted and valid canonical
/// `ThreadAgent`).
pub(super) fn validate_child_thread_agent(snapshot: &Value) -> Result<(), String> {
    ThreadAgent::from_snapshot(snapshot)
        .map(|_| ())
        .map_err(|error| error.to_string())
}
