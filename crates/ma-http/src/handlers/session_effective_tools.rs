// SPDX-License-Identifier: Apache-2.0

//! Session effective-tools extension endpoint.

use std::collections::BTreeSet;

use axum::Json;
use axum::extract::{Path, State};
use ma_api::format_timestamp;
use ma_harness::policy::ToolCatalog;
use ma_store::harness::HarnessModelAttemptRow;
use serde_json::{Value, json};

use crate::authz::PrivacyRead;
use crate::error::ApiResult;
use crate::state::AppState;

fn render_tools(catalog: &ToolCatalog) -> Vec<Value> {
    catalog
        .effective_tool_names()
        .into_iter()
        .map(|name| {
            let kind = if catalog.is_custom(&name) {
                "custom"
            } else {
                "builtin"
            };
            json!({"name": name, "kind": kind})
        })
        .collect()
}

fn declared_mcp_servers(snapshot: &Value) -> Vec<String> {
    snapshot
        .get("mcp_servers")
        .and_then(Value::as_array)
        .map(|servers| {
            servers
                .iter()
                .filter_map(|server| server.get("name").and_then(Value::as_str))
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        })
        .unwrap_or_default()
}

fn render_latest_manifest(attempt: Option<&HarnessModelAttemptRow>) -> Value {
    let Some(attempt) = attempt else {
        return Value::Null;
    };
    let manifest = &attempt.request_manifest;
    json!({
        "provider_id": attempt.provider_id,
        "wire_model": attempt.wire_model,
        "message_count": manifest.get("message_count").and_then(Value::as_u64),
        "tool_count": manifest.get("tool_count").and_then(Value::as_u64),
        "tools_sha256": manifest.get("tools_sha256").and_then(Value::as_str),
        "system_sha256": manifest.get("system_sha256").and_then(Value::as_str),
        "state": attempt.state,
        "started_at": format_timestamp(attempt.started_at),
    })
}

/// `GET /v1/runtide/sessions/{session_id}/effective-tools`
pub(crate) async fn get(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    Path(session_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let session = state
        .store
        .authorized_get_session(&access, &session_id)
        .await?;
    let latest = state
        .store
        .latest_harness_attempt(session.workspace_id.as_str(), &session.id)
        .await?;
    let catalog = ToolCatalog::from_snapshot(&session.agent_snapshot);
    Ok(Json(json!({
        "type": "session_effective_tools",
        "session_id": session.id,
        "tools": render_tools(&catalog),
        "mcp_servers": declared_mcp_servers(&session.agent_snapshot),
        "latest_manifest": render_latest_manifest(latest.as_ref()),
    })))
}
