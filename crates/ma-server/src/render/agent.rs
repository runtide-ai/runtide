// SPDX-License-Identifier: Apache-2.0

use ma_api::format_timestamp;
use ma_store::agents::AgentRecord;
use serde_json::{Value, json};

/// Renders an agent or agent version snapshot.
pub(crate) fn agent(record: &AgentRecord) -> Value {
    let config = &record.config;
    let name = if record.name.is_empty() {
        config.get("name").cloned().unwrap_or(Value::Null)
    } else {
        Value::String(record.name.clone())
    };
    json!({
        "type": "agent",
        "id": record.id,
        "version": record.version,
        "name": name,
        "description": config.get("description").cloned().unwrap_or(json!("")),
        "model": config.get("model").cloned().unwrap_or(Value::Null),
        "system": config.get("system").cloned().unwrap_or(json!("")),
        "tools": config.get("tools").cloned().unwrap_or(json!([])),
        "mcp_servers": config.get("mcp_servers").cloned().unwrap_or(json!([])),
        "skills": config.get("skills").cloned().unwrap_or(json!([])),
        "metadata": config.get("metadata").cloned().unwrap_or(json!({})),
        "multiagent": config.get("multiagent").cloned().unwrap_or(Value::Null),
        "execution_identity": config
            .get("execution_identity")
            .cloned()
            .unwrap_or_else(|| json!({"type": "service_account"})),
        "created_at": format_timestamp(record.created_at),
        "updated_at": format_timestamp(record.updated_at),
        "archived_at": record.archived_at.map(format_timestamp),
    })
}
