// SPDX-License-Identifier: Apache-2.0

//! Multiagent snapshot validation for session execution admission (ADR 0045).

use serde_json::Value;

/// Returns whether a snapshot carries a non-null `multiagent` configuration.
pub(super) fn snapshot_has_multiagent(snapshot: &Value) -> bool {
    snapshot
        .get("multiagent")
        .is_some_and(|value| !value.is_null())
}

/// Rejects unresolved legacy roster shapes before any multiagent execution starts.
pub(super) fn validate_resolved_multiagent_snapshot(snapshot: &Value) -> Result<(), String> {
    let invalid = || {
        "multiagent snapshot contains unresolved roster entries; create a new agent version and session"
            .to_owned()
    };
    let multiagent = snapshot
        .get("multiagent")
        .and_then(Value::as_object)
        .ok_or_else(invalid)?;
    if multiagent.get("type").and_then(Value::as_str) != Some("coordinator") {
        return Err(invalid());
    }
    let agents = multiagent
        .get("agents")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    if agents.is_empty() || agents.len() > 20 {
        return Err(invalid());
    }
    for entry in agents {
        let object = entry.as_object().ok_or_else(invalid)?;
        let valid = object.get("type").and_then(Value::as_str) == Some("agent")
            && object
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| !id.is_empty())
            && object
                .get("version")
                .and_then(Value::as_i64)
                .is_some_and(|version| version >= 1)
            && object
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| !name.is_empty())
            && object.contains_key("model")
            && object.get("multiagent").is_none_or(Value::is_null);
        if !valid {
            return Err(invalid());
        }
    }
    Ok(())
}
