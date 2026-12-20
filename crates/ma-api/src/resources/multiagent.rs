// SPDX-License-Identifier: Apache-2.0

//! Agent `multiagent` request validation (ADR 0045).

use std::collections::HashSet;

use serde_json::Value;

use crate::error::ApiError;

use super::common::{
    invalid, reject_unknown_keys, require_limited_string, require_non_empty, require_object,
};

const MAX_ROSTER_ENTRIES: usize = 20;
const MAX_AGENT_ID_CHARS: usize = 255;

/// Validates the optional agent `multiagent` object.
pub fn validate_multiagent(multiagent: Option<&Value>) -> Result<(), ApiError> {
    let Some(value) = multiagent else {
        return Ok(());
    };
    let object = require_object(value, "multiagent")?;
    reject_unknown_keys(object, &["type", "agents"], "multiagent")?;
    let kind = require_non_empty(object, "type", "multiagent")?;
    if kind != "coordinator" {
        return Err(invalid(format!(
            "multiagent.type {kind:?} is not supported"
        )));
    }
    let agents = object
        .get("agents")
        .ok_or_else(|| invalid("multiagent.agents is required"))?
        .as_array()
        .ok_or_else(|| invalid("multiagent.agents must be an array"))?;
    if agents.is_empty() || agents.len() > MAX_ROSTER_ENTRIES {
        return Err(invalid("multiagent.agents must contain 1-20 entries"));
    }
    let mut seen_ids = HashSet::with_capacity(agents.len());
    let mut self_count = 0usize;
    for (index, entry) in agents.iter().enumerate() {
        let path = format!("multiagent.agents[{index}]");
        match entry {
            Value::String(id) => validate_agent_id(id, &path)?,
            Value::Object(entry_object) => {
                reject_unknown_keys(entry_object, &["type", "id", "version"], &path)?;
                let entry_type = require_non_empty(entry_object, "type", &path)?;
                match entry_type.as_str() {
                    "self" => {
                        if entry_object.len() != 1 {
                            return Err(invalid(format!(
                                "{path} self entry must only contain type"
                            )));
                        }
                        self_count += 1;
                        if self_count > 1 {
                            return Err(invalid(
                                "multiagent.agents must contain at most one self entry",
                            ));
                        }
                        continue;
                    }
                    "agent" => {
                        require_limited_string(
                            entry_object,
                            "id",
                            &path,
                            MAX_AGENT_ID_CHARS,
                            true,
                        )?;
                        let id = entry_object
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let max_version = u64::try_from(i32::MAX).unwrap_or(0);
                        if let Some(version) = entry_object.get("version")
                            && !version
                                .as_u64()
                                .is_some_and(|value| (1..=max_version).contains(&value))
                        {
                            return Err(invalid(format!(
                                "{path}.version must be a positive integer"
                            )));
                        }
                        validate_distinct(&mut seen_ids, id, &path)?;
                        continue;
                    }
                    other => {
                        return Err(invalid(format!("{path}.type {other:?} is not supported")));
                    }
                }
            }
            _ => {
                return Err(invalid(format!(
                    "{path} must be an agent id or roster entry"
                )));
            }
        }
        let id = entry.as_str().unwrap_or_default();
        validate_distinct(&mut seen_ids, id, &path)?;
    }
    Ok(())
}

fn validate_agent_id(id: &str, path: &str) -> Result<(), ApiError> {
    if id.is_empty() || id.chars().count() > MAX_AGENT_ID_CHARS {
        return Err(invalid(format!(
            "{path} must be 1-{MAX_AGENT_ID_CHARS} characters"
        )));
    }
    Ok(())
}

fn validate_distinct(seen_ids: &mut HashSet<String>, id: &str, path: &str) -> Result<(), ApiError> {
    if !seen_ids.insert(id.to_owned()) {
        return Err(invalid(format!(
            "{path} references duplicate agent id {id:?}"
        )));
    }
    Ok(())
}
