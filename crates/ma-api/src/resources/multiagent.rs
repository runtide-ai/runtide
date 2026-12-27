// SPDX-License-Identifier: Apache-2.0

//! Agent `multiagent_20261001` HTTP-boundary request validation (ADR 0072).

use std::collections::HashSet;

use serde_json::{Map, Value};

use crate::error::ApiError;

use super::common::{
    invalid, reject_unknown_keys, require_limited_string, require_non_empty, require_object,
};

/// Wire `multiagent.type` accepted by Runtide.
pub const MULTIAGENT_TYPE_20261001: &str = "multiagent_20261001";
/// Maximum entries permitted in `subagents.predefined_agents`.
pub const MAX_PREDEFINED_AGENTS: usize = 20;
/// Maximum character length for a predefined agent identifier.
pub const MAX_AGENT_ID_CHARS: usize = 255;

/// Validates the optional `multiagent` field on `POST /v1/agents` (create).
///
/// `None` and `Some(Value::Null)` both succeed (no multiagent configuration).
pub fn validate_multiagent_create(multiagent: Option<&Value>) -> Result<(), ApiError> {
    let Some(value) = multiagent.filter(|value| !value.is_null()) else {
        return Ok(());
    };
    let object = validate_common_object(value)?;
    if object.get("workflows").is_none() {
        return Err(invalid(
            "multiagent.workflows defaults to enabled, which is not supported yet; \
             set multiagent.workflows to {\"type\": \"disabled\"}",
        ));
    }
    if let Some(subagents) = object.get("subagents").filter(|value| !value.is_null()) {
        let sub_obj = require_object(subagents, "multiagent.subagents")?;
        if sub_obj.get("type").and_then(Value::as_str) == Some("enabled") {
            let inline_disabled = sub_obj
                .get("inline_agents")
                .and_then(Value::as_object)
                .and_then(|obj| obj.get("type"))
                .and_then(Value::as_str)
                == Some("disabled");
            let predefined_empty = match sub_obj.get("predefined_agents") {
                None | Some(Value::Null) => true,
                Some(Value::Array(items)) => items.is_empty(),
                Some(_) => false,
            };
            if inline_disabled && predefined_empty {
                return Err(invalid(
                    "multiagent.subagents.predefined_agents must contain 1-20 entries when \
                     inline_agents is disabled",
                ));
            }
        }
    }
    Ok(())
}

/// Validates the optional `multiagent` field on `POST /v1/agents/{id}` (update).
///
/// `None` (omitted) and `Some(Value::Null)` (explicit clear) both succeed. Cross-field checks
/// that depend on the stored `multiagent` value (omitted `workflows` on a fresh switch, or
/// `inline_agents: disabled` with omitted `predefined_agents`) are enforced authoritatively by
/// `ma-domain::multiagent::apply_update` inside the store transaction.
pub fn validate_multiagent_update(multiagent: Option<&Value>) -> Result<(), ApiError> {
    let Some(value) = multiagent.filter(|value| !value.is_null()) else {
        return Ok(());
    };
    let _ = validate_common_object(value)?;
    Ok(())
}

fn validate_common_object(value: &Value) -> Result<&Map<String, Value>, ApiError> {
    let object = require_object(value, "multiagent")?;
    let kind = require_non_empty(object, "type", "multiagent")?;
    if kind == "coordinator" {
        return Err(invalid(
            "multiagent.type \"coordinator\" is not supported; use \"multiagent_20261001\"",
        ));
    }
    if kind != MULTIAGENT_TYPE_20261001 {
        return Err(invalid(format!(
            "multiagent.type {kind:?} is not supported"
        )));
    }
    reject_unknown_keys(
        object,
        &["type", "subagents", "workflows", "advisor"],
        "multiagent",
    )?;
    if let Some(workflows) = object.get("workflows") {
        validate_workflows(workflows)?;
    }
    if let Some(advisor) = object.get("advisor") {
        validate_advisor(advisor)?;
    }
    if let Some(subagents) = object.get("subagents") {
        validate_subagents(subagents)?;
    }
    Ok(object)
}

fn validate_workflows(value: &Value) -> Result<(), ApiError> {
    if value.is_null() {
        return Err(invalid(
            "multiagent.workflows cannot be null because its default is enabled, which is not \
             supported yet; set multiagent.workflows to {\"type\": \"disabled\"}",
        ));
    }
    let object = require_object(value, "multiagent.workflows")?;
    let kind = require_non_empty(object, "type", "multiagent.workflows")?;
    match kind.as_str() {
        "disabled" => reject_unknown_keys(object, &["type"], "multiagent.workflows"),
        "enabled" => Err(invalid(
            "multiagent.workflows is not supported yet; set multiagent.workflows.type to \"disabled\"",
        )),
        other => Err(invalid(format!(
            "multiagent.workflows.type {other:?} is not supported"
        ))),
    }
}

fn validate_advisor(value: &Value) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, "multiagent.advisor")?;
    let kind = require_non_empty(object, "type", "multiagent.advisor")?;
    match kind.as_str() {
        "disabled" => reject_unknown_keys(object, &["type"], "multiagent.advisor"),
        "enabled" => Err(invalid(
            "multiagent.advisor is not supported yet; set multiagent.advisor.type to \"disabled\"",
        )),
        other => Err(invalid(format!(
            "multiagent.advisor.type {other:?} is not supported"
        ))),
    }
}

fn validate_subagents(value: &Value) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, "multiagent.subagents")?;
    let kind = require_non_empty(object, "type", "multiagent.subagents")?;
    match kind.as_str() {
        "disabled" => reject_unknown_keys(object, &["type"], "multiagent.subagents"),
        "enabled" => {
            reject_unknown_keys(
                object,
                &["type", "inline_agents", "predefined_agents"],
                "multiagent.subagents",
            )?;
            if let Some(inline) = object.get("inline_agents") {
                validate_inline_agents(inline)?;
            }
            if let Some(predefined) = object.get("predefined_agents") {
                validate_predefined_agents(predefined)?;
            }
            Ok(())
        }
        other => Err(invalid(format!(
            "multiagent.subagents.type {other:?} is not supported"
        ))),
    }
}

fn validate_inline_agents(value: &Value) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let path = "multiagent.subagents.inline_agents";
    let object = require_object(value, path)?;
    reject_unknown_keys(object, &["type"], path)?;
    let kind = require_non_empty(object, "type", path)?;
    match kind.as_str() {
        "enabled" | "disabled" => Ok(()),
        other => Err(invalid(format!("{path}.type {other:?} is not supported"))),
    }
}

fn validate_predefined_agents(value: &Value) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let path = "multiagent.subagents.predefined_agents";
    let entries = value
        .as_array()
        .ok_or_else(|| invalid(format!("{path} must be an array")))?;
    if entries.len() > MAX_PREDEFINED_AGENTS {
        return Err(invalid(format!(
            "{path} must contain at most {MAX_PREDEFINED_AGENTS} entries"
        )));
    }
    let mut seen_ids = HashSet::with_capacity(entries.len());
    let mut self_count = 0usize;
    for (index, entry) in entries.iter().enumerate() {
        let entry_path = format!("{path}[{index}]");
        validate_predefined_entry(entry, &entry_path, &mut seen_ids, &mut self_count)?;
    }
    Ok(())
}

fn validate_predefined_entry(
    entry: &Value,
    path: &str,
    seen_ids: &mut HashSet<String>,
    self_count: &mut usize,
) -> Result<(), ApiError> {
    match entry {
        Value::String(id) => {
            validate_agent_id(id, path)?;
            validate_distinct(seen_ids, id, path)
        }
        Value::Object(entry_object) => {
            reject_unknown_keys(entry_object, &["type", "id", "version"], path)?;
            let entry_type = require_non_empty(entry_object, "type", path)?;
            match entry_type.as_str() {
                "self" => {
                    if entry_object.len() != 1 {
                        return Err(invalid(format!("{path} self entry must only contain type")));
                    }
                    *self_count += 1;
                    if *self_count > 1 {
                        return Err(invalid(
                            "multiagent.subagents.predefined_agents must contain at most one self entry",
                        ));
                    }
                    Ok(())
                }
                "agent" => {
                    require_limited_string(entry_object, "id", path, MAX_AGENT_ID_CHARS, true)?;
                    let id = entry_object
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let max_version = u64::try_from(i32::MAX).unwrap_or(0);
                    if let Some(version) = entry_object.get("version")
                        && !version.is_null()
                        && !version
                            .as_u64()
                            .is_some_and(|value| (1..=max_version).contains(&value))
                    {
                        return Err(invalid(format!(
                            "{path}.version must be a positive integer"
                        )));
                    }
                    validate_distinct(seen_ids, id, path)
                }
                other => Err(invalid(format!("{path}.type {other:?} is not supported"))),
            }
        }
        _ => Err(invalid(format!(
            "{path} must be an agent id or roster entry"
        ))),
    }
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
