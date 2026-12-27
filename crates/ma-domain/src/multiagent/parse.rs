// SPDX-License-Identifier: Apache-2.0

//! Wire parsing for `multiagent_20261001` create and update patch payloads.

use std::collections::HashSet;

use serde_json::{Map, Value};

use super::{
    DisabledOnly, MAX_AGENT_ID_CHARS, MAX_PREDEFINED_AGENTS, MULTIAGENT_TYPE_20261001,
    MultiagentError, PredefinedAgentInput, SubagentsSpec,
};

/// Three-state patch field distinguishing omitted, explicit `null`, and a provided value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PatchField<T> {
    /// Key was omitted from the JSON object.
    Omitted,
    /// Key was explicitly set to `null`.
    Null,
    /// Key was provided with a non-null value.
    Value(T),
}

/// Parsed `subagents` patch inside an update request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubagentsPatch {
    /// Switch `subagents` to disabled.
    Disabled,
    /// Enable or recursively merge `subagents`.
    Enabled {
        /// Patch for `subagents.inline_agents`.
        inline_agents: PatchField<bool>,
        /// Patch for `subagents.predefined_agents`.
        predefined_agents: PatchField<Vec<PredefinedAgentInput>>,
    },
}

/// Parsed `multiagent_20261001` update patch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiagentPatch {
    /// Patch for `subagents`.
    pub subagents: PatchField<SubagentsPatch>,
    /// Patch for `workflows` (only `Omitted` or `Value(DisabledOnly)` can pass validation).
    pub workflows: PatchField<DisabledOnly>,
    /// Patch for `advisor` (`Omitted`, `Null`, or `Value(DisabledOnly)`).
    pub advisor: PatchField<DisabledOnly>,
}

impl MultiagentPatch {
    /// Returns referenced predefined agent ids (excluding `self`) supplied directly by this patch.
    #[must_use]
    pub fn referenced_ids(&self) -> Vec<String> {
        match &self.subagents {
            PatchField::Value(SubagentsPatch::Enabled {
                predefined_agents: PatchField::Value(entries),
                ..
            }) => collect_referenced_ids(entries),
            _ => Vec::new(),
        }
    }
}

/// Collects sorted, deduplicated agent ids referenced by `entries` (excluding `self`).
#[must_use]
pub(crate) fn collect_referenced_ids(entries: &[PredefinedAgentInput]) -> Vec<String> {
    let mut ids: Vec<String> = entries
        .iter()
        .filter_map(|entry| match entry {
            PredefinedAgentInput::Agent { id, .. } => Some(id.clone()),
            PredefinedAgentInput::SelfRef => None,
        })
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Parses a create-mode `multiagent` JSON object into a validated [`SubagentsSpec`] plus
/// fail-closed `workflows`/`advisor` checks.
pub fn parse_create(value: &Value) -> Result<SubagentsSpec, MultiagentError> {
    let patch = parse_update_patch(value)?;
    spec_from_create_patch(patch)
}

pub(crate) fn spec_from_create_patch(
    patch: MultiagentPatch,
) -> Result<SubagentsSpec, MultiagentError> {
    match patch.workflows {
        PatchField::Value(DisabledOnly) => {}
        PatchField::Omitted | PatchField::Null => {
            return Err(MultiagentError::new(
                "multiagent.workflows defaults to enabled, which is not supported yet; \
                 set multiagent.workflows to {\"type\": \"disabled\"}",
            ));
        }
    }
    let spec = match patch.subagents {
        PatchField::Omitted | PatchField::Null => SubagentsSpec::Enabled {
            inline_agents: true,
            predefined_agents: Vec::new(),
        },
        PatchField::Value(SubagentsPatch::Disabled) => SubagentsSpec::Disabled,
        PatchField::Value(SubagentsPatch::Enabled {
            inline_agents,
            predefined_agents,
        }) => SubagentsSpec::Enabled {
            inline_agents: match inline_agents {
                PatchField::Omitted | PatchField::Null => true,
                PatchField::Value(enabled) => enabled,
            },
            predefined_agents: match predefined_agents {
                PatchField::Omitted | PatchField::Null => Vec::new(),
                PatchField::Value(entries) => entries,
            },
        },
    };
    validate_subagents_invariant(&spec)?;
    Ok(spec)
}

/// Parses an update-mode `multiagent` JSON object without resolving omitted fields against
/// stored state.
pub fn parse_update_patch(value: &Value) -> Result<MultiagentPatch, MultiagentError> {
    let object = require_object(value, "multiagent")?;
    validate_multiagent_type(object)?;
    reject_unknown_keys(
        object,
        &["type", "subagents", "workflows", "advisor"],
        "multiagent",
    )?;
    let workflows = parse_workflows_patch(object.get("workflows"))?;
    let advisor = parse_advisor_patch(object.get("advisor"))?;
    let subagents = parse_subagents_patch(object.get("subagents"))?;
    Ok(MultiagentPatch {
        subagents,
        workflows,
        advisor,
    })
}

pub(crate) fn validate_subagents_invariant(spec: &SubagentsSpec) -> Result<(), MultiagentError> {
    if let SubagentsSpec::Enabled {
        inline_agents: false,
        predefined_agents,
    } = spec
        && predefined_agents.is_empty()
    {
        return Err(MultiagentError::new(
            "multiagent.subagents.predefined_agents must contain 1-20 entries when \
             inline_agents is disabled",
        ));
    }
    Ok(())
}

fn validate_multiagent_type(object: &Map<String, Value>) -> Result<(), MultiagentError> {
    let kind = require_non_empty_str(object, "type", "multiagent")?;
    if kind == "coordinator" {
        return Err(MultiagentError::new(
            "multiagent.type \"coordinator\" is not supported; use \"multiagent_20261001\"",
        ));
    }
    if kind != MULTIAGENT_TYPE_20261001 {
        return Err(MultiagentError::new(format!(
            "multiagent.type {kind:?} is not supported"
        )));
    }
    Ok(())
}

fn parse_workflows_patch(raw: Option<&Value>) -> Result<PatchField<DisabledOnly>, MultiagentError> {
    let Some(value) = raw else {
        return Ok(PatchField::Omitted);
    };
    if value.is_null() {
        return Err(MultiagentError::new(
            "multiagent.workflows cannot be null because its default is enabled, which is not \
             supported yet; set multiagent.workflows to {\"type\": \"disabled\"}",
        ));
    }
    let object = require_object(value, "multiagent.workflows")?;
    let kind = require_non_empty_str(object, "type", "multiagent.workflows")?;
    match kind {
        "disabled" => {
            reject_unknown_keys(object, &["type"], "multiagent.workflows")?;
            Ok(PatchField::Value(DisabledOnly))
        }
        "enabled" => Err(MultiagentError::new(
            "multiagent.workflows is not supported yet; set multiagent.workflows.type to \"disabled\"",
        )),
        other => Err(MultiagentError::new(format!(
            "multiagent.workflows.type {other:?} is not supported"
        ))),
    }
}

fn parse_advisor_patch(raw: Option<&Value>) -> Result<PatchField<DisabledOnly>, MultiagentError> {
    let Some(value) = raw else {
        return Ok(PatchField::Omitted);
    };
    if value.is_null() {
        return Ok(PatchField::Null);
    }
    let object = require_object(value, "multiagent.advisor")?;
    let kind = require_non_empty_str(object, "type", "multiagent.advisor")?;
    match kind {
        "disabled" => {
            reject_unknown_keys(object, &["type"], "multiagent.advisor")?;
            Ok(PatchField::Value(DisabledOnly))
        }
        "enabled" => Err(MultiagentError::new(
            "multiagent.advisor is not supported yet; set multiagent.advisor.type to \"disabled\"",
        )),
        other => Err(MultiagentError::new(format!(
            "multiagent.advisor.type {other:?} is not supported"
        ))),
    }
}

fn parse_subagents_patch(
    raw: Option<&Value>,
) -> Result<PatchField<SubagentsPatch>, MultiagentError> {
    let Some(value) = raw else {
        return Ok(PatchField::Omitted);
    };
    if value.is_null() {
        return Ok(PatchField::Null);
    }
    let object = require_object(value, "multiagent.subagents")?;
    let kind = require_non_empty_str(object, "type", "multiagent.subagents")?;
    match kind {
        "disabled" => {
            reject_unknown_keys(object, &["type"], "multiagent.subagents")?;
            Ok(PatchField::Value(SubagentsPatch::Disabled))
        }
        "enabled" => {
            reject_unknown_keys(
                object,
                &["type", "inline_agents", "predefined_agents"],
                "multiagent.subagents",
            )?;
            let inline_agents = parse_inline_agents_patch(object.get("inline_agents"))?;
            let predefined_agents = parse_predefined_agents_patch(object.get("predefined_agents"))?;
            Ok(PatchField::Value(SubagentsPatch::Enabled {
                inline_agents,
                predefined_agents,
            }))
        }
        other => Err(MultiagentError::new(format!(
            "multiagent.subagents.type {other:?} is not supported"
        ))),
    }
}

fn parse_inline_agents_patch(raw: Option<&Value>) -> Result<PatchField<bool>, MultiagentError> {
    let Some(value) = raw else {
        return Ok(PatchField::Omitted);
    };
    if value.is_null() {
        return Ok(PatchField::Null);
    }
    let path = "multiagent.subagents.inline_agents";
    let object = require_object(value, path)?;
    reject_unknown_keys(object, &["type"], path)?;
    let kind = require_non_empty_str(object, "type", path)?;
    match kind {
        "enabled" => Ok(PatchField::Value(true)),
        "disabled" => Ok(PatchField::Value(false)),
        other => Err(MultiagentError::new(format!(
            "{path}.type {other:?} is not supported"
        ))),
    }
}

fn parse_predefined_agents_patch(
    raw: Option<&Value>,
) -> Result<PatchField<Vec<PredefinedAgentInput>>, MultiagentError> {
    let Some(value) = raw else {
        return Ok(PatchField::Omitted);
    };
    if value.is_null() {
        return Ok(PatchField::Null);
    }
    let path = "multiagent.subagents.predefined_agents";
    let array = value
        .as_array()
        .ok_or_else(|| MultiagentError::new(format!("{path} must be an array")))?;
    if array.len() > MAX_PREDEFINED_AGENTS {
        return Err(MultiagentError::new(format!(
            "{path} must contain at most {MAX_PREDEFINED_AGENTS} entries"
        )));
    }
    let mut entries = Vec::with_capacity(array.len());
    let mut seen_ids = HashSet::with_capacity(array.len());
    let mut self_count = 0usize;
    for (index, item) in array.iter().enumerate() {
        let entry_path = format!("{path}[{index}]");
        let parsed = parse_predefined_entry(item, &entry_path, &mut seen_ids, &mut self_count)?;
        entries.push(parsed);
    }
    Ok(PatchField::Value(entries))
}

fn parse_predefined_entry(
    entry: &Value,
    path: &str,
    seen_ids: &mut HashSet<String>,
    self_count: &mut usize,
) -> Result<PredefinedAgentInput, MultiagentError> {
    match entry {
        Value::String(id) => {
            validate_agent_id(id, path)?;
            insert_distinct(seen_ids, id, path)?;
            Ok(PredefinedAgentInput::Agent {
                id: id.clone(),
                version: None,
            })
        }
        Value::Object(object) => {
            reject_unknown_keys(object, &["type", "id", "version"], path)?;
            let kind = require_non_empty_str(object, "type", path)?;
            match kind {
                "self" => {
                    if object.len() != 1 {
                        return Err(MultiagentError::new(format!(
                            "{path} self entry must only contain type"
                        )));
                    }
                    *self_count += 1;
                    if *self_count > 1 {
                        return Err(MultiagentError::new(
                            "multiagent.subagents.predefined_agents must contain at most one self entry",
                        ));
                    }
                    Ok(PredefinedAgentInput::SelfRef)
                }
                "agent" => {
                    let id = require_non_empty_str(object, "id", path)?;
                    validate_agent_id(id, path)?;
                    let version = parse_optional_version(object.get("version"), path)?;
                    insert_distinct(seen_ids, id, path)?;
                    Ok(PredefinedAgentInput::Agent {
                        id: id.to_owned(),
                        version,
                    })
                }
                other => Err(MultiagentError::new(format!(
                    "{path}.type {other:?} is not supported"
                ))),
            }
        }
        _ => Err(MultiagentError::new(format!(
            "{path} must be an agent id or roster entry"
        ))),
    }
}

fn parse_optional_version(raw: Option<&Value>, path: &str) -> Result<Option<i32>, MultiagentError> {
    match raw {
        None | Some(Value::Null) => Ok(None),
        Some(value) => {
            let max_version = u64::try_from(i32::MAX).unwrap_or(0);
            let Some(num) = value.as_u64() else {
                return Err(MultiagentError::new(format!(
                    "{path}.version must be a positive integer"
                )));
            };
            if !(1..=max_version).contains(&num) {
                return Err(MultiagentError::new(format!(
                    "{path}.version must be a positive integer"
                )));
            }
            Ok(Some(i32::try_from(num).unwrap_or(i32::MAX)))
        }
    }
}

pub(crate) fn validate_agent_id(id: &str, path: &str) -> Result<(), MultiagentError> {
    if id.is_empty() || id.chars().count() > MAX_AGENT_ID_CHARS {
        return Err(MultiagentError::new(format!(
            "{path} must be 1-{MAX_AGENT_ID_CHARS} characters"
        )));
    }
    Ok(())
}

fn insert_distinct(
    seen: &mut HashSet<String>,
    id: &str,
    path: &str,
) -> Result<(), MultiagentError> {
    if !seen.insert(id.to_owned()) {
        return Err(MultiagentError::new(format!(
            "{path} references duplicate agent id {id:?}"
        )));
    }
    Ok(())
}

pub(crate) fn require_object<'a>(
    value: &'a Value,
    path: &str,
) -> Result<&'a Map<String, Value>, MultiagentError> {
    value
        .as_object()
        .ok_or_else(|| MultiagentError::new(format!("{path} must be an object")))
}

pub(crate) fn require_non_empty_str<'a>(
    object: &'a Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<&'a str, MultiagentError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| MultiagentError::new(format!("{path}.{key} must be a non-empty string")))
}

pub(crate) fn reject_unknown_keys(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), MultiagentError> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(MultiagentError::new(format!(
                "{path}.{key} is not supported"
            )));
        }
    }
    Ok(())
}
