// SPDX-License-Identifier: Apache-2.0

//! Create default expansion and layered update merge for `multiagent_20261001`.

use serde_json::Value;

use super::parse::{
    MultiagentPatch, PatchField, SubagentsPatch, parse_create, spec_from_create_patch,
};
use super::{
    DisabledOnly, MultiagentError, PredefinedAgentInput, ResolvedAgentMultiagent, ResolvedAgentRef,
    ResolvedSubagents, SubagentsSpec,
};

/// Result of merging an update patch against stored state, indicating whether
/// `predefined_agents` keeps stored version pins or requires fresh resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PredefinedSource {
    /// Preserved verbatim from the stored `multiagent_20261001` version (including frozen `self`).
    Preserved(Vec<ResolvedAgentRef>),
    /// Replaced by a new request array (or cleared to empty) and must be resolved against storage.
    Replace(Vec<PredefinedAgentInput>),
}

/// Post-merge `subagents` state ready for database resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergedSubagents {
    /// Subagents disabled.
    Disabled,
    /// Subagents enabled with inline flag and predefined roster source.
    Enabled {
        /// Effective `inline_agents` toggle.
        inline_agents: bool,
        /// Source for `predefined_agents`.
        predefined_agents: PredefinedSource,
    },
}

/// Post-merge `multiagent_20261001` state ready for database resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedMultiagent {
    /// Merged `subagents` configuration.
    pub subagents: MergedSubagents,
    /// Dynamic workflows (always disabled in ADR 0072).
    pub workflows: DisabledOnly,
    /// Advisor consultations (always disabled in ADR 0072).
    pub advisor: DisabledOnly,
}

/// Applies create-mode parsing and defaults to an optional `multiagent` JSON value.
pub fn apply_create(raw: Option<&Value>) -> Result<Option<SubagentsSpec>, MultiagentError> {
    let Some(value) = raw.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    parse_create(value).map(Some)
}

/// Applies an update patch against the agent's stored `multiagent` JSON value.
///
/// If the stored value is absent, `null`, or a legacy/non-`multiagent_20261001` object,
/// the patch is treated as a full create-mode replacement.
pub fn apply_update(
    existing_raw: Option<&Value>,
    patch: MultiagentPatch,
) -> Result<MergedMultiagent, MultiagentError> {
    let existing = existing_raw
        .filter(|value| !value.is_null())
        .and_then(|value| ResolvedAgentMultiagent::from_json(value).ok());

    let Some(existing) = existing else {
        return apply_fresh_patch(patch);
    };

    // Stored workflows is already DisabledOnly; PatchField::Null was rejected during parsing.
    let workflows = match patch.workflows {
        PatchField::Omitted | PatchField::Value(DisabledOnly) => existing.workflows,
        PatchField::Null => {
            return Err(MultiagentError::new(
                "multiagent.workflows cannot be null because its default is enabled, which is not \
                 supported yet; set multiagent.workflows to {\"type\": \"disabled\"}",
            ));
        }
    };
    let advisor = match patch.advisor {
        PatchField::Omitted | PatchField::Null | PatchField::Value(DisabledOnly) => DisabledOnly,
    };
    let subagents = merge_subagents(existing.subagents, patch.subagents)?;
    validate_merged_invariant(&subagents)?;
    Ok(MergedMultiagent {
        subagents,
        workflows,
        advisor,
    })
}

fn apply_fresh_patch(patch: MultiagentPatch) -> Result<MergedMultiagent, MultiagentError> {
    let spec = spec_from_create_patch(patch)?;
    let subagents = match spec {
        SubagentsSpec::Disabled => MergedSubagents::Disabled,
        SubagentsSpec::Enabled {
            inline_agents,
            predefined_agents,
        } => MergedSubagents::Enabled {
            inline_agents,
            predefined_agents: PredefinedSource::Replace(predefined_agents),
        },
    };
    Ok(MergedMultiagent {
        subagents,
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    })
}

fn merge_subagents(
    existing: ResolvedSubagents,
    patch: PatchField<SubagentsPatch>,
) -> Result<MergedSubagents, MultiagentError> {
    match patch {
        PatchField::Omitted => Ok(match existing {
            ResolvedSubagents::Disabled => MergedSubagents::Disabled,
            ResolvedSubagents::Enabled {
                inline_agents,
                predefined_agents,
            } => MergedSubagents::Enabled {
                inline_agents,
                predefined_agents: PredefinedSource::Preserved(predefined_agents),
            },
        }),
        PatchField::Null => Ok(MergedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: PredefinedSource::Replace(Vec::new()),
        }),
        PatchField::Value(SubagentsPatch::Disabled) => Ok(MergedSubagents::Disabled),
        PatchField::Value(SubagentsPatch::Enabled {
            inline_agents: inline_patch,
            predefined_agents: predefined_patch,
        }) => match existing {
            ResolvedSubagents::Disabled => Ok(MergedSubagents::Enabled {
                inline_agents: match inline_patch {
                    PatchField::Omitted | PatchField::Null => true,
                    PatchField::Value(enabled) => enabled,
                },
                predefined_agents: PredefinedSource::Replace(match predefined_patch {
                    PatchField::Omitted | PatchField::Null => Vec::new(),
                    PatchField::Value(entries) => entries,
                }),
            }),
            ResolvedSubagents::Enabled {
                inline_agents: stored_inline,
                predefined_agents: stored_predefined,
            } => {
                let inline_agents = match inline_patch {
                    PatchField::Omitted => stored_inline,
                    PatchField::Null => true,
                    PatchField::Value(enabled) => enabled,
                };
                let predefined_agents = match predefined_patch {
                    PatchField::Omitted => PredefinedSource::Preserved(stored_predefined),
                    PatchField::Null => PredefinedSource::Replace(Vec::new()),
                    PatchField::Value(entries) => PredefinedSource::Replace(entries),
                };
                Ok(MergedSubagents::Enabled {
                    inline_agents,
                    predefined_agents,
                })
            }
        },
    }
}

fn validate_merged_invariant(subagents: &MergedSubagents) -> Result<(), MultiagentError> {
    if let MergedSubagents::Enabled {
        inline_agents: false,
        predefined_agents,
    } = subagents
    {
        let is_empty = match predefined_agents {
            PredefinedSource::Preserved(refs) => refs.is_empty(),
            PredefinedSource::Replace(inputs) => inputs.is_empty(),
        };
        if is_empty {
            return Err(MultiagentError::new(
                "multiagent.subagents.predefined_agents must contain 1-20 entries when \
                 inline_agents is disabled",
            ));
        }
    }
    Ok(())
}
