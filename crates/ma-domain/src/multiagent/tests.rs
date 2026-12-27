// SPDX-License-Identifier: Apache-2.0
#![cfg(test)]

use serde_json::json;

use super::*;

#[test]
fn create_defaults_and_fail_closed_boundaries() {
    assert_eq!(apply_create(None).unwrap(), None);
    assert_eq!(apply_create(Some(&json!(null))).unwrap(), None);

    // Minimal valid create: workflows explicitly disabled; subagents & advisor take defaults.
    let spec = parse_create(&json!({
        "type": "multiagent_20261001",
        "workflows": {"type": "disabled"}
    }))
    .unwrap();
    assert_eq!(
        spec,
        SubagentsSpec::Enabled {
            inline_agents: true,
            predefined_agents: Vec::new(),
        }
    );

    // Explicit subagents=disabled and advisor=null.
    let disabled = parse_create(&json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "disabled"},
        "workflows": {"type": "disabled"},
        "advisor": null
    }))
    .unwrap();
    assert_eq!(disabled, SubagentsSpec::Disabled);

    // Predefined agents with inline disabled.
    let predefined_only = parse_create(&json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "inline_agents": {"type": "disabled"},
            "predefined_agents": [
                "agent_a",
                {"type": "agent", "id": "agent_b", "version": 3},
                {"type": "self"}
            ]
        },
        "workflows": {"type": "disabled"},
        "advisor": {"type": "disabled"}
    }))
    .unwrap();
    assert_eq!(
        predefined_only,
        SubagentsSpec::Enabled {
            inline_agents: false,
            predefined_agents: vec![
                PredefinedAgentInput::Agent {
                    id: "agent_a".to_owned(),
                    version: None,
                },
                PredefinedAgentInput::Agent {
                    id: "agent_b".to_owned(),
                    version: Some(3),
                },
                PredefinedAgentInput::SelfRef,
            ],
        }
    );

    // Fail-closed cases.
    for (payload, needle) in [
        (
            json!({"type": "coordinator", "agents": ["agent_a"]}),
            "multiagent_20261001",
        ),
        (
            json!({"type": "multiagent_20261001"}),
            "workflows defaults to enabled",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": null}),
            "workflows cannot be null",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "enabled"}}),
            "workflows is not supported",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled", "extra": 1}}),
            "extra is not supported",
        ),
        (
            json!({
                "type": "multiagent_20261001",
                "workflows": {"type": "disabled"},
                "advisor": {"type": "enabled", "model": "claude-opus-4-6"}
            }),
            "advisor is not supported",
        ),
        (
            json!({
                "type": "multiagent_20261001",
                "workflows": {"type": "disabled"},
                "subagents": {
                    "type": "enabled",
                    "inline_agents": {"type": "disabled"},
                    "predefined_agents": []
                }
            }),
            "1-20 entries when inline_agents is disabled",
        ),
        (
            json!({
                "type": "multiagent_20261001",
                "workflows": {"type": "disabled"},
                "subagents": {
                    "type": "enabled",
                    "predefined_agents": [{"type": "self"}, {"type": "self"}]
                }
            }),
            "at most one self",
        ),
        (
            json!({
                "type": "multiagent_20261001",
                "workflows": {"type": "disabled"},
                "subagents": {
                    "type": "enabled",
                    "predefined_agents": ["agent_a", {"type": "agent", "id": "agent_a", "version": 1}]
                }
            }),
            "duplicate agent id",
        ),
    ] {
        let err = parse_create(&payload).expect_err("payload must fail");
        assert!(
            err.message().contains(needle),
            "expected {needle:?} in {:?} for {payload}",
            err.message()
        );
    }
}

#[test]
fn update_merge_preserves_resets_and_enforces_invariants() {
    let existing = ResolvedAgentMultiagent {
        subagents: ResolvedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: vec![ResolvedAgentRef {
                id: "agent_a".to_owned(),
                version: 2,
            }],
        },
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    }
    .to_json();

    // Omitting workflows on existing multiagent_20261001 preserves disabled; disabling inline
    // succeeds because stored predefined_agents has 1 entry.
    let patch = parse_update_patch(&json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "inline_agents": {"type": "disabled"}
        }
    }))
    .unwrap();
    let merged = apply_update(Some(&existing), patch).unwrap();
    assert_eq!(
        merged.subagents,
        MergedSubagents::Enabled {
            inline_agents: false,
            predefined_agents: PredefinedSource::Preserved(vec![ResolvedAgentRef {
                id: "agent_a".to_owned(),
                version: 2,
            }]),
        }
    );

    // Clearing predefined_agents to null while stored inline is disabled fails post-merge.
    let existing_inline_off = ResolvedAgentMultiagent {
        subagents: ResolvedSubagents::Enabled {
            inline_agents: false,
            predefined_agents: vec![ResolvedAgentRef {
                id: "agent_a".to_owned(),
                version: 2,
            }],
        },
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    }
    .to_json();
    let patch_clear = parse_update_patch(&json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "predefined_agents": null
        }
    }))
    .unwrap();
    let err = apply_update(Some(&existing_inline_off), patch_clear).unwrap_err();
    assert!(err.message().contains("1-20 entries"));

    // Resetting subagents to null restores default enabled + inline + empty predefined.
    let patch_reset = parse_update_patch(&json!({
        "type": "multiagent_20261001",
        "subagents": null
    }))
    .unwrap();
    let reset = apply_update(Some(&existing_inline_off), patch_reset).unwrap();
    assert_eq!(
        reset.subagents,
        MergedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: PredefinedSource::Replace(Vec::new()),
        }
    );

    // Switching from legacy coordinator without workflows fails closed.
    let legacy =
        json!({"type": "coordinator", "agents": [{"type": "agent", "id": "a", "version": 1}]});
    let patch_no_wf = parse_update_patch(&json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "disabled"}
    }))
    .unwrap();
    let err = apply_update(Some(&legacy), patch_no_wf).unwrap_err();
    assert!(err.message().contains("workflows defaults to enabled"));
}

#[test]
fn parse_and_merge_cover_every_error_and_transition_branch() {
    assert!(is_orchestration_tool_name(LIST_AGENTS_TOOL));
    assert!(is_orchestration_tool_name(SEND_TO_AGENT_TOOL));
    assert!(is_orchestration_tool_name(SPAWN_INLINE_AGENT_TOOL));
    assert!(!is_orchestration_tool_name("bash"));

    // MultiagentPatch::referenced_ids for enabled and non-enabled patches.
    let p_refs = parse_update_patch(&json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "predefined_agents": [
                {"type": "agent", "id": "agent_b", "version": null},
                {"type": "self"},
                "agent_a"
            ]
        }
    }))
    .unwrap();
    assert_eq!(
        p_refs.referenced_ids(),
        vec!["agent_a".to_owned(), "agent_b".to_owned()]
    );
    let p_disabled = parse_update_patch(&json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "disabled"}
    }))
    .unwrap();
    assert!(p_disabled.referenced_ids().is_empty());

    // Create with explicit nulls for subagents/inline_agents/predefined_agents.
    let with_nulls = parse_create(&json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "inline_agents": null,
            "predefined_agents": null
        },
        "workflows": {"type": "disabled"}
    }))
    .unwrap();
    assert_eq!(
        with_nulls,
        SubagentsSpec::Enabled {
            inline_agents: true,
            predefined_agents: Vec::new()
        }
    );
    assert_eq!(
        apply_create(Some(&json!({
            "type": "multiagent_20261001",
            "subagents": null,
            "workflows": {"type": "disabled"}
        })))
        .unwrap(),
        Some(SubagentsSpec::Enabled {
            inline_agents: true,
            predefined_agents: Vec::new(),
        })
    );

    // Every parse validation error branch.
    let too_many: Vec<Value> = (0..=MAX_PREDEFINED_AGENTS)
        .map(|i| json!(format!("agent_{i}")))
        .collect();
    let long_id = "a".repeat(MAX_AGENT_ID_CHARS + 1);
    for (payload, needle) in [
        (json!("not_obj"), "must be an object"),
        (json!({"type": "other"}), "is not supported"),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "weird"}}),
            "workflows.type",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "advisor": {"type": "weird"}}),
            "advisor.type",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "weird"}}),
            "subagents.type",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "inline_agents": {"type": "weird"}}}),
            "inline_agents.type",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": "not_array"}}),
            "must be an array",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": too_many}}),
            "at most 20",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": [{"type": "self", "id": "x"}]}}),
            "self entry must only contain type",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": [{"type": "other"}]}}),
            "is not supported",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": [123]}}),
            "must be an agent id or roster entry",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": [{"type": "agent", "id": "a", "version": "1"}]}}),
            "positive integer",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": [{"type": "agent", "id": "a", "version": 0}]}}),
            "positive integer",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "predefined_agents": [long_id]}}),
            "1-255 characters",
        ),
        (
            json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}}}),
            "__SHOULD_PASS__",
        ),
    ] {
        if needle == "__SHOULD_PASS__" {
            assert!(parse_create(&payload).is_ok());
            continue;
        }
        let err = parse_create(&payload).expect_err("expected error");
        assert!(
            err.message().contains(needle),
            "{} vs {needle}",
            err.message()
        );
    }

    // All merge transitions: Disabled -> Omitted/Enabled/Disabled, Enabled -> Omitted/Disabled/Enabled(Omitted,Null,Value), fresh patch, direct PatchField::Null workflows.
    let existing_disabled = ResolvedAgentMultiagent {
        subagents: ResolvedSubagents::Disabled,
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    }
    .to_json();
    assert_eq!(
        apply_update(
            Some(&existing_disabled),
            parse_update_patch(&json!({"type": "multiagent_20261001"})).unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Disabled
    );
    assert_eq!(
        apply_update(
            Some(&existing_disabled),
            parse_update_patch(&json!({
                "type": "multiagent_20261001",
                "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": ["agent_x"]}
            }))
            .unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: PredefinedSource::Replace(vec![PredefinedAgentInput::Agent {
                id: "agent_x".to_owned(),
                version: None,
            }]),
        }
    );
    assert_eq!(
        apply_update(
            Some(&existing_disabled),
            parse_update_patch(&json!({
                "type": "multiagent_20261001",
                "subagents": {"type": "enabled"}
            }))
            .unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: PredefinedSource::Replace(Vec::new()),
        }
    );

    let existing_enabled = ResolvedAgentMultiagent {
        subagents: ResolvedSubagents::Enabled {
            inline_agents: false,
            predefined_agents: vec![ResolvedAgentRef {
                id: "agent_a".to_owned(),
                version: 1,
            }],
        },
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    }
    .to_json();
    assert_eq!(
        apply_update(
            Some(&existing_enabled),
            parse_update_patch(&json!({"type": "multiagent_20261001"})).unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Enabled {
            inline_agents: false,
            predefined_agents: PredefinedSource::Preserved(vec![ResolvedAgentRef {
                id: "agent_a".to_owned(),
                version: 1,
            }]),
        }
    );
    assert_eq!(
        apply_update(
            Some(&existing_enabled),
            parse_update_patch(&json!({
                "type": "multiagent_20261001",
                "subagents": {"type": "disabled"}
            }))
            .unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Disabled
    );
    assert_eq!(
        apply_update(
            Some(&existing_enabled),
            parse_update_patch(&json!({
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "inline_agents": null,
                    "predefined_agents": ["agent_b"]
                }
            }))
            .unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: PredefinedSource::Replace(vec![PredefinedAgentInput::Agent {
                id: "agent_b".to_owned(),
                version: None,
            }]),
        }
    );
    // Fresh update from None with both Disabled and Enabled.
    assert_eq!(
        apply_update(
            None,
            parse_update_patch(&json!({
                "type": "multiagent_20261001",
                "subagents": {"type": "disabled"},
                "workflows": {"type": "disabled"}
            }))
            .unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Disabled
    );
    assert_eq!(
        apply_update(
            None,
            parse_update_patch(&json!({
                "type": "multiagent_20261001",
                "workflows": {"type": "disabled"}
            }))
            .unwrap()
        )
        .unwrap()
        .subagents,
        MergedSubagents::Enabled {
            inline_agents: true,
            predefined_agents: PredefinedSource::Replace(Vec::new()),
        }
    );
    // Direct PatchField::Null workflows fails closed against existing.
    let err = apply_update(
        Some(&existing_enabled),
        MultiagentPatch {
            subagents: PatchField::Omitted,
            workflows: PatchField::Null,
            advisor: PatchField::Omitted,
        },
    )
    .unwrap_err();
    assert!(err.message().contains("workflows cannot be null"));
}
