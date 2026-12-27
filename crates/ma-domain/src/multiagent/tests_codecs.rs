// SPDX-License-Identifier: Apache-2.0
#![cfg(test)]

use serde_json::{Value, json};

use super::*;

fn sample_saved_member(id: &str, version: i32, name: &str) -> Value {
    json!({
        "type": "agent",
        "id": id,
        "version": version,
        "name": name,
        "description": "Searches docs",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "Be concise.",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"}
    })
}

fn sample_inline_member(name: &str) -> Value {
    json!({
        "type": "inline",
        "name": name,
        "description": "Reviews diffs",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "Be concise.",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"}
    })
}

#[test]
fn canonical_fixture_a_b_c_contracts_and_inline_builder() {
    // Fixture A: resolved agent config multiagent
    let fixture_a = json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "inline_agents": {"type": "enabled"},
            "predefined_agents": [
                {"type": "agent", "id": "agent_01sub", "version": 2}
            ]
        },
        "workflows": {"type": "disabled"},
        "advisor": {"type": "disabled"}
    });
    let agent_multi = ResolvedAgentMultiagent::from_json(&fixture_a).unwrap();
    assert_eq!(agent_multi.to_json(), fixture_a);

    // Fixture B: materialized session snapshot multiagent
    let member_json = sample_saved_member("agent_01sub", 2, "Researcher");
    let fixture_b = json!({
        "type": "multiagent_20261001",
        "subagents": {
            "type": "enabled",
            "inline_agents": {"type": "enabled"},
            "predefined_agents": [member_json]
        },
        "workflows": {"type": "disabled"},
        "advisor": {"type": "disabled"}
    });
    let session_multi = SessionMultiagent::from_json(&fixture_b).unwrap();
    assert_eq!(session_multi.to_json(), fixture_b);
    // Session parser must reject unresolved agent refs (Fixture A).
    assert!(SessionMultiagent::from_json(&fixture_a).is_err());

    // Fixture C: inline thread agent snapshot
    let mut primary = sample_saved_member("agent_primary", 1, "Lead");
    primary["multiagent"] = fixture_b;
    let inline = build_inline_agent_snapshot(
        &primary,
        InlineAgentInput {
            name: "  Code Reviewer  ",
            description: Some("Reviews diffs"),
            system: None,
        },
    )
    .unwrap();
    assert_eq!(inline.kind_str(), "inline");
    assert_eq!(inline.name(), "Code Reviewer");
    assert_eq!(inline.agent_id(), None);
    let ThreadAgent::Inline { snapshot, .. } = &inline else {
        panic!("expected inline");
    };
    assert_eq!(*snapshot, sample_inline_member("Code Reviewer"));
    assert_eq!(ThreadAgent::from_snapshot(snapshot).unwrap(), inline);

    // Reserved advisor name rejected case-insensitively after trim.
    let err = build_inline_agent_snapshot(
        &primary,
        InlineAgentInput {
            name: "  Anthropic.Advisor ",
            description: None,
            system: Some("override"),
        },
    )
    .unwrap_err();
    assert!(err.message().contains("reserved"));
    assert_eq!(err.to_string(), err.message());
}

#[test]
fn snapshot_codecs_accessors_and_canonical_negative_cases() {
    // Legacy coordinator consistently reports the canonical error message (even with `agents`).
    let legacy =
        json!({"type": "coordinator", "agents": [{"type": "agent", "id": "a", "version": 1}]});
    let expected_legacy =
        "multiagent configuration must be resolved multiagent_20261001; create a new agent version";
    assert_eq!(
        ResolvedAgentMultiagent::from_json(&legacy)
            .unwrap_err()
            .message(),
        expected_legacy
    );
    assert_eq!(
        SessionMultiagent::from_json(&legacy).unwrap_err().message(),
        expected_legacy
    );

    // SessionMultiagent accessors + from_optional_json + disabled roundtrip.
    assert_eq!(SessionMultiagent::from_optional_json(None).unwrap(), None);
    assert_eq!(
        SessionMultiagent::from_optional_json(Some(&json!(null))).unwrap(),
        None
    );
    let disabled_session = SessionMultiagent {
        subagents: SessionSubagents::Disabled,
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    };
    assert!(!disabled_session.subagents_enabled());
    assert!(!disabled_session.inline_agents_enabled());
    assert!(disabled_session.predefined_agents().is_empty());
    let disabled_json = disabled_session.to_json();
    assert_eq!(
        SessionMultiagent::from_optional_json(Some(&disabled_json)).unwrap(),
        Some(disabled_session)
    );

    let enabled_session = SessionMultiagent {
        subagents: SessionSubagents::Enabled {
            inline_agents: false,
            predefined_agents: vec![SessionRosterMember {
                id: "agent_1".to_owned(),
                version: 1,
                name: "Worker".to_owned(),
                description: Some("Searches docs".to_owned()),
                snapshot: sample_saved_member("agent_1", 1, "Worker"),
            }],
        },
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    };
    assert!(enabled_session.subagents_enabled());
    assert!(!enabled_session.inline_agents_enabled());
    assert_eq!(enabled_session.predefined_agents().len(), 1);
    assert_eq!(
        SessionMultiagent::from_json(&enabled_session.to_json()).unwrap(),
        enabled_session
    );

    // ResolvedAgentMultiagent disabled roundtrip + error branches.
    let disabled_resolved = ResolvedAgentMultiagent {
        subagents: ResolvedSubagents::Disabled,
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    };
    assert_eq!(
        ResolvedAgentMultiagent::from_json(&disabled_resolved.to_json()).unwrap(),
        disabled_resolved
    );
    let too_many_refs: Vec<Value> = (0..=MAX_PREDEFINED_AGENTS)
        .map(|i| json!({"type": "agent", "id": format!("a{i}"), "version": 1}))
        .collect();
    for bad in [
        json!({"type": "coordinator", "subagents": {"type": "disabled"}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "disabled"}, "workflows": {"type": "enabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "weird"}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "weird"}, "predefined_agents": []}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": "bad"}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": too_many_refs}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "disabled"}, "predefined_agents": []}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": [{"type": "self"}]}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": [{"type": "agent", "id": "a", "version": 0}]}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": [{"type": "agent", "id": "a", "version": "x"}]}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": [{"type": "agent", "id": "a", "version": 1}, {"type": "agent", "id": "a", "version": 2}]}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
        json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": []}, "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}}),
    ] {
        assert!(ResolvedAgentMultiagent::from_json(&bad).is_err(), "{bad}");
    }

    // SessionMultiagent missing subagents + inline member rejected + string model accepted.
    assert!(SessionMultiagent::from_json(&json!({"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "advisor": {"type": "disabled"}})).is_err());
    assert!(SessionMultiagent::from_json(&json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": [sample_inline_member("Temp")]},
        "workflows": {"type": "disabled"},
        "advisor": {"type": "disabled"}
    })).is_err());

    // ThreadAgent::from_snapshot canonical checks: valid saved (object and string model) + every
    // missing/invalid canonical field and explicit multiagent: null rejected.
    let saved_snap = sample_saved_member("agent_1", 2, "Saved");
    let saved = ThreadAgent::from_snapshot(&saved_snap).unwrap();
    assert_eq!(saved.name(), "Saved");
    assert_eq!(saved.kind_str(), "agent");
    assert_eq!(saved.agent_id(), Some("agent_1"));
    let mut string_model = saved_snap.clone();
    string_model["model"] = json!("claude-sonnet-4-6");
    assert!(ThreadAgent::from_snapshot(&string_model).is_ok());

    let mut nested = saved_snap.clone();
    nested["multiagent"] = disabled_json;
    assert!(ThreadAgent::from_snapshot(&nested).is_err());
    let mut null_multiagent = saved_snap.clone();
    null_multiagent["multiagent"] = Value::Null;
    assert!(ThreadAgent::from_snapshot(&null_multiagent).is_err());

    for missing_key in [
        "description",
        "model",
        "system",
        "tools",
        "mcp_servers",
        "skills",
        "execution_identity",
    ] {
        let mut incomplete = saved_snap.clone();
        incomplete.as_object_mut().unwrap().remove(missing_key);
        assert!(
            ThreadAgent::from_snapshot(&incomplete).is_err(),
            "missing {missing_key} must fail"
        );
    }
    let mut null_model = saved_snap.clone();
    null_model["model"] = Value::Null;
    assert!(ThreadAgent::from_snapshot(&null_model).is_err());
    let mut bad_inline = sample_inline_member("Bad");
    bad_inline["id"] = json!("a");
    assert!(ThreadAgent::from_snapshot(&bad_inline).is_err());
    let mut bad_type = saved_snap.clone();
    bad_type["type"] = json!("other");
    assert!(ThreadAgent::from_snapshot(&bad_type).is_err());

    // InlineAgentInput bounds + system override + minimal defaults.
    let primary = sample_saved_member("agent_primary", 1, "Lead");
    let overridden = build_inline_agent_snapshot(
        &primary,
        InlineAgentInput {
            name: "Reviewer",
            description: None,
            system: Some("Custom sys"),
        },
    )
    .unwrap();
    let ThreadAgent::Inline { snapshot, .. } = overridden else {
        panic!("inline");
    };
    assert_eq!(snapshot["system"], "Custom sys");
    assert!(snapshot["description"].is_null());
    assert!(
        build_inline_agent_snapshot(
            &primary,
            InlineAgentInput {
                name: "   ",
                description: None,
                system: None
            }
        )
        .is_err()
    );
    let long_desc = "d".repeat(MAX_INLINE_DESCRIPTION_CHARS + 1);
    assert!(
        build_inline_agent_snapshot(
            &primary,
            InlineAgentInput {
                name: "ok",
                description: Some(&long_desc),
                system: None
            }
        )
        .is_err()
    );
    let long_sys = "s".repeat(MAX_INLINE_SYSTEM_CHARS + 1);
    assert!(
        build_inline_agent_snapshot(
            &primary,
            InlineAgentInput {
                name: "ok",
                description: None,
                system: Some(&long_sys)
            }
        )
        .is_err()
    );
    assert!(parse_create(&json!({"type": ""})).is_err());
    let minimal_inline = build_inline_agent_snapshot(
        &json!({}),
        InlineAgentInput {
            name: "Minimal",
            description: None,
            system: None,
        },
    )
    .unwrap();
    let ThreadAgent::Inline { snapshot, .. } = minimal_inline else {
        panic!("inline");
    };
    assert_eq!(snapshot["execution_identity"]["type"], "service_account");
    assert_eq!(snapshot["system"], "");
}
