// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::{Map, Value};
use time::OffsetDateTime;

#[test]
fn skill_directories_are_sanitized_consistently() {
    assert_eq!(sanitize_skill_directory("my-skill"), "my-skill");
    assert_eq!(sanitize_skill_directory("A.b_c-1"), "A.b_c-1");
    assert_eq!(sanitize_skill_directory(""), "skill");
    assert_eq!(sanitize_skill_directory("."), "skill");
    assert_eq!(sanitize_skill_directory(".."), "skill");
    let sanitized = sanitize_skill_directory("My Skill!");
    assert!(sanitized.starts_with("My_Skill_-"), "{sanitized}");
    assert!(!sanitized.contains(' '), "{sanitized}");
    assert_ne!(
        sanitize_skill_directory("a b"),
        sanitize_skill_directory("a?b"),
        "distinct raw directories must not collide after sanitization"
    );
}

#[test]
fn model_accepts_string_and_object() {
    assert!(validate_model(&serde_json::json!("claude-sonnet-4-6")).is_ok());
    assert!(
        validate_model(&serde_json::json!({"id": "claude-sonnet-4-6", "effort": "high"})).is_ok()
    );
    assert!(validate_model(&serde_json::json!({"id": "x", "bogus": 1})).is_err());
    assert!(validate_model(&serde_json::json!("")).is_err());
}

#[test]
fn model_normalizes_effort_and_speed_forms() {
    for level in ["low", "medium", "high", "xhigh", "max"] {
        let bare = normalize_model(&serde_json::json!({
            "id": "claude-sonnet-4-6",
            "effort": level,
            "speed": "fast",
        }))
        .expect("bare effort");
        assert_eq!(
            bare,
            serde_json::json!({
                "id": "claude-sonnet-4-6",
                "effort": {"type": level},
                "speed": "fast",
            })
        );
        let object = normalize_model(&serde_json::json!({
            "id": "claude-sonnet-4-6",
            "effort": {"type": level},
        }))
        .expect("object effort");
        assert_eq!(
            object,
            serde_json::json!({
                "id": "claude-sonnet-4-6",
                "effort": {"type": level},
            })
        );
    }
    assert_eq!(
        normalize_model(&serde_json::json!({"id": "x", "speed": "standard"})).expect("standard"),
        serde_json::json!({"id": "x", "speed": "standard"})
    );
    assert_eq!(
        normalize_model(&serde_json::json!({
            "id": "x",
            "effort": null,
            "speed": null,
        }))
        .expect("null options omitted"),
        serde_json::json!({"id": "x"})
    );
    for invalid in [
        serde_json::json!({"id": "x", "effort": "none"}),
        serde_json::json!({"id": "x", "effort": "minimal"}),
        serde_json::json!({"id": "x", "effort": 7}),
        serde_json::json!({"id": "x", "effort": {}}),
        serde_json::json!({"id": "x", "effort": {"type": "ultra"}}),
        serde_json::json!({"id": "x", "effort": {"type": "high", "extra": true}}),
        serde_json::json!({"id": "x", "speed": "turbo"}),
        serde_json::json!({"id": "x", "speed": true}),
    ] {
        assert!(
            normalize_model(&invalid).is_err(),
            "{invalid} must be rejected"
        );
    }
}

#[test]
fn tools_validate_supported_types() {
    assert!(validate_tools(&[serde_json::json!({"type": "agent_toolset_20260401"})]).is_ok());
    assert!(
        validate_tools(&[serde_json::json!({
            "type": "custom",
            "name": "lookup",
            "description": "Lookup",
            "input_schema": {"type": "object"}
        })])
        .is_ok()
    );
    assert!(validate_tools(&[serde_json::json!({"type": "unknown"})]).is_err());
    assert!(validate_tools(&[serde_json::json!({"type": "mcp_toolset"})]).is_err());
}

#[test]
fn environment_config_only_accepts_self_hosted() {
    assert_eq!(
        validate_environment_config(None).expect("default"),
        serde_json::json!({"type": "self_hosted"})
    );
    assert_eq!(
        validate_environment_config(Some(&serde_json::json!({"type": "self_hosted"})))
            .expect("self hosted"),
        serde_json::json!({"type": "self_hosted"})
    );
    assert!(validate_environment_config(Some(&serde_json::json!({"type": "cloud"}))).is_err());
    assert!(
        validate_environment_config(Some(&serde_json::json!({
            "type": "self_hosted", "networking": {}
        })))
        .is_err()
    );
}

#[test]
fn memory_update_requires_a_change_and_valid_precondition() {
    let empty: UpdateMemoryRequest =
        serde_json::from_value(serde_json::json!({})).expect("deserialize");
    assert!(empty.validate().is_err());

    let hash = "a".repeat(64);
    let ok: UpdateMemoryRequest = serde_json::from_value(serde_json::json!({
        "content": "x",
        "precondition": {"type": "content_sha256", "content_sha256": hash}
    }))
    .expect("deserialize");
    assert_eq!(ok.validate().expect("valid"), Some(hash));

    let bad: UpdateMemoryRequest = serde_json::from_value(serde_json::json!({
        "content": "x",
        "precondition": {"type": "content_sha256", "content_sha256": "short"}
    }))
    .expect("deserialize");
    assert!(bad.validate().is_err());
}

#[test]
fn memory_path_rules() {
    assert!(validate_memory_path("/notes/a.md").is_ok());
    assert!(validate_memory_path("notes/a.md").is_err());
    assert!(validate_memory_path("/notes//a.md").is_err());
    assert!(validate_memory_path("/notes/../a.md").is_err());
    assert!(validate_memory_path("/notes/").is_err());
}

#[test]
fn credential_auth_validation() {
    assert!(validate_credential_auth(&serde_json::json!({"type": "unknown"}), true).is_err());
    assert!(
        validate_credential_auth(
            &serde_json::json!({"type": "static_bearer", "token": "t", "mcp_server_url": "https://x"}),
            true
        )
        .is_ok()
    );
    assert!(validate_credential_auth(&serde_json::json!({"type": "static_bearer"}), true).is_err());
    assert!(
        validate_credential_auth(&serde_json::json!({"type": "static_bearer"}), false).is_err()
    );
}

#[test]
fn timestamps_use_rfc3339_millis_utc() {
    let timestamp = OffsetDateTime::parse(
        "2026-01-02T03:04:05.678Z",
        &time::format_description::well_known::Rfc3339,
    )
    .expect("parse");
    assert_eq!(format_timestamp(timestamp), "2026-01-02T03:04:05.678Z");
}

#[test]
fn limit_zero_is_rejected() {
    let err = serde_json::from_value::<ListParams>(serde_json::json!({"limit": 0}))
        .expect_err("limit 0 must fail");
    assert!(err.to_string().contains("limit must be at least 1"));
    let ok: ListParams = serde_json::from_value(serde_json::json!({"limit": 1})).expect("limit 1");
    assert_eq!(ok.limit, Some(1));
}

#[test]
fn environment_metadata_and_description_are_validated() {
    let numeric = serde_json::from_value::<CreateEnvironmentRequest>(serde_json::json!({
        "name": "env",
        "metadata": {"a": 1}
    }))
    .expect("deserialize");
    assert!(numeric.validate().is_err());
    let long_description = serde_json::from_value::<CreateEnvironmentRequest>(
        serde_json::json!({"name": "env", "description": "x".repeat(1025)}),
    )
    .expect("deserialize");
    assert!(long_description.validate().is_err());
    let too_many = serde_json::from_value::<CreateEnvironmentRequest>(serde_json::json!({
        "name": "env",
        "metadata": (0..17).map(|i| (format!("k{i}"), Value::String("v".to_owned()))).collect::<Map<_, _>>()
    }))
    .expect("deserialize");
    assert!(too_many.validate().is_err());
    let update = serde_json::from_value::<UpdateEnvironmentRequest>(serde_json::json!({
        "metadata": {"drop": null}
    }))
    .expect("deserialize");
    assert!(update.validate().expect("valid").is_none());
}

#[test]
fn execution_objects_reject_unknown_fields() {
    assert!(
        validate_tools(&[serde_json::json!({
            "type": "agent_toolset_20260401", "unexpected": true
        })])
        .is_err()
    );
    assert!(
        validate_tools(&[serde_json::json!({
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash", "extra": 1}]
        })])
        .is_err()
    );
    assert!(
        validate_mcp_servers(&[serde_json::json!({
            "type": "url", "name": "mcp", "url": "https://example.com", "authorization": "secret"
        })])
        .is_err()
    );
    assert!(
        validate_mcp_servers(&[serde_json::json!({
            "type": "url", "name": "mcp", "url": "not-a-url"
        })])
        .is_err()
    );
    assert!(
        validate_skills(&[serde_json::json!({
            "type": "custom", "skill_id": "skill_x", "extra": 1
        })])
        .is_err()
    );
    assert!(
        validate_multiagent_create(Some(&serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"},
            "subagents": {"type": "enabled", "predefined_agents": [{"type": "self", "extra": 1}]}
        })))
        .is_err()
    );
}

#[test]
fn multiagent_20261001_create_and_update_validation_are_strict() {
    assert!(validate_multiagent_create(None).is_ok());
    assert!(validate_multiagent_create(Some(&Value::Null)).is_ok());
    assert!(validate_multiagent_update(None).is_ok());
    assert!(validate_multiagent_update(Some(&Value::Null)).is_ok());

    for valid_create in [
        serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"}
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "disabled"},
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "disabled"},
                "predefined_agents": [
                    "agent_a",
                    {"type": "agent", "id": "agent_b", "version": 2},
                    {"type": "self"}
                ]
            },
            "workflows": {"type": "disabled"}
        }),
    ] {
        assert!(
            validate_multiagent_create(Some(&valid_create)).is_ok(),
            "{valid_create}"
        );
    }

    // Update allows omitted workflows and omitted predefined_agents when disabling inline_agents
    // (merged against stored config in ma-store).
    for valid_update in [
        serde_json::json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "inline_agents": {"type": "disabled"}}
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "subagents": null
        }),
    ] {
        assert!(
            validate_multiagent_update(Some(&valid_update)).is_ok(),
            "{valid_update}"
        );
    }

    // Present<Value> deserializes omitted vs explicit null cleanly on UpdateAgentRequest.
    let clear_req: UpdateAgentRequest =
        serde_json::from_value(serde_json::json!({"multiagent": null})).expect("deserialize");
    assert!(clear_req.multiagent.present);
    assert!(clear_req.multiagent.value.is_none());
    assert!(clear_req.validate().is_ok());

    for invalid_create in [
        serde_json::json!({"type": "coordinator", "agents": ["agent_a"]}),
        serde_json::json!({"type": "multiagent_20261001"}),
        serde_json::json!({"type": "multiagent_20261001", "workflows": null}),
        serde_json::json!({"type": "multiagent_20261001", "workflows": {"type": "enabled"}}),
        serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"},
            "advisor": {"type": "enabled", "model": "claude-opus-4-6"}
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"},
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "disabled"},
                "predefined_agents": []
            }
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"},
            "subagents": {"type": "enabled", "predefined_agents": ["a", "a"]}
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"},
            "subagents": {"type": "enabled", "predefined_agents": [{"type": "self"}, {"type": "self"}]}
        }),
        serde_json::json!({
            "type": "multiagent_20261001",
            "workflows": {"type": "disabled"},
            "subagents": {"type": "enabled", "predefined_agents": [{"type": "agent", "id": "a", "version": 0}]}
        }),
        serde_json::json!({"type": "swarm"}),
    ] {
        assert!(
            validate_multiagent_create(Some(&invalid_create)).is_err(),
            "{invalid_create}"
        );
    }

    // Update still rejects coordinator, workflows: null, workflows: enabled, advisor: enabled.
    for invalid_update in [
        serde_json::json!({"type": "coordinator", "agents": ["agent_a"]}),
        serde_json::json!({"type": "multiagent_20261001", "workflows": null}),
        serde_json::json!({"type": "multiagent_20261001", "workflows": {"type": "enabled"}}),
        serde_json::json!({
            "type": "multiagent_20261001",
            "advisor": {"type": "enabled", "model": "claude-opus-4-6"}
        }),
    ] {
        assert!(
            validate_multiagent_update(Some(&invalid_update)).is_err(),
            "{invalid_update}"
        );
    }
}

#[test]
fn credential_updates_are_strict() {
    assert!(
        validate_credential_auth(&serde_json::json!({"type": "static_bearer"}), false).is_err()
    );
    assert!(
        validate_credential_auth(
            &serde_json::json!({"type": "static_bearer", "token": ""}),
            false
        )
        .is_err()
    );
    assert!(
        validate_credential_auth(
            &serde_json::json!({"type": "static_bearer", "token": 123}),
            false
        )
        .is_err()
    );
    assert!(
        validate_credential_auth(
            &serde_json::json!({"type": "static_bearer", "token": "ok", "extra": true}),
            false
        )
        .is_err()
    );
    assert!(
        validate_credential_auth(
            &serde_json::json!({"type": "environment_variable", "secret_value": ""}),
            false
        )
        .is_err()
    );
    assert!(
        validate_credential_auth(
            &serde_json::json!({
                "type": "environment_variable",
                "secret_value": "rotated",
                "networking": {"type": "unrestricted"}
            }),
            false
        )
        .is_ok()
    );
}

#[test]
fn agent_validation_matches_pinned_schema_limits() {
    let base = || {
        serde_json::json!({
            "name": "agent",
            "model": "claude-sonnet-4-6"
        })
    };
    let mut too_long_description = base();
    too_long_description["description"] = Value::String("x".repeat(2049));
    assert!(
        serde_json::from_value::<CreateAgentRequest>(too_long_description)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut too_long_system = base();
    too_long_system["system"] = Value::String("x".repeat(100_001));
    assert!(
        serde_json::from_value::<CreateAgentRequest>(too_long_system)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut null_text = base();
    null_text["description"] = Value::Null;
    null_text["system"] = Value::Null;
    assert!(
        serde_json::from_value::<CreateAgentRequest>(null_text)
            .expect("deserialize")
            .validate()
            .is_ok()
    );
    let mut metadata = base();
    metadata["metadata"] = serde_json::json!(
        (0..17)
            .map(|index| (format!("k{index}"), Value::String("v".to_owned())))
            .collect::<Map<_, _>>()
    );
    assert!(
        serde_json::from_value::<CreateAgentRequest>(metadata)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut bad_metadata_value = base();
    bad_metadata_value["metadata"] = serde_json::json!({"k": "v".repeat(513)});
    assert!(
        serde_json::from_value::<CreateAgentRequest>(bad_metadata_value)
            .expect("deserialize")
            .validate()
            .is_err()
    );

    let custom = |index: usize| {
        serde_json::json!({
            "type": "custom",
            "name": format!("tool_{index}"),
            "description": "tool",
            "input_schema": {"type": "object"}
        })
    };
    let mut too_many_tools = base();
    too_many_tools["tools"] = Value::Array((0..129).map(custom).collect());
    assert!(
        serde_json::from_value::<CreateAgentRequest>(too_many_tools)
            .expect("deserialize")
            .validate()
            .is_err()
    );

    let server =
        |name: &str| serde_json::json!({"type": "url", "name": name, "url": "https://example.com"});
    let mut duplicate_servers = base();
    duplicate_servers["mcp_servers"] = serde_json::json!([server("dup"), server("dup")]);
    duplicate_servers["tools"] =
        serde_json::json!([{"type": "mcp_toolset", "mcp_server_name": "dup"}]);
    assert!(
        serde_json::from_value::<CreateAgentRequest>(duplicate_servers)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut too_many_servers = base();
    too_many_servers["mcp_servers"] =
        Value::Array((0..21).map(|index| server(&format!("s{index}"))).collect());
    too_many_servers["tools"] = Value::Array(
        (0..21)
            .map(|index| {
                serde_json::json!({"type": "mcp_toolset", "mcp_server_name": format!("s{index}")})
            })
            .collect(),
    );
    assert!(
        serde_json::from_value::<CreateAgentRequest>(too_many_servers)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut unreferenced_server = base();
    unreferenced_server["mcp_servers"] = serde_json::json!([server("solo")]);
    assert!(
        serde_json::from_value::<CreateAgentRequest>(unreferenced_server)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut unknown_toolset = base();
    unknown_toolset["tools"] =
        serde_json::json!([{"type": "mcp_toolset", "mcp_server_name": "missing"}]);
    assert!(
        serde_json::from_value::<CreateAgentRequest>(unknown_toolset)
            .expect("deserialize")
            .validate()
            .is_err()
    );
    let mut referenced_server = base();
    referenced_server["mcp_servers"] = serde_json::json!([server("ref")]);
    referenced_server["tools"] =
        serde_json::json!([{"type": "mcp_toolset", "mcp_server_name": "ref"}]);
    assert!(
        serde_json::from_value::<CreateAgentRequest>(referenced_server)
            .expect("deserialize")
            .validate()
            .is_ok()
    );

    let update: UpdateAgentRequest =
        serde_json::from_value(serde_json::json!({"description": "x".repeat(2049)}))
            .expect("deserialize");
    assert!(update.validate().is_err());
    let update: UpdateAgentRequest =
        serde_json::from_value(serde_json::json!({"description": "x".repeat(1500)}))
            .expect("deserialize");
    assert!(update.validate().is_ok());
    let update: UpdateAgentRequest = serde_json::from_value(serde_json::json!({
        "metadata": {"a": null, "b": "v".repeat(513)}
    }))
    .expect("deserialize");
    assert!(update.validate().is_err());
}

#[test]
fn memory_store_vault_and_credential_validation_matches_schema() {
    let store: CreateMemoryStoreRequest = serde_json::from_value(serde_json::json!({
        "name": "store",
        "description": "x".repeat(1025)
    }))
    .expect("deserialize");
    assert!(store.validate().is_err());
    let store: CreateMemoryStoreRequest = serde_json::from_value(serde_json::json!({
        "name": "store",
        "metadata": {"a": 1}
    }))
    .expect("deserialize");
    assert!(store.validate().is_err());
    let store: UpdateMemoryStoreRequest = serde_json::from_value(serde_json::json!({
        "description": "x".repeat(1025)
    }))
    .expect("deserialize");
    assert!(store.validate().is_err());
    let store: UpdateMemoryStoreRequest = serde_json::from_value(serde_json::json!({
        "metadata": {"a": null}
    }))
    .expect("deserialize");
    assert!(store.validate().is_ok());

    let vault: CreateVaultRequest = serde_json::from_value(serde_json::json!({
        "display_name": "vault",
        "metadata": {"k": "v".repeat(513)}
    }))
    .expect("deserialize");
    assert!(vault.validate().is_err());
    let vault: UpdateVaultRequest = serde_json::from_value(serde_json::json!({
        "metadata": (0..17)
            .map(|index| (format!("k{index}"), Value::String("v".to_owned())))
            .collect::<Map<_, _>>()
    }))
    .expect("deserialize");
    assert!(vault.validate().is_err());

    let credential: CreateCredentialRequest = serde_json::from_value(serde_json::json!({
        "display_name": "x".repeat(256),
        "auth": {"type": "static_bearer", "token": "t", "mcp_server_url": "https://example.com"}
    }))
    .expect("deserialize");
    assert!(credential.validate().is_err());
    let credential: CreateCredentialRequest = serde_json::from_value(serde_json::json!({
        "auth": {"type": "static_bearer", "token": "t", "mcp_server_url": "https://example.com"},
        "metadata": {"k": "v".repeat(513)}
    }))
    .expect("deserialize");
    assert!(credential.validate().is_err());
    let credential: UpdateCredentialRequest = serde_json::from_value(serde_json::json!({
        "display_name": "x".repeat(256)
    }))
    .expect("deserialize");
    assert!(credential.validate().is_err());
    let credential: UpdateCredentialRequest = serde_json::from_value(serde_json::json!({
        "metadata": {"k": null}
    }))
    .expect("deserialize");
    assert!(credential.validate().is_ok());
}

#[test]
fn content_sha256_requires_lowercase_hex() {
    assert!(validate_content_sha256(&"a".repeat(64)).is_ok());
    assert!(validate_content_sha256(&"A".repeat(64)).is_err());
    assert!(validate_content_sha256("short").is_err());
    assert!(validate_content_sha256(&"g".repeat(64)).is_err());
}

#[test]
fn resource_paths_and_urls_are_validated() {
    use crate::sessions::SessionResourceParams;
    let file = SessionResourceParams {
        kind: "file".to_owned(),
        file_id: Some("file_1".to_owned()),
        memory_store_id: None,
        mount_path: Some("../escape".to_owned()),
        access: None,
        instructions: None,
        url: None,
        authorization_token: None,
        checkout: None,
        extra: Map::new(),
    };
    assert!(file.validate().is_err());
    let github = SessionResourceParams {
        kind: "github_repository".to_owned(),
        file_id: None,
        memory_store_id: None,
        mount_path: Some("/workspace/repo".to_owned()),
        access: None,
        instructions: None,
        url: Some("not-a-url".to_owned()),
        authorization_token: Some("tok".to_owned()),
        checkout: None,
        extra: Map::new(),
    };
    assert!(github.validate().is_err());
}

#[test]
fn nullable_model_fields_names_and_env_config() {
    assert!(
        validate_model(&serde_json::json!({
            "id": "claude-sonnet-4-6",
            "effort": null,
            "speed": null
        }))
        .is_ok()
    );
    let agent: CreateAgentRequest = serde_json::from_value(serde_json::json!({
        "name": "é".repeat(256),
        "model": "claude-sonnet-4-6"
    }))
    .expect("deserialize");
    assert!(agent.validate().is_ok());
    let agent: CreateAgentRequest = serde_json::from_value(serde_json::json!({
        "name": "é".repeat(257),
        "model": "claude-sonnet-4-6"
    }))
    .expect("deserialize");
    assert!(agent.validate().is_err());
    let environment: CreateEnvironmentRequest = serde_json::from_value(serde_json::json!({
        "name": "env",
        "config": null
    }))
    .expect("deserialize");
    assert!(environment.validate().is_ok());
    assert!(
        validate_environment_config(Some(&Value::Null))
            .expect("null config")
            .get("type")
            .and_then(Value::as_str)
            == Some("self_hosted")
    );
}

#[test]
fn memory_path_rejects_format_and_non_nfc_and_prefix_is_strict() {
    assert!(validate_memory_path("/notes/é.md").is_ok());
    assert!(validate_memory_path("/notes/e\u{301}.md").is_err());
    assert!(validate_memory_path("/notes/\u{200b}a.md").is_err());
    assert!(validate_memory_path("/notes/\u{00ad}a.md").is_err());
    assert!(validate_memory_path_prefix("/notes/").is_ok());
    assert!(validate_memory_path_prefix("/").is_ok());
    assert!(validate_memory_path_prefix("/notes").is_err());
    assert!(validate_memory_path_prefix("/notes//").is_err());
    assert!(validate_memory_path_prefix("//").is_err());
    assert!(validate_memory_path_prefix("/notes/../").is_err());
    assert!(validate_memory_path_prefix("/notes/\u{200b}a/").is_err());
}

#[test]
fn oauth_refresh_create_and_update_rules() {
    let full = serde_json::json!({
        "type": "mcp_oauth",
        "access_token": "token",
        "mcp_server_url": "https://mcp.example.com",
        "expires_at": "2030-01-01T00:00:00Z",
        "refresh": {
            "refresh_token": "refresh",
            "token_endpoint": "https://auth.example.com/token",
            "client_id": "client",
            "token_endpoint_auth": {
                "type": "client_secret_basic",
                "client_secret": "secret"
            }
        }
    });
    assert!(validate_credential_auth(&full, true).is_ok());
    assert!(validate_credential_auth(&full, false).is_ok());

    let mut missing_token = full.clone();
    missing_token["refresh"]
        .as_object_mut()
        .expect("refresh")
        .remove("refresh_token");
    assert!(validate_credential_auth(&missing_token, true).is_err());
    let mut missing_secret = full.clone();
    missing_secret["refresh"]["token_endpoint_auth"]
        .as_object_mut()
        .expect("auth")
        .remove("client_secret");
    assert!(validate_credential_auth(&missing_secret, true).is_err());
    assert!(validate_credential_auth(&missing_secret, false).is_ok());

    let mut bad_expiry = full.clone();
    bad_expiry["expires_at"] = serde_json::json!("tomorrow");
    assert!(validate_credential_auth(&bad_expiry, true).is_err());
    assert!(validate_credential_auth(&bad_expiry, false).is_err());

    let partial = serde_json::json!({
        "type": "mcp_oauth",
        "refresh": {"scope": "read", "refresh_token": null, "token_endpoint_auth": {"type": null}}
    });
    assert!(validate_credential_auth(&partial, false).is_ok());
    assert!(validate_credential_auth(&partial, true).is_err());
}
mod deployments;
mod tool_collisions;
mod web_tools;
