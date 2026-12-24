// SPDX-License-Identifier: Apache-2.0

//! Usage-anchor selection and output-token budget fitting.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

use super::event;
use crate::StoredEvent;
use crate::budget::{
    KNOWN_CLAUDE_CONTEXT_WINDOW, MIN_FITTED_OUTPUT_TOKENS, OutputBudget, UsageAnchor,
    fit_output_tokens, known_context_window, latest_usage_anchor,
};
use crate::compaction::compaction_pressure;
use crate::context::{
    AttemptState, MemoryStoreResource, ModelContext, SkillResource,
    derive_model_context_with_mcp_exposure,
};
use crate::manifest::AttemptManifest;
use crate::mcp_types::McpDiscoveredTool;
use crate::model::{Message, ToolDefinition, ToolEntry};
use crate::policy::McpExposurePlan;

fn model_end(id: &str, start_id: &str, usage: Option<Value>, is_error: bool) -> StoredEvent {
    let mut data = json!({
        "type": "span.model_request_end",
        "model_request_start_id": start_id,
        "is_error": is_error,
    });
    if let Some(usage) = usage {
        data["model_usage"] = usage;
    }
    event(0, id, "span.model_request_end", data)
}

fn model_start(id: &str) -> StoredEvent {
    event(
        0,
        id,
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    )
}

#[test]
fn latest_usage_anchor_requires_matching_successful_span() {
    assert!(latest_usage_anchor(&[]).is_none());

    let dangling = model_end(
        "e1",
        "missing",
        Some(json!({"input_tokens": 10, "output_tokens": 2})),
        false,
    );
    assert!(latest_usage_anchor(&[model_start("s1"), dangling]).is_none());

    let usage = json!({"input_tokens": 10, "output_tokens": 5});
    let errored = model_end("e9", "s9", Some(usage.clone()), true);
    let zero_input = model_end(
        "e8",
        "s8",
        Some(json!({"input_tokens": 0, "output_tokens": 5})),
        false,
    );
    let no_usage = model_end("e7", "s7", None, false);
    let bad_shape = model_end("e6", "s6", Some(json!({"input_tokens": "x"})), false);
    assert!(latest_usage_anchor(&[model_start("s9"), errored]).is_none());
    assert!(latest_usage_anchor(&[model_start("s8"), zero_input]).is_none());
    assert!(latest_usage_anchor(&[model_start("s7"), no_usage]).is_none());
    assert!(latest_usage_anchor(&[model_start("s6"), bad_shape]).is_none());

    // Newest successful anchored span wins.
    let anchor = latest_usage_anchor(&[
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 10, "output_tokens": 5})),
            false,
        ),
        model_start("s2"),
        model_end(
            "e2",
            "s2",
            Some(json!({"input_tokens": 100, "output_tokens": 1})),
            false,
        ),
    ])
    .expect("anchor");
    assert_eq!(anchor.tokens, 101);
    assert_eq!(anchor.start_event_index, 2);

    // An invalid newest span falls back to the previous trustworthy one.
    let anchor = latest_usage_anchor(&[
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 10, "output_tokens": 5})),
            false,
        ),
        model_start("s2"),
        model_end(
            "e2",
            "s2",
            Some(json!({"input_tokens": 100, "output_tokens": 1})),
            true,
        ),
    ])
    .expect("fallback anchor");
    assert_eq!(anchor.tokens, 15);
    assert_eq!(anchor.start_event_index, 0);

    // Non-start events sharing the start id are skipped in favor of the
    // actual span.model_request_start event.
    let anchor = latest_usage_anchor(&[
        event(0, "s1", "message", json!({"type": "message"})),
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 10, "output_tokens": 5})),
            false,
        ),
    ])
    .expect("anchor skips non-start events sharing the start id");
    assert_eq!(anchor.start_event_index, 1);
}

#[test]
fn latest_usage_anchor_sums_non_cached_and_cache_input_tokens_once() {
    // `model_usage.input_tokens` is non-cached input; context-window estimation
    // adds cache read/creation once so cached prompt tokens are still counted.
    let anchor = latest_usage_anchor(&[
        model_start("s1"),
        model_end(
            "e1",
            "s1",
            Some(json!({
                "input_tokens": 10,
                "output_tokens": 3,
                "cache_read_input_tokens": 5,
                "cache_creation_input_tokens": 7,
            })),
            false,
        ),
    ])
    .expect("inclusive prompt anchor");
    assert_eq!(anchor.tokens, 25);

    let all_cached = latest_usage_anchor(&[
        model_start("s2"),
        model_end(
            "e2",
            "s2",
            Some(json!({
                "input_tokens": 0,
                "output_tokens": 3,
                "cache_read_input_tokens": 50,
                "cache_creation_input_tokens": 0,
            })),
            false,
        ),
    ])
    .expect("all-cached prompt anchor");
    assert_eq!(all_cached.tokens, 53);

    let nested = latest_usage_anchor(&[
        model_start("s3"),
        model_end(
            "e3",
            "s3",
            Some(json!({
                "input_tokens": 0,
                "output_tokens": 2,
                "cache_creation": {
                    "ephemeral_5m_input_tokens": 5,
                    "ephemeral_1h_input_tokens": 7,
                },
            })),
            false,
        ),
    ])
    .expect("nested cache-creation anchor");
    assert_eq!(nested.tokens, 14);
}

#[test]
fn anchored_estimate_only_prices_the_incremental_tail() {
    let big = "x".repeat(80_000);
    let messages = vec![Message::user(big), Message::user("small new tail")];
    let anchored = fit_output_tokens(
        Some(KNOWN_CLAUDE_CONTEXT_WINDOW),
        "system",
        &[],
        &messages,
        None,
        Some(UsageAnchor {
            tokens: 1000,
            prefix_message_count: 1,
        }),
    );
    let full = fit_output_tokens(
        Some(KNOWN_CLAUDE_CONTEXT_WINDOW),
        "system",
        &[],
        &messages,
        None,
        None,
    );
    let (
        OutputBudget::Fit {
            prompt_tokens: anchored_tokens,
            ..
        },
        OutputBudget::Fit {
            prompt_tokens: full_tokens,
            ..
        },
    ) = (anchored, full)
    else {
        panic!("both budgets should fit");
    };
    assert!(
        anchored_tokens < full_tokens / 4,
        "anchored tail estimate {anchored_tokens} should be far below the full estimate {full_tokens}"
    );
}

fn anchor(tokens: u64) -> Option<UsageAnchor> {
    Some(UsageAnchor {
        tokens,
        prefix_message_count: 0,
    })
}

#[test]
fn dynamic_fit_tightens_and_overflows_near_the_window_limit() {
    let window = KNOWN_CLAUDE_CONTEXT_WINDOW;
    // Prompt 198_000 leaves 200_000 - 198_000 - 64 headway = 1_936 output tokens.
    let default_fit = fit_output_tokens(Some(window), "", &[], &[], None, anchor(198_000));
    assert_eq!(
        default_fit,
        OutputBudget::Fit {
            max_tokens: Some(1_936),
            prompt_tokens: 198_000,
            context_window: window,
        }
    );
    let requested_fit = fit_output_tokens(Some(window), "", &[], &[], Some(8_000), anchor(198_000));
    assert_eq!(
        requested_fit,
        OutputBudget::Fit {
            max_tokens: Some(1_936),
            prompt_tokens: 198_000,
            context_window: window,
        }
    );

    // Room above the requested cap preserves the caller's request unchanged.
    let preserved = fit_output_tokens(Some(window), "", &[], &[], Some(1_000), anchor(198_000));
    assert_eq!(
        preserved,
        OutputBudget::Fit {
            max_tokens: Some(1_000),
            prompt_tokens: 198_000,
            context_window: window,
        }
    );
    let wide_room = fit_output_tokens(Some(250_000), "", &[], &[], None, anchor(198_000));
    assert_eq!(
        wide_room,
        OutputBudget::Fit {
            max_tokens: None,
            prompt_tokens: 198_000,
            context_window: 250_000,
        }
    );

    // Room below MIN_FITTED_OUTPUT_TOKENS is a terminal context overflow.
    let overflow = fit_output_tokens(Some(window), "", &[], &[], Some(4_096), anchor(199_000));
    assert_eq!(
        overflow,
        OutputBudget::ContextOverflow {
            prompt_tokens: 199_000,
            context_window: window,
        }
    );
    assert!(window - 199_000 - 64 < MIN_FITTED_OUTPUT_TOKENS);
}

#[test]
fn unknown_windows_pass_requested_caps_through() {
    let kept = fit_output_tokens(None, "", &[], &[], Some(4_096), None);
    assert_eq!(
        kept,
        OutputBudget::Fit {
            max_tokens: Some(4_096),
            prompt_tokens: 0,
            context_window: 0,
        }
    );
    let default_kept = fit_output_tokens(None, "", &[], &[], None, None);
    assert_eq!(
        default_kept,
        OutputBudget::Fit {
            max_tokens: None,
            prompt_tokens: 0,
            context_window: 0,
        }
    );
}

#[test]
fn known_context_windows_cover_claude_families_only() {
    for model in ["claude-sonnet-4-6", "claude-opus-4-5", "claude-haiku-4-5"] {
        assert_eq!(known_context_window(model), Some(200_000), "{model}");
    }
    for model in ["gpt-5", "mystery"] {
        assert_eq!(known_context_window(model), None, "{model}");
    }
}

#[test]
fn context_projection_populates_usage_anchor_with_prefix() {
    let events = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
        ),
        model_start("s1"),
        event(
            3,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "answer"}]}),
        ),
        model_end(
            "e1",
            "s1",
            Some(json!({"input_tokens": 100, "output_tokens": 20})),
            false,
        ),
        model_start("s2"),
        event(
            6,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {"command": "ls"}}),
        ),
        model_end("e2", "s2", None, false),
        event(
            8,
            "r1",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "done"}], "is_error": false}),
        ),
    ];
    let snapshot = json!({"system": "", "tools": [{"type": "agent_toolset_20260401"}]});
    let discovered = BTreeMap::new();
    let base = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], None);
    let manifest = manifest_for(&base);
    let context = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], Some(&manifest));
    assert_eq!(
        context.usage_anchor,
        Some(UsageAnchor {
            tokens: 120,
            // The anchor covers the user turn plus the anchored assistant reply;
            // the following tool-result message is priced as tail.
            prefix_message_count: 2,
        })
    );
    // The anchored prefix is [user, assistant]; the follow-up assistant tool-call
    // message and its tool-result message are priced as tail.
    assert_eq!(context.messages.len(), 4);
}

const BUDGET_TEST_WINDOW: u64 = 8_000;

fn manifest_for(context: &ModelContext) -> AttemptManifest {
    AttemptManifest {
        system_sha256: Some(crate::manifest::system_sha256(&context.system)),
        tool_count: Some(context.tools.tools.len()),
        tools_sha256: Some(crate::manifest::tools_sha256(&context.tools.tools)),
    }
}

fn attempts_for(
    events: &[StoredEvent],
    manifest: &AttemptManifest,
) -> HashMap<String, AttemptState> {
    events
        .iter()
        .filter(|event| event.event_type == "span.model_request_start")
        .map(|event| {
            (
                event.id.clone(),
                AttemptState {
                    provider_id: "mock".to_owned(),
                    wire_model: "model".to_owned(),
                    message: None,
                    manifest: Some(manifest.clone()),
                },
            )
        })
        .collect()
}

fn derive_with_manifest(
    events: &[StoredEvent],
    snapshot: &Value,
    discovered: &BTreeMap<String, Vec<McpDiscoveredTool>>,
    stores: &[MemoryStoreResource],
    skills: &[SkillResource],
    manifest: Option<&AttemptManifest>,
) -> ModelContext {
    let attempts = manifest.map_or_else(HashMap::new, |manifest| attempts_for(events, manifest));
    derive_model_context_with_mcp_exposure(
        events,
        snapshot,
        "thread",
        &attempts,
        "mock",
        "model",
        discovered,
        stores,
        skills,
        None,
        &HashMap::new(),
        &McpExposurePlan::default(),
    )
    .expect("context")
}

fn prompt_tokens(context: &ModelContext) -> (u64, u64) {
    let anchored = fit_output_tokens(
        Some(KNOWN_CLAUDE_CONTEXT_WINDOW),
        &context.system,
        &context.tools.tools,
        &context.messages,
        None,
        context.usage_anchor,
    );
    let full = fit_output_tokens(
        Some(KNOWN_CLAUDE_CONTEXT_WINDOW),
        &context.system,
        &context.tools.tools,
        &context.messages,
        None,
        None,
    );
    let prompt = |budget| match budget {
        OutputBudget::Fit { prompt_tokens, .. }
        | OutputBudget::ContextOverflow { prompt_tokens, .. } => prompt_tokens,
    };
    (prompt(anchored), prompt(full))
}

fn anchored_events() -> Vec<StoredEvent> {
    let big = "x".repeat(80_000);
    vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": big}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "answer"}]}),
        ),
        event(
            4,
            "e1",
            "span.model_request_end",
            json!({
                "type": "span.model_request_end",
                "model_request_start_id": "s1",
                "is_error": false,
                "model_usage": {"input_tokens": 1000, "output_tokens": 100},
            }),
        ),
        event(
            5,
            "u2",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "tail"}]}),
        ),
    ]
}

fn baseline_snapshot() -> Value {
    json!({"system": "be helpful", "tools": [{"type": "agent_toolset_20260401"}]})
}

#[test]
fn unchanged_system_and_tools_reuse_the_usage_anchor() {
    let events = anchored_events();
    let snapshot = baseline_snapshot();
    let discovered = BTreeMap::new();
    let base = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], None);
    let manifest = manifest_for(&base);
    let reused = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], Some(&manifest));

    assert_eq!(
        reused.usage_anchor,
        Some(UsageAnchor {
            tokens: 1_100,
            prefix_message_count: 2,
        })
    );
    let (anchored_tokens, full_tokens) = prompt_tokens(&reused);
    assert!(
        anchored_tokens < full_tokens / 4,
        "anchored tail estimate {anchored_tokens} should stay far below full estimate {full_tokens}"
    );
    assert_eq!(compaction_pressure(Some(BUDGET_TEST_WINDOW), &reused), None);
    assert!(
        compaction_pressure(Some(BUDGET_TEST_WINDOW), &base).is_some(),
        "the unanchored full estimate crosses the trigger the anchor avoids"
    );
}

#[test]
fn memory_store_and_skill_changes_discard_the_usage_anchor() {
    let events = anchored_events();
    let snapshot = baseline_snapshot();
    let discovered = BTreeMap::new();
    let base = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], None);
    let manifest = manifest_for(&base);

    let stores = [MemoryStoreResource {
        name: "notes".to_owned(),
        description: Some("team notes".to_owned()),
        mount_path: "/mnt/notes".to_owned(),
        access: "read_only".to_owned(),
        instructions: Some("m".repeat(24_000)),
    }];
    let with_store = derive_with_manifest(
        &events,
        &snapshot,
        &discovered,
        &stores,
        &[],
        Some(&manifest),
    );
    assert_ne!(with_store.system, base.system);
    assert_eq!(with_store.usage_anchor, None);
    assert_eq!(prompt_tokens(&with_store).0, prompt_tokens(&with_store).1);
    assert!(
        compaction_pressure(Some(BUDGET_TEST_WINDOW), &with_store).is_some(),
        "the changed system prompt must be priced at its full local estimate"
    );

    let skills = [SkillResource {
        name: "review".to_owned(),
        description: "Review changes".to_owned(),
        location: "skills/review/SKILL.md".to_owned(),
    }];
    let with_skill = derive_with_manifest(
        &events,
        &snapshot,
        &discovered,
        &[],
        &skills,
        Some(&manifest),
    );
    assert_ne!(with_skill.system, base.system);
    assert_eq!(with_skill.usage_anchor, None);
}

#[test]
fn mcp_tool_additions_and_removals_discard_the_usage_anchor() {
    let events = anchored_events();
    let snapshot = json!({
        "system": "be helpful",
        "tools": [
            {"type": "agent_toolset_20260401"},
            {
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "default_config": {
                    "enabled": true,
                    "permission_policy": {"type": "always_allow"}
                },
                "configs": []
            }
        ]
    });
    let empty = BTreeMap::new();
    let baseline = derive_with_manifest(&events, &snapshot, &empty, &[], &[], None);
    let mut discovered = BTreeMap::new();
    discovered.insert(
        "docs".to_owned(),
        vec![McpDiscoveredTool {
            name: "search".to_owned(),
            description: "Search docs".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );
    let added = derive_with_manifest(
        &events,
        &snapshot,
        &discovered,
        &[],
        &[],
        Some(&manifest_for(&baseline)),
    );
    assert_eq!(added.tools.tools.len(), baseline.tools.tools.len() + 1);
    assert_eq!(added.usage_anchor, None);
    assert_eq!(prompt_tokens(&added).0, prompt_tokens(&added).1);

    let with_tool = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], None);
    let removed = derive_with_manifest(
        &events,
        &snapshot,
        &empty,
        &[],
        &[],
        Some(&manifest_for(&with_tool)),
    );
    assert_eq!(removed.tools.tools.len(), baseline.tools.tools.len());
    assert_eq!(removed.usage_anchor, None);
}

#[test]
fn same_count_tool_schema_change_discards_the_usage_anchor() {
    let events = anchored_events();
    let discovered = BTreeMap::new();
    let first = json!({
        "system": "be helpful",
        "tools": [{
            "type": "custom",
            "name": "lookup",
            "description": "Look up a record",
            "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}}
        }]
    });
    let second = json!({
        "system": "be helpful",
        "tools": [{
            "type": "custom",
            "name": "lookup",
            "description": "Look up a record",
            "input_schema": {
                "type": "object",
                "properties": {
                    "q": {"type": "string"},
                    "limit": {"type": "integer"}
                }
            }
        }]
    });
    let baseline = derive_with_manifest(&events, &first, &discovered, &[], &[], None);
    let changed = derive_with_manifest(
        &events,
        &second,
        &discovered,
        &[],
        &[],
        Some(&manifest_for(&baseline)),
    );
    assert_eq!(changed.tools.tools.len(), baseline.tools.tools.len());
    assert_eq!(changed.system, baseline.system);
    assert_eq!(changed.usage_anchor, None);
    assert_eq!(prompt_tokens(&changed).0, prompt_tokens(&changed).1);
}

#[test]
fn manifest_without_tool_fingerprint_or_missing_attempt_discards_the_anchor() {
    let events = anchored_events();
    let snapshot = baseline_snapshot();
    let discovered = BTreeMap::new();
    let base = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], None);
    let mut attempts = attempts_for(&events, &manifest_for(&base));
    let legacy = AttemptManifest::from_value(&json!({
        "provider_id": "mock",
        "wire_model": "model",
        "system_sha256": crate::manifest::system_sha256(&base.system),
        "message_count": 1,
        "tool_count": base.tools.tools.len(),
    }));
    assert_eq!(legacy.tools_sha256, None);
    for state in attempts.values_mut() {
        state.manifest = Some(legacy.clone());
    }
    let legacy_context = derive_model_context_with_mcp_exposure(
        &events,
        &snapshot,
        "thread",
        &attempts,
        "mock",
        "model",
        &discovered,
        &[],
        &[],
        None,
        &HashMap::new(),
        &McpExposurePlan::default(),
    )
    .expect("context");
    assert_eq!(legacy_context.usage_anchor, None);
    let missing = derive_with_manifest(&events, &snapshot, &discovered, &[], &[], None);
    assert_eq!(missing.usage_anchor, None);
}

#[test]
fn tool_catalog_fingerprint_is_independent_of_declaration_order() {
    let events = anchored_events();
    let discovered = BTreeMap::new();
    let forward = json!({
        "system": "be helpful",
        "tools": [
            {"type": "custom", "name": "alpha", "description": "A", "input_schema": {"type": "object"}},
            {"type": "custom", "name": "beta", "description": "B", "input_schema": {"type": "object"}}
        ]
    });
    let reversed = json!({
        "system": "be helpful",
        "tools": [
            {"type": "custom", "name": "beta", "description": "B", "input_schema": {"type": "object"}},
            {"type": "custom", "name": "alpha", "description": "A", "input_schema": {"type": "object"}}
        ]
    });
    let baseline = derive_with_manifest(&events, &forward, &discovered, &[], &[], None);
    let reordered = derive_with_manifest(
        &events,
        &reversed,
        &discovered,
        &[],
        &[],
        Some(&manifest_for(&baseline)),
    );
    assert!(reordered.usage_anchor.is_some());
    assert_eq!(
        crate::manifest::tools_sha256(&baseline.tools.tools),
        crate::manifest::tools_sha256(&reordered.tools.tools)
    );
}

#[test]
fn duplicate_tool_names_hash_deterministically_and_detect_schema_changes() {
    let text_schema = json!({"type": "object", "properties": {"q": {"type": "string"}}});
    let number_schema = json!({"type": "object", "properties": {"q": {"type": "integer"}}});
    let tool = |schema: Value| {
        ToolEntry::Tool(Box::new(ToolDefinition::new(
            "lookup",
            "Lookup a record",
            schema,
        )))
    };
    let forward =
        crate::manifest::tools_sha256(&[tool(text_schema.clone()), tool(number_schema.clone())]);
    let reversed =
        crate::manifest::tools_sha256(&[tool(number_schema.clone()), tool(text_schema.clone())]);
    assert_eq!(
        forward, reversed,
        "duplicate tool names sort deterministically regardless of declaration order"
    );
    let changed =
        crate::manifest::tools_sha256(&[tool(text_schema), tool(json!({"type": "object"}))]);
    assert_ne!(
        forward, changed,
        "same tool count with a different schema changes the digest"
    );
    let repeated =
        crate::manifest::tools_sha256(&[tool(number_schema.clone()), tool(number_schema)]);
    assert_ne!(
        forward, repeated,
        "duplicate identical schemas differ from two distinct schemas"
    );
}
