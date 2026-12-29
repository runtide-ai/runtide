// SPDX-License-Identifier: Apache-2.0

//! Context-window drift guards against the pinned Anthropic spec and SDK catalog.

use std::collections::BTreeSet;

use serde_json::Value;

use crate::budget::known_context_window;
use crate::compaction::compaction_pressure_for_prompt;

/// `opencode-ai 0.1.1` `catalog/anthropic.json` `messages.*.limits.context`.
const PINNED_CATALOG_WINDOWS: &[(&str, u64)] = &[
    ("claude-fable-5", 1_000_000),
    ("claude-fable-5-1", 1_000_000),
    ("claude-fable-5-2", 1_000_000),
    ("claude-haiku-4-5", 200_000),
    ("claude-haiku-4-5-20251001", 200_000),
    ("claude-haiku-5-5", 1_000_000),
    ("claude-opus-4-5", 200_000),
    ("claude-opus-4-5-20251101", 200_000),
    ("claude-opus-4-6", 1_000_000),
    ("claude-opus-4-7", 1_000_000),
    ("claude-opus-4-8", 1_000_000),
    ("claude-opus-5", 1_000_000),
    ("claude-opus-5-5", 1_000_000),
    ("claude-sonnet-4-6", 1_000_000),
    ("claude-sonnet-5", 1_000_000),
    ("claude-sonnet-5-5", 1_000_000),
];

const SPEC_EXTENDED_MODELS: &[&str] = &[
    "claude-sonnet-5",
    "claude-fable-5",
    "claude-mythos-5",
    "claude-opus-5",
    "claude-opus-4-8",
    "claude-opus-4-7",
    "claude-mythos-preview",
    "claude-opus-4-6",
    "claude-sonnet-4-6",
];

const SPEC_200K_MODELS: &[&str] = &[
    "claude-haiku-4-5",
    "claude-haiku-4-5-20251001",
    "claude-opus-4-5",
    "claude-opus-4-5-20251101",
    "claude-sonnet-4-5",
    "claude-sonnet-4-5-20250929",
    "claude-opus-4-1",
    "claude-opus-4-1-20250805",
];

#[test]
fn known_context_windows_match_pinned_opencode_ai_catalog() {
    assert_eq!(PINNED_CATALOG_WINDOWS.len(), 16);
    for (model, expected) in PINNED_CATALOG_WINDOWS {
        assert_eq!(known_context_window(model), Some(*expected), "{model}");
    }
}

#[test]
fn known_context_windows_cover_spec_model_enum() {
    let spec: Value =
        serde_json::from_str(include_str!("../../../../../spec/anthropic/openapi.json"))
            .expect("pinned spec must parse");
    let consts: BTreeSet<&str> = spec["components"]["schemas"]["Model"]["anyOf"]
        .as_array()
        .expect("Model.anyOf must be an array")
        .iter()
        .filter_map(|entry| entry.get("const").and_then(Value::as_str))
        .collect();
    let mut expected_models = BTreeSet::new();
    for model in SPEC_EXTENDED_MODELS {
        expected_models.insert(*model);
        assert_eq!(known_context_window(model), Some(1_000_000), "{model}");
    }
    for model in SPEC_200K_MODELS {
        expected_models.insert(*model);
        assert_eq!(known_context_window(model), Some(200_000), "{model}");
    }
    assert_eq!(
        consts, expected_models,
        "update the context-window table and spec drift lists for new Model consts"
    );
}

#[test]
fn unknown_models_keep_no_assumed_context_window() {
    for model in ["gpt-5", "mystery", ""] {
        assert_eq!(known_context_window(model), None, "{model}");
    }
    assert_eq!(
        known_context_window("  Claude-Sonnet-4-6  "),
        Some(1_000_000)
    );
}

#[test]
fn extended_window_models_compact_at_eighty_percent_of_one_million() {
    let extended = known_context_window("claude-sonnet-4-6");
    assert_eq!(extended, Some(1_000_000));
    assert_eq!(compaction_pressure_for_prompt(extended, 799_999), None);
    assert_eq!(
        compaction_pressure_for_prompt(extended, 800_000),
        Some(800_000)
    );

    let legacy = known_context_window("claude-haiku-4-5");
    assert_eq!(legacy, Some(200_000));
    assert_eq!(compaction_pressure_for_prompt(legacy, 159_999), None);
    assert_eq!(
        compaction_pressure_for_prompt(legacy, 160_000),
        Some(160_000)
    );
}
