// SPDX-License-Identifier: Apache-2.0

//! Text and tool-schema token estimate compatibility.

use serde_json::json;

use crate::budget::{
    OutputBudget, PROMPT_ESTIMATE_MARGIN_DIVISOR, estimate_text_tokens, fit_output_tokens,
};
use crate::model::{ToolDefinition, ToolEntry};

#[test]
fn estimate_text_tokens_matches_reference_for_ascii_and_unicode() {
    let reference = |text: &str| {
        if text.is_empty() {
            return 0;
        }
        let bytes = text.len() as u64;
        let chars = text.chars().count() as u64;
        bytes.div_ceil(4).max(chars.div_ceil(2))
    };
    for sample in [
        "",
        "a",
        "ab",
        "abcde",
        "ascii only text",
        "é",
        "aé😀",
        "日本語ab",
        "😀😀😀",
    ] {
        assert_eq!(
            estimate_text_tokens(sample),
            reference(sample),
            "sample {sample:?}"
        );
    }
}

#[test]
fn tool_schema_estimate_uses_compact_json_serialization() {
    let schema = json!({
        "type": "object",
        "properties": {
            "q": {"type": "string"},
            "label": {"type": "string", "description": "étiquette"}
        }
    });
    let tool = ToolEntry::Tool(Box::new(ToolDefinition::new(
        "lookup",
        "Look up",
        schema.clone(),
    )));
    let budget = fit_output_tokens(Some(200_000), "", &[tool], &[], None, None);
    let local = estimate_text_tokens("lookup")
        .saturating_add(estimate_text_tokens("Look up"))
        .saturating_add(estimate_text_tokens(&schema.to_string()));
    let prompt_tokens = local.saturating_add(local.div_ceil(PROMPT_ESTIMATE_MARGIN_DIVISOR));
    assert_eq!(
        budget,
        OutputBudget::Fit {
            max_tokens: None,
            prompt_tokens,
            context_window: 200_000,
        }
    );
}
