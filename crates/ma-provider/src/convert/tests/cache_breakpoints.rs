// SPDX-License-Identifier: Apache-2.0

//! Two-segment MCP tool cache breakpoints on the provider wire mapping.

use ma_harness::model::{ToolDefinition, ToolEntry};
use ma_harness::provider::CacheBreakpoints;
use opencode_ai::schema::tools as oc_tools;
use opencode_ai::{AuthSource, Provider};

use crate::{DEFAULT_PROVIDER, ResolvedRoute};

use super::{build_request, cache_request, count_request_cache_hints, test_model};

fn tool(name: &str) -> ToolEntry {
    ToolEntry::Tool(Box::new(ToolDefinition::new(
        name,
        "description",
        serde_json::json!({"type": "object"}),
    )))
}

fn cached_flags(entries: &[oc_tools::ToolEntry]) -> Vec<bool> {
    entries
        .iter()
        .map(|entry| {
            matches!(
                entry,
                oc_tools::ToolEntry::Tool(definition) if definition.cache.is_some()
            )
        })
        .collect()
}

#[test]
fn resolved_route_debug_reports_identity_without_exposing_options() {
    let client = crate::transport::build_provider_client().expect("provider client");
    let provider = Provider::builder(DEFAULT_PROVIDER)
        .base_url("https://api.anthropic.com/v1")
        .auth(AuthSource::header("x-api-key", "test-key"))
        .api(opencode_ai::apis::messages())
        .build()
        .expect("provider");
    let model = provider.try_model("claude-sonnet-4-6").expect("model");
    let route = ResolvedRoute {
        provider_id: "anthropic".to_owned(),
        wire_model: "claude-sonnet-4-6".to_owned(),
        route: "https://api.anthropic.com/v1".to_owned(),
        model,
        client,
        prompt_cache: true,
        options: crate::request::ModelOptions::default(),
    };
    let debug = format!("{route:?}");
    assert!(debug.contains("ResolvedRoute"), "{debug}");
    assert!(debug.contains("anthropic"), "{debug}");
    assert!(debug.contains("claude-sonnet-4-6"), "{debug}");
    assert!(debug.contains("https://api.anthropic.com/v1"), "{debug}");
    assert!(!debug.contains("test-key"), "{debug}");
}

#[test]
fn tools_mark_stable_base_and_final_breakpoints() {
    let split = crate::convert::to_oc_tools_with_cache(
        vec![tool("alpha"), tool("beta"), tool("gamma")],
        CacheBreakpoints {
            system: false,
            tools: true,
            stable_tool_index: Some(1),
            message_index: None,
        },
    );
    assert_eq!(cached_flags(&split), vec![false, true, true]);

    let final_only = crate::convert::to_oc_tools_with_cache(
        vec![tool("alpha"), tool("beta"), tool("gamma")],
        CacheBreakpoints {
            tools: true,
            ..Default::default()
        },
    );
    assert_eq!(cached_flags(&final_only), vec![false, false, true]);
}

#[test]
fn duplicate_and_out_of_range_tool_breakpoints_are_safe() {
    let duplicate = crate::convert::to_oc_tools_with_cache(
        vec![tool("alpha"), tool("beta")],
        CacheBreakpoints {
            tools: true,
            stable_tool_index: Some(1),
            ..Default::default()
        },
    );
    assert_eq!(cached_flags(&duplicate), vec![false, true]);
    assert_eq!(
        cached_flags(&duplicate)
            .iter()
            .filter(|flag| **flag)
            .count(),
        1
    );

    let out_of_range = crate::convert::to_oc_tools_with_cache(
        vec![tool("alpha")],
        CacheBreakpoints {
            tools: true,
            stable_tool_index: Some(9),
            ..Default::default()
        },
    );
    assert_eq!(cached_flags(&out_of_range), vec![true]);

    let empty = crate::convert::to_oc_tools_with_cache(
        Vec::new(),
        CacheBreakpoints {
            tools: true,
            stable_tool_index: Some(0),
            ..Default::default()
        },
    );
    assert!(empty.is_empty());
}

#[test]
fn provider_request_marks_four_breakpoints_with_active_deferred_segment() {
    let model = test_model();
    let mut request = cache_request();
    request.cache.stable_tool_index = Some(0);
    let built = build_request(&model, &request, true);
    assert_eq!(count_request_cache_hints(&built), 4);
    assert_eq!(cached_flags(&built.tools), vec![true, true]);

    request.cache.stable_tool_index = None;
    let contiguous = build_request(&model, &request, true);
    assert_eq!(count_request_cache_hints(&contiguous), 3);
    assert_eq!(cached_flags(&contiguous.tools), vec![false, true]);
}

#[test]
fn stable_tool_breakpoint_counts_as_explicit_cache_hint() {
    assert!(crate::request::has_cache_breakpoints(&CacheBreakpoints {
        stable_tool_index: Some(0),
        ..Default::default()
    }));
}
