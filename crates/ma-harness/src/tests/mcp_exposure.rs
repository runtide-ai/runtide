// SPDX-License-Identifier: Apache-2.0

//! Native context and step integration for deferred MCP exposure plans.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use super::compaction::{WINDOW, filler, turn_at, user_event};
use super::compaction_driver::{MockHost, ScriptedReply, scripted_route, summary_reply};
use super::context_helpers::derive_model_context_with_resources_checkpoint_and_media;
use super::event;
use crate::StoredEvent;
use crate::context::{MemoryStoreResource, SkillResource, derive_model_context_with_mcp_exposure};
use crate::driver::{DriverStepInput, DriverStepOutcome, HarnessDriver};
use crate::mcp_types::McpDiscoveredTool;
use crate::native::NativeHarnessDriver;
use crate::policy::{McpExposurePlan, SEARCH_MCP_TOOLS_TOOL, SELECT_MCP_TOOLS_TOOL};

fn mcp_tool(name: &str, description: &str) -> McpDiscoveredTool {
    McpDiscoveredTool {
        name: name.to_owned(),
        description: description.to_owned(),
        input_schema: json!({"type": "object"}),
    }
}

fn snapshot() -> Value {
    json!({
        "system": "base system",
        "tools": [
            {"type": "mcp_toolset", "mcp_server_name": "docs"},
            {"type": "mcp_toolset", "mcp_server_name": "other"}
        ],
        "mcp_servers": [
            {"type": "url", "name": "docs", "url": "https://docs.example/mcp"},
            {"type": "url", "name": "other", "url": "https://other.example/mcp"}
        ]
    })
}

fn discovered() -> BTreeMap<String, Vec<McpDiscoveredTool>> {
    BTreeMap::from([
        (
            "docs".to_owned(),
            vec![
                mcp_tool("search", "Search docs"),
                mcp_tool("fetch", "Fetch docs"),
            ],
        ),
        ("other".to_owned(), vec![mcp_tool("echo", "Echo")]),
    ])
}

fn deferred_plan(active: &[&str]) -> McpExposurePlan {
    McpExposurePlan {
        deferred_servers: BTreeSet::from(["docs".to_owned()]),
        active_tools: active.iter().map(|name| (*name).to_owned()).collect(),
        deferred_summary: "Deferred MCP servers:\n- docs (2 tools)".to_owned(),
    }
}

fn user_events() -> Vec<StoredEvent> {
    vec![event(
        1,
        "u1",
        "user.message",
        json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
    )]
}

fn tool_names(context: &crate::context::ModelContext) -> Vec<&str> {
    context.tools.tools.iter().map(|tool| tool.name()).collect()
}

#[test]
fn context_applies_exposure_plan_and_appends_summary_last() {
    let events = user_events();
    let snapshot = snapshot();
    let discovered = discovered();
    let stores = [MemoryStoreResource {
        name: "notes".to_owned(),
        description: Some("team notes".to_owned()),
        mount_path: "/mnt/notes".to_owned(),
        access: "read_only".to_owned(),
        instructions: None,
    }];
    let skills = [SkillResource {
        name: "alpha".to_owned(),
        description: "Uses alpha".to_owned(),
        location: "skills/alpha/SKILL.md".to_owned(),
    }];
    let plan = deferred_plan(&["docs_fetch"]);
    let derive = || {
        derive_model_context_with_mcp_exposure(
            &events,
            &snapshot,
            "thread",
            &HashMap::new(),
            "mock",
            "model",
            &discovered,
            &stores,
            &skills,
            None,
            &HashMap::new(),
            &plan,
        )
        .expect("context")
    };
    let context = derive();

    assert_eq!(
        tool_names(&context),
        vec![
            "other_echo",
            SEARCH_MCP_TOOLS_TOOL,
            SELECT_MCP_TOOLS_TOOL,
            "docs_fetch"
        ]
    );
    assert_eq!(context.tools.stable_base_tool_count(), 3);
    assert!(context.tools.is_mcp_exposed("docs_fetch"));
    assert!(!context.tools.is_mcp_exposed("docs_search"));
    assert!(context.tools.mcp_definition("docs_search").is_some());

    assert!(context.system.starts_with("base system"));
    let skills_at = context.system.find("# Skills").expect("skills section");
    let memory_at = context
        .system
        .find("# Memory Stores")
        .expect("memory section");
    let summary_at = context
        .system
        .find("Deferred MCP servers:")
        .expect("deferred summary");
    assert!(skills_at < memory_at, "{}", context.system);
    assert!(memory_at < summary_at, "{}", context.system);
    assert!(context.system.ends_with(&plan.deferred_summary));

    let repeat = derive();
    assert_eq!(
        repeat.system, context.system,
        "summary bytes must be stable"
    );
    assert_eq!(tool_names(&repeat), tool_names(&context));
}

#[test]
fn empty_summary_adds_no_bytes_and_default_plan_stays_eager_legacy() {
    let events = user_events();
    let snapshot = snapshot();
    let discovered = discovered();
    let legacy = derive_model_context_with_resources_checkpoint_and_media(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &discovered,
        &[],
        &[],
        None,
        &HashMap::new(),
    )
    .expect("legacy context");
    assert_eq!(
        tool_names(&legacy),
        vec!["docs_fetch", "docs_search", "other_echo"]
    );
    assert_eq!(
        legacy.tools.stable_base_tool_count(),
        legacy.tools.tools.len()
    );
    assert!(legacy.tools.is_mcp_exposed("docs_search"));
    assert!(!legacy.system.ends_with("\n\n"));

    let mut plan = deferred_plan(&["docs_fetch"]);
    plan.deferred_summary = String::new();
    let exposed = derive_model_context_with_mcp_exposure(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &discovered,
        &[],
        &[],
        None,
        &HashMap::new(),
        &plan,
    )
    .expect("exposed context");
    assert_eq!(exposed.system, legacy.system);
    assert!(!exposed.system.ends_with("\n\n"));

    let default_plan = derive_model_context_with_mcp_exposure(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &discovered,
        &[],
        &[],
        None,
        &HashMap::new(),
        &McpExposurePlan::default(),
    )
    .expect("default plan context");
    assert_eq!(default_plan.system, legacy.system);
    assert_eq!(tool_names(&default_plan), tool_names(&legacy));
}

#[tokio::test]
async fn native_step_applies_exposure_plan_to_request_and_cache() {
    let route = scripted_route(vec![ScriptedReply::text("ok")]);
    let host = MockHost::new(Arc::clone(&route), None);
    let plan = deferred_plan(&["docs_fetch"]);
    let input = DriverStepInput {
        workspace_id: "ws".to_owned(),
        session_id: "sess".to_owned(),
        thread_id: "thread".to_owned(),
        session_status: "running".to_owned(),
        idle_requires_action: false,
        agent_snapshot: Arc::new(snapshot()),
        events: Arc::new(user_events()),
        attempts: Arc::new(HashMap::new()),
        discovered_mcp: Arc::new(discovered()),
        mcp_exposure: plan.clone(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: Duration::from_secs(5),
    };

    let outcome = NativeHarnessDriver::default()
        .execute_step(&host, &input)
        .await
        .expect("step");
    assert!(
        matches!(outcome, DriverStepOutcome::Completed(_)),
        "{outcome:?}"
    );

    let requests = route.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert!(request.system.ends_with(&plan.deferred_summary));
    assert_eq!(
        request
            .tools
            .iter()
            .map(|tool| tool.name())
            .collect::<Vec<_>>(),
        vec![
            "other_echo",
            SEARCH_MCP_TOOLS_TOOL,
            SELECT_MCP_TOOLS_TOOL,
            "docs_fetch"
        ]
    );
    assert!(request.cache.system);
    assert!(request.cache.tools);
    assert_eq!(request.cache.stable_tool_index, Some(2));
    assert_eq!(request.cache.message_index, Some(0));
}

#[tokio::test]
async fn native_step_compaction_clears_active_exposure_for_next_request() {
    let route = scripted_route(vec![
        summary_reply("## Goal\nfirst chunk"),
        summary_reply("## Goal\nfinal"),
        ScriptedReply::text("final answer"),
    ]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let mut events = turn_at(0, "a", &filler(12_100), "noted");
    events.push(user_event(5, "u2", "what changed?"));
    let plan = deferred_plan(&["docs_fetch"]);
    let input = DriverStepInput {
        workspace_id: "ws".to_owned(),
        session_id: "sess".to_owned(),
        thread_id: "thread".to_owned(),
        session_status: "running".to_owned(),
        idle_requires_action: false,
        agent_snapshot: Arc::new(snapshot()),
        events: Arc::new(events),
        attempts: Arc::new(HashMap::new()),
        discovered_mcp: Arc::new(discovered()),
        mcp_exposure: plan.clone(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: Duration::from_secs(5),
    };

    let outcome = NativeHarnessDriver::default()
        .execute_step(&host, &input)
        .await
        .expect("step");
    assert!(
        matches!(outcome, DriverStepOutcome::Completed(_)),
        "{outcome:?}"
    );
    let requests = route.requests();
    assert_eq!(
        requests.len(),
        3,
        "two summarizer calls plus the post-compaction request"
    );
    let request = &requests[2];
    assert_eq!(
        request
            .tools
            .iter()
            .map(|tool| tool.name())
            .collect::<Vec<_>>(),
        vec!["other_echo", SEARCH_MCP_TOOLS_TOOL, SELECT_MCP_TOOLS_TOOL]
    );
    assert!(request.system.ends_with(&plan.deferred_summary));
    assert_eq!(request.cache.stable_tool_index, None);
    assert!(request.cache.tools);
}
