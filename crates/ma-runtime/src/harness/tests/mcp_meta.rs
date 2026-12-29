// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};

use ma_harness::mcp::McpDiscoveredTool;
use ma_harness::policy::{EvaluatedPermission, McpExposurePlan, ToolCatalog};
use ma_harness::provider::ToolCallOutput;
use ma_store::harness::HarnessMcpToolStateWrite;
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};

use crate::harness::mcp_exposure::McpThreadExposure;
use crate::harness::model::mcp_retry_gate::McpRetryGate;
use crate::harness::model::tool_calls::{ToolCallState, collect_tool_calls_with_gate};

const TS: &str = "2026-01-01T00:00:00.000Z";

fn discovered_tool(name: &str, description: &str) -> McpDiscoveredTool {
    McpDiscoveredTool {
        name: name.to_owned(),
        description: description.to_owned(),
        input_schema: json!({"type": "object"}),
    }
}

fn snapshot() -> Value {
    json!({
        "tools": [
            {"type": "mcp_toolset", "mcp_server_name": "docs"},
            {"type": "mcp_toolset", "mcp_server_name": "eager"},
        ],
        "mcp_servers": [
            {"type": "url", "name": "docs", "url": "https://docs.example/mcp"},
            {"type": "url", "name": "eager", "url": "https://eager.example/mcp"},
        ],
    })
}

fn deferred_catalog(extra_docs: usize) -> ToolCatalog {
    let mut docs = vec![
        discovered_tool("search", "Search docs"),
        discovered_tool("fetch", "Fetch docs"),
    ];
    for index in 0..extra_docs {
        docs.push(discovered_tool(&format!("t{index:02}"), "Extra docs tool"));
    }
    let discovered: BTreeMap<String, Vec<McpDiscoveredTool>> = BTreeMap::from([
        ("docs".to_owned(), docs),
        (
            "eager".to_owned(),
            vec![discovered_tool("ping", "Ping eager server")],
        ),
    ]);
    ToolCatalog::from_snapshot_with_mcp(&snapshot(), &discovered).expect("catalog")
}

fn exposure(active: &[&str]) -> McpThreadExposure {
    let active_tools: Vec<String> = active.iter().map(|name| (*name).to_owned()).collect();
    McpThreadExposure {
        plan: McpExposurePlan {
            deferred_servers: BTreeSet::from(["docs".to_owned()]),
            active_tools: active_tools.clone(),
            deferred_summary: "Deferred MCP servers: docs".to_owned(),
        },
        state: HarnessMcpToolStateWrite {
            mode: "deferred".to_owned(),
            server_modes: json!({"docs": "deferred", "eager": "eager"}),
            deferred_summary: "Deferred MCP servers: docs".to_owned(),
            active_tools: json!(active_tools),
            baseline_fingerprint: "fp-test".to_owned(),
        },
        degraded: false,
    }
}

fn setup(active: &[&str], extra_docs: usize) -> (ToolCatalog, McpThreadExposure) {
    let exposure = exposure(active);
    let mut catalog = deferred_catalog(extra_docs);
    catalog.apply_mcp_exposure(&exposure.plan);
    (catalog, exposure)
}

fn call_output(raw_id: &str, name: &str, input: Value) -> ToolCallOutput {
    ToolCallOutput {
        raw_id: raw_id.to_owned(),
        name: name.to_owned(),
        input,
    }
}

fn run_calls(
    catalog: &ToolCatalog,
    exposure: Option<&McpThreadExposure>,
    calls: &[ToolCallOutput],
) -> (Vec<NewSessionEvent>, ToolCallState) {
    run_calls_with_invalid(catalog, exposure, calls, &HashMap::new())
}

fn run_calls_with_invalid(
    catalog: &ToolCatalog,
    exposure: Option<&McpThreadExposure>,
    calls: &[ToolCallOutput],
    invalid: &HashMap<String, String>,
) -> (Vec<NewSessionEvent>, ToolCallState) {
    let mut evs = Vec::new();
    let state = collect_tool_calls_with_gate(
        catalog,
        &json!({}),
        invalid,
        exposure,
        &McpRetryGate::default(),
        calls,
        &mut evs,
        TS,
    );
    (evs, state)
}

fn result_text(event: &NewSessionEvent) -> &str {
    event.payload["content"][0]["text"]
        .as_str()
        .expect("result text")
}

fn result_json(event: &NewSessionEvent) -> Value {
    serde_json::from_str(result_text(event)).expect("result JSON")
}

fn assert_no_pending_actions(state: &ToolCallState) {
    assert!(state.allow_builtin.is_empty());
    assert!(state.allow_delegations.is_empty());
    assert!(state.allow_mcp.is_empty());
    assert!(state.allow_web.is_empty());
    assert!(state.blocking_ids.is_empty());
    assert!(!state.has_pending_confirmation);
    assert!(!state.has_custom);
}

fn assert_meta_pair(evs: &[NewSessionEvent], offset: usize, name: &str, input: &Value) {
    let use_event = &evs[offset];
    assert_eq!(use_event.event_type, "agent.tool_use");
    assert_eq!(use_event.payload["name"], name);
    assert_eq!(use_event.payload["evaluated_permission"], "allow");
    assert_eq!(&use_event.payload["input"], input);
    let result_event = &evs[offset + 1];
    assert_eq!(result_event.event_type, "agent.tool_result");
    assert_eq!(result_event.payload["tool_use_id"], use_event.id);
}

#[test]
fn search_mcp_tools_call_returns_bounded_json_without_state_write() {
    let (catalog, exposure) = setup(&[], 0);
    let input = json!({"query": "search"});
    let calls = [call_output("raw-1", "search_mcp_tools", input.clone())];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);

    assert_eq!(evs.len(), 2);
    assert_meta_pair(&evs, 0, "search_mcp_tools", &input);
    assert_eq!(evs[1].payload["is_error"], false);
    let result = result_json(&evs[1]);
    assert_eq!(result["query"], "search");
    assert_eq!(result["total"], 1);
    assert_eq!(result["results"][0]["name"], "docs_search");
    assert!(result["next_offset"].is_null());

    assert!(state.mcp_tool_state.is_none());
    assert_eq!(state.writes.len(), 1);
    let write = &state.writes[0];
    assert_eq!(write.tool_use_id, evs[0].id);
    assert_eq!(write.family, "builtin");
    assert_eq!(write.name, "search_mcp_tools");
    assert_eq!(write.state, "completed");
    assert_eq!(write.result_event_id.as_deref(), Some(evs[1].id.as_str()));
    assert!(write.work_id.is_none());
    assert!(write.claim_generation.is_none());
    assert_no_pending_actions(&state);
    assert!(
        !evs.iter()
            .any(|event| event.event_type.contains("mcp_tool"))
    );
}

#[test]
fn search_mcp_tools_invalid_input_returns_error_without_state_write() {
    let (catalog, exposure) = setup(&[], 0);
    let input = json!({"query": "   "});
    let calls = [call_output("raw-1", "search_mcp_tools", input.clone())];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);

    assert_eq!(evs.len(), 2);
    assert_meta_pair(&evs, 0, "search_mcp_tools", &input);
    assert_eq!(evs[1].payload["is_error"], true);
    assert_eq!(result_text(&evs[1]), "query must not be empty");
    assert!(state.mcp_tool_state.is_none());
    assert_eq!(state.writes.len(), 1);
    assert_eq!(state.writes[0].family, "builtin");
    assert_eq!(state.writes[0].state, "completed");
    assert_no_pending_actions(&state);
}

#[test]
fn select_mcp_tools_append_replace_and_release_update_state_in_order() {
    let (catalog, exposure) = setup(&[], 0);
    let inputs = [
        json!({"names": ["docs_search"]}),
        json!({"names": ["docs_search", "docs_fetch"], "mode": "append"}),
        json!({"names": ["docs_fetch"], "mode": "replace"}),
        json!({"names": [], "mode": "replace"}),
    ];
    let calls: Vec<ToolCallOutput> = inputs
        .iter()
        .enumerate()
        .map(|(index, input)| {
            call_output(&format!("raw-{index}"), "select_mcp_tools", input.clone())
        })
        .collect();
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);

    assert_eq!(evs.len(), 8);
    for (index, input) in inputs.iter().enumerate() {
        assert_meta_pair(&evs, index * 2, "select_mcp_tools", input);
        assert_eq!(evs[index * 2 + 1].payload["is_error"], false);
    }

    let first = result_json(&evs[1]);
    assert_eq!(first["mode"], "append");
    assert_eq!(first["previous_active"], json!([]));
    assert_eq!(first["active_tools"], json!(["docs_search"]));
    assert_eq!(first["added"], json!(["docs_search"]));
    assert_eq!(first["already_active"], json!([]));
    assert_eq!(first["released"], json!([]));

    let second = result_json(&evs[3]);
    assert_eq!(second["previous_active"], json!(["docs_search"]));
    assert_eq!(second["active_tools"], json!(["docs_search", "docs_fetch"]));
    assert_eq!(second["added"], json!(["docs_fetch"]));
    assert_eq!(second["already_active"], json!(["docs_search"]));
    assert_eq!(second["released"], json!([]));

    let third = result_json(&evs[5]);
    assert_eq!(third["mode"], "replace");
    assert_eq!(
        third["previous_active"],
        json!(["docs_search", "docs_fetch"])
    );
    assert_eq!(third["active_tools"], json!(["docs_fetch"]));
    assert_eq!(third["added"], json!([]));
    assert_eq!(third["already_active"], json!(["docs_fetch"]));
    assert_eq!(third["released"], json!(["docs_search"]));

    let fourth = result_json(&evs[7]);
    assert_eq!(fourth["previous_active"], json!(["docs_fetch"]));
    assert_eq!(fourth["active_tools"], json!([]));
    assert_eq!(fourth["released"], json!(["docs_fetch"]));

    assert_eq!(state.writes.len(), 4);
    for (index, write) in state.writes.iter().enumerate() {
        assert_eq!(write.family, "builtin");
        assert_eq!(write.name, "select_mcp_tools");
        assert_eq!(write.state, "completed");
        assert_eq!(
            write.result_event_id.as_deref(),
            Some(evs[index * 2 + 1].id.as_str())
        );
    }
    assert_no_pending_actions(&state);
    let write = state.mcp_tool_state.as_ref().expect("state write");
    assert_eq!(write.mode, "deferred");
    assert_eq!(
        write.server_modes,
        json!({"docs": "deferred", "eager": "eager"})
    );
    assert_eq!(write.deferred_summary, "Deferred MCP servers: docs");
    assert_eq!(write.baseline_fingerprint, "fp-test");
    assert_eq!(write.active_tools, json!([]));
}

#[test]
fn select_failure_preserves_previous_successful_state_and_active_set() {
    let (catalog, exposure) = setup(&[], 0);
    let calls = [
        call_output(
            "raw-1",
            "select_mcp_tools",
            json!({"names": ["docs_search"]}),
        ),
        call_output(
            "raw-2",
            "select_mcp_tools",
            json!({"names": ["docs_missing"]}),
        ),
        call_output(
            "raw-3",
            "select_mcp_tools",
            json!({"names": ["docs_fetch"], "mode": "replace"}),
        ),
        call_output(
            "raw-4",
            "select_mcp_tools",
            json!({"names": ["docs_search"]}),
        ),
        call_output(
            "raw-5",
            "select_mcp_tools",
            json!({"names": ["docs_missing"], "mode": "replace"}),
        ),
    ];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);

    assert_eq!(evs.len(), 10);
    assert_eq!(evs[3].payload["is_error"], true);
    assert!(result_text(&evs[3]).contains("not an enabled deferred MCP tool"));
    assert_eq!(evs[5].payload["is_error"], false);
    assert_eq!(evs[7].payload["is_error"], false);
    assert_eq!(
        result_json(&evs[7])["active_tools"],
        json!(["docs_fetch", "docs_search"])
    );
    assert_eq!(evs[9].payload["is_error"], true);

    let write = state.mcp_tool_state.as_ref().expect("state write");
    assert_eq!(write.active_tools, json!(["docs_fetch", "docs_search"]));
    assert_eq!(state.writes.len(), 5);
    assert!(
        state
            .writes
            .iter()
            .all(|call| call.family == "builtin" && call.state == "completed")
    );
    assert_no_pending_actions(&state);
}

#[test]
fn select_invalid_and_cap_errors_write_no_state() {
    let (catalog, exposure) = setup(&[], 0);
    let calls = [call_output(
        "raw-1",
        "select_mcp_tools",
        json!({"names": ["docs_missing"]}),
    )];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);
    assert_eq!(evs[1].payload["is_error"], true);
    assert!(result_text(&evs[1]).contains("not an enabled deferred MCP tool"));
    assert!(state.mcp_tool_state.is_none());
    assert_eq!(state.writes.len(), 1);
    assert_eq!(state.writes[0].family, "builtin");
    assert_eq!(state.writes[0].state, "completed");
    assert_no_pending_actions(&state);

    let active: Vec<String> = std::iter::once("docs_search".to_owned())
        .chain(std::iter::once("docs_fetch".to_owned()))
        .chain((0..30).map(|index| format!("docs_t{index:02}")))
        .collect();
    assert_eq!(active.len(), 32);
    let active_refs: Vec<&str> = active.iter().map(String::as_str).collect();
    let (catalog, exposure) = setup(&active_refs, 40);
    let calls = [call_output(
        "raw-cap",
        "select_mcp_tools",
        json!({"names": ["docs_t39"]}),
    )];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);
    assert_eq!(evs[1].payload["is_error"], true);
    assert!(result_text(&evs[1]).contains("active MCP tool cap of 32 exceeded"));
    assert!(state.mcp_tool_state.is_none());
    assert_eq!(state.writes.len(), 1);
    assert_eq!(state.writes[0].family, "builtin");
    assert_eq!(state.writes[0].state, "completed");
    assert_no_pending_actions(&state);
}

#[test]
fn meta_tools_fail_closed_without_exposure_or_deferred_plan() {
    let catalog = deferred_catalog(0);
    assert_eq!(
        catalog.permission("search_mcp_tools"),
        EvaluatedPermission::Deny
    );
    let calls = [
        call_output("raw-1", "search_mcp_tools", json!({"query": "search"})),
        call_output(
            "raw-2",
            "select_mcp_tools",
            json!({"names": ["docs_search"]}),
        ),
    ];
    let (evs, state) = run_calls(&catalog, None, &calls);
    assert_eq!(evs.len(), 4);
    for offset in [0, 2] {
        let name = evs[offset].payload["name"].as_str().expect("name");
        assert_eq!(evs[offset].payload["evaluated_permission"], "deny");
        assert_eq!(evs[offset + 1].payload["tool_use_id"], evs[offset].id);
        assert_eq!(evs[offset + 1].payload["is_error"], true);
        assert!(result_text(&evs[offset + 1]).contains("not available for this thread"));
        assert_eq!(state.writes[offset / 2].name, name);
    }
    assert!(state.mcp_tool_state.is_none());
    assert!(
        state
            .writes
            .iter()
            .all(|call| call.family == "builtin" && call.state == "completed")
    );
    assert_no_pending_actions(&state);

    let eager_exposure = McpThreadExposure {
        plan: McpExposurePlan::default(),
        state: HarnessMcpToolStateWrite {
            mode: "eager".to_owned(),
            server_modes: json!({}),
            deferred_summary: String::new(),
            active_tools: json!([]),
            baseline_fingerprint: "fp-eager".to_owned(),
        },
        degraded: false,
    };
    let mut catalog = deferred_catalog(0);
    catalog.apply_mcp_exposure(&eager_exposure.plan);
    assert_eq!(
        catalog.permission("select_mcp_tools"),
        EvaluatedPermission::Deny
    );
    let calls = [call_output(
        "raw-3",
        "select_mcp_tools",
        json!({"names": ["docs_search"]}),
    )];
    let (evs, state) = run_calls(&catalog, Some(&eager_exposure), &calls);
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].payload["evaluated_permission"], "deny");
    assert_eq!(evs[1].payload["is_error"], true);
    assert!(result_text(&evs[1]).contains("not available for this thread"));
    assert!(state.mcp_tool_state.is_none());
    assert_no_pending_actions(&state);
}

#[test]
fn degraded_exposure_select_updates_memory_without_persisting_state() {
    let (catalog, mut exposure) = setup(&["docs_search"], 0);
    exposure.degraded = true;
    let calls = [call_output(
        "raw-1",
        "select_mcp_tools",
        json!({"names": ["docs_fetch"]}),
    )];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].payload["name"], "select_mcp_tools");
    assert_eq!(evs[0].payload["evaluated_permission"], "allow");
    assert_eq!(evs[1].payload["is_error"], false);
    assert!(state.mcp_tool_state.is_none());
    assert_no_pending_actions(&state);
    let result = result_json(&evs[1]);
    assert!(
        result["active_tools"]
            .as_array()
            .is_some_and(|tools| tools.contains(&json!("docs_fetch"))),
        "{result}"
    );
}

#[test]
fn active_and_eager_mcp_calls_keep_normal_path_while_hidden_deferred_fails_closed() {
    let (catalog, exposure) = setup(&["docs_search"], 0);
    assert!(catalog.is_mcp_exposed("docs_search"));
    assert!(!catalog.is_mcp_exposed("docs_fetch"));
    assert!(catalog.is_mcp_exposed("eager_ping"));

    let calls = [
        call_output("raw-1", "docs_search", json!({"q": "docs"})),
        call_output("raw-2", "eager_ping", json!({})),
        call_output("raw-3", "docs_fetch", json!({"id": "1"})),
    ];
    let (evs, state) = run_calls(&catalog, Some(&exposure), &calls);

    assert_eq!(evs.len(), 4);
    assert_eq!(evs[0].event_type, "agent.mcp_tool_use");
    assert_eq!(evs[0].payload["name"], "search");
    assert_eq!(evs[0].payload["mcp_server_name"], "docs");
    assert_eq!(evs[0].payload["evaluated_permission"], "allow");
    assert_eq!(evs[1].event_type, "agent.mcp_tool_use");
    assert_eq!(evs[1].payload["name"], "ping");
    assert_eq!(evs[1].payload["mcp_server_name"], "eager");
    assert_eq!(evs[1].payload["evaluated_permission"], "allow");
    assert_eq!(evs[2].event_type, "agent.mcp_tool_use");
    assert_eq!(evs[2].payload["name"], "fetch");
    assert_eq!(evs[2].payload["mcp_server_name"], "docs");
    assert_eq!(evs[2].payload["evaluated_permission"], "deny");
    assert_eq!(evs[3].event_type, "agent.mcp_tool_result");
    assert_eq!(evs[3].payload["mcp_tool_use_id"], evs[2].id);
    assert_eq!(evs[3].payload["is_error"], true);
    let text = result_text(&evs[3]);
    assert!(
        text.contains("MCP tool \"docs_fetch\" is deferred and not active for this thread"),
        "{text}"
    );
    assert!(
        text.contains("call select_mcp_tools before using it"),
        "{text}"
    );

    assert_eq!(state.writes.len(), 3);
    assert_eq!(state.writes[0].family, "mcp");
    assert_eq!(state.writes[0].name, "docs_search");
    assert_eq!(state.writes[0].state, "dispatched");
    assert_eq!(state.writes[1].family, "mcp");
    assert_eq!(state.writes[1].name, "eager_ping");
    assert_eq!(state.writes[1].state, "dispatched");
    assert_eq!(state.writes[2].family, "mcp");
    assert_eq!(state.writes[2].name, "docs_fetch");
    assert_eq!(state.writes[2].state, "completed");
    assert_eq!(
        state.writes[2].result_event_id.as_deref(),
        Some(evs[3].id.as_str())
    );
    assert!(!state.allow_mcp.is_empty());
    assert!(state.mcp_tool_state.is_none());
}

#[test]
fn invalid_hidden_deferred_mcp_input_fails_closed_without_dispatch() {
    let (catalog, exposure) = setup(&[], 0);
    let calls = [call_output("raw-bad", "docs_search", json!({}))];
    let invalid = HashMap::from([("raw-bad".to_owned(), "invalid tool input JSON".to_owned())]);
    let (evs, state) = run_calls_with_invalid(&catalog, Some(&exposure), &calls, &invalid);

    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].event_type, "agent.mcp_tool_use");
    assert_eq!(evs[0].payload["evaluated_permission"], "deny");
    assert_eq!(evs[1].event_type, "agent.mcp_tool_result");
    assert_eq!(evs[1].payload["is_error"], true);
    let text = result_text(&evs[1]);
    assert!(
        text.contains("call select_mcp_tools before using it"),
        "{text}"
    );
    assert_eq!(state.writes.len(), 1);
    assert_eq!(state.writes[0].family, "mcp");
    assert_eq!(state.writes[0].state, "completed");
    assert_no_pending_actions(&state);
    assert!(state.mcp_tool_state.is_none());
}

#[test]
fn compaction_cleared_exposure_starts_select_from_empty_active_set() {
    let (mut catalog, exposure) = setup(&["docs_search"], 0);
    let cleared_plan = exposure.plan.with_active_tools_cleared();
    assert!(cleared_plan.active_tools.is_empty());
    assert_eq!(
        cleared_plan.deferred_servers,
        exposure.plan.deferred_servers
    );
    assert_eq!(
        cleared_plan.deferred_summary,
        exposure.plan.deferred_summary
    );
    let cleared = McpThreadExposure {
        plan: cleared_plan.clone(),
        state: HarnessMcpToolStateWrite {
            active_tools: json!([]),
            ..exposure.state.clone()
        },
        degraded: false,
    };
    catalog.apply_mcp_exposure(&cleared_plan);
    assert!(!catalog.is_mcp_exposed("docs_search"));
    assert_eq!(
        catalog.permission("search_mcp_tools"),
        EvaluatedPermission::Allow
    );

    let calls = [call_output(
        "raw-1",
        "select_mcp_tools",
        json!({"names": ["docs_fetch"]}),
    )];
    let (evs, state) = run_calls(&catalog, Some(&cleared), &calls);
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[1].payload["is_error"], false);
    assert_eq!(result_json(&evs[1])["previous_active"], json!([]));
    assert_eq!(result_json(&evs[1])["active_tools"], json!(["docs_fetch"]));
    let write = state.mcp_tool_state.as_ref().expect("state write");
    assert_eq!(write.active_tools, json!(["docs_fetch"]));
    assert_no_pending_actions(&state);
}
