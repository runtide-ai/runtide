// SPDX-License-Identifier: Apache-2.0

//! Tests for the reference worker.
//!
//! Protocol, lease, hydration, and claim-loop contracts live in the submodules below; this module
//! keeps the pure state-machine, decoder, and sandbox-admission units.

mod admission;
mod fakes;
mod harness;
mod hydration;
mod lease;
mod reaper;
mod runtime;
mod runtime_control;
mod session_lifecycle;
mod skill_packages;
mod sse_codec;
mod stream_reconnect;
mod tool_results;
mod work_loop;
mod work_sweep;

use std::sync::Arc;

use serde_json::json;
use tokio::sync::watch;

use super::attachment::lease::next_heartbeat_delay;
use super::tools::*;
use super::*;
use crate::sandbox::{
    KubernetesWorkVolume, SandboxCapabilities, SandboxEgressMode, SandboxIsolation, ToolExecution,
};
use fakes::*;

#[test]
fn tool_state_waits_for_confirmation_and_tracks_results() {
    let mut state = SessionToolState::default();
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_ask",
        "name": "bash",
        "input": {"command": "echo hi"},
        "evaluated_permission": "ask"
    }));
    assert!(state.next_eligible().is_none());
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_allow",
        "name": "read",
        "input": {"file_path": "a"},
        "evaluated_permission": "allow"
    }));
    // Earlier unconfirmed ask blocks later calls in event order.
    assert!(state.next_eligible().is_none());
    state.apply(&json!({
        "type": "user.tool_confirmation",
        "tool_use_id": "sevt_ask",
        "result": "allow"
    }));
    let call = state.next_eligible().expect("ask eligible");
    assert_eq!(call.id, "sevt_ask");
    state.started.insert(call.id.clone());
    assert_eq!(state.next_eligible().expect("next").id, "sevt_allow");
    state.apply(&json!({"type": "agent.tool_result", "tool_use_id": "sevt_allow"}));
    state.settled.insert("sevt_ask".to_owned());
    assert!(state.next_eligible().is_none());
}

#[test]
fn tool_output_normalization_handles_empty_and_oversized() {
    assert_eq!(normalize_tool_output("", 1024), "(no output)");
    assert_eq!(normalize_tool_output("ok", 1024), "ok");
    let tiny = normalize_tool_output("abcdef", 3);
    assert_eq!(tiny, "abc");
    let truncated = normalize_tool_output(&"x".repeat(64), 40);
    assert!(truncated.ends_with("\n[output truncated]"));
    assert!(truncated.len() <= 40, "{}", truncated.len());
}

#[test]
fn unknown_permission_fails_closed() {
    let mut state = SessionToolState::default();
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_unknown",
        "name": "bash",
        "input": {"command": "echo hi"},
        "evaluated_permission": "deny"
    }));
    assert!(state.next_eligible().is_none());
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_missing",
        "name": "bash",
        "input": {"command": "echo hi"}
    }));
    assert!(state.next_eligible().is_none());
}

#[test]
fn web_tools_and_delegation_are_ignored_by_worker_tool_dispatch() {
    let mut state = SessionToolState::default();
    for (id, name) in [
        ("sevt_fetch", "web_fetch"),
        ("sevt_search", "web_search"),
        ("sevt_list", "list_agents"),
        ("sevt_send", "send_to_agent"),
        ("sevt_inline", "spawn_inline_agent"),
    ] {
        state.apply(&json!({
            "type": "agent.tool_use",
            "id": id,
            "name": name,
            "input": {"url": "https://example.com"},
            "evaluated_permission": "allow"
        }));
    }
    assert!(state.next_eligible().is_none());
    assert!(state.calls.is_empty());
    assert!(state.order.is_empty());
}

#[test]
fn child_ask_does_not_head_of_line_block_other_threads() {
    let mut state = SessionToolState::default();
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_child_a_ask",
        "name": "bash",
        "input": {"command": "echo a1"},
        "evaluated_permission": "ask",
        "session_thread_id": "sthr_child_a"
    }));
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_child_a_next",
        "name": "bash",
        "input": {"command": "echo a2"},
        "evaluated_permission": "allow",
        "session_thread_id": "sthr_child_a"
    }));
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_child_b_allow",
        "name": "bash",
        "input": {"command": "echo b1"},
        "evaluated_permission": "allow",
        "session_thread_id": "sthr_child_b"
    }));
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_primary_allow",
        "name": "read",
        "input": {"file_path": "x"},
        "evaluated_permission": "allow"
    }));

    // Child B and primary proceed immediately while Child A waits on confirmation.
    let first = state.next_eligible().expect("child B eligible");
    assert_eq!(first.id, "sevt_child_b_allow");
    assert_eq!(first.session_thread_id.as_deref(), Some("sthr_child_b"));
    state.started.insert(first.id);

    let second = state.next_eligible().expect("primary eligible");
    assert_eq!(second.id, "sevt_primary_allow");
    assert_eq!(second.session_thread_id, None);
    state.started.insert(second.id);

    // Child A's second call still respects per-thread ordering behind its own unconfirmed ask.
    assert!(state.next_eligible().is_none());

    // Confirming Child A unblocks Child A's ask call, then its follow-up call.
    state.apply(&json!({
        "type": "user.tool_confirmation",
        "tool_use_id": "sevt_child_a_ask",
        "result": "allow",
        "session_thread_id": "sthr_child_a"
    }));
    let third = state.next_eligible().expect("child A ask unblocked");
    assert_eq!(third.id, "sevt_child_a_ask");
    assert_eq!(third.session_thread_id.as_deref(), Some("sthr_child_a"));
    state.started.insert(third.id);

    let fourth = state.next_eligible().expect("child A next unblocked");
    assert_eq!(fourth.id, "sevt_child_a_next");
    assert_eq!(fourth.session_thread_id.as_deref(), Some("sthr_child_a"));
}

#[test]
fn suppress_unsettled_skips_replayed_calls_and_allows_later_live_calls() {
    let mut state = SessionToolState::default();
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_old",
        "name": "bash",
        "input": {"command": "echo old"},
        "evaluated_permission": "allow"
    }));
    state.suppress_unsettled();
    assert!(state.next_eligible().is_none());
    state.apply(&json!({"type": "user.tool_result", "tool_use_id": "sevt_old"}));
    assert!(state.next_eligible().is_none());
    state.apply(&json!({
        "type": "agent.tool_use",
        "id": "sevt_live",
        "name": "bash",
        "input": {"command": "echo live"},
        "evaluated_permission": "allow"
    }));
    let call = state.next_eligible().expect("live call is eligible");
    assert_eq!(call.id, "sevt_live");
}

#[test]
fn stopped_memory_sync_failure_keeps_the_real_tool_execution_result() {
    let executed = ToolExecution::ok("real output");
    let kept = preserve_execution_after_stop(
        executed.clone(),
        Err("memory sync cancelled".to_owned()),
        true,
    );
    assert_eq!(kept.content, "real output");
    assert!(!kept.is_error);
    let rewritten = preserve_execution_after_stop(executed, Err("conflict".to_owned()), false);
    assert!(rewritten.is_error);
    assert_eq!(
        rewritten.content,
        "real output\nMemory sync failed: conflict"
    );
}

#[test]
fn deterministic_tool_result_event_id_is_stable() {
    let first = tool_result_event_id("sevt_tool");
    let second = tool_result_event_id("sevt_tool");
    assert_eq!(first, second);
    assert!(first.starts_with("sevt_"));
    assert_eq!(first.len(), 37);
}

#[test]
fn heartbeat_delay_respects_server_ttl_and_latency_budget() {
    assert_eq!(
        next_heartbeat_delay(Duration::from_secs(10), Duration::from_secs(30)),
        Duration::from_secs(10)
    );
    assert_eq!(
        next_heartbeat_delay(Duration::from_secs(10), Duration::from_secs(1)),
        Duration::from_millis(500)
    );
    assert_eq!(
        next_heartbeat_delay(Duration::from_secs(10), Duration::from_millis(100)),
        Duration::from_millis(50)
    );
}

#[tokio::test]
async fn execute_tool_cancellable_returns_none_when_stop_fires() {
    let started = Arc::new(tokio::sync::Notify::new());
    let sandbox = HangingSandbox {
        started: started.clone(),
    };
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        execute_tool_cancellable(
            &sandbox,
            "read",
            &json!({"file_path": "slow"}),
            &mut stop_rx,
        )
        .await
    });
    started.notified().await;
    stop_tx.send(true).expect("stop");
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(result.is_none());
}

#[tokio::test]
async fn worker_new_selects_container_factory_in_production() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = SandboxProvider::Container;
    config.sandbox_container_image = Some("alpine:3.20".to_owned());
    config.sandbox_container_runtime = "podman".to_owned();
    config.sandbox_container_cpus = 1.5;
    config.sandbox_container_memory_mb = 256;
    config.sandbox_container_pids_limit = 128;
    config.sandbox_container_egress = SandboxEgressMode::None;
    config.work_root = temp_work_root("container");
    let worker = Worker::new(config).expect("container worker");
    let sandbox = worker
        .create_sandbox(worker.config.work_root.join("sandbox"))
        .await
        .expect("container sandbox admitted in production");
    let caps = sandbox.capabilities();
    assert_eq!(caps, SandboxCapabilities::container());
    assert_eq!(caps.isolation, SandboxIsolation::Container);
    assert!(caps.is_production_ready());
    sandbox.cleanup().await.expect("cleanup");
}

#[test]
fn worker_new_requires_container_image_and_rejects_bad_runtime() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = SandboxProvider::Container;
    let error = Worker::new(config).expect_err("missing image rejected");
    assert!(
        error.to_string().contains("MA_SANDBOX_CONTAINER_IMAGE"),
        "{error}"
    );

    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = SandboxProvider::Container;
    config.sandbox_container_image = Some("alpine:3.20".to_owned());
    config.sandbox_container_runtime = "nerdctl".to_owned();
    let error = Worker::new(config).expect_err("bad runtime rejected");
    assert!(
        error.to_string().contains("MA_SANDBOX_CONTAINER_RUNTIME"),
        "{error}"
    );
}

use harness::temp_work_root;

#[tokio::test]
async fn worker_new_selects_kubernetes_factory_in_production() {
    let work_root = temp_work_root("kubernetes");
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = SandboxProvider::Kubernetes;
    config.sandbox_kubernetes_image = Some("alpine:3.20".to_owned());
    config.sandbox_kubernetes_namespace = "runtide-sandboxes".to_owned();
    config.sandbox_kubernetes_work_volume = Some(KubernetesWorkVolume::HostPath {
        path: work_root.to_string_lossy().into_owned(),
    });
    config.sandbox_kubernetes_node_name = Some("node-1".to_owned());
    config.sandbox_kubernetes_quota_enforcement_acknowledged = true;
    config.work_root = work_root.clone();
    let worker = Worker::new(config).expect("kubernetes worker");
    let sandbox = worker
        .create_sandbox(work_root.join("sandbox"))
        .await
        .expect("kubernetes sandbox admitted in production");
    let caps = sandbox.capabilities();
    assert_eq!(caps, SandboxCapabilities::container());
    assert_eq!(caps.isolation, SandboxIsolation::Container);
    assert!(caps.is_production_ready());
    sandbox.cleanup().await.expect("cleanup");
    assert!(!work_root.join("sandbox").exists());
    let _ = std::fs::remove_dir_all(&work_root);
}

#[test]
fn worker_new_rejects_incomplete_kubernetes_settings() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = SandboxProvider::Kubernetes;
    let error = Worker::new(config).expect_err("missing kubernetes image rejected");
    assert!(
        error.to_string().contains("MA_SANDBOX_KUBERNETES_IMAGE"),
        "{error}"
    );
}
