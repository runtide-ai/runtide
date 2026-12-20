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
mod session_lifecycle;
mod skill_packages;
mod sse_codec;
mod stream_reconnect;
mod tool_results;
mod work_loop;

use std::sync::Arc;

use serde_json::json;
use tokio::sync::watch;

use super::lifecycle::*;
use super::tools::*;
use super::*;
use crate::sandbox::{
    KubernetesWorkVolume, SandboxCapabilities, SandboxEgressMode, SandboxIsolation,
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
    let truncated = normalize_tool_output("abcdef", 3);
    assert!(truncated.ends_with("[output truncated]"));
    assert!(truncated.starts_with("abc"));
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
        ("sevt_delegate", "delegate_to_agent"),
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

#[test]
fn slot_worker_ids_preserve_single_worker_identity_and_differentiate_slots() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Development;
    config.worker_id = "worker_base".to_owned();
    let worker = Worker {
        config,
        sandbox_factory: Arc::new(LocalSandboxFactory::default()),
        claim_generations: Arc::new(AtomicU64::new(0)),
    };
    assert_eq!(worker.slot_worker_id(0, 1), "worker_base");
    let ids: std::collections::HashSet<String> =
        (0..4).map(|slot| worker.slot_worker_id(slot, 4)).collect();
    assert_eq!(ids.len(), 4);
    for slot in 0..4 {
        assert!(ids.contains(&format!("worker_base-{slot}")));
    }
}

#[tokio::test]
async fn heartbeat_stops_work_when_lease_is_not_extended() {
    let server = MockServer::start(vec![route(
        "POST",
        "*/work/work_1/heartbeat",
        vec![Reply::json(
            200,
            json!({"state": "active", "ttl_seconds": 30, "lease_extended": false}),
        )],
    )])
    .await;
    let worker = raw_worker(|config| config.heartbeat_interval_seconds = 0);
    let client = WorkerClient::new(&server.base_url).expect("client");
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let state = Arc::new(std::sync::Mutex::new(None));
    let handle = worker.spawn_heartbeat(
        client,
        harness::work_item(),
        stop_tx,
        state,
        tokio::time::Instant::now() + Duration::from_secs(30),
    );
    tokio::time::timeout(Duration::from_secs(2), stop_rx.changed())
        .await
        .expect("lease loss notifies stop")
        .expect("watch changed");
    assert!(*stop_rx.borrow());
    handle.await.expect("heartbeat task");
}

#[tokio::test]
async fn slow_heartbeat_times_out_before_lease_expiry() {
    let server = MockServer::start(vec![route(
        "POST",
        "*/work/work_1/heartbeat",
        vec![Reply::Hang],
    )])
    .await;
    let worker = raw_worker(|config| config.heartbeat_interval_seconds = 0);
    let client = WorkerClient::new(&server.base_url).expect("client");
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let state = Arc::new(std::sync::Mutex::new(None));
    let handle = worker.spawn_heartbeat(
        client,
        harness::work_item(),
        stop_tx,
        state,
        tokio::time::Instant::now() + Duration::from_millis(50),
    );
    tokio::time::timeout(Duration::from_secs(2), stop_rx.changed())
        .await
        .expect("heartbeat timeout notifies stop")
        .expect("watch changed");
    assert!(*stop_rx.borrow());
    handle.abort();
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

use crate::client::WorkerClient;
use crate::client::tests::mock_server::{MockServer, Reply, route};
use harness::{raw_worker, temp_work_root};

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
