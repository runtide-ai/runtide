// SPDX-License-Identifier: Apache-2.0

//! Offline public-contract conformance for the Kubernetes Pod sandbox provider (ADR 0043).
//!
//! All tests drive the public `Sandbox`/`SandboxFactory` surface with the fake Pod runtime or a
//! local HTTP/WebSocket API double; no cluster, network, credentials, or fixed sleeps are used.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    clippy::disallowed_methods
)]

#[path = "kubernetes/api.rs"]
mod api;
#[path = "kubernetes/manual_gate.rs"]
mod manual_gate;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ma_worker::LocalSandboxOptions;
use ma_worker::Sandbox;
use ma_worker::sandbox::{
    KubernetesPodSandbox, KubernetesPodSandboxFactory, KubernetesPodSandboxOptions,
    KubernetesWorkVolume, SandboxCapabilities, SandboxFactory, SandboxIsolation, SessionClaim,
    SessionLifecyclePolicy,
};
use serde_json::json;
use tokio::sync::watch;

use super::fake_pod_runtime_support::FakePodRuntime;
use super::wait;

fn fresh_base(label: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "runtide-kubernetes-conformance-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&base).expect("base dir");
    base
}

fn sandbox_options(base: &Path, runtime: &FakePodRuntime) -> KubernetesPodSandboxOptions {
    let mut options = KubernetesPodSandboxOptions::new(
        "alpine:3.20",
        base.to_path_buf(),
        LocalSandboxOptions::default(),
    );
    options.namespace = "runtide-sandboxes".to_owned();
    options.work_volume = KubernetesWorkVolume::HostPath {
        path: base.to_string_lossy().into_owned(),
    };
    options.node_name = Some("worker-node-1".to_owned());
    options.cpus = 0.5;
    options.memory_mb = 256;
    options.disk_mb = 1024;
    options.quota_enforcement_acknowledged = true;
    options.runtime = Some(Arc::new(runtime.clone()));
    options
}

fn claim(work_id: &str, generation: u64) -> SessionClaim {
    SessionClaim {
        worker_id: "worker-1".to_owned(),
        session_id: "session-1".to_owned(),
        work_id: work_id.to_owned(),
        claim_generation: generation,
    }
}

#[tokio::test]
async fn kubernetes_sandbox_satisfies_public_sandbox_contract() {
    let base = fresh_base("contract");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = KubernetesPodSandbox::create(root.clone(), sandbox_options(&base, &runtime))
        .await
        .expect("create sandbox");
    super::assert_round_trip_and_confinement(&sandbox).await;
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists(), "cleanup must remove the owned root");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_sandbox_capability_reporting_conformance() {
    let base = fresh_base("caps");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let options = sandbox_options(&base, &runtime);
    let sandbox = KubernetesPodSandbox::create(root.clone(), options)
        .await
        .expect("create");
    let caps = sandbox.capabilities();
    assert_eq!(caps, SandboxCapabilities::container());
    assert_eq!(caps.isolation, SandboxIsolation::Container);
    assert!(caps.read_only_mounts);
    assert!(caps.resource_limits);
    assert!(caps.egress_control);
    assert!(caps.process_tree_cleanup);
    assert!(caps.is_production_ready());
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists());
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_sandbox_satisfies_confinement_conformance() {
    let base = fresh_base("confinement");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = KubernetesPodSandbox::create(root.clone(), sandbox_options(&base, &runtime))
        .await
        .expect("create sandbox");
    super::assert_symlink_escape_rejected(&sandbox).await;
    assert!(!root.exists());
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_sandbox_bash_uses_pod_hardening_and_read_only_mounts() {
    let base = fresh_base("bash");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = KubernetesPodSandbox::create(root.clone(), sandbox_options(&base, &runtime))
        .await
        .expect("create");
    let host_uid = std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(&root).expect("meta"));
    let host_gid = std::os::unix::fs::MetadataExt::gid(&std::fs::metadata(&root).expect("meta"));
    sandbox
        .write_file("mnt/memory/ro/note.txt", b"sealed\n")
        .await
        .expect("write");
    sandbox
        .register_read_only_root("/workspace/mnt/memory/ro")
        .await
        .expect("register read-only");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "touch ran && printf ok && printf ' %s' /workspace/native"}),
            &mut stop,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(result.content, "ok /workspace/native");
    assert!(root.join("ran").exists());
    let specs = runtime.specs();
    assert_eq!(specs.len(), 1, "one persistent Pod created");
    let spec = &specs[0];
    assert_eq!(spec.image, "alpine:3.20");
    assert_eq!(
        spec.labels.get("runtide.managed").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        spec.labels.get("runtide.worker_id").map(String::as_str),
        Some("standalone")
    );
    assert_eq!(
        spec.labels
            .get("runtide.claim_generation")
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(spec.node_name.as_deref(), Some("worker-node-1"));
    assert_eq!(
        spec.work_volume,
        KubernetesWorkVolume::HostPath {
            path: base.to_string_lossy().into_owned(),
        }
    );
    assert_eq!(spec.work_sub_path, "root");
    assert_eq!(spec.workdir, "/workspace");
    assert_eq!(spec.run_as_user, host_uid);
    assert_eq!(spec.run_as_group, host_gid);
    assert_eq!(spec.cpus, 0.5);
    assert_eq!(spec.memory_mb, 256);
    assert_eq!(spec.disk_mb, 1024);
    assert_eq!(spec.read_only_mounts.len(), 1);
    assert_eq!(
        spec.read_only_mounts[0].mount_path,
        "/workspace/mnt/memory/ro"
    );
    assert!(
        !spec
            .read_only_mounts
            .iter()
            .any(|mount| mount.mount_path.contains("/workspace/workspace"))
    );
    assert!(
        spec.read_only_mounts[0]
            .sub_path
            .starts_with(".ma-worker-ro-")
    );
    let env: std::collections::BTreeMap<_, _> = spec.env.iter().cloned().collect();
    assert_eq!(env.get("HOME").map(String::as_str), Some("/workspace"));
    assert_eq!(env.get("TERM").map(String::as_str), Some("dumb"));
    assert!(!env.contains_key("MA_WORKER_ENVIRONMENT_KEY"));
    assert!(!env.contains_key("AWS_SECRET_ACCESS_KEY"));
    let denied = sandbox
        .execute(
            "write",
            &json!({"file_path": "mnt/memory/ro/note.txt", "content": "changed"}),
            &mut stop,
        )
        .await;
    assert!(denied.is_error);
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists());
    assert!(runtime.pod_names().is_empty());
    assert_eq!(runtime.remove_count(), 1);
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_failed_read_only_mount_replacement_preserves_live_shell() {
    let base = fresh_base("ro-rollback");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = KubernetesPodSandbox::create(root.clone(), sandbox_options(&base, &runtime))
        .await
        .expect("create");
    sandbox
        .write_file("mnt/memory/ro/note.txt", b"sealed\n")
        .await
        .expect("write");
    let (_stop_tx, mut stop) = watch::channel(false);
    let before = sandbox
        .execute(
            "bash",
            &json!({"command": "cd mnt && export KEEP=state && printf '%s' \"$PWD\""}),
            &mut stop,
        )
        .await;
    assert!(!before.is_error, "{}", before.content);
    runtime.fail_next_remove();
    let result = sandbox.register_read_only_root("mnt/memory/ro").await;
    assert!(
        result.is_err(),
        "remove failure must abort mount replacement"
    );
    let after = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$KEEP\" \"$PWD\""}),
            &mut stop,
        )
        .await;
    assert!(!after.is_error, "{}", after.content);
    assert_eq!(after.content, format!("state|{}", before.content));
    assert_eq!(runtime.create_count(), 1);
    assert_eq!(runtime.pod_names().len(), 1);
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.pod_names().is_empty());
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_sandbox_timeout_and_cancel_keep_pod_and_stop_processes() {
    let base = fresh_base("cancel");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = Arc::new(
        KubernetesPodSandbox::create(root.clone(), sandbox_options(&base, &runtime))
            .await
            .expect("create"),
    );
    let (_stop_tx, mut stop) = watch::channel(false);
    let timed_out = sandbox
        .execute(
            "bash",
            &json!({
                "command": "sleep 30 & echo $! > timeout-child.pid; sleep 30",
                "timeout_ms": 100
            }),
            &mut stop,
        )
        .await;
    assert!(timed_out.is_error);
    assert!(
        timed_out.content.contains("timed out"),
        "{}",
        timed_out.content
    );
    let timeout_pid: i32 = std::fs::read_to_string(root.join("timeout-child.pid"))
        .expect("timeout child pid")
        .trim()
        .parse()
        .expect("parse timeout pid");
    super::assert_process_gone(timeout_pid).await;
    assert_eq!(runtime.pod_names().len(), 1, "healthy Pod kept");
    assert_eq!(runtime.remove_count(), 0, "timeout must not remove the Pod");

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn({
        let sandbox = Arc::clone(&sandbox);
        async move {
            sandbox
                .execute(
                    "bash",
                    &json!({"command": "touch cancel-started && sleep 30", "restart": true}),
                    &mut stop_rx,
                )
                .await
        }
    });
    let started = wait::wait_until(Duration::from_secs(5), || async {
        root.join("cancel-started").exists()
    })
    .await;
    assert!(started, "command did not start");
    stop_tx.send(true).expect("stop");
    let cancelled = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(cancelled.is_error);
    assert!(
        cancelled.content.contains("cancelled"),
        "{}",
        cancelled.content
    );
    assert_eq!(runtime.pod_names().len(), 1, "cancellation keeps the Pod");
    assert_eq!(runtime.remove_count(), 0);
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.pod_names().is_empty());
    assert_eq!(runtime.remove_count(), 1);
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_claim_pod_is_created_once_reused_and_labeled() {
    let base = fresh_base("claim-reuse");
    let runtime = FakePodRuntime::new(base.clone());
    let factory =
        KubernetesPodSandboxFactory::new(sandbox_options(&base, &runtime)).expect("factory");
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work_a", 4))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute(
            "bash",
            &json!({"command": "printf state > marker && printf one"}),
            &mut stop,
        )
        .await;
    assert!(!first.is_error, "{}", first.content);
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "test -f marker && printf two"}),
            &mut stop,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "two");
    assert_eq!(runtime.create_count(), 1, "one persistent Pod created");
    let specs = runtime.specs();
    let labels = &specs[0].labels;
    assert_eq!(
        labels.get("runtide.managed").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        labels.get("runtide.worker_id").map(String::as_str),
        Some("worker-1")
    );
    assert_eq!(
        labels.get("runtide.work_id").map(String::as_str),
        Some("work_a")
    );
    assert_eq!(
        labels.get("runtide.claim_generation").map(String::as_str),
        Some("4")
    );
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.pod_names().is_empty());
    factory.shutdown().await.expect("shutdown");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_startup_reconciliation_removes_only_own_stale_and_fails_closed() {
    let base = fresh_base("orphan");
    let runtime = FakePodRuntime::new(base.clone());
    let own = "ma-worker-own-stale";
    let foreign = "ma-worker-other-worker";
    let malformed = "ma-worker-malformed";
    runtime.seed_pod(
        own,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work_old"),
            ("runtide.claim_generation", "1"),
        ],
        true,
        "root",
    );
    runtime.seed_pod(
        foreign,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-2"),
            ("runtide.work_id", "work_other"),
            ("runtide.claim_generation", "2"),
        ],
        true,
        "root",
    );
    runtime.seed_pod(
        malformed,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
        ],
        true,
        "root",
    );
    let own_policy = "ma-worker-own-orphan-policy";
    let foreign_policy = "ma-worker-other-orphan-policy";
    let malformed_policy = "ma-worker-malformed-policy";
    runtime.seed_policy(
        own_policy,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work_old"),
            ("runtide.claim_generation", "1"),
        ],
    );
    runtime.seed_policy(
        foreign_policy,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-2"),
            ("runtide.work_id", "work_other"),
            ("runtide.claim_generation", "2"),
        ],
    );
    runtime.seed_policy(
        malformed_policy,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
        ],
    );
    runtime.seed_policy(foreign, &[("runtide.managed", "true")]);
    runtime.seed_policy(malformed, &[("runtide.managed", "true")]);
    let factory =
        KubernetesPodSandboxFactory::new(sandbox_options(&base, &runtime)).expect("factory");
    factory
        .reconcile_startup("worker-1")
        .await
        .expect("reconcile");
    assert!(!runtime.pod_names().contains(&own.to_owned()));
    assert!(runtime.pod_names().contains(&foreign.to_owned()));
    assert!(runtime.pod_names().contains(&malformed.to_owned()));
    assert!(!runtime.policy_names().contains(&own_policy.to_owned()));
    assert!(runtime.policy_names().contains(&foreign_policy.to_owned()));
    assert!(
        runtime
            .policy_names()
            .contains(&malformed_policy.to_owned())
    );
    assert!(
        runtime.policy_names().contains(&foreign.to_owned()),
        "policy for surviving foreign Pod must stay"
    );

    runtime.set_available(false);
    let error = factory
        .reconcile_startup("worker-1")
        .await
        .expect_err("unreachable runtime must fail closed");
    assert!(error.to_string().contains("unavailable"), "{error}");
    runtime.set_available(true);
    runtime.fail_next_list();
    let error = factory
        .reconcile_startup("worker-1")
        .await
        .expect_err("list failure must fail closed");
    assert!(error.to_string().contains("failed"), "{error}");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_idle_reclamation_quota_shutdown_and_retry_cleanup() {
    let base = fresh_base("quota");
    let runtime = FakePodRuntime::new(base.clone());
    let lifecycle = SessionLifecyclePolicy {
        max_containers_per_worker: 1,
        idle_timeout: Duration::from_nanos(1),
        ..SessionLifecyclePolicy::default()
    };
    let factory = Arc::new(
        KubernetesPodSandboxFactory::with_lifecycle(sandbox_options(&base, &runtime), lifecycle)
            .expect("factory"),
    );
    let first = factory
        .create_for_claim(base.join("first"), &claim("work_1", 1))
        .await
        .expect("first");
    let second = factory
        .create_for_claim(base.join("second"), &claim("work_2", 2))
        .await
        .expect("second");
    let (_stop_tx, mut stop) = watch::channel(false);
    let ok = first
        .execute("bash", &json!({"command": "printf ok"}), &mut stop)
        .await;
    assert!(!ok.is_error, "{}", ok.content);
    let rejected = second
        .execute("bash", &json!({"command": "printf blocked"}), &mut stop)
        .await;
    assert!(rejected.is_error);
    assert!(rejected.content.contains("quota"), "{}", rejected.content);
    assert_eq!(runtime.create_count(), 1);

    let first_identity = first.instance_identity().expect("Pod identity");
    first
        .write_file(".tmp/.runtide-hydrated", b"ok")
        .await
        .expect("hydration marker");
    assert!(matches!(
        first.verify_binding().await.expect("verify"),
        ma_worker::sandbox::SandboxBindingState::Ready { identity } if identity == first_identity
    ));
    let pod_name = runtime.pod_names()[0].clone();
    runtime.replace_pod_identity(&pod_name);
    assert!(matches!(
        first.verify_binding().await.expect("verify replaced"),
        ma_worker::sandbox::SandboxBindingState::Replaced { expected, .. } if expected == first_identity
    ));
    let reports = factory.reap_idle().await.expect("reap idle");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].work_id, "work_1");
    assert_eq!(reports[0].claim_generation, 1);
    assert_eq!(reports[0].session_id, "session-1");
    assert_eq!(reports[0].instance_identity, first_identity);
    assert!(runtime.pod_names().is_empty(), "idle Pod reclaimed");

    let allowed = second
        .execute("bash", &json!({"command": "printf allowed"}), &mut stop)
        .await;
    assert!(!allowed.is_error, "{}", allowed.content);
    assert_eq!(runtime.create_count(), 2);

    runtime.fail_next_remove();
    let cleanup_error = first.cleanup().await.expect_err("first cleanup fails once");
    assert!(
        cleanup_error.to_string().contains("remove failure"),
        "{cleanup_error}"
    );
    first.cleanup().await.expect("retry cleanup succeeds");
    second.cleanup().await.expect("second cleanup");
    assert!(runtime.pod_names().is_empty());

    let third = factory
        .create_for_claim(base.join("third"), &claim("work_3", 3))
        .await
        .expect("third");
    let result = third
        .execute("bash", &json!({"command": "printf live"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(runtime.pod_names().len(), 1);
    factory.shutdown().await.expect("shutdown");
    assert!(runtime.pod_names().is_empty());
    factory.shutdown().await.expect("shutdown is idempotent");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_admission_and_create_fail_closed_without_pod_leak() {
    let base = fresh_base("fail-closed");
    let runtime = FakePodRuntime::new(base.clone());
    let factory =
        KubernetesPodSandboxFactory::new(sandbox_options(&base, &runtime)).expect("factory");
    runtime.set_available(false);
    let sandbox = factory
        .create_for_claim(base.join("down"), &claim("work_down", 1))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let unavailable = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(unavailable.is_error);
    assert!(
        unavailable.content.contains("unavailable"),
        "{}",
        unavailable.content
    );
    runtime.set_available(true);
    runtime.fail_next_create();
    let failed = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(failed.is_error);
    assert!(
        failed.content.contains("create failed"),
        "{}",
        failed.content
    );
    assert!(
        runtime.pod_names().is_empty(),
        "failed create leaves no Pod"
    );
    let recovered = sandbox
        .execute("bash", &json!({"command": "printf recovered"}), &mut stop)
        .await;
    assert!(!recovered.is_error, "{}", recovered.content);
    assert_eq!(recovered.content, "recovered");
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn kubernetes_pvc_work_volume_allows_unpinned_node() {
    let base = fresh_base("pvc");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let mut options = sandbox_options(&base, &runtime);
    options.work_volume = KubernetesWorkVolume::PersistentVolumeClaim {
        claim_name: "runtide-work".to_owned(),
    };
    options.node_name = None;
    let sandbox = KubernetesPodSandbox::create(root.clone(), options)
        .await
        .expect("create");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf pvc"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(result.content, "pvc");
    let specs = runtime.specs();
    assert_eq!(
        specs[0].work_volume,
        KubernetesWorkVolume::PersistentVolumeClaim {
            claim_name: "runtide-work".to_owned(),
        }
    );
    assert!(specs[0].node_name.is_none());
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_active_execution_survives_idle_reap_while_idle_pod_is_reaped() {
    let base = fresh_base("active-reap");
    let runtime = FakePodRuntime::new(base.clone());
    let lifecycle = SessionLifecyclePolicy {
        idle_timeout: Duration::from_nanos(1),
        ..SessionLifecyclePolicy::default()
    };
    let factory = Arc::new(
        KubernetesPodSandboxFactory::with_lifecycle(sandbox_options(&base, &runtime), lifecycle)
            .expect("factory"),
    );
    let active = factory
        .create_for_claim(base.join("active"), &claim("work-active", 1))
        .await
        .expect("active sandbox");
    let idle = factory
        .create_for_claim(base.join("idle"), &claim("work-idle", 1))
        .await
        .expect("idle sandbox");
    let (_idle_stop_tx, mut idle_stop) = watch::channel(false);
    let idle_result = idle
        .execute("bash", &json!({"command": "printf idle"}), &mut idle_stop)
        .await;
    assert!(!idle_result.is_error, "{}", idle_result.content);

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn({
        let active = Arc::clone(&active);
        async move {
            active
                .execute(
                    "bash",
                    &json!({"command": "sleep 30 & echo $! > active-child.pid; sleep 30"}),
                    &mut stop_rx,
                )
                .await
        }
    });
    let started = wait::wait_until(Duration::from_secs(5), || async {
        active.workdir().join("active-child.pid").exists()
    })
    .await;
    assert!(started, "active command did not start");
    assert_eq!(runtime.pod_names().len(), 2);

    let reports = factory.reap_idle().await.expect("reap idle");
    assert_eq!(reports.len(), 1, "only the idle Pod is reaped");
    assert_eq!(reports[0].work_id, "work-idle");
    assert_eq!(runtime.pod_names().len(), 1, "active Pod kept");

    stop_tx.send(true).expect("stop active");
    let cancelled = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(cancelled.is_error);
    let reports = factory.reap_idle().await.expect("reap after release");
    assert_eq!(reports.len(), 1, "released execution no longer guards Pod");
    assert_eq!(reports[0].work_id, "work-active");
    assert!(runtime.pod_names().is_empty());
    active.cleanup().await.expect("active cleanup");
    idle.cleanup().await.expect("idle cleanup");
    let _ = std::fs::remove_dir_all(base);
}

#[test]
fn kubernetes_work_volume_parsing_and_option_validation_fail_closed() {
    assert_eq!(
        KubernetesWorkVolume::parse("pvc:runtide-work").expect("pvc"),
        KubernetesWorkVolume::PersistentVolumeClaim {
            claim_name: "runtide-work".to_owned(),
        }
    );
    assert_eq!(
        KubernetesWorkVolume::parse("hostPath:/var/lib/runtide/work").expect("hostPath"),
        KubernetesWorkVolume::HostPath {
            path: "/var/lib/runtide/work".to_owned(),
        }
    );
    for invalid in [
        "",
        "nope",
        "pvc:",
        "pvc:Bad_Name",
        "hostPath:relative",
        "hostPath:/a:b",
    ] {
        assert!(
            KubernetesWorkVolume::parse(invalid).is_err(),
            "volume {invalid:?} must be rejected"
        );
    }
    let work_root = PathBuf::from("/var/lib/runtide/work");
    let mut options =
        KubernetesPodSandboxOptions::new("alpine:3.20", work_root, LocalSandboxOptions::default());
    assert!(options.validate().is_err(), "defaults fail closed");
    options.namespace = "runtide-sandboxes".to_owned();
    options.work_volume = KubernetesWorkVolume::HostPath {
        path: "/var/lib/runtide/work".to_owned(),
    };
    options.node_name = Some("worker-node-1".to_owned());
    options.quota_enforcement_acknowledged = true;
    options.validate().expect("valid hostPath options");
    let mut insecure = options.clone();
    insecure.api_url = "http://kubernetes.default.svc".to_owned();
    assert!(insecure.validate().is_err());
    insecure.allow_insecure_http = true;
    insecure.validate().expect("test-only http allowed");
    let mut missing_node = options.clone();
    missing_node.node_name = None;
    assert!(missing_node.validate().is_err());
    let mut unacknowledged = options;
    unacknowledged.quota_enforcement_acknowledged = false;
    assert!(unacknowledged.validate().is_err());
}
