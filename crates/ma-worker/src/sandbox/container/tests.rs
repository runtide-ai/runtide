// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::watch;

use super::super::contract::{
    LocalSandboxOptions, Sandbox, SandboxError, SandboxFactory, SandboxIsolation,
};
use super::*;
use crate::sandbox::runtime::ContainerRuntimeAvailability;
use crate::sandbox::session::{
    CONTAINER_LABEL_CLAIM_GENERATION, CONTAINER_LABEL_MANAGED, CONTAINER_LABEL_WORK_ID,
    CONTAINER_LABEL_WORKER_ID, SessionClaim, SessionLifecyclePolicy,
};
use backend::{ContainerSpec, ExecSpec};
use spec::{
    MAX_CONTAINER_MEMORY_MB, MAX_CONTAINER_PIDS_LIMIT, build_container_create_args,
    build_container_create_config, combine_stream_text,
};

#[path = "../../../../../tests/support/fake_container_runtime.rs"]
mod fake_runtime;

use fake_runtime::FakeContainerRuntime;

fn options() -> ContainerSandboxOptions {
    ContainerSandboxOptions::new("alpine:3.20", LocalSandboxOptions::default())
}

fn labels() -> SessionContainerLabels {
    SessionContainerLabels::new("worker-1", "work-42", 3).expect("labels")
}

fn fresh_root(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "ma-worker-container-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ))
}

fn fake_options(runtime: &FakeContainerRuntime) -> ContainerSandboxOptions {
    let mut options = options();
    options.runtime = runtime.runtime_path();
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

mod api_mock;
mod api_network_and_errors;
mod cli_and_provision;
#[path = "../kubernetes/tests.rs"]
mod kubernetes_unit_tests;
mod plan_contract;
#[path = "../egress/proxy_process_tests.rs"]
mod proxy_process_tests;

#[test]
fn validates_image_runtime_and_limits() {
    let mut valid = options();
    valid.validate().expect("valid defaults");
    assert_eq!(valid.runtime, "docker");
    assert_eq!(valid.cpus, 1.0);
    assert_eq!(valid.memory_mb, 512);
    assert_eq!(valid.pids_limit, 256);
    assert_eq!(valid.disk_mb, 1024);
    assert_eq!(valid.egress, SandboxEgressMode::None);

    valid.runtime = "podman".to_owned();
    valid.validate().expect("podman");
    valid.runtime = "/usr/local/bin/docker".to_owned();
    valid.validate().expect("absolute docker path");
    valid.runtime = "/opt/fake-runtime/docker".to_owned();
    valid.validate().expect("absolute docker path");

    for bad in [
        "",
        "  ",
        "nerdctl",
        "docker.exe",
        "docker --debug",
        "relative/docker",
        "./docker",
        "docker\n",
    ] {
        let mut invalid = options();
        invalid.runtime = bad.to_owned();
        assert!(invalid.validate().is_err(), "runtime {bad:?} accepted");
    }

    for bad in ["", " ", "alpine 3", "alpine\n3", "-alpine", "--name=host"] {
        let mut invalid = options();
        invalid.image = bad.to_owned();
        assert!(invalid.validate().is_err(), "image {bad:?} accepted");
    }
    for bad in [0.0, -1.0, f64::NAN, f64::INFINITY, 0.001, 2048.0] {
        let mut invalid = options();
        invalid.cpus = bad;
        assert!(invalid.validate().is_err(), "cpus {bad} accepted");
    }
    for bad in [0, 1, 15, MAX_CONTAINER_MEMORY_MB + 1] {
        let mut invalid = options();
        invalid.memory_mb = bad;
        assert!(invalid.validate().is_err(), "memory {bad} accepted");
    }
    for bad in [0, MAX_CONTAINER_PIDS_LIMIT + 1] {
        let mut invalid = options();
        invalid.pids_limit = bad;
        assert!(invalid.validate().is_err(), "pids {bad} accepted");
    }
    for bad in [0, 8, 1_048_577] {
        let mut invalid = options();
        invalid.disk_mb = bad;
        assert!(invalid.validate().is_err(), "disk {bad} accepted");
    }
}

#[test]
fn egress_mode_parses_only_none() {
    assert_eq!(
        SandboxEgressMode::parse("none").expect("none"),
        SandboxEgressMode::None
    );
    assert!(SandboxEgressMode::parse("bridge").is_err());
    assert!(SandboxEgressMode::parse("host").is_err());
    assert_eq!(SandboxEgressMode::None.as_str(), "none");
    assert_eq!(
        "none".parse::<SandboxEgressMode>().expect("from str"),
        SandboxEgressMode::None
    );
}

#[test]
fn reports_container_capabilities() {
    let caps = SandboxCapabilities::container();
    assert_eq!(caps.isolation, SandboxIsolation::Container);
    assert!(caps.read_only_mounts);
    assert!(caps.resource_limits);
    assert!(caps.egress_control);
    assert!(caps.process_tree_cleanup);
    assert!(caps.is_production_ready());
}

#[tokio::test]
async fn cli_backend_creates_reuses_and_execs_the_session_container() {
    let runtime = FakeContainerRuntime::new("cli-reuse");
    let base = fresh_root("cli-reuse");
    std::fs::create_dir_all(&base).expect("base");
    let factory = ContainerSandboxFactory::with_lifecycle(
        fake_options(&runtime),
        SessionLifecyclePolicy::default(),
    )
    .expect("factory");
    let root = base.join("root");
    let sandbox = factory
        .create_for_claim(root.clone(), &claim("work-a", 7))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute(
            "bash",
            &json!({"command": "touch persisted && printf first"}),
            &mut stop,
        )
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(first.content, "first");
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "test -f persisted && printf second"}),
            &mut stop,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "second");
    assert_eq!(runtime.count("create "), 1, "container must be reused");
    assert_eq!(runtime.count("start "), 1);
    assert_eq!(runtime.count("exec "), 2);

    let created = runtime.invocations("create ");
    let line = &created[0];
    for expected in [
        "--init",
        "--network none",
        "--cap-drop ALL",
        "--security-opt no-new-privileges",
        "--read-only",
        "--storage-opt size=1024m",
        "--label runtide.managed=true",
        "--label runtide.worker_id=worker-1",
        "--label runtide.work_id=work-a",
        "--label runtide.claim_generation=7",
    ] {
        assert!(line.contains(expected), "missing {expected}: {line}");
    }
    let names = runtime.container_names();
    assert_eq!(names.len(), 1);
    let stored = runtime.labels(&names[0]).expect("stored labels");
    assert_eq!(
        stored
            .get(CONTAINER_LABEL_CLAIM_GENERATION)
            .and_then(Value::as_str),
        Some("7")
    );
    assert_eq!(
        stored.get(CONTAINER_LABEL_MANAGED).and_then(Value::as_str),
        Some("true")
    );
    assert_eq!(
        stored
            .get(CONTAINER_LABEL_WORKER_ID)
            .and_then(Value::as_str),
        Some("worker-1")
    );
    assert_eq!(
        stored.get(CONTAINER_LABEL_WORK_ID).and_then(Value::as_str),
        Some("work-a")
    );
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.container_names().is_empty());
    assert!(!root.exists());
    factory.shutdown().await.expect("factory shutdown");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn cli_backend_reports_exit_code_and_truncates_output() {
    let runtime = FakeContainerRuntime::new("cli-exit");
    let base = fresh_root("cli-exit");
    std::fs::create_dir_all(&base).expect("base");
    let mut opts = fake_options(&runtime);
    opts.local.max_output_bytes = 64;
    let factory = ContainerSandboxFactory::new(opts);
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-exit", 1))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let failure = sandbox
        .execute(
            "bash",
            &json!({"command": "echo bad >&2; exit 7"}),
            &mut stop,
        )
        .await;
    assert!(failure.is_error);
    assert!(
        failure.content.contains("exit code 7"),
        "{}",
        failure.content
    );
    assert!(failure.content.contains("bad"), "{}", failure.content);
    let large = sandbox
        .execute(
            "bash",
            &json!({"command": "i=0; while [ $i -lt 2000 ]; do printf a; i=$((i+1)); done"}),
            &mut stop,
        )
        .await;
    assert!(!large.is_error, "{}", large.content);
    assert!(large.content.len() < 3000, "{}", large.content.len());
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

async fn assert_process_gone(pid: i32) {
    let gone = crate::sandbox::tests::wait::wait_until(Duration::from_secs(5), || async {
        let alive = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg(format!("kill -0 {pid} 2>/dev/null"))
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        !alive
    })
    .await;
    assert!(gone, "process {pid} is still alive");
}

#[tokio::test]
async fn timeout_and_cancel_kill_process_tree_and_keep_healthy_container() {
    let runtime = FakeContainerRuntime::new("cli-timeout");
    let base = fresh_root("cli-timeout");
    std::fs::create_dir_all(&base).expect("base");
    let mut opts = fake_options(&runtime);
    opts.local.bash_timeout_ms = 10_000;
    let factory = ContainerSandboxFactory::new(opts);
    let sandbox = Arc::new(
        factory
            .create_for_claim(base.join("root"), &claim("work-timeout", 1))
            .await
            .expect("sandbox"),
    );
    let (_stop_tx, mut stop) = watch::channel(false);
    let child_file = sandbox.workdir().join("timeout-child.pid");
    let timed_out = sandbox
        .execute(
            "bash",
            &json!({
                "command": "sleep 30 & echo $! > timeout-child.pid; sleep 30",
                "timeout_ms": 200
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
    let pid: i32 = std::fs::read_to_string(&child_file)
        .expect("child pid")
        .trim()
        .parse()
        .expect("parse pid");
    assert_process_gone(pid).await;
    assert_eq!(
        runtime.container_names().len(),
        1,
        "container must stay alive"
    );
    assert_eq!(runtime.count("create "), 1);
    assert_eq!(
        runtime.count("rm "),
        0,
        "timeouts must not remove the container"
    );

    let after = sandbox
        .execute("bash", &json!({"command": "printf healthy"}), &mut stop)
        .await;
    assert!(!after.is_error, "{}", after.content);
    assert_eq!(after.content, "healthy");
    assert_eq!(
        runtime.count("create "),
        1,
        "healthy container reused after timeout"
    );

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn({
        let sandbox = Arc::clone(&sandbox);
        async move {
            sandbox
                .execute(
                    "bash",
                    &json!({"command": "sleep 30 & echo $! > cancel-child.pid; sleep 30"}),
                    &mut stop_rx,
                )
                .await
        }
    });
    let started = crate::sandbox::tests::wait::wait_until(Duration::from_secs(5), || async {
        sandbox.workdir().join("cancel-child.pid").exists()
    })
    .await;
    assert!(started, "cancellation command did not start");
    stop_tx.send(true).expect("send stop");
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
    let cancel_pid: i32 = std::fs::read_to_string(sandbox.workdir().join("cancel-child.pid"))
        .expect("cancel pid")
        .trim()
        .parse()
        .expect("parse cancel pid");
    assert_process_gone(cancel_pid).await;
    assert_eq!(
        runtime.container_names().len(),
        1,
        "cancellation keeps container"
    );
    assert_eq!(runtime.count("rm "), 0);

    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.container_names().is_empty());
    assert_eq!(runtime.count("rm "), 1);
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn dropped_exec_future_triggers_process_tree_cleanup() {
    let runtime = FakeContainerRuntime::new("cli-drop");
    let base = fresh_root("cli-drop");
    std::fs::create_dir_all(&base).expect("base");
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-drop", 1))
        .await
        .expect("sandbox");
    let workdir = sandbox.workdir().to_path_buf();
    let task = {
        let sandbox = Arc::clone(&sandbox);
        tokio::spawn(async move {
            let mut stop_rx = watch::channel(false).1;
            let input = json!({"command": "sleep 30 & echo $! > drop-child.pid; sleep 30"});
            let future = sandbox.execute("bash", &input, &mut stop_rx);
            let started = async {
                crate::sandbox::tests::wait::wait_until(Duration::from_secs(5), || async {
                    workdir.join("drop-child.pid").exists()
                })
                .await
            };
            let _ = futures_util::future::select(Box::pin(future), Box::pin(started)).await;
        })
    };
    task.await.expect("drop task");
    let pid_text =
        std::fs::read_to_string(sandbox.workdir().join("drop-child.pid")).expect("drop child pid");
    let pid: i32 = pid_text.trim().parse().expect("parse drop pid");
    assert_process_gone(pid).await;
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn read_only_mounts_are_sealed_and_recreate_container_when_added() {
    let runtime = FakeContainerRuntime::new("cli-ro");
    let base = fresh_root("cli-ro");
    std::fs::create_dir_all(&base).expect("base");
    let sandbox = ContainerSandbox::create(base.join("root"), fake_options(&runtime))
        .await
        .expect("sandbox");
    sandbox
        .write_file("mnt/memory/ro/note.txt", b"sealed\n")
        .await
        .expect("write");
    let (_stop_tx, mut stop) = watch::channel(false);
    let before = sandbox
        .execute("bash", &json!({"command": "printf before"}), &mut stop)
        .await;
    assert!(!before.is_error, "{}", before.content);
    assert_eq!(runtime.count("create "), 1);
    sandbox
        .register_read_only_root("mnt/memory/ro")
        .await
        .expect("register ro");
    assert_eq!(
        runtime.count("rm "),
        1,
        "existing container replaced for new mounts"
    );
    let after = sandbox
        .execute(
            "bash",
            &json!({"command": "cat mnt/memory/ro/note.txt"}),
            &mut stop,
        )
        .await;
    assert!(!after.is_error, "{}", after.content);
    assert_eq!(after.content.trim(), "sealed");
    assert_eq!(runtime.count("create "), 2);
    let create_log = runtime.log_contents();
    let (mirror_source, _) = {
        let mounts = sandbox.container_read_only_mounts().expect("mounts");
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].1, "mnt/memory/ro");
        assert!(
            !mounts[0].0.starts_with(sandbox.workdir()),
            "mirror must be outside workdir: {}",
            mounts[0].0.display()
        );
        assert!(mounts[0].0.starts_with(&sandbox.mirror_root));
        mounts[0].clone()
    };
    assert!(
        create_log.contains(&format!(
            "-v {}:/workspace/mnt/memory/ro:ro",
            mirror_source.display()
        )),
        "{create_log}"
    );
    assert!(
        !create_log.contains(&format!(
            "-v {}/mnt/memory/ro:",
            sandbox.workdir().display()
        )),
        "{create_log}"
    );
    let denied = sandbox
        .execute(
            "write",
            &json!({"file_path": "mnt/memory/ro/note.txt", "content": "changed"}),
            &mut stop,
        )
        .await;
    assert!(denied.is_error);
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn cleanup_is_bounded_retried_and_idempotent() {
    let runtime = FakeContainerRuntime::new("cli-cleanup");
    let base = fresh_root("cli-cleanup");
    std::fs::create_dir_all(&base).expect("base");
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    let root = base.join("root");
    let sandbox = factory
        .create_for_claim(root.clone(), &claim("work-clean", 1))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf ok"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    runtime.fail_once("rm");
    let error = sandbox.cleanup().await.expect_err("first removal fails");
    assert!(error.to_string().contains("failed"), "{error}");
    assert_eq!(runtime.container_names().len(), 1);
    sandbox.cleanup().await.expect("retry cleanup succeeds");
    assert!(runtime.container_names().is_empty());
    sandbox.cleanup().await.expect("cleanup is idempotent");
    assert!(!root.exists());
    factory.shutdown().await.expect("shutdown is idempotent");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn startup_reconciles_only_own_stale_containers_and_fails_closed() {
    let runtime = FakeContainerRuntime::new("cli-orphan");
    let factory = ContainerSandboxFactory::with_lifecycle(
        fake_options(&runtime),
        SessionLifecyclePolicy::default(),
    )
    .expect("factory");
    let own_stale = "ma-worker-stale-own";
    let own_foreign = "ma-worker-foreign-worker";
    let malformed = "ma-worker-malformed";
    runtime.seed_container(
        own_stale,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work-old"),
            ("runtide.claim_generation", "1"),
        ],
        "/tmp/own-stale",
    );
    runtime.seed_container(
        own_foreign,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-2"),
            ("runtide.work_id", "work-other"),
            ("runtide.claim_generation", "9"),
        ],
        "/tmp/foreign",
    );
    runtime.seed_container(
        malformed,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
        ],
        "/tmp/malformed",
    );
    factory
        .reconcile_startup("worker-1")
        .await
        .expect("reconcile");
    assert!(!runtime.container_names().contains(&own_stale.to_owned()));
    assert!(runtime.container_names().contains(&own_foreign.to_owned()));
    assert!(runtime.container_names().contains(&malformed.to_owned()));
    let rejected = factory
        .reconcile_startup("worker-1")
        .await
        .map(|_| Arc::new(()));
    assert!(
        rejected.is_ok(),
        "retryable foreign leftovers do not fail startup"
    );

    let unavailable = FakeContainerRuntime::new("cli-orphan-down");
    unavailable.fail_always("ps");
    let down_factory = ContainerSandboxFactory::with_lifecycle(
        fake_options(&unavailable),
        SessionLifecyclePolicy::default(),
    )
    .expect("factory");
    let error = down_factory
        .reconcile_startup("worker-1")
        .await
        .expect_err("unreachable runtime fails closed");
    assert!(
        error.to_string().contains("unavailable") || error.to_string().contains("failed"),
        "{error}"
    );
    assert_eq!(
        unavailable.count("ps "),
        1,
        "must not claim work after failed reconciliation"
    );
    runtime.cleanup();
    unavailable.cleanup();
}

#[tokio::test]
async fn stale_generation_is_removed_not_adopted_by_a_new_claim() {
    let runtime = FakeContainerRuntime::new("cli-stale");
    let base = fresh_root("cli-stale");
    std::fs::create_dir_all(&base).expect("base");
    let root = base.join("root");
    let stale_name = "ma-worker-stale-generation";
    runtime.seed_container(
        stale_name,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work-rotate"),
            ("runtide.claim_generation", "4"),
        ],
        root.to_str().expect("utf8 root"),
    );
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    let sandbox = factory
        .create_for_claim(root.clone(), &claim("work-rotate", 5))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf fresh"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(!runtime.container_names().contains(&stale_name.to_owned()));
    let created = runtime.invocations("create ");
    assert_eq!(
        created.len(),
        1,
        "must create a fresh container, not adopt stale"
    );
    assert!(
        created[0].contains("--label runtide.claim_generation=5"),
        "{}",
        created[0]
    );
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn live_container_matching_active_claim_labels_is_reused_by_identity() {
    let runtime = FakeContainerRuntime::new("cli-adopt");
    let base = fresh_root("cli-adopt");
    std::fs::create_dir_all(&base).expect("base");
    let root = base.join("root");
    let existing = "ma-worker-existing-claim";
    runtime.seed_container(
        existing,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work-adopt"),
            ("runtide.claim_generation", "2"),
        ],
        root.to_str().expect("utf8 root"),
    );
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    let sandbox = factory
        .create_for_claim(root.clone(), &claim("work-adopt", 2))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf adopted"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(result.content, "adopted");
    assert_eq!(
        runtime.count("create "),
        0,
        "matching live container must be reused"
    );
    assert_eq!(runtime.count("exec "), 1);
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.container_names().is_empty());
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn idle_reclamation_removes_container_and_next_call_recreates() {
    let runtime = FakeContainerRuntime::new("cli-idle");
    let base = fresh_root("cli-idle");
    std::fs::create_dir_all(&base).expect("base");
    let lifecycle = SessionLifecyclePolicy {
        idle_timeout: Duration::from_nanos(1),
        ..SessionLifecyclePolicy::default()
    };
    let factory = ContainerSandboxFactory::with_lifecycle(fake_options(&runtime), lifecycle)
        .expect("factory");
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-idle", 1))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute("bash", &json!({"command": "printf one"}), &mut stop)
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(runtime.container_names().len(), 1);
    factory.reap_idle().await.expect("reap idle");
    assert!(
        runtime.container_names().is_empty(),
        "idle container reclaimed"
    );
    let second = sandbox
        .execute("bash", &json!({"command": "printf two"}), &mut stop)
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(runtime.count("create "), 2);
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn per_worker_container_quota_rejects_admission_fail_closed() {
    let runtime = FakeContainerRuntime::new("cli-quota");
    let base = fresh_root("cli-quota");
    std::fs::create_dir_all(&base).expect("base");
    let lifecycle = SessionLifecyclePolicy {
        max_containers_per_worker: 1,
        ..SessionLifecyclePolicy::default()
    };
    let factory = ContainerSandboxFactory::with_lifecycle(fake_options(&runtime), lifecycle)
        .expect("factory");
    let first = factory
        .create_for_claim(base.join("first"), &claim("work-1", 1))
        .await
        .expect("first sandbox");
    let second = factory
        .create_for_claim(base.join("second"), &claim("work-2", 1))
        .await
        .expect("second sandbox");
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
    assert_eq!(runtime.count("create "), 1);
    first.cleanup().await.expect("cleanup first");
    let allowed = second
        .execute("bash", &json!({"command": "printf allowed"}), &mut stop)
        .await;
    assert!(!allowed.is_error, "{}", allowed.content);
    assert_eq!(runtime.count("create "), 2);
    second.cleanup().await.expect("cleanup second");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn concurrent_slot_containers_and_shutdown_cleanup_are_isolated() {
    let runtime = FakeContainerRuntime::new("cli-concurrent");
    let base = fresh_root("cli-concurrent");
    std::fs::create_dir_all(&base).expect("base");
    let factory = Arc::new(
        ContainerSandboxFactory::with_lifecycle(
            fake_options(&runtime),
            SessionLifecyclePolicy::default(),
        )
        .expect("factory"),
    );
    let mut sandboxes = Vec::new();
    for index in 0..3 {
        let sandbox = factory
            .create_for_claim(
                base.join(format!("root-{index}")),
                &claim(&format!("work-{index}"), index as u64 + 1),
            )
            .await
            .expect("sandbox");
        let (_stop_tx, mut stop) = watch::channel(false);
        let result = sandbox
            .execute(
                "bash",
                &json!({"command": format!("printf c{index}")}),
                &mut stop,
            )
            .await;
        assert!(!result.is_error, "{}", result.content);
        sandboxes.push(sandbox);
    }
    assert_eq!(runtime.container_names().len(), 3);
    let mut tasks = tokio::task::JoinSet::new();
    for sandbox in sandboxes {
        tasks.spawn(async move { sandbox.cleanup().await });
    }
    while let Some(joined) = tasks.join_next().await {
        joined.expect("join").expect("concurrent cleanup");
    }
    assert!(runtime.container_names().is_empty());

    let live = factory
        .create_for_claim(base.join("shutdown-root"), &claim("work-shutdown", 9))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = live
        .execute("bash", &json!({"command": "printf live"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(runtime.container_names().len(), 1);
    factory.shutdown().await.expect("shutdown");
    assert!(runtime.container_names().is_empty());
    factory.shutdown().await.expect("drop-in abandoned cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn unavailable_runtime_fails_closed_without_local_fallback() {
    let runtime = FakeContainerRuntime::new("cli-down");
    runtime.fail_always("ps");
    let base = fresh_root("cli-down");
    std::fs::create_dir_all(&base).expect("base");
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-down", 1))
        .await
        .expect("sandbox object");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "printf should-not-run"}),
            &mut stop,
        )
        .await;
    assert!(result.is_error);
    assert!(
        !result.content.contains("should-not-run"),
        "{}",
        result.content
    );
    assert_eq!(runtime.count("create "), 0);
    assert_eq!(runtime.count("exec "), 0);
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn cli_backend_maps_probe_and_remove_edge_cases() {
    let runtime = FakeContainerRuntime::new("cli-probe");
    let options = fake_options(&runtime);
    let backend = cli::CliBackend::new(options);
    assert_eq!(
        backend::ContainerRuntime::probe(&backend).await,
        ContainerRuntimeAvailability::Available
    );
    runtime.fail_always("ps");
    assert!(
        !backend::ContainerRuntime::probe(&backend)
            .await
            .is_available()
    );
    assert_eq!(runtime.count("ps "), 2);

    let removed = cli::CliBackend::new(fake_options(&FakeContainerRuntime::new("cli-missing")));
    let _ = removed;
    runtime.cleanup();
}

#[tokio::test]
async fn manager_retries_failed_stale_removal_without_adopting() {
    let runtime = FakeContainerRuntime::new("cli-retry-remove");
    runtime.seed_container(
        "ma-worker-stale-retry",
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "w"),
            ("runtide.work_id", "work"),
            ("runtide.claim_generation", "1"),
        ],
        "/tmp/stale",
    );
    runtime.fail_once("rm");
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    factory.reconcile_startup("w").await.expect("reconcile");
    assert!(
        runtime.container_names().is_empty(),
        "retry removed stale container"
    );
    assert!(runtime.count("rm ") >= 2, "failed removal must be retried");
    runtime.cleanup();
}

#[tokio::test]
async fn manager_does_not_adopt_container_with_mismatched_labels() {
    let runtime = FakeContainerRuntime::new("cli-mismatch");
    let base = fresh_root("cli-mismatch");
    std::fs::create_dir_all(&base).expect("base");
    let root = base.join("root");
    let mismatched = "ma-worker-mismatch";
    runtime.seed_container(
        mismatched,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work-mismatch"),
            ("runtide.claim_generation", "1"),
        ],
        root.to_str().expect("utf8 root"),
    );
    let factory = ContainerSandboxFactory::new(fake_options(&runtime));
    let sandbox = factory
        .create_for_claim(root.clone(), &claim("work-mismatch", 2))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf new"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(!runtime.container_names().contains(&mismatched.to_owned()));
    assert_eq!(runtime.count("create "), 1);
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn container_sandbox_validates_inputs_and_mount_helpers() {
    let base = fresh_root("validation");
    std::fs::create_dir_all(&base).expect("base");
    let root = base.join("root");
    let mut invalid = options();
    invalid.image = String::new();
    let error = ContainerSandbox::create(root.clone(), invalid)
        .await
        .expect_err("invalid image");
    assert!(matches!(error, SandboxError::Rejected(_)), "{error:?}");

    let runtime = FakeContainerRuntime::new("validation");
    let sandbox = ContainerSandbox::create(root.clone(), fake_options(&runtime))
        .await
        .expect("sandbox");
    assert_eq!(sandbox.options().image, "alpine:3.20");
    let factory = ContainerSandboxFactory::new(options());
    assert_eq!(factory.options().runtime, "docker");

    let (_stop_tx, mut stop) = watch::channel(false);
    let missing = sandbox.execute("bash", &json!({}), &mut stop).await;
    assert!(missing.is_error);
    assert!(
        missing.content.contains("string command"),
        "{}",
        missing.content
    );
    let empty = sandbox
        .execute("bash", &json!({"command": "  "}), &mut stop)
        .await;
    assert!(empty.is_error);
    assert!(
        empty.content.contains("must not be empty"),
        "{}",
        empty.content
    );
    let invalid_timeout = sandbox
        .execute(
            "bash",
            &json!({"command": "true", "timeout_ms": "soon"}),
            &mut stop,
        )
        .await;
    assert!(invalid_timeout.is_error);
    assert!(
        invalid_timeout
            .content
            .contains("timeout_ms must be an integer"),
        "{}",
        invalid_timeout.content
    );
    let (_cancelled_tx, mut cancelled_stop) = watch::channel(true);
    let cancelled_bash = sandbox
        .execute("bash", &json!({"command": "true"}), &mut cancelled_stop)
        .await;
    assert!(cancelled_bash.is_error);
    assert!(cancelled_bash.content.contains("cancelled"));
    let cancelled_tool = sandbox
        .execute(
            "read",
            &json!({"file_path": "missing"}),
            &mut cancelled_stop,
        )
        .await;
    assert!(cancelled_tool.is_error);
    assert!(cancelled_tool.content.contains("cancelled"));

    let (target, display) = sandbox
        .prepare_mount_target("workspace/repo")
        .await
        .expect("prepare mount");
    assert!(target.starts_with(sandbox.workdir()));
    assert_eq!(display, "workspace/repo");
    sandbox
        .write_file("workspace/repo/file.txt", b"peak\n")
        .await
        .expect("write file");
    let (resolved, resolved_display) = sandbox
        .resolve_mount_root("workspace/repo")
        .await
        .expect("resolve root");
    assert_eq!(resolved, target);
    assert_eq!(resolved_display, display);
    let (ensured, ensured_display) = sandbox
        .ensure_mount_root("workspace/newdir")
        .await
        .expect("ensure root");
    assert!(ensured.ends_with("workspace/newdir"));
    assert_eq!(ensured_display, "workspace/newdir");
    let (ro_root, _) = sandbox
        .ensure_mount_root("workspace/ro")
        .await
        .expect("ensure ro root");
    assert!(ro_root.exists());
    sandbox
        .register_read_only_root("workspace/ro")
        .await
        .expect("register read-only");
    let files = sandbox.list_memory_files(&target).expect("list files");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].0, "file.txt");
    let bytes = sandbox
        .read_file_no_follow(&files[0].1, 32)
        .await
        .expect("read no follow");
    assert_eq!(bytes, b"peak\n");
    let (logical, logical_display) = sandbox
        .resolve_logical_path("workspace/repo/file.txt")
        .expect("logical path");
    assert_eq!(logical, target.join("file.txt"));
    assert_eq!(logical_display, "workspace/repo/file.txt");
    sandbox
        .remove_mount_target(&target)
        .await
        .expect("remove target");
    assert!(!target.exists());
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[test]
fn build_container_create_config_wrapper_matches_api_renderer() {
    let options = options();
    let labels = labels();
    let config = build_container_create_config(
        &options,
        "ma-worker-test",
        Path::new("/tmp/root"),
        "1000:1000",
        &[],
        &labels,
    )
    .expect("config");
    assert_eq!(config.image.as_deref(), Some("alpine:3.20"));
    assert_eq!(
        config
            .labels
            .as_ref()
            .and_then(|labels| labels.get("runtide.managed"))
            .map(String::as_str),
        Some("true")
    );
    let args = spec::build_container_run_args(
        &options,
        "ma-worker-test",
        Path::new("/tmp/root"),
        "1000:1000",
        &[],
        &labels,
    )
    .expect("args");
    assert_eq!(
        args,
        build_container_create_args(
            &spec::build_session_spec(
                &options,
                "ma-worker-test",
                Path::new("/tmp/root"),
                "1000:1000",
                &[],
                &labels,
            )
            .expect("spec")
        )
    );
    assert_eq!(combine_stream_text(b"a", b"b"), "a\nb");
    let mut map = BTreeMap::new();
    map.insert("a", "b");
    assert_eq!(map.len(), 1);
}

#[tokio::test]
async fn cli_remove_handles_being_removed_race_as_idempotent() {
    let runtime = FakeContainerRuntime::new("cli-removing");
    let backend = cli::CliBackend::new(fake_options(&runtime));
    std::fs::write(runtime.state.join("rm-being-removed"), b"1").expect("race flag");
    backend::ContainerRuntime::remove_force(&backend, "ma-worker-already-removing")
        .await
        .expect("being-removed race is idempotent");
    assert_eq!(runtime.count("rm "), 1);
    runtime.cleanup();
}

#[test]
fn kill_tree_script_parses_tab_delimited_linux_proc_status() {
    let base = fresh_root("proc-tab-kill");
    let fake_proc = base.join("proc");
    for (pid, ppid) in [(60, 1), (64, 60), (65, 64), (99, 1)] {
        let dir = fake_proc.join(pid.to_string());
        std::fs::create_dir_all(&dir).expect("proc dir");
        std::fs::write(
            dir.join("status"),
            format!("Name:\tsleep\nState:\tS (sleeping)\nPid:\t{pid}\nPPid:\t{ppid}\n"),
        )
        .expect("status");
    }
    let pidfile = base.join("exec.pid");
    std::fs::write(&pidfile, "60\n").expect("pidfile");
    let log = base.join("killed.log");

    let script = format!(
        "kill() {{ printf '%s %s\\n' \"$1\" \"$2\" >> \"{}\"; }}\n{}",
        log.display(),
        backend::KILL_TREE_SCRIPT.replace("/proc", &fake_proc.display().to_string())
    );
    let output = std::process::Command::new("/bin/bash")
        .arg("-c")
        .arg(script)
        .arg("runtide-kill")
        .arg(&pidfile)
        .output()
        .expect("run kill script");
    assert!(
        output.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let recorded = std::fs::read_to_string(&log).expect("killed log");
    assert_eq!(
        recorded,
        "-TERM 65\n-TERM 64\n-TERM 60\n-KILL 65\n-KILL 64\n-KILL 60\n"
    );
    assert!(!pidfile.exists(), "pidfile must be removed");
    let _ = std::fs::remove_dir_all(&base);
}
