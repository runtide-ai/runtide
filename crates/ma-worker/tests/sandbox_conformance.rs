// SPDX-License-Identifier: Apache-2.0

//! Public contract conformance suite for sandbox isolation providers.
//!
//! Every provider must pass these tests before it can be selected as a
//! production sandbox. The suite uses only the public [`Sandbox`] surface so
//! future providers can run the same checks.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;

use ma_worker::sandbox::{
    ContainerSandbox, ContainerSandboxFactory, ContainerSandboxOptions, SandboxEgressMode,
    SandboxFactory,
};
use ma_worker::{LocalSandbox, LocalSandboxOptions, Sandbox, SandboxError};
use serde_json::json;
use tokio::sync::watch;

#[path = "../../../tests/support/wait.rs"]
mod wait;

#[path = "../../../tests/support/fake_container_runtime.rs"]
mod fake_runtime_support;

#[path = "../../../tests/support/fake_pod_runtime.rs"]
mod fake_pod_runtime_support;

#[path = "sandbox_conformance/kubernetes.rs"]
mod kubernetes;
#[path = "sandbox_conformance/persistent_shell.rs"]
mod persistent_shell;

fn fresh_root(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "runtide-sandbox-conformance-{label}-{}",
        uuid::Uuid::now_v7()
    ))
}

async fn assert_round_trip_and_confinement(sandbox: &dyn Sandbox) {
    let (_stop_tx, mut stop) = watch::channel(false);
    sandbox
        .write_file("nested/note.txt", b"hello world\n")
        .await
        .expect("write_file");

    let read = sandbox
        .execute("read", &json!({"file_path": "nested/note.txt"}), &mut stop)
        .await;
    assert!(!read.is_error, "{}", read.content);
    assert_eq!(read.content, "hello world\n");

    let edit = sandbox
        .execute(
            "edit",
            &json!({
                "file_path": "nested/note.txt",
                "old_string": "hello",
                "new_string": "hi"
            }),
            &mut stop,
        )
        .await;
    assert!(!edit.is_error, "{}", edit.content);
    assert_eq!(
        tokio::fs::read_to_string(sandbox.workdir().join("nested/note.txt"))
            .await
            .expect("read edited file"),
        "hi world\n"
    );

    let traversal = sandbox
        .execute("read", &json!({"file_path": "../outside.txt"}), &mut stop)
        .await;
    assert!(traversal.is_error, "path traversal must fail");
    let traversal_write = sandbox.write_file("../outside.txt", b"nope").await;
    assert!(matches!(traversal_write, Err(SandboxError::InvalidPath(_))));
}

#[tokio::test]
async fn local_sandbox_satisfies_public_sandbox_contract() {
    let root = fresh_root("local");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    assert_round_trip_and_confinement(&sandbox).await;
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists(), "cleanup must remove the owned root");
}

#[tokio::test]
async fn local_sandbox_refuses_to_take_over_existing_root() {
    let root = fresh_root("existing");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    sandbox
        .write_file("owned.txt", b"owned")
        .await
        .expect("write file");

    let duplicate = LocalSandbox::create(root.clone(), LocalSandboxOptions::default()).await;
    assert!(matches!(duplicate, Err(SandboxError::InvalidPath(_))));
    assert_eq!(
        tokio::fs::read_to_string(root.join("owned.txt"))
            .await
            .expect("existing file remains"),
        "owned"
    );
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists());
}

use ma_worker::ToolExecution;
use ma_worker::sandbox::{SandboxCapabilities, SandboxIsolation};

struct DefaultCapabilitySandbox;

#[async_trait::async_trait]
impl Sandbox for DefaultCapabilitySandbox {
    async fn write_file(&self, _path: &str, _bytes: &[u8]) -> Result<(), SandboxError> {
        Ok(())
    }

    async fn execute(
        &self,
        _tool: &str,
        _input: &serde_json::Value,
        _stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        ToolExecution::error("unsupported")
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        Ok(())
    }

    fn workdir(&self) -> &std::path::Path {
        std::path::Path::new(".")
    }
}

#[cfg(unix)]
async fn assert_process_gone(pid: i32) {
    let gone = wait::wait_until(std::time::Duration::from_secs(5), || async {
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

#[cfg(unix)]
async fn assert_symlink_escape_rejected(sandbox: &dyn Sandbox) {
    let (_stop_tx, mut stop) = watch::channel(false);
    sandbox
        .write_file("inside.txt", b"inside")
        .await
        .expect("write inside");
    let outside = fresh_root("outside");
    std::fs::create_dir_all(&outside).expect("outside dir");
    std::fs::write(outside.join("secret.txt"), b"host-secret").expect("outside file");
    let link_dir = sandbox.workdir().join("escaped-dir");
    let link_file = sandbox.workdir().join("escaped-file");
    std::os::unix::fs::symlink(&outside, &link_dir).expect("symlink dir");
    std::os::unix::fs::symlink(outside.join("secret.txt"), &link_file).expect("symlink file");

    let read = sandbox
        .execute("read", &json!({"file_path": "escaped-file"}), &mut stop)
        .await;
    assert!(read.is_error, "{}", read.content);
    assert!(!read.content.contains("host-secret"));
    let read_dir = sandbox
        .execute(
            "read",
            &json!({"file_path": "escaped-dir/secret.txt"}),
            &mut stop,
        )
        .await;
    assert!(read_dir.is_error, "{}", read_dir.content);
    assert!(!read_dir.content.contains("host-secret"));
    let write = sandbox
        .execute(
            "write",
            &json!({"file_path": "escaped-dir/new.txt", "content": "nope"}),
            &mut stop,
        )
        .await;
    assert!(write.is_error, "{}", write.content);
    assert!(!outside.join("new.txt").exists());
    assert!(
        sandbox
            .write_file("escaped-dir/new.txt", b"nope")
            .await
            .is_err()
    );
    assert!(!outside.join("new.txt").exists());
    let edit = sandbox
        .execute(
            "edit",
            &json!({
                "file_path": "escaped-dir/secret.txt",
                "old_string": "host",
                "new_string": "changed"
            }),
            &mut stop,
        )
        .await;
    assert!(edit.is_error, "{}", edit.content);
    assert_eq!(
        std::fs::read(outside.join("secret.txt")).expect("outside unchanged"),
        b"host-secret"
    );
    sandbox.cleanup().await.expect("cleanup");
    assert!(
        outside.join("secret.txt").exists(),
        "cleanup must not follow symlinks"
    );
    let _ = std::fs::remove_dir_all(outside);
}

#[cfg(unix)]
#[tokio::test]
async fn local_sandbox_satisfies_confinement_conformance() {
    let root = fresh_root("confinement");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    assert_symlink_escape_rejected(&sandbox).await;
    assert!(!root.exists());
}

#[tokio::test]
async fn local_sandbox_cleanup_is_owned_idempotent_and_leaves_siblings() {
    let root = fresh_root("cleanup-ownership");
    let sibling = root.with_file_name(format!("sibling-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&sibling).expect("sibling");
    std::fs::write(sibling.join("keep.txt"), b"keep").expect("sibling file");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    sandbox
        .write_file("nested/file.txt", b"data")
        .await
        .expect("write");
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists());
    sandbox.cleanup().await.expect("cleanup must be idempotent");
    assert!(!root.exists());
    assert_eq!(
        std::fs::read(sibling.join("keep.txt")).expect("sibling intact"),
        b"keep"
    );
    let _ = std::fs::remove_dir_all(sibling);
}

#[cfg(unix)]
#[tokio::test]
async fn local_sandbox_cancellation_conformance() {
    let root = fresh_root("cancel");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");

    // Pre-cancelled execution must not run the command.
    let (_stop_tx, mut stop) = watch::channel(true);
    let marker = sandbox.workdir().join("pre-cancel-marker");
    let pre = sandbox
        .execute(
            "bash",
            &json!({"command": "touch pre-cancel-marker"}),
            &mut stop,
        )
        .await;
    assert!(pre.is_error);
    assert!(!marker.exists());

    // Cancellation stops a running command and kills its background children.
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let child_pid_file = sandbox.workdir().join("cancel-child.pid");
    let started = sandbox.workdir().join("cancel-started");
    let task = tokio::spawn(async move {
        sandbox
            .execute(
                "bash",
                &json!({"command": "touch cancel-started && sleep 30 & echo $! > cancel-child.pid; sleep 30"}),
                &mut stop_rx,
            )
            .await
    });
    let started_ready = wait::wait_until(std::time::Duration::from_secs(5), || async {
        started.exists() && child_pid_file.exists()
    })
    .await;
    assert!(started_ready, "command did not start");
    stop_tx.send(true).expect("signal stop");
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(outcome.is_error);
    assert!(outcome.content.contains("cancelled"), "{}", outcome.content);
    let pid_text = std::fs::read_to_string(&child_pid_file).expect("child pid file");
    let pid: i32 = pid_text.trim().parse().expect("parse child pid");
    assert_process_gone(pid).await;
}

#[tokio::test]
async fn local_sandbox_capability_reporting_conformance() {
    let root = fresh_root("capabilities");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    let caps = sandbox.capabilities();
    assert_eq!(caps.isolation, SandboxIsolation::LocalProcess);
    assert!(!caps.read_only_mounts, "same-UID shells can chmod mounts");
    assert!(!caps.resource_limits, "local sandbox has no quotas");
    assert!(!caps.egress_control, "local sandbox has no network policy");
    assert!(!caps.is_production_ready());
    sandbox.cleanup().await.expect("cleanup");
}

fn container_options(runtime: std::path::PathBuf) -> ContainerSandboxOptions {
    let mut options = ContainerSandboxOptions::new("alpine:3.20", LocalSandboxOptions::default());
    options.runtime = runtime.to_string_lossy().into_owned();
    options
}

#[tokio::test]
async fn container_sandbox_capability_reporting_conformance() {
    let base = fresh_root("container-caps");
    let options = container_options(base.join("docker"));
    let factory = ContainerSandboxFactory::new(options);
    let root = base.join("root");
    let sandbox = factory.create(root.clone()).await.expect("create");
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

#[tokio::test]
async fn container_sandbox_satisfies_public_sandbox_contract() {
    let base = fresh_root("container-contract");
    let options = container_options(base.join("docker"));
    let root = base.join("root");
    let sandbox = ContainerSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    assert_round_trip_and_confinement(&sandbox).await;
    sandbox.cleanup().await.expect("cleanup");
    assert!(!root.exists(), "cleanup must remove the owned root");
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn container_sandbox_satisfies_confinement_conformance() {
    let base = fresh_root("container-confinement");
    let options = container_options(base.join("docker"));
    let root = base.join("root");
    let sandbox = ContainerSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    assert_symlink_escape_rejected(&sandbox).await;
    assert!(!root.exists());
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn container_sandbox_bash_uses_runtime_limits_and_read_only_mounts() {
    let base = fresh_root("container-bash");
    std::fs::create_dir_all(&base).expect("base");
    let runtime = fake_runtime_support::FakeContainerRuntime::new("conformance-bash");
    let mut options = container_options(runtime.runtime.clone());
    options.cpus = 0.5;
    options.memory_mb = 256;
    options.pids_limit = 64;
    options.disk_mb = 1024;
    options.egress = SandboxEgressMode::None;
    let root = base.join("root");
    let sandbox = ContainerSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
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
    let created = runtime.invocations("create ");
    assert_eq!(created.len(), 1, "one persistent container created");
    let line = &created[0];
    for expected in [
        "--init",
        "--network none",
        "--cpus 0.5",
        "--memory 256m",
        "--pids-limit 64",
        "--user ",
        "--cap-drop ALL",
        "--security-opt no-new-privileges",
        "--read-only",
        "--tmpfs /tmp:rw,noexec,nosuid,size=64m",
        "--storage-opt size=1024m",
        "--workdir /workspace",
        "--label runtide.managed=true",
        "--label runtide.worker_id=standalone",
        "--label runtide.work_id=",
        "--label runtide.claim_generation=1",
    ] {
        assert!(line.contains(expected), "missing {expected}: {line}");
    }
    let workdir = sandbox.workdir().display();
    assert!(
        line.contains(&format!("-v {workdir}:/workspace:rw")),
        "{line}"
    );
    assert!(
        line.contains(":/workspace/mnt/memory/ro:ro"),
        "read-only mount destination must keep its workspace path: {line}"
    );
    assert!(!line.contains("/workspace/workspace"), "{line}");
    assert!(
        !line.contains(&format!("-v {workdir}/mnt/memory/ro:")),
        "read-only mount must not bind the writable workdir path directly: {line}"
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
    assert!(!root.exists());
    assert!(runtime.container_names().is_empty());
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn container_sandbox_timeout_and_cancel_keep_container_and_stop_processes() {
    let base = fresh_root("container-cancel");
    std::fs::create_dir_all(&base).expect("base");
    let runtime = fake_runtime_support::FakeContainerRuntime::new("conformance-cancel");
    let root = base.join("root");
    let sandbox = Arc::new(
        ContainerSandbox::create(root.clone(), container_options(runtime.runtime.clone()))
            .await
            .expect("create sandbox"),
    );

    let (_stop_tx, mut stop) = watch::channel(false);
    let started = tokio::time::Instant::now();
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
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    let timeout_pid: i32 = std::fs::read_to_string(root.join("timeout-child.pid"))
        .expect("timeout child pid")
        .trim()
        .parse()
        .expect("parse timeout pid");
    assert_process_gone(timeout_pid).await;
    assert_eq!(runtime.container_names().len(), 1, "healthy container kept");
    assert_eq!(runtime.count("rm "), 0, "timeout must not remove container");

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
    let started_ready = wait::wait_until(std::time::Duration::from_secs(5), || async {
        root.join("cancel-started").exists()
    })
    .await;
    assert!(started_ready, "command did not start");
    stop_tx.send(true).expect("stop");
    let cancelled = tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(cancelled.is_error);
    assert!(
        cancelled.content.contains("cancelled"),
        "{}",
        cancelled.content
    );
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
async fn default_capabilities_fail_closed_for_undeclared_providers() {
    let provider = DefaultCapabilitySandbox;
    let caps = provider.capabilities();
    assert_eq!(caps, SandboxCapabilities::default());
    assert_eq!(caps.isolation, SandboxIsolation::None);
    assert!(!caps.read_only_mounts);
    assert!(!caps.resource_limits);
    assert!(!caps.egress_control);
    assert!(!caps.process_tree_cleanup);
    assert!(!caps.is_production_ready());
}

#[path = "sandbox_conformance/output_limits.rs"]
mod output_limits;

#[path = "sandbox_conformance/egress_proxy.rs"]
mod egress_proxy;
#[path = "sandbox_conformance/egress_seams_fixtures.rs"]
mod egress_seams_fixtures;

#[path = "sandbox_conformance/session_lifecycle.rs"]
mod session_lifecycle;
