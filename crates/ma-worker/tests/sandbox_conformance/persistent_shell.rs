// SPDX-License-Identifier: Apache-2.0

//! Persistent bash shell conformance beyond the local unit tests: container mock runtime and
//! Kubernetes fake Pod runtime state reuse, restart, Gone handling, timeout/cancel/cleanup, and
//! output bounds.

use std::sync::Arc;
use std::time::Duration;

use ma_worker::LocalSandboxOptions;
use ma_worker::sandbox::{
    ContainerSandboxFactory, ContainerSandboxOptions, KubernetesPodSandbox,
    KubernetesPodSandboxOptions, KubernetesWorkVolume, Sandbox, SandboxFactory, SessionClaim,
};
use serde_json::json;
use tokio::sync::watch;

use super::fake_pod_runtime_support::FakePodRuntime;
use super::fake_runtime_support::FakeContainerRuntime;
use super::{assert_process_gone, fresh_root, wait};

fn claim(work_id: &str) -> SessionClaim {
    SessionClaim {
        worker_id: "worker-1".to_owned(),
        session_id: "session-1".to_owned(),
        work_id: work_id.to_owned(),
        claim_generation: 1,
    }
}

fn container_options(runtime: &std::path::Path) -> ContainerSandboxOptions {
    let mut options = ContainerSandboxOptions::new("alpine:3.20", LocalSandboxOptions::default());
    options.runtime = runtime.to_string_lossy().into_owned();
    options
}

async fn read_pid(workdir: &std::path::Path, relative: &str) -> i32 {
    let text = tokio::fs::read_to_string(workdir.join(relative))
        .await
        .expect("pid file");
    text.trim().parse().expect("parse pid")
}

#[cfg(unix)]
#[tokio::test]
async fn container_mock_persistent_shell_state_restart_gone_and_cleanup() {
    let runtime = FakeContainerRuntime::new("persistent-shell");
    let base = fresh_root("container-shell");
    std::fs::create_dir_all(&base).expect("base");
    let factory = ContainerSandboxFactory::new(container_options(&runtime.runtime));
    let root = base.join("root");
    let sandbox = factory
        .create_for_claim(root.clone(), &claim("work-shell"))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let initial_pwd = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s' \"$PWD\""}),
            &mut stop,
        )
        .await;
    assert!(!initial_pwd.is_error, "{}", initial_pwd.content);
    let first = sandbox
        .execute(
            "bash",
            &json!({"command": "mkdir -p nested && cd nested && export SHELL_VAR=yes && printf '%s|%s' \"$PWD\" \"$SHELL_VAR\""}),
            &mut stop,
        )
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(first.content, format!("{}/nested|yes", initial_pwd.content));
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$PWD\" \"$SHELL_VAR\""}),
            &mut stop,
        )
        .await;
    assert_eq!(second.content, first.content);
    assert_eq!(runtime.count("exec "), 1, "one long-lived shell exec");
    assert_eq!(runtime.count("create "), 1);

    let background = sandbox
        .execute(
            "bash",
            &json!({"command": "sleep 30 & echo $! > bg.pid; printf bg"}),
            &mut stop,
        )
        .await;
    assert!(!background.is_error, "{}", background.content);
    let bg_pid = read_pid(sandbox.workdir(), "nested/bg.pid").await;
    let restarted = sandbox
        .execute("bash", &json!({"restart": true}), &mut stop)
        .await;
    assert!(!restarted.is_error, "{}", restarted.content);
    assert_eq!(restarted.content, "bash session restarted");
    assert_process_gone(bg_pid).await;
    let fresh = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$PWD\" \"${SHELL_VAR:-unset}\""}),
            &mut stop,
        )
        .await;
    assert!(!fresh.is_error, "{}", fresh.content);
    assert_eq!(fresh.content, format!("{}|unset", initial_pwd.content));
    let shell_execs = runtime
        .invocations("exec ")
        .iter()
        .filter(|line| line.split_whitespace().any(|word| word == "runtide-shell"))
        .count();
    assert_eq!(shell_execs, 2, "restart spawned a fresh shell");

    let timed_out = sandbox
        .execute(
            "bash",
            &json!({
                "command": "sleep 30 & echo $! > timeout.pid; sleep 30",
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
    let timeout_pid = read_pid(sandbox.workdir(), "timeout.pid").await;
    assert_process_gone(timeout_pid).await;
    assert_eq!(runtime.container_names().len(), 1, "container kept");
    assert_eq!(runtime.count("rm "), 0);
    let rejected = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(rejected.is_error);
    assert!(
        rejected.content.contains("shell is gone"),
        "{}",
        rejected.content
    );
    let recovered = sandbox
        .execute(
            "bash",
            &json!({"command": "printf recovered", "restart": true}),
            &mut stop,
        )
        .await;
    assert!(!recovered.is_error, "{}", recovered.content);
    assert_eq!(recovered.content, "recovered");

    let sandbox = Arc::new(sandbox);
    let marker = sandbox.workdir().join("cancel-started");
    let marker_path = marker.clone();
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn({
        let sandbox = Arc::clone(&sandbox);
        async move {
            sandbox
                .execute(
                    "bash",
                    &json!({"command": "touch cancel-started && sleep 30"}),
                    &mut stop_rx,
                )
                .await
        }
    });
    let started = wait::wait_until(Duration::from_secs(5), || async {
        tokio::fs::metadata(&marker_path).await.is_ok()
    })
    .await;
    assert!(started, "cancel command did not start");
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
    assert_eq!(runtime.container_names().len(), 1);
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.container_names().is_empty());
    assert!(!root.exists());
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn container_mock_shell_truncates_spills_and_rejects_fake_sentinels() {
    let runtime = FakeContainerRuntime::new("persistent-shell-output");
    let base = fresh_root("container-shell-output");
    std::fs::create_dir_all(&base).expect("base");
    let mut options = container_options(&runtime.runtime);
    options.local.max_output_bytes = 512;
    let factory = ContainerSandboxFactory::new(options);
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-output"))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let fake = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '__ANT_CMD_deadbeef_DONE__99\\n'; printf real"}),
            &mut stop,
        )
        .await;
    assert!(!fake.is_error, "{}", fake.content);
    assert!(fake.content.contains("__ANT_CMD_deadbeef_DONE__99"));
    assert!(fake.content.ends_with("real"));
    let large = sandbox
        .execute(
            "bash",
            &json!({"command": "for i in $(seq 1 3000); do echo \"line-$i\"; done"}),
            &mut stop,
        )
        .await;
    assert!(!large.is_error, "{}", large.content);
    assert!(large.content.contains("line-3000"), "{}", large.content);
    assert!(!large.content.contains("line-1\n"), "head must be dropped");
    assert!(
        large
            .content
            .contains("[output truncated: showing last 2000 lines / 512 bytes of "),
        "{}",
        &large.content[..large.content.len().min(180)]
    );
    assert!(large.content.contains(".tmp/bash-output-"));
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

fn kubernetes_options(
    base: &std::path::Path,
    runtime: &FakePodRuntime,
) -> KubernetesPodSandboxOptions {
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
    options.quota_enforcement_acknowledged = true;
    options.runtime = Some(Arc::new(runtime.clone()));
    options
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_exec_transport_failure_preserves_healthy_pod() {
    let base = fresh_root("kubernetes-exec-healthy");
    std::fs::create_dir_all(&base).expect("base");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = KubernetesPodSandbox::create(root.clone(), kubernetes_options(&base, &runtime))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    runtime.fail_next_exec();
    let failed = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(failed.is_error, "{}", failed.content);
    assert!(failed.content.contains("failed"), "{}", failed.content);
    assert_eq!(runtime.pod_names().len(), 1, "healthy Pod must be kept");
    assert_eq!(runtime.remove_count(), 0);
    assert_eq!(runtime.create_count(), 1);
    let healthy = sandbox
        .execute("bash", &json!({"command": "printf pod-healthy"}), &mut stop)
        .await;
    assert!(!healthy.is_error, "{}", healthy.content);
    assert_eq!(healthy.content, "pod-healthy");
    assert_eq!(
        runtime.create_count(),
        1,
        "next exec reuses the healthy Pod"
    );
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.pod_names().is_empty());
    let _ = std::fs::remove_dir_all(base);
}

#[cfg(unix)]
#[tokio::test]
async fn kubernetes_fake_persistent_shell_state_restart_exit_and_cleanup() {
    let base = fresh_root("kubernetes-shell");
    std::fs::create_dir_all(&base).expect("base");
    let runtime = FakePodRuntime::new(base.clone());
    let root = base.join("root");
    let sandbox = KubernetesPodSandbox::create(root.clone(), kubernetes_options(&base, &runtime))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let initial_pwd = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s' \"$PWD\""}),
            &mut stop,
        )
        .await;
    assert!(!initial_pwd.is_error, "{}", initial_pwd.content);
    let first = sandbox
        .execute(
            "bash",
            &json!({"command": "mkdir -p nested && cd nested && export KUBE_VAR=yes && printf '%s|%s' \"$PWD\" \"$KUBE_VAR\""}),
            &mut stop,
        )
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(first.content, format!("{}/nested|yes", initial_pwd.content));
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$PWD\" \"$KUBE_VAR\""}),
            &mut stop,
        )
        .await;
    assert_eq!(second.content, first.content);
    assert_eq!(runtime.create_count(), 1);
    assert_eq!(runtime.pod_names().len(), 1);

    let background = sandbox
        .execute(
            "bash",
            &json!({"command": "sleep 30 & echo $! > bg.pid; printf bg"}),
            &mut stop,
        )
        .await;
    assert!(!background.is_error, "{}", background.content);
    let bg_pid = read_pid(sandbox.workdir(), "nested/bg.pid").await;
    let restarted = sandbox
        .execute("bash", &json!({"restart": true}), &mut stop)
        .await;
    assert!(!restarted.is_error, "{}", restarted.content);
    assert_eq!(restarted.content, "bash session restarted");
    assert_process_gone(bg_pid).await;
    let fresh = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s|%s' \"$PWD\" \"${KUBE_VAR:-unset}\""}),
            &mut stop,
        )
        .await;
    assert!(!fresh.is_error, "{}", fresh.content);
    assert_eq!(fresh.content, format!("{}|unset", initial_pwd.content));

    let exited = sandbox
        .execute("bash", &json!({"command": "printf bye; exit 5"}), &mut stop)
        .await;
    assert!(exited.is_error);
    assert!(exited.content.contains("bye"), "{}", exited.content);
    assert!(exited.content.contains("exit code 5"), "{}", exited.content);
    assert!(
        exited.content.contains("shell is gone"),
        "{}",
        exited.content
    );
    let rejected = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(rejected.is_error);
    assert!(rejected.content.contains("shell is gone"));
    let recovered = sandbox
        .execute(
            "bash",
            &json!({"command": "printf pod-ok", "restart": true}),
            &mut stop,
        )
        .await;
    assert!(!recovered.is_error, "{}", recovered.content);
    assert_eq!(recovered.content, "pod-ok");
    assert_eq!(runtime.create_count(), 1, "Pod reused across restarts");

    let timed_out = sandbox
        .execute(
            "bash",
            &json!({
                "command": "sleep 30 & echo $! > timeout.pid; sleep 30",
                "timeout_ms": 200
            }),
            &mut stop,
        )
        .await;
    assert!(timed_out.is_error);
    assert!(timed_out.content.contains("timed out"));
    let timeout_pid = read_pid(sandbox.workdir(), "timeout.pid").await;
    assert_process_gone(timeout_pid).await;
    assert_eq!(runtime.pod_names().len(), 1, "healthy Pod kept");
    assert_eq!(runtime.remove_count(), 0);
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.pod_names().is_empty());
    assert_eq!(runtime.remove_count(), 1);
    assert!(!root.exists());
    let _ = std::fs::remove_dir_all(base);
}
