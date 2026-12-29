// SPDX-License-Identifier: Apache-2.0

//! Persistent container shell tests: timeout/cancel process-tree cleanup and dropped-future safety.

use super::*;

#[derive(Debug)]
struct HealthyExecFailureRuntime {
    labels: BTreeMap<String, String>,
    creates: std::sync::atomic::AtomicUsize,
    removes: std::sync::atomic::AtomicUsize,
    running: std::sync::atomic::AtomicBool,
}

impl HealthyExecFailureRuntime {
    fn new(labels: &SessionContainerLabels) -> Self {
        Self {
            labels: labels.to_labels(),
            creates: std::sync::atomic::AtomicUsize::new(0),
            removes: std::sync::atomic::AtomicUsize::new(0),
            running: std::sync::atomic::AtomicBool::new(true),
        }
    }
}

#[async_trait::async_trait]
impl backend::ContainerRuntime for HealthyExecFailureRuntime {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        ContainerRuntimeAvailability::Available
    }

    async fn ensure_image(&self, _image: &str) -> Result<(), backend::RuntimeError> {
        Ok(())
    }

    async fn create_and_start(&self, _spec: &ContainerSpec) -> Result<(), backend::RuntimeError> {
        self.creates
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    async fn inspect(
        &self,
        _name: &str,
    ) -> Result<Option<backend::ContainerInspect>, backend::RuntimeError> {
        Ok(Some(backend::ContainerInspect {
            running: self.running.load(std::sync::atomic::Ordering::SeqCst),
            id: "identity-1".to_owned(),
            labels: self.labels.clone(),
        }))
    }

    async fn list_managed(
        &self,
    ) -> Result<Vec<crate::sandbox::session::ObservedContainer>, backend::RuntimeError> {
        Ok(Vec::new())
    }

    async fn start_exec(
        &self,
        _spec: &ExecSpec,
    ) -> Result<backend::ExecProcess, backend::RuntimeError> {
        Err(backend::RuntimeError::Message(
            "mock exec transport failure".to_owned(),
        ))
    }

    async fn remove_force(&self, _name: &str) -> Result<(), backend::RuntimeError> {
        self.removes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.running
            .store(false, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    async fn ensure_internal_network(
        &self,
        _name: &str,
        _labels: &BTreeMap<String, String>,
    ) -> Result<std::net::IpAddr, backend::RuntimeError> {
        Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
    }

    async fn remove_network(&self, _name: &str) -> Result<(), backend::RuntimeError> {
        Ok(())
    }

    async fn list_managed_networks(
        &self,
    ) -> Result<Vec<crate::sandbox::session::ObservedNetwork>, backend::RuntimeError> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn exec_start_transport_failure_preserves_healthy_container() {
    let labels = labels();
    let runtime = Arc::new(HealthyExecFailureRuntime::new(&labels));
    let base = fresh_root("exec-healthy");
    std::fs::create_dir_all(&base).expect("base");
    let manager = Arc::new(SessionContainerManager::new(
        runtime.clone(),
        SessionLifecyclePolicy::default(),
        false,
    ));
    let sandbox =
        ContainerSandbox::create_inner(base.join("root"), options(), labels, "session-1", manager)
            .await
            .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    for command in ["printf nope", "printf again"] {
        let failed = sandbox
            .execute("bash", &json!({"command": command}), &mut stop)
            .await;
        assert!(failed.is_error, "{}", failed.content);
        assert!(
            failed.content.contains("container exec failed"),
            "{}",
            failed.content
        );
    }
    assert_eq!(
        runtime.creates.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "healthy container is reused across exec start failures"
    );
    assert_eq!(
        runtime.removes.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "healthy container must not be removed"
    );
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn failed_read_only_mount_replacement_preserves_live_shell() {
    let runtime = FakeContainerRuntime::new("cli-ro-rollback");
    let base = fresh_root("cli-ro-rollback");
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
        .execute(
            "bash",
            &json!({"command": "cd mnt && export KEEP=state && printf '%s' \"$PWD\""}),
            &mut stop,
        )
        .await;
    assert!(!before.is_error, "{}", before.content);
    runtime.fail_once("rm");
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
    assert_eq!(runtime.count("create "), 1);
    assert_eq!(runtime.container_names().len(), 1);
    sandbox.cleanup().await.expect("cleanup");
    let _ = std::fs::remove_dir_all(base);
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
        .execute(
            "bash",
            &json!({"command": "printf healthy", "restart": true}),
            &mut stop,
        )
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
async fn active_execution_survives_idle_reap_while_idle_container_is_reaped() {
    let runtime = FakeContainerRuntime::new("cli-active-reap");
    let base = fresh_root("cli-active-reap");
    std::fs::create_dir_all(&base).expect("base");
    let lifecycle = SessionLifecyclePolicy {
        idle_timeout: Duration::from_nanos(1),
        ..SessionLifecyclePolicy::default()
    };
    let factory = Arc::new(
        ContainerSandboxFactory::with_lifecycle(fake_options(&runtime), lifecycle)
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
    active
        .write_file(crate::sandbox::HYDRATION_MARKER_PATH, b"ok")
        .await
        .expect("active marker");
    idle.write_file(crate::sandbox::HYDRATION_MARKER_PATH, b"ok")
        .await
        .expect("idle marker");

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
    let started = crate::sandbox::tests::wait::wait_until(Duration::from_secs(5), || async {
        active.workdir().join("active-child.pid").exists()
    })
    .await;
    assert!(started, "active command did not start");
    assert_eq!(runtime.container_names().len(), 2);

    let reports = factory.reap_idle().await.expect("reap idle");
    assert_eq!(reports.len(), 1, "only the idle container is reaped");
    assert_eq!(reports[0].work_id, "work-idle");
    assert_eq!(runtime.container_names().len(), 1, "active container kept");
    assert!(matches!(
        active.verify_binding().await.expect("active binding"),
        SandboxBindingState::Ready { .. }
    ));
    assert!(matches!(
        idle.verify_binding().await.expect("idle binding"),
        SandboxBindingState::Missing
    ));

    stop_tx.send(true).expect("stop active");
    let cancelled = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert!(cancelled.is_error);
    let reports = factory.reap_idle().await.expect("reap after release");
    assert_eq!(
        reports.len(),
        1,
        "released execution no longer guards container"
    );
    assert_eq!(reports[0].work_id, "work-active");
    assert!(runtime.container_names().is_empty());
    active.cleanup().await.expect("active cleanup");
    idle.cleanup().await.expect("idle cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn dropped_exec_future_releases_active_guard_for_reap() {
    let runtime = FakeContainerRuntime::new("cli-active-drop");
    let base = fresh_root("cli-active-drop");
    std::fs::create_dir_all(&base).expect("base");
    let lifecycle = SessionLifecyclePolicy {
        idle_timeout: Duration::from_nanos(1),
        ..SessionLifecyclePolicy::default()
    };
    let factory = Arc::new(
        ContainerSandboxFactory::with_lifecycle(fake_options(&runtime), lifecycle)
            .expect("factory"),
    );
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-drop-guard", 1))
        .await
        .expect("sandbox");
    let workdir = sandbox.workdir().to_path_buf();
    let task = {
        let sandbox = Arc::clone(&sandbox);
        tokio::spawn(async move {
            let mut stop_rx = watch::channel(false).1;
            let input = json!({"command": "sleep 30 & echo $! > drop-guard.pid; sleep 30"});
            let future = sandbox.execute("bash", &input, &mut stop_rx);
            let started = async {
                crate::sandbox::tests::wait::wait_until(Duration::from_secs(5), || async {
                    workdir.join("drop-guard.pid").exists()
                })
                .await
            };
            let _ = futures_util::future::select(Box::pin(future), Box::pin(started)).await;
        })
    };
    task.await.expect("drop task");
    let reports = factory.reap_idle().await.expect("reap after drop");
    assert_eq!(
        reports.len(),
        1,
        "dropped execution must not leak the guard"
    );
    assert_eq!(reports[0].work_id, "work-drop-guard");
    assert!(runtime.container_names().is_empty());
    sandbox.cleanup().await.expect("cleanup");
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
