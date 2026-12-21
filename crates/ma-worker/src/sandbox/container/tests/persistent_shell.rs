// SPDX-License-Identifier: Apache-2.0

//! Persistent container shell tests: timeout/cancel process-tree cleanup and dropped-future safety.

use super::*;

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
    assert!(
        runtime.count("rm ") <= 1,
        "cleanup must not remove the container more than once"
    );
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
