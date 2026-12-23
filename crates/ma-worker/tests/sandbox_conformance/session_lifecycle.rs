// SPDX-License-Identifier: Apache-2.0

//! Public-API conformance for persistent session container lifecycle: claim labels, reuse,
//! exec, orphan reconciliation, idle reclamation, per-worker quota, and shutdown cleanup.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ma_worker::LocalSandboxOptions;
use ma_worker::sandbox::{
    ContainerSandboxFactory, ContainerSandboxOptions, SandboxFactory, SessionClaim,
    SessionLifecyclePolicy,
};
use serde_json::json;
use tokio::sync::watch;

use super::fake_runtime_support::FakeContainerRuntime;
use super::wait;

fn fresh_base(label: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "runtide-session-conformance-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&base).expect("base dir");
    base
}

fn options(runtime: &FakeContainerRuntime) -> ContainerSandboxOptions {
    let mut options = ContainerSandboxOptions::new("alpine:3.20", LocalSandboxOptions::default());
    options.runtime = runtime.runtime_path();
    options
}

fn claim(work_id: &str, generation: u64) -> SessionClaim {
    claim_for("worker-1", work_id, generation)
}

fn claim_for(worker_id: &str, work_id: &str, generation: u64) -> SessionClaim {
    SessionClaim {
        worker_id: worker_id.to_owned(),
        session_id: "session-1".to_owned(),
        work_id: work_id.to_owned(),
        claim_generation: generation,
    }
}

#[tokio::test]
async fn claim_container_is_created_once_reused_and_labeled() {
    let runtime = FakeContainerRuntime::new("session-reuse");
    let base = fresh_base("session-reuse");
    let factory = ContainerSandboxFactory::new(options(&runtime));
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
    assert_eq!(runtime.count("create "), 1);
    assert_eq!(runtime.count("start "), 1);
    assert_eq!(runtime.count("exec "), 1, "long-lived shell exec reused");
    let create_line = runtime
        .invocations("create ")
        .into_iter()
        .next()
        .expect("create invocation");
    for expected in [
        "--label runtide.managed=true",
        "--label runtide.worker_id=worker-1",
        "--label runtide.work_id=work_a",
        "--label runtide.claim_generation=4",
        "--network none",
        "--read-only",
        "--cap-drop ALL",
        "--security-opt no-new-privileges",
    ] {
        assert!(
            create_line.contains(expected),
            "missing {expected}: {create_line}"
        );
    }
    for forbidden in [
        "HTTPS_PROXY=",
        "https_proxy=",
        "HTTP_PROXY=",
        "http_proxy=",
        "SSL_CERT_FILE=",
        "GIT_SSL_CAINFO=",
        "NODE_EXTRA_CA_CERTS=",
        "REQUESTS_CA_BUNDLE=",
        "CURL_CA_BUNDLE=",
        "PIP_CERT=",
        "/run/runtide",
    ] {
        assert!(
            !create_line.contains(forbidden),
            "none egress container must not receive proxy/CA env {forbidden}: {create_line}"
        );
    }
    sandbox.cleanup().await.expect("cleanup");
    assert!(runtime.container_names().is_empty());
    factory.shutdown().await.expect("shutdown");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn startup_reconciliation_removes_only_own_stale_containers_and_fails_closed() {
    let runtime = FakeContainerRuntime::new("session-orphan");
    let own = "ma-worker-own-stale";
    let foreign = "ma-worker-other-worker";
    let malformed = "ma-worker-malformed";
    runtime.seed_container(
        own,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work_old"),
            ("runtide.claim_generation", "1"),
        ],
        "/tmp/own",
    );
    runtime.seed_container(
        foreign,
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-2"),
            ("runtide.work_id", "work_other"),
            ("runtide.claim_generation", "2"),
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
    let factory = ContainerSandboxFactory::new(options(&runtime));
    factory
        .reconcile_startup("worker-1")
        .await
        .expect("reconcile");
    assert!(!runtime.container_names().contains(&own.to_owned()));
    assert!(runtime.container_names().contains(&foreign.to_owned()));
    assert!(runtime.container_names().contains(&malformed.to_owned()));

    let down = FakeContainerRuntime::new("session-orphan-down");
    down.fail_always("ps");
    let down_factory = ContainerSandboxFactory::new(options(&down));
    let error = down_factory
        .reconcile_startup("worker-1")
        .await
        .expect_err("unreachable runtime must fail closed");
    assert!(
        error.to_string().contains("unavailable") || error.to_string().contains("failed"),
        "{error}"
    );
    runtime.cleanup();
    down.cleanup();
}

#[tokio::test]
async fn idle_reclamation_quota_shutdown_and_concurrent_cleanup() {
    let runtime = FakeContainerRuntime::new("session-quota");
    let base = fresh_base("session-quota");
    let lifecycle = SessionLifecyclePolicy {
        max_containers_per_worker: 1,
        idle_timeout: Duration::from_nanos(1),
        ..SessionLifecyclePolicy::default()
    };
    let factory = Arc::new(
        ContainerSandboxFactory::with_lifecycle(options(&runtime), lifecycle).expect("factory"),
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
    assert_eq!(runtime.count("create "), 1);

    let identity = first
        .instance_identity()
        .expect("claimed container identity");
    let reports = factory.reap_idle().await.expect("reap idle");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].work_id, "work_1");
    assert_eq!(reports[0].claim_generation, 1);
    assert_eq!(reports[0].session_id, "session-1");
    assert_eq!(reports[0].instance_identity, identity);
    assert!(
        runtime.container_names().is_empty(),
        "idle container reclaimed"
    );

    let allowed = second
        .execute("bash", &json!({"command": "printf allowed"}), &mut stop)
        .await;
    assert!(!allowed.is_error, "{}", allowed.content);
    assert_eq!(runtime.count("create "), 2);

    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn({
        let first = Arc::clone(&first);
        async move { first.cleanup().await }
    });
    tasks.spawn({
        let second = Arc::clone(&second);
        async move { second.cleanup().await }
    });
    while let Some(joined) = tasks.join_next().await {
        joined.expect("join").expect("concurrent cleanup");
    }
    assert!(runtime.container_names().is_empty());

    let third = factory
        .create_for_claim(base.join("third"), &claim("work_3", 3))
        .await
        .expect("third");
    let result = third
        .execute("bash", &json!({"command": "printf live"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(runtime.container_names().len(), 1);
    let bounded = wait::wait_until(Duration::from_secs(5), || async {
        factory.shutdown().await.is_ok() && runtime.container_names().is_empty()
    })
    .await;
    assert!(bounded, "shutdown must remove live containers");
    factory.shutdown().await.expect("shutdown is idempotent");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

#[tokio::test]
async fn stable_worker_identity_reconciles_restart_leftovers_without_touching_other_live_worker() {
    let runtime = FakeContainerRuntime::new("session-restart");
    let base = fresh_base("session-restart");
    {
        let crashed_factory = ContainerSandboxFactory::new(options(&runtime));
        let crashed = crashed_factory
            .create_for_claim(
                base.join("crashed-root"),
                &claim_for("worker-stable", "work-restart", 1),
            )
            .await
            .expect("crashed sandbox");
        let (_stop_tx, mut stop) = watch::channel(false);
        let result = crashed
            .execute("bash", &json!({"command": "printf old"}), &mut stop)
            .await;
        assert!(!result.is_error, "{}", result.content);
        assert_eq!(runtime.container_names().len(), 1);
        // Simulate a crash: neither sandbox cleanup nor factory shutdown runs.
    }

    let restarted = ContainerSandboxFactory::new(options(&runtime));
    restarted
        .reconcile_startup("worker-stable")
        .await
        .expect("restart reconciliation");
    assert!(
        runtime.container_names().is_empty(),
        "same stable worker identity must remove stale containers after restart"
    );

    let other = restarted
        .create_for_claim(
            base.join("other-root"),
            &claim_for("worker-other", "work-other", 1),
        )
        .await
        .expect("other worker sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = other
        .execute("bash", &json!({"command": "printf live"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    let other_names = runtime.container_names();
    assert_eq!(other_names.len(), 1);

    let third = ContainerSandboxFactory::new(options(&runtime));
    third
        .reconcile_startup("worker-stable")
        .await
        .expect("unrelated worker reconciliation");
    assert_eq!(
        runtime.container_names(),
        other_names,
        "a different live worker identity must never be deleted by another worker's reconciliation"
    );
    other.cleanup().await.expect("cleanup other");
    assert!(runtime.container_names().is_empty());
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}
