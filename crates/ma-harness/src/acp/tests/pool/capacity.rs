// SPDX-License-Identifier: Apache-2.0

//! Pool capacity, isolation, and lifecycle tests.

use super::*;

#[path = "capacity/binding_invalidation.rs"]
mod binding_invalidation;

#[tokio::test]
async fn workspaces_isolate_processes_unless_shared_domain_enabled() {
    let iso = fixture("multiplex", "isolate");
    let transport = iso.transport();
    open_and_drain(
        &transport,
        open_request("ws_a", "sesn_1", &["ws-a-turn"], None),
    )
    .await;
    open_and_drain(
        &transport,
        open_request("ws_b", "sesn_1", &["ws-b-turn"], Some(&["cross-workspace"])),
    )
    .await;
    assert_eq!(
        iso.distinct_pids(),
        2,
        "one process per workspace by default"
    );
    assert_eq!(iso.calls("initialize").len(), 2);
    assert_eq!(
        iso.last_text(),
        "ws-b-turn",
        "no binding leaks across workspaces"
    );
    let shared =
        fixture("multiplex", "shared").with(|config| config.shared_trusted_execution_domain = true);
    let shared_transport = shared.transport();
    open_and_drain(
        &shared_transport,
        open_request("ws_a", "sesn_1", &["shared-a"], None),
    )
    .await;
    open_and_drain(
        &shared_transport,
        open_request("ws_b", "sesn_2", &["shared-b"], None),
    )
    .await;
    assert_eq!(
        shared.distinct_pids(),
        1,
        "shared domain reuses one process"
    );
    assert_eq!(shared.calls("initialize").len(), 1);
    assert_eq!(
        shared.calls("session/new").len(),
        2,
        "one ACP session per workspace session"
    );
}

#[tokio::test]
async fn capacity_exhaustion_times_out_then_release_admits_next_session() {
    let fx = fixture("hang", "capacity").with(|config| config.max_sessions_per_process = 1);
    let transport = fx.transport();
    let mut held = transport
        .open(
            open_request("ws_1", "sesn_held", &["hold-one"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("first session takes the only slot");
    let blocked = transport
        .open(
            open_request("ws_1", "sesn_blocked", &["blocked"], None),
            Duration::from_secs(2),
        )
        .await;
    let error = match blocked {
        Ok(_stream) => panic!("second session must wait for capacity"),
        Err(error) => error,
    };
    assert!(
        error.retryable,
        "capacity failure must be retryable: {error}"
    );
    assert!(
        error.message.contains("capacity"),
        "capacity error expected: {error}"
    );
    held.close().await.expect("release the held slot");
    let mut admitted = transport
        .open(
            open_request("ws_1", "sesn_blocked", &["admitted"], None),
            OPEN_TIMEOUT,
        )
        .await
        .expect("slot admitted after release");
    assert_eq!(
        fx.pids().len(),
        1,
        "released slot reuses the existing process"
    );
    assert_eq!(fx.calls("session/new").len(), 2);
    admitted.close().await.expect("close admitted stream");
}

#[tokio::test]
async fn two_active_prompts_spawn_two_processes_at_capacity_two() {
    let fx = fixture("hang", "twoproc").with(|config| {
        config.max_processes = 2;
        config.max_sessions_per_process = 1;
    });
    let transport = fx.transport();
    let (first, second) = tokio::join!(
        transport.open(
            open_request("ws_1", "sesn_a", &["hold-a"], None),
            OPEN_TIMEOUT
        ),
        transport.open(
            open_request("ws_1", "sesn_b", &["hold-b"], None),
            OPEN_TIMEOUT
        ),
    );
    let mut first = first.expect("first prompt active");
    let mut second = second.expect("second prompt spawns a second process");
    assert_eq!(fx.distinct_pids(), 2);
    assert_eq!(fx.calls("initialize").len(), 2);
    assert_eq!(fx.calls("session/new").len(), 2);
    first.close().await.expect("close first");
    second.close().await.expect("close second");
}

#[tokio::test]
async fn lru_eviction_admits_new_session_on_the_same_process() {
    let fx = fixture("multiplex", "lru").with(|config| config.max_sessions_per_process = 1);
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_victim", &["lru-victim"], None),
    )
    .await;
    let texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_next", &["lru-next"], None),
    )
    .await;
    assert_eq!(fx.pids().len(), 1, "LRU eviction reuses the idle process");
    assert_eq!(fx.calls("initialize").len(), 1);
    assert_eq!(
        fx.calls("session/new").len(),
        2,
        "evicted binding forces session/new"
    );
    assert_eq!(fx.last_text(), "lru-next");
    assert!(texts[0].contains("lru-next"));
}

#[tokio::test]
async fn idle_process_crash_forces_new_process_and_full_replay() {
    let fx = fixture("exit_after_prompt", "idlecrash");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["round-one"], None),
    )
    .await;
    let crashed_pid = fx.pid();
    wait_pid_dead(crashed_pid).await;
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["replay-after-idle-crash"],
            Some(&["stale"]),
        ),
    )
    .await;
    assert_eq!(fx.distinct_pids(), 2, "dead process never reused");
    assert_eq!(fx.calls("initialize").len(), 2);
    assert_eq!(fx.calls("session/new").len(), 2);
    assert_eq!(
        fx.last_text(),
        "replay-after-idle-crash",
        "incremental dropped after crash"
    );
    assert!(texts[0].contains("replay-after-idle-crash"));
}

#[tokio::test]
async fn ephemeral_and_zero_session_configs_run_one_shot_processes() {
    let ephemeral = fixture("multiplex", "ephemeral").with(|config| config.ephemeral = true);
    let transport = ephemeral.transport();
    let first_texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["one-shot-a"], None),
    )
    .await;
    assert!(first_texts[0].contains("one-shot-a"));
    assert_eq!(ephemeral.pids().len(), 1);
    let first_pid = ephemeral.pid();
    assert!(!pid_alive(first_pid), "one-shot process reaped after close");
    let second_texts = open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["one-shot-b"], None),
    )
    .await;
    assert!(second_texts[0].contains("one-shot-b"));
    assert_eq!(
        ephemeral.pids().len(),
        2,
        "every ephemeral open spawns a new process"
    );
    assert_ne!(first_pid, ephemeral.pid());
    assert!(!pid_alive(ephemeral.pid()));
    transport
        .close_pool()
        .await
        .expect("ephemeral close_pool is a no-op");
    transport
        .shutdown()
        .await
        .expect("ephemeral shutdown is a no-op");
    let zero = fixture("multiplex", "zeroslots").with(|config| config.max_sessions_per_process = 0);
    assert!(!zero.config.pooling_enabled());
    let zero_transport = zero.transport();
    open_and_drain(
        &zero_transport,
        open_request("ws_1", "sesn_1", &["zero-a"], None),
    )
    .await;
    open_and_drain(
        &zero_transport,
        open_request("ws_1", "sesn_1", &["zero-b"], None),
    )
    .await;
    assert_eq!(
        zero.distinct_pids(),
        2,
        "max_sessions_per_process=0 forces one-shot"
    );
    assert!(!pid_alive(zero.pid()));
    zero_transport
        .close_pool()
        .await
        .expect("zero-slot close_pool");
}

#[tokio::test]
async fn close_pool_and_shutdown_reap_the_idle_process() {
    let fx = fixture("multiplex", "closepool");
    let transport = fx.transport();
    open_and_drain(
        &transport,
        open_request("ws_1", "sesn_1", &["pooled-round"], None),
    )
    .await;
    let idle_pid = fx.pid();
    assert!(
        pid_alive(idle_pid),
        "completed session keeps its process warm"
    );
    transport.close_pool().await.expect("close pool");
    assert!(!pid_alive(idle_pid), "close_pool kills the idle process");
    assert_eq!(fx.pids().len(), 1);
    let texts = open_and_drain(
        &transport,
        open_request(
            "ws_1",
            "sesn_1",
            &["round-after-close"],
            Some(&["incremental-dropped"]),
        ),
    )
    .await;
    assert_eq!(fx.distinct_pids(), 2, "bindings cleared, fresh process");
    assert_eq!(fx.calls("initialize").len(), 2);
    assert_eq!(fx.calls("session/new").len(), 2);
    assert_eq!(fx.last_text(), "round-after-close");
    assert!(texts[0].contains("round-after-close"));
    let warm_pid = fx.pid();
    let dyn_transport: &dyn AcpTransport = &transport;
    dyn_transport.shutdown().await.expect("trait shutdown");
    assert!(
        !pid_alive(warm_pid),
        "trait shutdown kills the warm process"
    );
}
