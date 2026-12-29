// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn prometheus_rendering_reports_counters_gauges_and_histogram() {
    let metrics = Metrics::new();
    {
        let _in_flight = metrics.track_in_flight();
        metrics.sse_started();
        assert!(
            metrics
                .render_prometheus()
                .contains("runtide_http_requests_in_flight 1\n")
        );
        metrics.record_request(200, Duration::from_millis(5));
        metrics.record_request(500, Duration::from_millis(50));
        metrics.record_request(429, Duration::from_secs(20));
        metrics.sse_finished();
    }
    let text = metrics.render_prometheus();
    assert!(text.contains("# TYPE runtide_http_requests_total counter"));
    assert!(text.contains("runtide_http_requests_total 3\n"));
    assert!(text.contains("runtide_http_errors_total 2\n"));
    assert!(text.contains("runtide_http_rate_limited_total 1\n"));
    assert!(text.contains("runtide_http_requests_in_flight 0\n"));
    assert!(text.contains("runtide_sse_streams_active 0\n"));
    assert!(text.contains("runtide_http_request_duration_seconds_bucket{le=\"0.005\"} 1\n"));
    assert!(text.contains("runtide_http_request_duration_seconds_bucket{le=\"0.05\"} 2\n"));
    assert!(text.contains("runtide_http_request_duration_seconds_bucket{le=\"+Inf\"} 3\n"));
    assert!(text.contains("runtide_http_request_duration_seconds_count 3\n"));
    assert!(text.contains("runtide_http_request_duration_seconds_sum "));
}

#[test]
fn dropped_metric_guards_release_active_gauges() {
    let metrics = Metrics::new();
    drop(metrics.track_in_flight());
    drop(metrics.track_harness_run());
    let text = metrics.render_prometheus();
    assert!(text.contains("runtide_http_requests_in_flight 0\n"));
    assert!(text.contains("runtide_harness_runs_active 0\n"));
    assert!(text.contains("runtide_harness_runs_total 0\n"));
}

#[test]
fn prometheus_rendering_reports_interrupt_check_counters() {
    let metrics = Metrics::new();
    metrics.record_interrupt_check(true);
    metrics.record_interrupt_check(false);
    let text = metrics.render_prometheus();
    assert!(text.contains("# TYPE runtide_harness_interrupt_checks_total counter"));
    assert!(text.contains("runtide_harness_interrupt_checks_total 2\n"));
    assert!(text.contains("# TYPE runtide_harness_interrupt_db_checks_total counter"));
    assert!(text.contains("runtide_harness_interrupt_db_checks_total 1\n"));
}

#[test]
fn prometheus_rendering_reports_capacity_and_pool_metrics() {
    let metrics = Metrics::new();
    metrics.record_event_append(3, Duration::from_millis(10));
    metrics.record_event_append(2, Duration::from_millis(200));
    let first_run = metrics.track_harness_run();
    let second_run = metrics.track_harness_run();
    let text_before_finish = metrics.render_prometheus();
    assert!(text_before_finish.contains("runtide_harness_runs_active 2\n"));
    first_run.finish();
    second_run.finish();
    metrics.record_worker_poll(Duration::from_millis(5));
    metrics.record_worker_heartbeat(Duration::from_millis(25));
    let mut primary_wait = [0_u64; 12];
    primary_wait[1] = 1;
    let text = metrics.render_prometheus_with_pools(
        Some(PoolStats {
            size: 4,
            idle: 2,
            max: 10,
            acquire_wait: ma_store::PoolAcquireWaitStats {
                buckets: primary_wait,
                total_micros: 750,
                count: 1,
            },
        }),
        Some(PoolStats {
            size: 1,
            idle: 1,
            max: 4,
            acquire_wait: ma_store::PoolAcquireWaitStats::default(),
        }),
    );
    assert!(text.contains("# TYPE runtide_events_appended_total counter"));
    assert!(text.contains("runtide_events_appended_total 5\n"));
    assert!(text.contains("# TYPE runtide_event_append_duration_seconds histogram"));
    assert!(text.contains("runtide_event_append_duration_seconds_count 2\n"));
    assert!(text.contains("runtide_event_append_duration_seconds_bucket{le=\"0.01\"} 1\n"));
    assert!(text.contains("runtide_event_append_duration_seconds_bucket{le=\"0.25\"} 2\n"));
    assert!(text.contains("# TYPE runtide_harness_runs_total counter"));
    assert!(text.contains("runtide_harness_runs_total 2\n"));
    assert!(text.contains("# TYPE runtide_harness_run_duration_seconds histogram"));
    assert!(text.contains("runtide_harness_run_duration_seconds_count 2\n"));
    assert!(text.contains("# TYPE runtide_harness_runs_active gauge"));
    assert!(text.contains("runtide_harness_runs_active 0\n"));
    assert!(text.contains("# TYPE runtide_worker_polls_total counter"));
    assert!(text.contains("runtide_worker_polls_total 1\n"));
    assert!(text.contains("# TYPE runtide_worker_poll_duration_seconds histogram"));
    assert!(text.contains("runtide_worker_poll_duration_seconds_count 1\n"));
    assert!(text.contains("# TYPE runtide_worker_heartbeats_total counter"));
    assert!(text.contains("runtide_worker_heartbeats_total 1\n"));
    assert!(text.contains("# TYPE runtide_worker_heartbeat_duration_seconds histogram"));
    assert!(text.contains("runtide_worker_heartbeat_duration_seconds_count 1\n"));
    assert!(text.contains("# TYPE runtide_db_pool_connections gauge"));
    assert!(text.contains("runtide_db_pool_connections{pool=\"primary\",state=\"size\"} 4\n"));
    assert!(text.contains("runtide_db_pool_connections{pool=\"primary\",state=\"idle\"} 2\n"));
    assert!(text.contains("runtide_db_pool_connections{pool=\"primary\",state=\"max\"} 10\n"));
    assert!(text.contains("runtide_db_pool_connections{pool=\"lock\",state=\"size\"} 1\n"));
    assert!(text.contains("runtide_db_pool_connections{pool=\"lock\",state=\"idle\"} 1\n"));
    assert!(text.contains("runtide_db_pool_connections{pool=\"lock\",state=\"max\"} 4\n"));
    assert!(text.contains("# TYPE runtide_db_pool_acquire_wait_seconds histogram"));
    assert!(text.contains(
        "runtide_db_pool_acquire_wait_seconds_bucket{pool=\"primary\",le=\"0.0005\"} 0\n"
    ));
    assert!(text.contains(
        "runtide_db_pool_acquire_wait_seconds_bucket{pool=\"primary\",le=\"0.001\"} 1\n"
    ));
    assert!(
        text.contains(
            "runtide_db_pool_acquire_wait_seconds_bucket{pool=\"primary\",le=\"+Inf\"} 1\n"
        )
    );
    assert!(text.contains("runtide_db_pool_acquire_wait_seconds_sum{pool=\"primary\"} 0.000750\n"));
    assert!(text.contains("runtide_db_pool_acquire_wait_seconds_count{pool=\"primary\"} 1\n"));
    assert!(text.contains("runtide_db_pool_acquire_wait_seconds_count{pool=\"lock\"} 0\n"));
}

#[test]
fn prometheus_rendering_reports_isolation_profile_and_marker_match() {
    let metrics = Metrics::new();
    let text = metrics.render_prometheus_with_pools_and_isolation(
        None,
        None,
        Some(("owner_scoped", true)),
    );
    assert!(text.contains("# TYPE runtide_isolation_profile gauge"));
    assert!(text.contains("runtide_isolation_profile{profile=\"owner_scoped\"} 1\n"));
    assert!(text.contains("# TYPE runtide_isolation_profile_matches_db_marker gauge"));
    assert!(text.contains("runtide_isolation_profile_matches_db_marker 1\n"));

    let stale = metrics.render_prometheus_with_pools_and_isolation(
        None,
        None,
        Some(("workspace_shared", false)),
    );
    assert!(stale.contains("runtide_isolation_profile{profile=\"workspace_shared\"} 1\n"));
    assert!(stale.contains("runtide_isolation_profile_matches_db_marker 0\n"));
}

#[test]
fn prometheus_rendering_reports_launcher_and_worker_launch_metrics() {
    use ma_store::worker_launch::{WorkerLaunchStateCounts, WorkerLaunchStats};

    let metrics = Metrics::new();
    metrics.record_launcher_operation("claims", "ok");
    metrics.record_launcher_operation("claims", "launch_lease_lost");
    metrics.record_worker_launch_request("desired_state", "ok");
    metrics.record_worker_launch_admission("quota");
    metrics.record_worker_launch_claim("claimed");
    metrics.record_worker_launch_report("worker_failed", "accepted");
    metrics.record_worker_launch_credential("issue");
    metrics.record_worker_launch_credential("revoke");
    metrics.record_worker_launch_transition("requested", "provisioning");
    metrics.record_worker_launch_transition("provisioning", "failed");
    metrics.record_worker_launch_presence_expired(2);
    metrics.observe_worker_launch_backoff_seconds(1.5);
    metrics.observe_worker_launch_backoff_seconds(4.0);
    let stats = WorkerLaunchStats {
        counts: WorkerLaunchStateCounts {
            requested: 1,
            provisioning: 2,
            online: 3,
            failed: 4,
            stopped: 5,
        },
        stuck_requested: 1,
        stuck_cleanup: 2,
    };
    let text =
        metrics.render_prometheus_with_pools_isolation_and_launch(None, None, None, Some(&stats));
    for expected in [
        "runtide_launcher_operations_total{operation=\"claims\",outcome=\"ok\"} 1\n",
        "runtide_launcher_operations_total{operation=\"claims\",outcome=\"launch_lease_lost\"} 1\n",
        "runtide_worker_launch_requests_total{route=\"desired_state\",outcome=\"ok\"} 1\n",
        "runtide_worker_launch_admission_total{outcome=\"quota\"} 1\n",
        "runtide_worker_launch_claims_total{outcome=\"claimed\"} 1\n",
        "runtide_worker_launch_report_total{event=\"worker_failed\",outcome=\"accepted\"} 1\n",
        "runtide_worker_launch_credentials_total{action=\"issue\"} 1\n",
        "runtide_worker_launch_credentials_total{action=\"revoke\"} 1\n",
        "runtide_worker_launch_transitions_total{from=\"requested\",to=\"provisioning\"} 1\n",
        "runtide_worker_launch_transitions_total{from=\"provisioning\",to=\"failed\"} 1\n",
        "runtide_worker_launch_presence_expired_total 2\n",
        "runtide_worker_launch_backoff_seconds_bucket{le=\"2\"} 1\n",
        "runtide_worker_launch_backoff_seconds_bucket{le=\"4\"} 2\n",
        "runtide_worker_launch_backoff_seconds_bucket{le=\"+Inf\"} 2\n",
        "runtide_worker_launch_backoff_seconds_sum 5.500000\n",
        "runtide_worker_launch_backoff_seconds_count 2\n",
        "runtide_worker_launch_active 6\n",
        "runtide_worker_launch_state{state=\"requested\"} 1\n",
        "runtide_worker_launch_state{state=\"provisioning\"} 2\n",
        "runtide_worker_launch_state{state=\"online\"} 3\n",
        "runtide_worker_launch_state{state=\"failed\"} 4\n",
        "runtide_worker_launch_state{state=\"stopped\"} 5\n",
        "runtide_worker_launch_stuck{kind=\"requested\"} 1\n",
        "runtide_worker_launch_stuck{kind=\"cleanup\"} 2\n",
    ] {
        assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
    }
    let without_stats = metrics.render_prometheus();
    assert!(without_stats.contains("runtide_launcher_operations_total"));
    assert!(without_stats.contains("runtide_worker_launch_presence_expired_total 2\n"));
    assert!(!without_stats.contains("runtide_worker_launch_active"));
}

#[test]
fn transport_connection_metrics_track_active_and_rejected() {
    let metrics = Metrics::new();
    let rendered = metrics.render_prometheus();
    assert!(rendered.contains("runtide_http_connections_active 0\n"));
    assert!(rendered.contains("runtide_http_connections_rejected_total 0\n"));
    {
        let _guard = metrics.track_connection();
        assert!(
            metrics
                .render_prometheus()
                .contains("runtide_http_connections_active 1\n")
        );
    }
    metrics.record_connection_rejected();
    let rendered = metrics.render_prometheus();
    assert!(rendered.contains("runtide_http_connections_active 0\n"));
    assert!(rendered.contains("runtide_http_connections_rejected_total 1\n"));
}

#[test]
fn metrics_token_requires_matching_bearer_when_configured() {
    assert!(metrics_authorized(None, None));
    assert!(metrics_authorized(None, Some("  ")));
    assert!(metrics_authorized(Some("anything"), None));
    assert!(!metrics_authorized(None, Some("secret")));
    assert!(!metrics_authorized(Some("Basic abc"), Some("secret")));
    assert!(!metrics_authorized(Some("Bearer wrong"), Some("secret")));
    assert!(metrics_authorized(Some("Bearer secret"), Some("secret")));
}
