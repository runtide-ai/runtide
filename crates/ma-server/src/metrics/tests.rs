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
    let text = metrics.render_prometheus_with_pools(
        Some(PoolStats {
            size: 4,
            idle: 2,
            max: 10,
        }),
        Some(PoolStats {
            size: 1,
            idle: 1,
            max: 4,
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
