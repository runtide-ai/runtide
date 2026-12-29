// SPDX-License-Identifier: Apache-2.0
//! Environment worker auto-launch configuration defaults, bounds, and ratio rules.

use std::path::Path;

use ma_domain::LaunchBackoffConfig;
use ma_store::worker_launch::WorkerLaunchAdmissionConfig;

use super::super::database::ENV_DATABASE_URL;
use super::super::worker_launch::{
    ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS, ENV_WORKER_LAUNCH_BACKOFF_MAX_MS,
    ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE, ENV_WORKER_LAUNCH_DEFAULT_PROFILE,
    ENV_WORKER_LAUNCH_ENABLED, ENV_WORKER_LAUNCH_FAILURE_THRESHOLD, ENV_WORKER_LAUNCH_GLOBAL_CAP,
    ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS, ENV_WORKER_LAUNCH_LEASE_SECONDS,
    ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE, ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS,
    ENV_WORKER_LAUNCH_QUEUE_CAP, ENV_WORKER_LAUNCH_SWEEP_BATCH, ENV_WORKER_LAUNCH_SWEEP_SECONDS,
};
use super::super::{Config, ConfigError};
use super::lookup;

fn parse_extra(pairs: &[(&'static str, &'static str)]) -> Result<Config, ConfigError> {
    let mut all = vec![(ENV_DATABASE_URL, "postgres://db/runtide")];
    all.extend_from_slice(pairs);
    Config::from_source(lookup(&all))
}

#[test]
fn worker_launch_defaults_and_overrides_parse() {
    let config = parse_extra(&[]).expect("config");
    let worker_launch = &config.worker_launch;
    assert!(!worker_launch.enabled);
    assert_eq!(worker_launch.default_profile, "default");
    assert_eq!(worker_launch.max_active_per_workspace, 8);
    assert_eq!(worker_launch.global_cap, 32);
    assert_eq!(worker_launch.queue_cap, 128);
    assert_eq!(worker_launch.failure_threshold, 5);
    assert_eq!(worker_launch.backoff_initial_ms, 1_000);
    assert_eq!(worker_launch.backoff_max_ms, 600_000);
    assert_eq!(worker_launch.lease_seconds, 60);
    assert_eq!(worker_launch.presence_timeout_seconds, 30);
    assert_eq!(worker_launch.sweep_seconds, 15);
    assert_eq!(worker_launch.sweep_batch, 200);
    assert_eq!(worker_launch.change_limit_per_minute, 20);
    assert_eq!(worker_launch.history_retention_days, 30);
    assert_eq!(
        worker_launch.admission(),
        WorkerLaunchAdmissionConfig {
            default_max_active_per_workspace: 8,
            global_cap: 32,
            queue_cap: 128,
        }
    );
    assert_eq!(
        worker_launch.backoff(),
        LaunchBackoffConfig {
            initial_ms: 1_000,
            max_ms: 600_000,
            failure_threshold: 5,
        }
    );

    let config = parse_extra(&[
        (ENV_WORKER_LAUNCH_ENABLED, "true"),
        (ENV_WORKER_LAUNCH_DEFAULT_PROFILE, "docker-python"),
        (ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE, "0"),
        (ENV_WORKER_LAUNCH_GLOBAL_CAP, "4"),
        (ENV_WORKER_LAUNCH_QUEUE_CAP, "9"),
        (ENV_WORKER_LAUNCH_FAILURE_THRESHOLD, "2"),
        (ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS, "250"),
        (ENV_WORKER_LAUNCH_BACKOFF_MAX_MS, "5000"),
        (ENV_WORKER_LAUNCH_LEASE_SECONDS, "120"),
        (ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS, "40"),
        (ENV_WORKER_LAUNCH_SWEEP_SECONDS, "5"),
        (ENV_WORKER_LAUNCH_SWEEP_BATCH, "11"),
        (ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE, "3"),
        (ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS, "7"),
    ])
    .expect("override config");
    let worker_launch = &config.worker_launch;
    assert!(worker_launch.enabled);
    assert_eq!(worker_launch.default_profile, "docker-python");
    assert_eq!(worker_launch.max_active_per_workspace, 0);
    assert_eq!(worker_launch.global_cap, 4);
    assert_eq!(worker_launch.queue_cap, 9);
    assert_eq!(worker_launch.failure_threshold, 2);
    assert_eq!(worker_launch.backoff_initial_ms, 250);
    assert_eq!(worker_launch.backoff_max_ms, 5_000);
    assert_eq!(worker_launch.lease_seconds, 120);
    assert_eq!(worker_launch.presence_timeout_seconds, 40);
    assert_eq!(worker_launch.sweep_seconds, 5);
    assert_eq!(worker_launch.sweep_batch, 11);
    assert_eq!(worker_launch.change_limit_per_minute, 3);
    assert_eq!(worker_launch.history_retention_days, 7);
}

#[test]
fn worker_launch_rejects_invalid_combinations_and_names_variables() {
    let error = parse_extra(&[(ENV_WORKER_LAUNCH_LEASE_SECONDS, "59")])
        .expect_err("lease below ratio must fail");
    let message = error.to_string();
    assert!(
        message.contains(ENV_WORKER_LAUNCH_LEASE_SECONDS)
            && message.contains(ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS),
        "{message}"
    );

    let error = parse_extra(&[(ENV_WORKER_LAUNCH_LEASE_SECONDS, "14")])
        .expect_err("clamped lease below ratio must fail");
    let message = error.to_string();
    assert!(
        message.contains("got 14 (clamped to 15 within 15..=900)"),
        "{message}"
    );

    let error = parse_extra(&[
        (ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS, "2000"),
        (ENV_WORKER_LAUNCH_BACKOFF_MAX_MS, "1000"),
    ])
    .expect_err("backoff max below initial must fail");
    let message = error.to_string();
    assert!(
        message.contains(ENV_WORKER_LAUNCH_BACKOFF_MAX_MS)
            && message.contains(ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS),
        "{message}"
    );

    for (name, value) in [
        (ENV_WORKER_LAUNCH_FAILURE_THRESHOLD, "0"),
        (ENV_WORKER_LAUNCH_SWEEP_SECONDS, "0"),
        (ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS, "0"),
        (ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE, "-1"),
        (ENV_WORKER_LAUNCH_GLOBAL_CAP, "0"),
        (ENV_WORKER_LAUNCH_QUEUE_CAP, "0"),
        (ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE, "0"),
        (ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS, "0"),
        (ENV_WORKER_LAUNCH_DEFAULT_PROFILE, "Bad Profile!"),
        (ENV_WORKER_LAUNCH_ENABLED, "maybe"),
    ] {
        let error = parse_extra(&[(name, value)]).expect_err("invalid value must fail");
        assert!(
            matches!(error, ConfigError::Invalid { name: found, .. } if found == name),
            "{name}={value}: {error:?}"
        );
    }
}

#[test]
fn worker_launch_lease_clamps_at_both_boundaries() {
    let low = parse_extra(&[
        (ENV_WORKER_LAUNCH_LEASE_SECONDS, "14"),
        (ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS, "5"),
    ])
    .expect("low lease clamped");
    assert_eq!(low.worker_launch.lease_seconds, 15);

    let high =
        parse_extra(&[(ENV_WORKER_LAUNCH_LEASE_SECONDS, "901")]).expect("high lease clamped");
    assert_eq!(high.worker_launch.lease_seconds, 900);
}

fn config_source_contains(dir: &Path, needle: &str, hits: &mut usize) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let name = entry.file_name();
            if name != "tests" {
                config_source_contains(&path, needle, hits);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && let Ok(text) = std::fs::read_to_string(&path)
        {
            *hits += text.matches(needle).count();
        }
    }
}

#[test]
fn lease_presence_ratio_rule_lives_in_one_place() {
    let config_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/config");
    let mut hits = 0;
    config_source_contains(&config_dir, "saturating_mul(2)", &mut hits);
    assert_eq!(
        hits, 1,
        "the lease >= 2 * presence ratio rule must be defined once in ma-server::config"
    );
}

#[test]
fn doctor_worker_launch_check_reports_config_summary() {
    let config = parse_extra(&[(ENV_WORKER_LAUNCH_ENABLED, "true")]).expect("config");
    let check = crate::doctor::checks::check_worker_launch(&config);
    assert_eq!(check.name, "worker_launch");
    assert!(
        check.message.contains("enabled")
            && check.message.contains("default")
            && check.message.contains("per-workspace cap: 8")
            && check.message.contains("global cap: 32"),
        "{}",
        check.message
    );
    let disabled = parse_extra(&[]).expect("config");
    let check = crate::doctor::checks::check_worker_launch(&disabled);
    assert!(
        check.message.contains("disabled (manual-worker mode)"),
        "{}",
        check.message
    );
}
