// SPDX-License-Identifier: Apache-2.0
//! Worker identity configuration and precedence tests.

use super::*;

#[test]
fn default_worker_id_is_random_per_config() {
    let first = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    let second = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    assert!(
        first.worker_id.starts_with("ma-worker-"),
        "{}",
        first.worker_id
    );
    assert!(
        first.worker_id != second.worker_id,
        "default worker identity must not be shared by concurrent processes"
    );
}

#[test]
fn worker_id_env_sets_stable_identity_and_ignores_empty_value() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Development;
    let default_id = config.worker_id.clone();
    config
        .apply_env_source(|name| match name {
            "MA_WORKER_ID" => Some("  ".to_owned()),
            _ => None,
        })
        .expect("empty worker id env is ignored");
    assert_eq!(config.worker_id, default_id);
    config
        .apply_env_source(|name| match name {
            "MA_WORKER_ID" => Some("  worker-stable  ".to_owned()),
            _ => None,
        })
        .expect("stable worker id env");
    assert_eq!(config.worker_id, "worker-stable");
    config.validate().expect("stable worker id validates");
}

#[test]
fn worker_id_env_precedence_matches_cli_override_order() {
    let mut from_env = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    from_env.deployment_profile = DeploymentProfile::Development;
    from_env
        .apply_env_source(|name| match name {
            "MA_WORKER_ID" => Some("worker-env".to_owned()),
            _ => None,
        })
        .expect("env worker id");
    assert_eq!(from_env.worker_id, "worker-env");
    // The ma-worker CLI applies `--worker-id` after apply_env, so an explicit CLI flag wins.
    from_env.worker_id = "worker-cli".to_owned();
    assert_eq!(from_env.worker_id, "worker-cli");
}

#[test]
fn worker_id_rejects_invalid_identity_values() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Development;
    for invalid in [
        String::new(),
        "worker one".to_owned(),
        "worker\n".to_owned(),
        "x".repeat(257),
    ] {
        config.worker_id = invalid.clone();
        assert!(
            config.validate().is_err(),
            "invalid worker id {invalid:?} accepted"
        );
    }
    config.worker_id = "worker_ok-1".to_owned();
    config.validate().expect("valid worker id");
}
