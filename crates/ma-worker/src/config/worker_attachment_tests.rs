// SPDX-License-Identifier: Apache-2.0
//! Worker attachment cap configuration and provider-cap validation tests.

use super::*;

fn development_config() -> WorkerConfig {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Development;
    config
}

fn container_config(cap: usize, concurrency: usize) -> WorkerConfig {
    let mut config = development_config();
    config.sandbox_provider = SandboxProvider::Container;
    config.sandbox_container_image = Some("alpine:3.20".to_owned());
    config.sandbox_container_session_max_containers = cap;
    config.concurrency = concurrency;
    config
}

fn kubernetes_config(cap: usize, concurrency: usize) -> WorkerConfig {
    let mut config = development_config();
    config.sandbox_provider = SandboxProvider::Kubernetes;
    config.sandbox_kubernetes_image = Some("alpine:3.20".to_owned());
    config.sandbox_kubernetes_namespace = "runtide-sandboxes".to_owned();
    config.work_root = PathBuf::from("/tmp/runtide-work");
    config.sandbox_kubernetes_work_volume = Some(KubernetesWorkVolume::HostPath {
        path: "/tmp/runtide-work".to_owned(),
    });
    config.sandbox_kubernetes_node_name = Some("node-1".to_owned());
    config.sandbox_kubernetes_quota_enforcement_acknowledged = true;
    config.sandbox_container_session_max_containers = cap;
    config.concurrency = concurrency;
    config
}

#[test]
fn max_attachments_defaults_to_max_eight_or_concurrency() {
    let mut config = development_config();
    config.concurrency = 1;
    assert_eq!(config.effective_max_attachments().expect("default"), 8);
    config.concurrency = 8;
    assert_eq!(config.effective_max_attachments().expect("default"), 8);
    config.concurrency = 12;
    assert_eq!(config.effective_max_attachments().expect("default"), 12);
    assert!(config.max_attachments.is_none());
    config.validate().expect("local provider has no finite cap");
}

#[test]
fn max_attachments_env_parses_positive_values_and_cli_wins() {
    let mut config = development_config();
    config
        .apply_env_source(|name| (name == "MA_WORKER_MAX_ATTACHMENTS").then(|| "16".to_owned()))
        .expect("max attachments env");
    assert_eq!(config.max_attachments, Some(16));
    assert_eq!(config.effective_max_attachments().expect("explicit"), 16);
    config.max_attachments = Some(3);
    assert_eq!(config.effective_max_attachments().expect("override"), 3);
    for value in ["0", "-1", "many"] {
        let mut invalid = development_config();
        let error = invalid
            .apply_env_source(|name| {
                (name == "MA_WORKER_MAX_ATTACHMENTS").then(|| value.to_owned())
            })
            .expect_err("invalid max attachments rejected");
        assert!(
            error.to_string().contains("MA_WORKER_MAX_ATTACHMENTS"),
            "{error}"
        );
        assert!(error.to_string().contains("positive integer"), "{error}");
    }
}

#[test]
fn explicit_max_attachments_below_concurrency_or_above_provider_cap_fails() {
    let mut explicit = container_config(8, 4);
    explicit.max_attachments = Some(8);
    explicit.validate().expect("explicit cap within bounds");
    explicit.max_attachments = Some(3);
    let error = explicit.validate().expect_err("below concurrency");
    assert!(
        error.to_string().contains("MA_WORKER_MAX_ATTACHMENTS"),
        "{error}"
    );
    assert!(
        error.to_string().contains("MA_WORKER_CONCURRENCY"),
        "{error}"
    );
    explicit.max_attachments = Some(9);
    let error = explicit.validate().expect_err("above provider cap");
    assert!(
        error.to_string().contains("MA_WORKER_MAX_ATTACHMENTS"),
        "{error}"
    );
    assert!(
        error.to_string().contains("provider session container cap"),
        "{error}"
    );
}

#[test]
fn unset_default_above_provider_cap_clamps_and_fails_when_below_concurrency() {
    let clamped = container_config(3, 1);
    clamped.validate().expect("clamped default remains valid");
    assert_eq!(clamped.effective_max_attachments().expect("clamped"), 3);

    let below = container_config(3, 4);
    let error = below
        .validate()
        .expect_err("clamp would fall below concurrency");
    assert!(
        error.to_string().contains("below MA_WORKER_CONCURRENCY"),
        "{error}"
    );

    let kubernetes = kubernetes_config(4, 2);
    kubernetes.validate().expect("kubernetes shared cap clamps");
    assert_eq!(kubernetes.effective_max_attachments().expect("clamped"), 4);
    let mut kubernetes_fail = kubernetes_config(2, 3);
    let error = kubernetes_fail
        .validate()
        .expect_err("kubernetes shared cap enforced");
    assert!(
        error.to_string().contains("below MA_WORKER_CONCURRENCY"),
        "{error}"
    );
    kubernetes_fail.max_attachments = Some(5);
    let error = kubernetes_fail
        .validate()
        .expect_err("explicit cap above kubernetes provider cap");
    assert!(
        error.to_string().contains("provider session container cap"),
        "{error}"
    );
}

#[test]
fn debug_reports_max_attachments_without_secret_leakage() {
    let mut config = development_config();
    config.max_attachments = Some(9);
    let debug = format!("{config:?}");
    assert!(debug.contains("max_attachments: Some(9)"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
}
