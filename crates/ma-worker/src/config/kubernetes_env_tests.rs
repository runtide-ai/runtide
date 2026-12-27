// SPDX-License-Identifier: Apache-2.0
//! Kubernetes sandbox environment parsing and validation tests.

use std::path::PathBuf;

use super::kubernetes::validate_kubernetes_api_url;
use super::*;
use crate::sandbox::LocalSandboxOptions;

fn kubernetes_env(name: &str) -> Option<String> {
    match name {
        "MA_DEPLOYMENT_PROFILE" => Some("production".to_owned()),
        "MA_SANDBOX_PROVIDER" => Some("kubernetes".to_owned()),
        "MA_SANDBOX_KUBERNETES_IMAGE" => Some("registry.example.test/sandbox:1".to_owned()),
        "MA_SANDBOX_KUBERNETES_NAMESPACE" => Some("runtide-sandboxes".to_owned()),
        "MA_SANDBOX_KUBERNETES_API_URL" => Some("https://kubernetes.default.svc".to_owned()),
        "MA_SANDBOX_KUBERNETES_TOKEN_FILE" => Some("/run/secrets/token".to_owned()),
        "MA_SANDBOX_KUBERNETES_CA_CERT_FILE" => Some("/run/secrets/ca.crt".to_owned()),
        "MA_SANDBOX_KUBERNETES_WORK_VOLUME" => Some("pvc:runtide-work".to_owned()),
        "MA_SANDBOX_KUBERNETES_NODE_NAME" => Some("worker-node-1".to_owned()),
        "MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED" => Some("true".to_owned()),
        _ => None,
    }
}

#[test]
fn apply_env_source_reads_kubernetes_settings() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config
        .apply_env_source(kubernetes_env)
        .expect("kubernetes env");
    assert_eq!(config.sandbox_provider, SandboxProvider::Kubernetes);
    assert_eq!(
        config.sandbox_kubernetes_image.as_deref(),
        Some("registry.example.test/sandbox:1")
    );
    assert_eq!(config.sandbox_kubernetes_namespace, "runtide-sandboxes");
    assert_eq!(
        config.sandbox_kubernetes_api_url,
        "https://kubernetes.default.svc"
    );
    assert_eq!(
        config.sandbox_kubernetes_token_file,
        PathBuf::from("/run/secrets/token")
    );
    assert_eq!(
        config.sandbox_kubernetes_ca_cert_file,
        Some(PathBuf::from("/run/secrets/ca.crt"))
    );
    assert_eq!(
        config.sandbox_kubernetes_work_volume,
        Some(KubernetesWorkVolume::PersistentVolumeClaim {
            claim_name: "runtide-work".to_owned(),
        })
    );
    assert_eq!(
        config.sandbox_kubernetes_node_name.as_deref(),
        Some("worker-node-1")
    );
    assert!(config.sandbox_kubernetes_quota_enforcement_acknowledged);
    config
        .validate()
        .expect("valid kubernetes production config");
    let options = config
        .kubernetes_sandbox_options(LocalSandboxOptions::default())
        .expect("options");
    assert_eq!(options.namespace, "runtide-sandboxes");
    assert!(!options.allow_insecure_http);
    assert!(!format!("{config:?}").contains("ma_env_key"));
}

#[test]
fn kubernetes_host_path_volume_requires_matching_work_root_and_node() {
    let work_root = PathBuf::from("/var/lib/runtide/work");
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = SandboxProvider::Kubernetes;
    config.work_root = work_root.clone();
    config.sandbox_kubernetes_image = Some("alpine:3.20".to_owned());
    config.sandbox_kubernetes_namespace = "runtide-sandboxes".to_owned();
    config.sandbox_kubernetes_work_volume = Some(KubernetesWorkVolume::HostPath {
        path: "/var/lib/runtide/work".to_owned(),
    });
    config.sandbox_kubernetes_node_name = Some("node-1".to_owned());
    config.sandbox_kubernetes_quota_enforcement_acknowledged = true;
    config.validate().expect("valid hostPath config");

    let mut missing_node = config.clone();
    missing_node.sandbox_kubernetes_node_name = None;
    let error = missing_node
        .validate()
        .expect_err("hostPath requires node name");
    assert!(
        error
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_NODE_NAME"),
        "{error}"
    );

    let mut mismatched = config;
    mismatched.sandbox_kubernetes_work_volume = Some(KubernetesWorkVolume::HostPath {
        path: "/other".to_owned(),
    });
    assert!(mismatched.validate().is_err());
}

#[test]
fn rejects_invalid_kubernetes_settings_and_proxied_egress() {
    let base = || {
        let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
        config
            .apply_env_source(kubernetes_env)
            .expect("kubernetes env");
        config
    };
    let mut missing_image = base();
    missing_image.sandbox_kubernetes_image = None;
    assert!(
        missing_image
            .validate()
            .expect_err("image required")
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_IMAGE")
    );
    let mut bad_namespace = base();
    bad_namespace.sandbox_kubernetes_namespace = "Bad_NS".to_owned();
    assert!(
        bad_namespace
            .validate()
            .expect_err("namespace validated")
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_NAMESPACE")
    );
    let mut plaintext_api = base();
    plaintext_api.sandbox_kubernetes_api_url = "http://kubernetes.default.svc".to_owned();
    assert!(
        plaintext_api
            .validate()
            .expect_err("production requires https api")
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_API_URL")
    );
    let mut missing_volume = base();
    missing_volume.sandbox_kubernetes_work_volume = None;
    assert!(
        missing_volume
            .validate()
            .expect_err("volume required")
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_WORK_VOLUME")
    );
    let mut unacknowledged = base();
    unacknowledged.sandbox_kubernetes_quota_enforcement_acknowledged = false;
    assert!(
        unacknowledged
            .validate()
            .expect_err("acknowledgement required")
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED")
    );
    let mut proxied = base();
    proxied.sandbox_container_egress = SandboxEgressMode::Proxied;
    proxied.sandbox_container_egress_host_gateway_firewall_acknowledged = true;
    assert!(
        proxied
            .validate()
            .expect_err("kubernetes rejects proxied egress")
            .to_string()
            .contains("container sandbox provider")
    );
    let mut invalid = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    let error = invalid
        .apply_env_source(|name| match name {
            "MA_SANDBOX_PROVIDER" => Some("kubernetes".to_owned()),
            "MA_SANDBOX_KUBERNETES_WORK_VOLUME" => Some("nope".to_owned()),
            _ => None,
        })
        .expect_err("invalid work volume env");
    assert!(
        error
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_WORK_VOLUME"),
        "{error}"
    );
    let mut boolean = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    let error = boolean
        .apply_env_source(|name| {
            (name == "MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED")
                .then(|| "maybe".to_owned())
        })
        .expect_err("invalid boolean");
    assert!(
        error
            .to_string()
            .contains("MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED"),
        "{error}"
    );
    let mut development = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    development.deployment_profile = DeploymentProfile::Development;
    development.sandbox_provider = SandboxProvider::Kubernetes;
    development.sandbox_kubernetes_image = Some("alpine:3.20".to_owned());
    development.sandbox_kubernetes_namespace = "runtide-sandboxes".to_owned();
    development.sandbox_kubernetes_api_url = "http://127.0.0.1:6443".to_owned();
    development.sandbox_kubernetes_work_volume =
        Some(KubernetesWorkVolume::PersistentVolumeClaim {
            claim_name: "runtide-work".to_owned(),
        });
    development.sandbox_kubernetes_quota_enforcement_acknowledged = true;
    development
        .validate()
        .expect("development loopback http API allowed");
    let options = development
        .kubernetes_sandbox_options(LocalSandboxOptions::default())
        .expect("development options");
    assert!(options.allow_insecure_http);
    assert_eq!(
        SandboxProvider::parse("kubernetes").expect("kubernetes"),
        SandboxProvider::Kubernetes
    );
    assert_eq!(SandboxProvider::Kubernetes.as_str(), "kubernetes");
}

#[test]
fn kubernetes_api_url_rejections_keep_their_exact_wording_and_order() {
    for (raw, profile, expected) in [
        (
            "not a url",
            DeploymentProfile::Development,
            "must be a valid URL",
        ),
        (
            "https://user@kubernetes.default.svc",
            DeploymentProfile::Development,
            "must not contain credentials",
        ),
        (
            "https://kubernetes.default.svc/versions?watch=1",
            DeploymentProfile::Development,
            "must not contain a query string or fragment",
        ),
        (
            "https://kubernetes.default.svc/versions",
            DeploymentProfile::Development,
            "must not contain a path",
        ),
        (
            "http://kubernetes.default.svc",
            DeploymentProfile::Production,
            "must use https in the production deployment profile",
        ),
        (
            "http://kubernetes.default.svc",
            DeploymentProfile::Development,
            "may use http only for localhost in the development deployment profile",
        ),
        (
            "ws://kubernetes.default.svc",
            DeploymentProfile::Development,
            "must use https",
        ),
    ] {
        assert_eq!(
            validate_kubernetes_api_url(raw, profile).err(),
            Some(expected.to_owned()),
            "{raw}"
        );
    }
    for allowed in [
        "https://kubernetes.default.svc",
        "http://127.0.0.1:6443",
        "http://localhost:6443",
        "http://[::1]:6443",
    ] {
        assert!(
            validate_kubernetes_api_url(allowed, DeploymentProfile::Development).is_ok(),
            "{allowed} should be allowed"
        );
    }
}
