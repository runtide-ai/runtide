// SPDX-License-Identifier: Apache-2.0
//! Container runtime environment parsing tests.

use super::*;

#[test]
fn apply_env_source_reads_container_settings() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config
        .apply_env_source(|name| match name {
            "MA_DEPLOYMENT_PROFILE" => Some("production".to_owned()),
            "MA_SANDBOX_PROVIDER" => Some("container".to_owned()),
            "MA_SANDBOX_CONTAINER_IMAGE" => Some("ghcr.io/example/runtime:1".to_owned()),
            "MA_SANDBOX_CONTAINER_RUNTIME" => Some("/usr/bin/podman".to_owned()),
            "MA_SANDBOX_CONTAINER_CPUS" => Some("2.5".to_owned()),
            "MA_SANDBOX_CONTAINER_MEMORY_MB" => Some("1024".to_owned()),
            "MA_SANDBOX_CONTAINER_PIDS_LIMIT" => Some("128".to_owned()),
            "MA_SANDBOX_CONTAINER_DISK_MB" => Some("2048".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS" => Some("none".to_owned()),
            "MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS" => Some("4".to_owned()),
            "MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS" => Some("90".to_owned()),
            "MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS" => Some("6".to_owned()),
            "DOCKER_HOST" => Some("unix:///run/user/10001/docker.sock".to_owned()),
            "CONTAINER_HOST" => Some("unix:///run/user/10001/podman/podman.sock".to_owned()),
            _ => None,
        })
        .expect("container env");
    assert_eq!(config.sandbox_provider, SandboxProvider::Container);
    assert_eq!(
        config.sandbox_container_image.as_deref(),
        Some("ghcr.io/example/runtime:1")
    );
    assert_eq!(config.sandbox_container_runtime, "/usr/bin/podman");
    assert_eq!(
        config.sandbox_container_docker_host.as_deref(),
        Some("unix:///run/user/10001/docker.sock")
    );
    assert_eq!(
        config.sandbox_container_container_host.as_deref(),
        Some("unix:///run/user/10001/podman/podman.sock")
    );
    assert_eq!(config.sandbox_container_cpus, 2.5);
    assert_eq!(config.sandbox_container_memory_mb, 1024);
    assert_eq!(config.sandbox_container_pids_limit, 128);
    assert_eq!(config.sandbox_container_disk_mb, 2048);
    assert_eq!(config.sandbox_container_egress, SandboxEgressMode::None);
    assert_eq!(config.sandbox_container_session_max_containers, 4);
    assert_eq!(config.sandbox_container_session_idle_timeout_seconds, 90);
    assert_eq!(config.sandbox_container_session_cleanup_timeout_seconds, 6);
    let policy = config.session_lifecycle_policy();
    assert_eq!(policy.max_containers_per_worker, 4);
    assert_eq!(policy.idle_timeout, Duration::from_secs(90));
    assert_eq!(policy.cleanup_timeout, Duration::from_secs(6));
    config.validate().expect("valid container env");
    for (name, value) in [
        ("MA_SANDBOX_CONTAINER_CPUS", "many"),
        ("MA_SANDBOX_CONTAINER_MEMORY_MB", "-1"),
        ("MA_SANDBOX_CONTAINER_PIDS_LIMIT", "lots"),
        ("MA_SANDBOX_CONTAINER_DISK_MB", "tiny"),
        ("MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS", "none"),
        ("MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS", "never"),
        (
            "MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS",
            "soon",
        ),
        ("MA_SANDBOX_CONTAINER_EGRESS", "bridge"),
    ] {
        let mut invalid = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
        let error = invalid
            .apply_env_source(|key| (key == name).then(|| value.to_owned()))
            .expect_err("invalid container env");
        assert!(error.to_string().contains(name), "{error}");
    }
}

#[test]
fn container_lifecycle_policy_rejects_zero_and_out_of_range_values() {
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    config.deployment_profile = DeploymentProfile::Development;
    config.sandbox_provider = SandboxProvider::Container;
    config.sandbox_container_image = Some("alpine:3.20".to_owned());
    config.sandbox_container_session_max_containers = 0;
    let error = config.validate().expect_err("zero containers rejected");
    assert!(error.to_string().contains("session"), "{error}");
    config.sandbox_container_session_max_containers = 4;
    config.sandbox_container_session_idle_timeout_seconds = 0;
    let error = config.validate().expect_err("zero idle timeout rejected");
    assert!(error.to_string().contains("session"), "{error}");
    config.sandbox_container_session_idle_timeout_seconds = 90;
    config.sandbox_container_session_cleanup_timeout_seconds = 0;
    let error = config
        .validate()
        .expect_err("zero cleanup timeout rejected");
    assert!(error.to_string().contains("session"), "{error}");
    config.sandbox_container_session_cleanup_timeout_seconds = 6;
    config.sandbox_container_disk_mb = 8;
    let error = config
        .validate()
        .expect_err("disk quota below range rejected");
    assert!(
        error.to_string().contains("MA_SANDBOX_CONTAINER_DISK_MB"),
        "{error}"
    );
    config.sandbox_container_disk_mb = 1024;
    config.validate().expect("valid lifecycle policy");
}

#[test]
fn apply_env_source_reads_proxied_egress_settings() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config
        .apply_env_source(|name| match name {
            "MA_DEPLOYMENT_PROFILE" => Some("development".to_owned()),
            "MA_SANDBOX_PROVIDER" => Some("container".to_owned()),
            "MA_SANDBOX_CONTAINER_IMAGE" => Some("alpine:3.20".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS" => Some("proxied".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST" => {
                Some("api.example.test,registry.example.test:8443".to_owned())
            }
            "MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP" => Some("true".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS" => Some("3".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_CONNECT_TIMEOUT_SECONDS" => Some("4".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_REQUEST_TIMEOUT_SECONDS" => Some("30".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS" => Some("16".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_MAX_HEADER_BYTES" => Some("8192".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_MAX_REQUEST_BYTES" => Some("1048576".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_MAX_RESPONSE_BYTES" => Some("2097152".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS" => Some("7200".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT" => Some("8443".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED" => {
                Some("true".to_owned())
            }
            _ => None,
        })
        .expect("proxied egress env");
    assert_eq!(config.sandbox_container_egress, SandboxEgressMode::Proxied);
    let egress = &config.sandbox_container_egress_config;
    assert_eq!(egress.allowed.len(), 2);
    assert!(
        egress
            .allowed
            .iter()
            .any(|entry| { entry.host() == "api.example.test" && entry.port() == 443 })
    );
    assert!(
        egress
            .allowed
            .iter()
            .any(|entry| { entry.host() == "registry.example.test" && entry.port() == 8443 })
    );
    assert!(egress.allow_plaintext_http);
    assert_eq!(egress.dns_timeout, Duration::from_secs(3));
    assert_eq!(egress.connect_timeout, Duration::from_secs(4));
    assert_eq!(egress.request_timeout, Duration::from_secs(30));
    assert_eq!(egress.max_connections, 16);
    assert_eq!(egress.max_header_bytes, 8192);
    assert_eq!(egress.max_request_bytes, 1_048_576);
    assert_eq!(egress.max_response_bytes, 2_097_152);
    assert_eq!(egress.ca_validity, Duration::from_secs(7200));
    config
        .validate()
        .expect("development proxied egress is valid");
    for (name, value) in [
        ("MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST", "203.0.113.10"),
        ("MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST", "*.example.test"),
        ("MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST", "api.example.test,"),
        (
            "MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST",
            "api.example.test:0",
        ),
        (
            "MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST",
            "api.example.test:notaport",
        ),
        ("MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP", "sometimes"),
        ("MA_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS", "never"),
        ("MA_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS", "many"),
        ("MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT", "notaport"),
        (
            "MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED",
            "maybe",
        ),
    ] {
        let mut invalid = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
        let error = invalid
            .apply_env_source(|key| (key == name).then(|| value.to_owned()))
            .expect_err("invalid proxied egress env");
        assert!(error.to_string().contains(name), "{error}");
    }
    let mut zero_port = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    zero_port
        .apply_env_source(|name| match name {
            "MA_DEPLOYMENT_PROFILE" => Some("development".to_owned()),
            "MA_SANDBOX_PROVIDER" => Some("container".to_owned()),
            "MA_SANDBOX_CONTAINER_IMAGE" => Some("alpine:3.20".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS" => Some("proxied".to_owned()),
            "MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED" => {
                Some("true".to_owned())
            }
            "MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT" => Some("0".to_owned()),
            _ => None,
        })
        .expect("env parses");
    let error = zero_port.validate().expect_err("zero proxy port rejected");
    assert!(
        error
            .to_string()
            .contains("MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT"),
        "{error}"
    );
}

#[test]
fn proxied_egress_rejects_production_http_and_out_of_range_bounds() {
    let mut production = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    production.sandbox_provider = SandboxProvider::Container;
    production.sandbox_container_image = Some("alpine:3.20".to_owned());
    production.sandbox_container_egress = SandboxEgressMode::Proxied;
    let error = production
        .validate()
        .expect_err("proxied egress requires firewall acknowledgement");
    assert!(
        error
            .to_string()
            .contains("MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED"),
        "{error}"
    );
    production.sandbox_container_egress_host_gateway_firewall_acknowledged = true;
    production
        .validate()
        .expect("production proxied egress is valid");
    production
        .sandbox_container_egress_config
        .allow_plaintext_http = true;
    let error = production
        .validate()
        .expect_err("production rejects plaintext http");
    assert!(
        error
            .to_string()
            .contains("MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP"),
        "{error}"
    );
    production
        .sandbox_container_egress_config
        .allow_plaintext_http = false;
    production.sandbox_container_egress_config.dns_timeout = Duration::from_millis(1);
    let error = production
        .validate()
        .expect_err("out-of-range timeout rejected");
    assert!(error.to_string().contains("dns_timeout"), "{error}");

    let mut local = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    local.deployment_profile = DeploymentProfile::Development;
    local.sandbox_provider = SandboxProvider::Local;
    local.sandbox_container_egress = SandboxEgressMode::Proxied;
    let error = local
        .validate()
        .expect_err("proxied egress requires container provider");
    assert!(
        error.to_string().contains("container sandbox provider"),
        "{error}"
    );
}
