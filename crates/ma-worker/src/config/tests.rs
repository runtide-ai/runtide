// SPDX-License-Identifier: Apache-2.0
//! Worker configuration tests.

use super::*;

#[test]
fn parses_log_format_values() {
    assert_eq!(LogFormat::parse("text").expect("text"), LogFormat::Text);
    assert_eq!(LogFormat::parse(" json ").expect("json"), LogFormat::Json);
    assert!(LogFormat::parse("yaml").is_err());
    assert_eq!(LogFormat::Text.as_str(), "text");
    assert_eq!(LogFormat::Json.as_str(), "json");
}

#[test]
fn validates_defaults_and_rejects_invalid_values() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    assert_eq!(config.deployment_profile, DeploymentProfile::Production);
    assert_eq!(config.sandbox_provider, SandboxProvider::Local);
    assert_eq!(config.concurrency, 1);
    assert!(format!("{config:?}").contains("concurrency: 1"));
    assert!(config.validate().is_err());
    config.deployment_profile = DeploymentProfile::Development;
    config.validate().expect("valid development profile");
    let mut invalid = config.clone();
    invalid.base_url = "ftp://example.test".to_owned();
    assert!(invalid.validate().is_err());
    let mut invalid = config.clone();
    invalid.heartbeat_interval_seconds = invalid.heartbeat_ttl_seconds as u64;
    assert!(invalid.validate().is_err());
    let mut invalid = config.clone();
    invalid.bash_timeout_ms = 0;
    assert!(invalid.validate().is_err());
    let mut invalid = config.clone();
    invalid.bash_timeout_ms = MAX_TOOL_TIMEOUT_MS + 1;
    assert!(invalid.validate().is_err());
    let mut valid = config.clone();
    valid.bash_timeout_ms = MAX_TOOL_TIMEOUT_MS;
    valid.validate().expect("max bash timeout is valid");
    let mut invalid = config.clone();
    invalid.poll_block_ms = 1_000;
    assert!(invalid.validate().is_err());
    let mut invalid = config.clone();
    invalid.reclaim_older_than_ms = 999;
    assert!(invalid.validate().is_err());
    let mut valid = config;
    valid.reclaim_older_than_ms = 1_000;
    valid.validate().expect("minimum reclaim window is valid");
}

#[test]
fn debug_redacts_environment_key() {
    let config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_super_secret_key");
    let debug = format!("{config:?}");
    assert!(
        !debug.contains("ma_env_super_secret_key"),
        "environment key leaked: {debug}"
    );
    assert!(debug.contains("environment_key: \"<redacted>\""), "{debug}");
}

#[test]
fn deployment_profile_and_sandbox_provider_admission() {
    let config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    assert!(
        matches!(config.validate(), Err(ConfigError::Invalid(message)) if message.contains("refuses the local sandbox"))
    );
    let mut production = config.clone();
    production.deployment_profile = DeploymentProfile::Production;
    production.sandbox_provider = SandboxProvider::Local;
    assert!(production.validate().is_err());
    let mut development = config.clone();
    development.deployment_profile = DeploymentProfile::Development;
    development.sandbox_provider = SandboxProvider::Local;
    development.validate().expect("development allows local");
    assert_eq!(
        DeploymentProfile::parse("production").expect("production"),
        DeploymentProfile::Production
    );
    assert_eq!(
        DeploymentProfile::parse("development").expect("development"),
        DeploymentProfile::Development
    );
    assert!(DeploymentProfile::parse("staging").is_none());
    assert_eq!(
        SandboxProvider::parse("local").expect("local"),
        SandboxProvider::Local
    );
    assert!(SandboxProvider::parse("docker").is_none());
    assert_eq!(DeploymentProfile::Production.as_str(), "production");
    assert_eq!(SandboxProvider::Local.as_str(), "local");
}

#[test]
fn apply_env_source_uses_defaults_and_rejects_invalid_values() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config.apply_env_source(|_| None).expect("defaults");
    assert_eq!(config.deployment_profile, DeploymentProfile::Production);
    assert_eq!(config.sandbox_provider, SandboxProvider::Local);
    let mut development = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    development
        .apply_env_source(|name| match name {
            "MA_DEPLOYMENT_PROFILE" => Some("development".to_owned()),
            "MA_SANDBOX_PROVIDER" => Some("local".to_owned()),
            _ => None,
        })
        .expect("development env");
    assert_eq!(
        development.deployment_profile,
        DeploymentProfile::Development
    );
    development.validate().expect("development allows local");
    let mut invalid = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    assert!(
            invalid
                .apply_env_source(
                    |name| (name == "MA_DEPLOYMENT_PROFILE").then(|| "staging".to_owned())
                )
                .is_err()
        );
    let mut invalid = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    assert!(
        invalid
            .apply_env_source(|name| (name == "MA_SANDBOX_PROVIDER").then(|| "docker".to_owned()))
            .is_err()
    );
}

#[test]
fn base_url_requires_https_in_production_and_blocks_invalid_components() {
    assert!(validate_base_url("https://api.example.test", DeploymentProfile::Production).is_ok());
    assert!(validate_base_url("http://127.0.0.1:8080", DeploymentProfile::Production).is_err());
    assert!(validate_base_url("http://localhost:8080", DeploymentProfile::Production).is_err());
    assert!(validate_base_url("http://127.0.0.1:8080", DeploymentProfile::Development).is_ok());
    assert!(validate_base_url("http://localhost:8080", DeploymentProfile::Development).is_ok());
    assert!(validate_base_url("http://[::1]:8080", DeploymentProfile::Development).is_ok());
    assert!(validate_base_url("http://example.test", DeploymentProfile::Development).is_err());
    for bad in [
        "",
        "ftp://example.test",
        "not a url",
        "https://user:pass@example.test",
        "https://user@example.test",
        "https://example.test/?x=1",
        "https://example.test/#frag",
    ] {
        assert!(
            validate_base_url(bad, DeploymentProfile::Development).is_err(),
            "{bad} should be rejected"
        );
    }
}

#[test]
fn base_url_rejections_keep_their_exact_wording_and_order() {
    let rejection = |raw: &str, profile| {
        validate_base_url(raw, profile)
            .err()
            .map(|error| error.to_string())
    };
    for (raw, profile, expected) in [
        ("", DeploymentProfile::Development, "base_url is required"),
        (
            "not a url",
            DeploymentProfile::Development,
            "base_url must be a valid URL",
        ),
        (
            "https://user@example.test",
            DeploymentProfile::Development,
            "base_url must not contain credentials",
        ),
        (
            "https://example.test/?x=1#frag",
            DeploymentProfile::Development,
            "base_url must not contain a query string",
        ),
        (
            "https://example.test/#frag",
            DeploymentProfile::Development,
            "base_url must not contain a fragment",
        ),
        (
            "http://127.0.0.1:8080",
            DeploymentProfile::Production,
            "base_url must use https in the production deployment profile",
        ),
        (
            "http://example.test",
            DeploymentProfile::Development,
            "base_url may use http only for localhost in the development deployment profile",
        ),
        (
            "ftp://example.test",
            DeploymentProfile::Development,
            "base_url must use http or https",
        ),
    ] {
        assert_eq!(rejection(raw, profile).as_deref(), Some(expected), "{raw}");
    }
}

#[test]
fn apply_env_source_reads_concurrency_without_hard_cap() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config
        .apply_env_source(|name| (name == "MA_WORKER_CONCURRENCY").then(|| "32".to_owned()))
        .expect("concurrency env");
    assert_eq!(config.concurrency, 32);
    let mut explicit = config.clone();
    explicit.deployment_profile = DeploymentProfile::Development;
    explicit.concurrency = 256;
    assert_eq!(explicit.concurrency, 256);
    explicit
        .validate()
        .expect("explicit override has no low cap");
    assert!(format!("{explicit:?}").contains("concurrency: 256"));
    for value in ["0", "-1", "many"] {
        let mut invalid = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
        let error = invalid
            .apply_env_source(|name| (name == "MA_WORKER_CONCURRENCY").then(|| value.to_owned()))
            .expect_err("invalid concurrency rejected");
        assert!(
            error.to_string().contains("MA_WORKER_CONCURRENCY"),
            "{error}"
        );
        assert!(error.to_string().contains("positive integer"), "{error}");
    }
    let mut zero = config;
    zero.deployment_profile = DeploymentProfile::Development;
    zero.concurrency = 0;
    let error = zero.validate().expect_err("zero concurrency rejected");
    assert!(error.to_string().contains("concurrency"), "{error}");
}

#[test]
fn container_provider_admission_and_defaults() {
    assert_eq!(
        SandboxProvider::parse("container").expect("container"),
        SandboxProvider::Container
    );
    assert_eq!(SandboxProvider::Container.as_str(), "container");
    let mut config = WorkerConfig::new("https://api.example.test", "env_1", "ma_env_key");
    assert_eq!(config.deployment_profile, DeploymentProfile::Production);
    assert_eq!(config.sandbox_container_runtime, "docker");
    assert_eq!(config.sandbox_container_cpus, 1.0);
    assert_eq!(config.sandbox_container_memory_mb, 512);
    assert_eq!(config.sandbox_container_pids_limit, 256);
    assert_eq!(config.sandbox_container_egress, SandboxEgressMode::None);
    config.sandbox_provider = SandboxProvider::Container;
    let error = config.validate().expect_err("image required");
    assert!(
        error.to_string().contains("MA_SANDBOX_CONTAINER_IMAGE"),
        "{error}"
    );
    config.sandbox_container_image = Some("alpine:3.20".to_owned());
    config.validate().expect("production admits container");
    let debug = format!("{config:?}");
    assert!(debug.contains("sandbox_container_image: Some(\"alpine:3.20\")"));
    assert!(debug.contains("sandbox_container_runtime: \"docker\""));
    assert!(debug.contains("<redacted>"));
    let mut development = config.clone();
    development.deployment_profile = DeploymentProfile::Development;
    development
        .validate()
        .expect("development admits container");
    development.sandbox_provider = SandboxProvider::Local;
    development.sandbox_container_image = None;
    development.validate().expect("development admits local");
    for (field, mutate) in [
        (
            "MA_SANDBOX_CONTAINER_RUNTIME",
            Box::new(|c: &mut WorkerConfig| c.sandbox_container_runtime = "nerdctl".to_owned())
                as Box<dyn Fn(&mut WorkerConfig)>,
        ),
        (
            "MA_SANDBOX_CONTAINER_CPUS",
            Box::new(|c: &mut WorkerConfig| c.sandbox_container_cpus = 0.0),
        ),
        (
            "MA_SANDBOX_CONTAINER_MEMORY_MB",
            Box::new(|c: &mut WorkerConfig| c.sandbox_container_memory_mb = 1),
        ),
        (
            "MA_SANDBOX_CONTAINER_PIDS_LIMIT",
            Box::new(|c: &mut WorkerConfig| c.sandbox_container_pids_limit = 0),
        ),
    ] {
        let mut invalid = config.clone();
        mutate(&mut invalid);
        let error = invalid.validate().expect_err("invalid container config");
        assert!(error.to_string().contains(field), "{error}");
    }
}

#[test]
fn apply_env_source_reads_stream_timeout_overrides() {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    config
        .apply_env_source(|name| match name {
            "MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS" => Some("7".to_owned()),
            "MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS" => Some("42".to_owned()),
            _ => None,
        })
        .expect("stream timeouts");
    assert_eq!(config.stream_connect_timeout_seconds, 7);
    assert_eq!(config.stream_idle_timeout_seconds, 42);
    let mut invalid = WorkerConfig::new("http://127.0.0.1:8080", "env_1", "ma_env_key");
    assert!(
        invalid
            .apply_env_source(|name| (name == "MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS")
                .then(|| "never".to_owned()))
            .is_err()
    );
    let mut zero = config.clone();
    zero.stream_connect_timeout_seconds = 0;
    assert!(zero.validate().is_err());
    let mut zero_idle = config;
    zero_idle.stream_idle_timeout_seconds = 0;
    assert!(zero_idle.validate().is_err());
}
