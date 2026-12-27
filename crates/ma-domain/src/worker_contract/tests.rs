// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

use super::*;

#[test]
fn profile_and_provider_parsing_display_and_serde_agree() {
    assert_eq!(
        DeploymentProfile::parse("production"),
        Some(DeploymentProfile::Production)
    );
    assert_eq!(
        DeploymentProfile::parse("development"),
        Some(DeploymentProfile::Development)
    );
    assert_eq!(DeploymentProfile::parse("staging"), None);
    assert_eq!(DeploymentProfile::default(), DeploymentProfile::Production);
    assert_eq!(DeploymentProfile::Production.as_str(), "production");
    assert_eq!(DeploymentProfile::Development.to_string(), "development");
    assert_eq!(
        serde_json::to_string(&DeploymentProfile::Development).expect("serialize"),
        "\"development\""
    );
    assert_eq!(
        serde_json::from_str::<DeploymentProfile>("\"production\"").expect("deserialize"),
        DeploymentProfile::Production
    );

    assert_eq!(
        SandboxProvider::parse("local"),
        Some(SandboxProvider::Local)
    );
    assert_eq!(
        SandboxProvider::parse("container"),
        Some(SandboxProvider::Container)
    );
    assert_eq!(
        SandboxProvider::parse("kubernetes"),
        Some(SandboxProvider::Kubernetes)
    );
    assert_eq!(SandboxProvider::parse("docker"), None);
    assert_eq!(SandboxProvider::default(), SandboxProvider::Local);
    assert_eq!(SandboxProvider::Kubernetes.as_str(), "kubernetes");
    assert_eq!(SandboxProvider::Local.to_string(), "local");
    assert_eq!(
        serde_json::to_string(&SandboxProvider::Kubernetes).expect("serialize"),
        "\"kubernetes\""
    );
    assert_eq!(
        serde_json::from_str::<SandboxProvider>("\"container\"").expect("deserialize"),
        SandboxProvider::Container
    );
    assert!(!SandboxProvider::Local.is_isolation());
    assert!(SandboxProvider::Container.is_isolation());
    assert!(SandboxProvider::Kubernetes.is_isolation());
}

#[test]
fn invocation_renders_shared_flags_and_environment_names() {
    let invocation = WorkerInvocation {
        base_url: "http://127.0.0.1:8080".to_owned(),
        environment_id: "env_1".to_owned(),
        worker_id: "worker-1".to_owned(),
        environment_key_file: PathBuf::from("/tmp/credential"),
        deployment_profile: DeploymentProfile::Development,
        sandbox_provider: SandboxProvider::Local,
    };
    let argv = invocation.argv();
    let argv: Vec<&str> = argv.iter().filter_map(|arg| arg.to_str()).collect();
    assert_eq!(
        argv,
        vec![
            "--base-url",
            "http://127.0.0.1:8080",
            "--environment-id",
            "env_1",
            "--worker-id",
            "worker-1",
            "--environment-key-file",
            "/tmp/credential",
            "--deployment-profile",
            "development",
            "--sandbox-provider",
            "local",
        ]
    );
    assert_eq!(
        invocation.env_vars(),
        [
            ("MA_DEPLOYMENT_PROFILE", "development"),
            ("MA_SANDBOX_PROVIDER", "local"),
        ]
    );
}

#[test]
fn launcher_owned_env_and_credential_argv_rules() {
    for name in [
        WORKER_ENV_ENVIRONMENT_KEY,
        WORKER_ENV_DEPLOYMENT_PROFILE,
        WORKER_ENV_SANDBOX_PROVIDER,
    ] {
        assert!(is_launcher_owned_worker_env(name), "{name}");
    }
    assert!(!is_launcher_owned_worker_env("MA_WORKER_CONCURRENCY"));
    assert!(is_forbidden_credential_argv(WORKER_FLAG_ENVIRONMENT_KEY));
    assert!(is_forbidden_credential_argv(
        "--environment-key=ma_env_secret"
    ));
    assert!(is_forbidden_credential_argv(
        "--worker-id=MA_WORKER_ENVIRONMENT_KEY"
    ));
    assert!(!is_forbidden_credential_argv("--environment-key-file"));
    assert!(!is_forbidden_credential_argv(
        "--environment-key-file=/tmp/key"
    ));
}

#[test]
fn plaintext_launcher_credential_requires_prefix_length_and_urlsafe_base64() {
    let valid = format!("ma_lau_{}aA0-_", "x".repeat(38));
    assert_eq!(valid.len(), LAUNCHER_CREDENTIAL_PREFIX.len() + 43);
    assert!(is_valid_launcher_credential_plaintext(&valid));
    assert!(is_valid_launcher_credential_plaintext(&format!(
        "ma_lau_{}",
        "a".repeat(43)
    )));
    assert!(!is_valid_launcher_credential_plaintext("ma_key_secret"));
    assert!(!is_valid_launcher_credential_plaintext("ma_lau_short"));
    assert!(!is_valid_launcher_credential_plaintext(&format!(
        "ma_lau_{}",
        "a".repeat(42)
    )));
    assert!(!is_valid_launcher_credential_plaintext(&format!(
        "ma_lau_{}",
        "a".repeat(44)
    )));
    for invalid in ['+', '/', '='] {
        let mut value = format!("ma_lau_{}", "a".repeat(42));
        value.push(invalid);
        assert!(
            !is_valid_launcher_credential_plaintext(&value),
            "{invalid} must be rejected"
        );
    }
}

#[test]
fn mode_predicate_allows_only_owner_bits() {
    assert!(mode_allows_only_owner(0o600));
    assert!(mode_allows_only_owner(0o400));
    assert!(mode_allows_only_owner(0o000));
    assert!(mode_allows_only_owner(0o700));
    assert!(!mode_allows_only_owner(0o640));
    assert!(!mode_allows_only_owner(0o604));
    assert!(!mode_allows_only_owner(0o601));
    assert!(!mode_allows_only_owner(0o644));
}
