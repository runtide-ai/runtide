// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

//! CLI configuration and launcher-to-worker invocation contract tests.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use ma_domain::worker_contract::{
    DeploymentProfile, SandboxProvider, WORKER_ENV_DEPLOYMENT_PROFILE, WORKER_ENV_ENVIRONMENT_KEY,
    WORKER_ENV_SANDBOX_PROVIDER, WORKER_FLAG_BASE_URL, WORKER_FLAG_DEPLOYMENT_PROFILE,
    WORKER_FLAG_ENVIRONMENT_ID, WORKER_FLAG_ENVIRONMENT_KEY, WORKER_FLAG_ENVIRONMENT_KEY_FILE,
    WORKER_FLAG_SANDBOX_PROVIDER, WORKER_FLAG_WORKER_ID, WorkerInvocation,
};
use secrecy::ExposeSecret;

use super::*;

fn build_config(cli: Cli, env_key: Option<String>) -> anyhow::Result<WorkerConfig> {
    build_config_with_env(cli, env_key, &process_env)
}

fn resolve_cli_args(
    parsed: clap::error::Result<Cli>,
    env_key: Option<String>,
) -> anyhow::Result<Option<WorkerConfig>> {
    resolve_cli_args_with_env(parsed, env_key, &process_env)
}

fn temp_path(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "ma-worker-key-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ))
}

#[cfg(unix)]
fn write_mode(path: &Path, mode: u32, content: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, content).expect("write key file");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .expect("set key file mode");
}

#[test]
fn environment_key_file_rejects_symlinks_non_regular_and_permissive_modes() {
    let regular = temp_path("regular");
    #[cfg(unix)]
    {
        write_mode(&regular, 0o600, "ma_env_secret\n");
        assert_eq!(
            read_environment_key_file(&regular).expect("valid key file"),
            "ma_env_secret\n"
        );
        write_mode(&regular, 0o640, "ma_env_secret\n");
        let error = read_environment_key_file(&regular).expect_err("group readable");
        assert!(format!("{error}").contains("group or others"));
        write_mode(&regular, 0o644, "ma_env_secret\n");
        let error = read_environment_key_file(&regular).expect_err("world readable");
        assert!(format!("{error}").contains("group or others"));
        let link = temp_path("link");
        std::os::unix::fs::symlink(&regular, &link).expect("symlink");
        let error = read_environment_key_file(&link).expect_err("symlink rejected");
        assert!(format!("{error}").contains("symlink"));
        let _ = std::fs::remove_file(link);
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&regular, "ma_env_secret\n").expect("write key file");
        assert_eq!(
            read_environment_key_file(&regular).expect("valid key file"),
            "ma_env_secret\n"
        );
    }
    let directory = temp_path("dir");
    std::fs::create_dir_all(&directory).expect("dir");
    let error = read_environment_key_file(&directory).expect_err("directory rejected");
    assert!(format!("{error}").contains("regular file"));
    let _ = std::fs::remove_dir_all(directory);
    let _ = std::fs::remove_file(regular);
}

fn cli_from(args: &[&str]) -> clap::error::Result<Cli> {
    Cli::try_parse_from(std::iter::once("ma-worker").chain(args.iter().copied()))
}

// Note: `build_config` runs `WorkerConfig::apply_env` against the process
// environment; these tests assume the test harness runs without MA_* overrides.
#[test]
fn cli_flags_populate_worker_config() {
    let key_file = temp_path("cli-flags");
    #[cfg(unix)]
    write_mode(&key_file, 0o600, " ma_env_file\n");
    #[cfg(not(unix))]
    std::fs::write(&key_file, " ma_env_file\n").expect("write key file");
    let cli = cli_from(&[
        "--base-url",
        "http://127.0.0.1:8080",
        "--environment-id",
        "env_1",
        "--environment-key-file",
        key_file.to_str().expect("utf8 path"),
        "--worker-id",
        "worker-9",
        "--concurrency",
        "4",
        "--max-attachments",
        "7",
        "--work-root",
        "/tmp/ma-work",
        "--poll-block-ms",
        "500",
        "--reclaim-older-than-ms",
        "-1",
        "--heartbeat-ttl-seconds",
        "45",
        "--heartbeat-interval-seconds",
        "5",
        "--stream-connect-timeout-seconds",
        "20",
        "--stream-idle-timeout-seconds",
        "90",
        "--keep-workdirs",
        "--bash-timeout-ms",
        "30000",
        "--max-output-bytes",
        "8192",
        "--max-search-results",
        "50",
        "--deployment-profile",
        "development",
        "--sandbox-provider",
        "container",
        "--sandbox-container-image",
        "alpine:3.20",
        "--sandbox-container-runtime",
        "podman",
        "--sandbox-container-cpus",
        "2.5",
        "--sandbox-container-memory-mb",
        "1024",
        "--sandbox-container-pids-limit",
        "512",
        "--sandbox-container-egress",
        "none",
    ])
    .expect("all documented flags parse");
    let config = build_config(cli, Some("ma_env_env".to_owned())).expect("config builds");
    assert_eq!(config.base_url, "http://127.0.0.1:8080");
    assert_eq!(config.environment_id, "env_1");
    assert_eq!(
        config.environment_key.expose_secret(),
        "ma_env_file",
        "key file beats the flag/env fallback and is trimmed"
    );
    assert_eq!(config.worker_id, "worker-9");
    assert_eq!(config.concurrency, 4);
    assert_eq!(config.max_attachments, Some(7));
    assert_eq!(config.work_root, PathBuf::from("/tmp/ma-work"));
    assert_eq!(config.poll_block_ms, 500);
    assert_eq!(config.reclaim_older_than_ms, -1);
    assert_eq!(config.heartbeat_ttl_seconds, 45);
    assert_eq!(config.heartbeat_interval_seconds, 5);
    assert_eq!(config.stream_connect_timeout_seconds, 20);
    assert_eq!(config.stream_idle_timeout_seconds, 90);
    assert!(config.keep_workdirs);
    assert_eq!(config.bash_timeout_ms, 30_000);
    assert_eq!(config.max_output_bytes, 8192);
    assert_eq!(config.max_search_results, 50);
    assert_eq!(config.deployment_profile, DeploymentProfile::Development);
    assert_eq!(config.sandbox_provider, SandboxProvider::Container);
    assert_eq!(
        config.sandbox_container_image.as_deref(),
        Some("alpine:3.20")
    );
    assert_eq!(config.sandbox_container_runtime, "podman");
    assert_eq!(config.sandbox_container_cpus, 2.5);
    assert_eq!(config.sandbox_container_memory_mb, 1024);
    assert_eq!(config.sandbox_container_pids_limit, 512);
    assert_eq!(config.sandbox_container_egress, SandboxEgressMode::None);
    let _ = std::fs::remove_file(key_file);
}

#[test]
fn minimal_flags_keep_worker_config_defaults() {
    let cli = cli_from(&[
        "--base-url",
        "http://127.0.0.1:8080",
        "--environment-id",
        "env_1",
        "--environment-key",
        "ma_env_minimal",
    ])
    .expect("minimal flags parse");
    let config = build_config(cli, Some("ma_env_env".to_owned())).expect("config builds");
    assert_eq!(config.environment_key.expose_secret(), "ma_env_minimal");
    assert_eq!(config.concurrency, 1);
    assert_eq!(config.max_attachments, None);
    assert_eq!(config.effective_max_attachments().expect("default cap"), 8);
    assert_eq!(config.poll_block_ms, 900);
    assert_eq!(config.reclaim_older_than_ms, 5_000);
    assert_eq!(config.heartbeat_ttl_seconds, 30);
    assert_eq!(config.heartbeat_interval_seconds, 10);
    assert_eq!(config.stream_connect_timeout_seconds, 15);
    assert_eq!(config.stream_idle_timeout_seconds, 60);
    assert!(!config.keep_workdirs);
    assert_eq!(config.bash_timeout_ms, 120_000);
    assert_eq!(config.max_output_bytes, 64 * 1024);
    assert_eq!(config.max_search_results, 200);
    assert_eq!(config.deployment_profile, DeploymentProfile::Production);
    assert_eq!(config.sandbox_provider, SandboxProvider::Local);
    assert_eq!(config.sandbox_container_image, None);
    assert_eq!(config.sandbox_container_runtime, "docker");
    assert_eq!(config.sandbox_container_cpus, 1.0);
    assert_eq!(config.sandbox_container_memory_mb, 512);
    assert_eq!(config.sandbox_container_pids_limit, 256);
    assert_eq!(config.sandbox_container_egress, SandboxEgressMode::None);
}

#[test]
fn repeated_flags_keep_last_wins_semantics() {
    let cli = cli_from(&[
        "--base-url",
        "http://first",
        "--base-url",
        "http://second",
        "--environment-id",
        "env_1",
        "--environment-key",
        "ma_env_dup",
    ])
    .expect("repeated flags stay accepted with last-wins semantics");
    assert_eq!(cli.base_url, "http://second");
    let cli = cli_from(&[
        "--base-url",
        "http://x",
        "--environment-id",
        "env_1",
        "--environment-key",
        "ma_env_dup",
        "--keep-workdirs",
        "--keep-workdirs",
    ])
    .expect("repeated bool flags stay accepted");
    assert!(cli.keep_workdirs);
}

#[test]
fn usage_mistakes_fail_on_stderr() {
    let error = cli_from(&["--bogus"]).expect_err("unknown flag rejected");
    assert!(error.use_stderr());
    assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
    let error = cli_from(&["--concurrency"]).expect_err("missing value rejected");
    assert!(error.use_stderr());
    assert!(error.to_string().contains("a value is required"), "{error}");
    let error = cli_from(&[]).expect_err("required flags enforced");
    assert!(error.use_stderr());
    assert_eq!(
        error.kind(),
        clap::error::ErrorKind::MissingRequiredArgument
    );
    assert!(error.to_string().contains("--base-url"));
    assert!(error.to_string().contains("--environment-id"));
    let error = cli_from(&["--concurrency", "many"]).expect_err("non-numeric rejected");
    assert!(error.use_stderr());
    assert!(
        error.to_string().contains("invalid value 'many'"),
        "{error}"
    );
    let error =
        cli_from(&["--deployment-profile", "staging"]).expect_err("unknown profile rejected");
    assert!(error.use_stderr());
    assert!(
        error
            .to_string()
            .contains("expected production or development"),
        "{error}"
    );
    let error = cli_from(&["--sandbox-container-egress", "bridge"])
        .expect_err("egress modes other than none rejected");
    assert!(error.use_stderr());
    assert!(
        error.to_string().contains("expected none or proxied"),
        "{error}"
    );
}

#[test]
fn help_lists_every_flag_and_env_variable() {
    for flag in ["--help", "-h"] {
        let error = cli_from(&[flag]).expect_err("help surfaces as a returnable error");
        assert_eq!(error.kind(), clap::error::ErrorKind::DisplayHelp);
        assert!(!error.use_stderr(), "{flag} help must go to stdout");
        let help = error.to_string();
        for expected in [
            "--base-url",
            "--environment-id",
            "--environment-key",
            "--environment-key-file",
            "--worker-id",
            "--concurrency",
            "--max-attachments",
            "--work-root",
            "--poll-block-ms",
            "--reclaim-older-than-ms",
            "--heartbeat-ttl-seconds",
            "--heartbeat-interval-seconds",
            "--stream-connect-timeout-seconds",
            "--stream-idle-timeout-seconds",
            "--keep-workdirs",
            "--bash-timeout-ms",
            "--max-output-bytes",
            "--max-search-results",
            "--deployment-profile",
            "--sandbox-provider",
            "--sandbox-container-image",
            "--sandbox-container-runtime",
            "--sandbox-container-cpus",
            "--sandbox-container-memory-mb",
            "--sandbox-container-pids-limit",
            "--sandbox-container-egress",
            "MA_WORKER_ENVIRONMENT_KEY",
            "MA_WORKER_CONCURRENCY",
            "MA_WORKER_MAX_ATTACHMENTS",
            "MA_DEPLOYMENT_PROFILE",
            "MA_SANDBOX_PROVIDER",
            "MA_SANDBOX_CONTAINER_IMAGE",
            "MA_SANDBOX_CONTAINER_RUNTIME",
            "MA_SANDBOX_CONTAINER_CPUS",
            "MA_SANDBOX_CONTAINER_MEMORY_MB",
            "MA_SANDBOX_CONTAINER_PIDS_LIMIT",
            "MA_SANDBOX_CONTAINER_EGRESS",
        ] {
            assert!(help.contains(expected), "help output missing {expected}");
        }
        for expected in [
            WORKER_FLAG_BASE_URL,
            WORKER_FLAG_ENVIRONMENT_ID,
            WORKER_FLAG_WORKER_ID,
            WORKER_FLAG_ENVIRONMENT_KEY_FILE,
            WORKER_FLAG_DEPLOYMENT_PROFILE,
            WORKER_FLAG_SANDBOX_PROVIDER,
            WORKER_ENV_ENVIRONMENT_KEY,
            WORKER_ENV_DEPLOYMENT_PROFILE,
            WORKER_ENV_SANDBOX_PROVIDER,
        ] {
            assert!(
                help.contains(expected),
                "help output missing shared contract name {expected}"
            );
        }
    }
}

#[test]
fn max_attachments_flag_is_validated_against_concurrency_and_provider_cap() {
    let cli = cli_from(&[
        "--base-url",
        "http://127.0.0.1:8080",
        "--environment-id",
        "env_1",
        "--environment-key",
        "ma_env_max",
        "--deployment-profile",
        "development",
        "--concurrency",
        "4",
        "--max-attachments",
        "2",
    ])
    .expect("flags parse");
    let config = build_config(cli, Some("ma_env_max".to_owned())).expect("config builds");
    assert_eq!(config.max_attachments, Some(2));
    let error = config
        .validate()
        .expect_err("explicit cap below concurrency must fail startup");
    assert!(
        error.to_string().contains("MA_WORKER_MAX_ATTACHMENTS"),
        "{error}"
    );
}

#[test]
fn help_returns_cleanly_and_usage_errors_become_failures() {
    let outcome = resolve_cli_args(Cli::try_parse_from(["ma-worker", "--help"]), None)
        .expect("help is not an error");
    assert!(outcome.is_none(), "help requests exit without a config");
    let error = resolve_cli_args(Cli::try_parse_from(["ma-worker"]), None)
        .expect_err("missing required flags fail the run");
    assert!(format!("{error:?}").contains("--base-url"), "{error:?}");
}

#[test]
fn environment_key_resolution_precedence() {
    let key_file = temp_path("precedence");
    #[cfg(unix)]
    write_mode(&key_file, 0o600, "ma_env_from_file\n");
    #[cfg(not(unix))]
    std::fs::write(&key_file, "ma_env_from_file\n").expect("write key file");
    assert_eq!(
        resolve_environment_key(
            Some(&key_file),
            Some("ma_env_flag".to_owned()),
            Some("ma_env_env".to_owned()),
        )
        .expect("file wins"),
        "ma_env_from_file"
    );
    assert_eq!(
        resolve_environment_key(
            None,
            Some("ma_env_flag".to_owned()),
            Some("ma_env_env".to_owned()),
        )
        .expect("flag beats env"),
        "ma_env_flag"
    );
    assert_eq!(
        resolve_environment_key(None, None, Some("ma_env_env".to_owned())).expect("env fallback"),
        "ma_env_env"
    );
    let error = resolve_environment_key(None, None, None).expect_err("key is required");
    assert!(
        format!("{error}").contains(
            "--environment-key-file, --environment-key, or MA_WORKER_ENVIRONMENT_KEY is required"
        ),
        "{error}"
    );
    let empty_file = temp_path("empty");
    #[cfg(unix)]
    write_mode(&empty_file, 0o600, "");
    #[cfg(not(unix))]
    std::fs::write(&empty_file, "").expect("write key file");
    let error =
        resolve_environment_key(Some(&empty_file), None, None).expect_err("empty file rejected");
    assert!(
        format!("{error}").contains("--environment-key-file is empty"),
        "{error}"
    );
    let _ = std::fs::remove_file(key_file);
    let _ = std::fs::remove_file(empty_file);
}

#[test]
fn cli_accepts_proxied_egress_and_bounded_proxy_settings() {
    let cli = cli_from(&[
        "--base-url",
        "http://127.0.0.1:8080",
        "--environment-id",
        "env_1",
        "--environment-key",
        "ma_env_proxy",
        "--deployment-profile",
        "development",
        "--sandbox-provider",
        "container",
        "--sandbox-container-image",
        "alpine:3.20",
        "--sandbox-container-egress",
        "proxied",
        "--sandbox-container-egress-allowlist",
        "api.example.test,registry.example.test:8443",
        "--sandbox-container-egress-allow-http",
        "--sandbox-container-egress-dns-timeout-seconds",
        "3",
        "--sandbox-container-egress-connect-timeout-seconds",
        "4",
        "--sandbox-container-egress-request-timeout-seconds",
        "30",
        "--sandbox-container-egress-max-connections",
        "16",
        "--sandbox-container-egress-max-header-bytes",
        "8192",
        "--sandbox-container-egress-max-request-bytes",
        "1048576",
        "--sandbox-container-egress-max-response-bytes",
        "2097152",
        "--sandbox-container-egress-ca-validity-seconds",
        "7200",
        "--sandbox-container-egress-proxy-port",
        "8443",
        "--sandbox-container-egress-host-gateway-firewall-acknowledged",
    ])
    .expect("proxied egress flags parse");
    let config = build_config(cli, Some("ma_env_env".to_owned())).expect("config builds");
    assert_eq!(config.sandbox_container_egress, SandboxEgressMode::Proxied);
    let egress = &config.sandbox_container_egress_config;
    assert_eq!(egress.allowed.len(), 2);
    assert!(egress.allow_plaintext_http);
    assert_eq!(egress.dns_timeout, Duration::from_secs(3));
    assert_eq!(egress.connect_timeout, Duration::from_secs(4));
    assert_eq!(egress.request_timeout, Duration::from_secs(30));
    assert_eq!(egress.max_connections, 16);
    assert_eq!(egress.max_header_bytes, 8192);
    assert_eq!(egress.max_request_bytes, 1_048_576);
    assert_eq!(egress.max_response_bytes, 2_097_152);
    assert_eq!(egress.ca_validity, Duration::from_secs(7200));
    assert_eq!(egress.proxy_port, 8443);
    assert!(config.sandbox_container_egress_host_gateway_firewall_acknowledged);
    config
        .validate()
        .expect("development proxied container config is valid");
}

#[test]
fn launcher_worker_invocation_contract_parses_in_worker() {
    let key_file = temp_path("contract");
    #[cfg(unix)]
    write_mode(&key_file, 0o600, "ma_env_contract\n");
    #[cfg(not(unix))]
    std::fs::write(&key_file, "ma_env_contract\n").expect("write key file");
    let invocation = WorkerInvocation {
        base_url: "http://127.0.0.1:8080".to_owned(),
        environment_id: "env_contract".to_owned(),
        worker_id: "worker-contract-1".to_owned(),
        environment_key_file: key_file.clone(),
        deployment_profile: DeploymentProfile::Development,
        sandbox_provider: SandboxProvider::Local,
    };
    let argv = invocation.argv();
    for flag in [
        WORKER_FLAG_BASE_URL,
        WORKER_FLAG_ENVIRONMENT_ID,
        WORKER_FLAG_WORKER_ID,
        WORKER_FLAG_ENVIRONMENT_KEY_FILE,
        WORKER_FLAG_DEPLOYMENT_PROFILE,
        WORKER_FLAG_SANDBOX_PROVIDER,
    ] {
        assert!(
            argv.iter().any(|arg| arg == std::ffi::OsStr::new(flag)),
            "invocation argv missing {flag}: {argv:?}"
        );
    }
    assert!(
        !argv.iter().any(
            |arg| ma_domain::worker_contract::is_forbidden_credential_argv(&arg.to_string_lossy())
        ),
        "invocation argv must not carry credentials: {argv:?}"
    );
    let env_vars = invocation.env_vars();
    assert_eq!(
        env_vars,
        [
            (WORKER_ENV_DEPLOYMENT_PROFILE, "development"),
            (WORKER_ENV_SANDBOX_PROVIDER, "local"),
        ]
    );
    let lookup = |name: &str| {
        env_vars
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    };
    let mut args = vec![OsString::from("ma-worker")];
    args.extend(argv);
    let config = parse_args_with_env(args, &lookup)
        .expect("invocation parses")
        .expect("invocation builds config");
    assert_eq!(config.base_url, invocation.base_url);
    assert_eq!(config.environment_id, invocation.environment_id);
    assert_eq!(config.worker_id, invocation.worker_id);
    assert_eq!(config.environment_key.expose_secret(), "ma_env_contract");
    assert_eq!(config.deployment_profile, invocation.deployment_profile);
    assert_eq!(config.sandbox_provider, invocation.sandbox_provider);

    // Process environment fallback uses the shared names from the contract.
    let env_only = |name: &str| match name {
        WORKER_ENV_DEPLOYMENT_PROFILE => Some("development".to_owned()),
        WORKER_ENV_SANDBOX_PROVIDER => Some("container".to_owned()),
        WORKER_ENV_ENVIRONMENT_KEY => Some("ma_env_from_env".to_owned()),
        _ => None,
    };
    let config = parse_args_with_env(
        [
            "ma-worker",
            WORKER_FLAG_BASE_URL,
            "http://127.0.0.1:8080",
            WORKER_FLAG_ENVIRONMENT_ID,
            "env_contract",
        ],
        &env_only,
    )
    .expect("env-only config parses")
    .expect("env-only config builds");
    assert_eq!(config.deployment_profile, DeploymentProfile::Development);
    assert_eq!(config.sandbox_provider, SandboxProvider::Container);
    assert_eq!(config.environment_key.expose_secret(), "ma_env_from_env");
    assert!(
        ma_domain::worker_contract::is_forbidden_credential_argv(WORKER_FLAG_ENVIRONMENT_KEY),
        "forbidden credential flag must be detected"
    );
    let _ = std::fs::remove_file(key_file);
}
