// SPDX-License-Identifier: Apache-2.0
//! Configuration precedence, TOML parsing, profile validation, and credential tests.

use std::path::{Path, PathBuf};

use clap::Parser;

use ma_worker_launcher::config::{
    ConfigError, DeploymentProfile, LauncherConfig, ProfileProvider, SandboxProvider, load_config,
};
use ma_worker_launcher::credential::{
    CredentialError, LauncherCredential, load_credential_file, parse_credential_text,
};

use super::support::TempDir;
use crate::Cli;

fn write_config(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, body).expect("write config");
    path
}

fn minimal_config(work_root: &Path, credential_file: &Path) -> String {
    format!(
        "api_url = \"http://127.0.0.1:8080\"\ncredential_file = {:?}\nwork_root = {:?}\nworker_binary = \"/usr/bin/true\"\n\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
        credential_file.display().to_string(),
        work_root.display().to_string()
    )
}

fn lookup_from(pairs: Vec<(&'static str, String)>) -> impl Fn(&str) -> Option<String> {
    move |name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.clone())
    }
}

#[tokio::test]
async fn precedence_cli_then_env_then_file_then_defaults() {
    let temp = TempDir::new("precedence");
    let root = std::env::temp_dir();
    let work_root = temp.path().join("work");
    let credential = temp.path().join("launcher.credential");
    let default_file = write_config(
        temp.path(),
        "runtide-launcher.toml",
        &minimal_config(&work_root, &credential)
            .replace("[[profiles]]", "reconcile_seconds = 7\n[[profiles]]"),
    );
    let env_file = write_config(
        temp.path(),
        "env.toml",
        &minimal_config(&work_root, &credential)
            .replace("[[profiles]]", "reconcile_seconds = 9\n[[profiles]]"),
    );
    let cli_file = write_config(
        temp.path(),
        "cli.toml",
        &minimal_config(&work_root, &credential)
            .replace("[[profiles]]", "reconcile_seconds = 11\n[[profiles]]"),
    );
    let _ = root;

    let config = load_config(None, &lookup_from(vec![]), &default_file)
        .await
        .expect("default file");
    assert_eq!(config.reconcile_seconds, 7);
    assert_eq!(config.launcher_id, "launcher");
    assert_eq!(config.default_profile, "default");
    assert_eq!(config.probe_addr, None);
    assert_eq!(config.claim_batch, 4);
    assert_eq!(config.max_concurrent, 8);
    assert_eq!(config.online_timeout_seconds, 120);
    assert_eq!(config.reaper_batch, 32);
    assert_eq!(config.shutdown_grace_seconds, 30);

    let env_lookup = lookup_from(vec![
        ("MA_LAUNCHER_CONFIG_FILE", env_file.display().to_string()),
        ("MA_LAUNCHER_ID", "env-launcher".to_owned()),
        ("MA_LAUNCHER_RECONCILE_SECONDS", "13".to_owned()),
    ]);
    let config = load_config(None, &env_lookup, &default_file)
        .await
        .expect("env file and overrides");
    assert_eq!(config.reconcile_seconds, 13);
    assert_eq!(config.launcher_id, "env-launcher");

    let env_config_only = lookup_from(vec![(
        "MA_LAUNCHER_CONFIG_FILE",
        env_file.display().to_string(),
    )]);
    let config = load_config(Some(&cli_file), &env_config_only, &default_file)
        .await
        .expect("cli file wins over env config file");
    assert_eq!(config.reconcile_seconds, 11);
    let config = load_config(Some(&cli_file), &env_lookup, &default_file)
        .await
        .expect("env values still override selected file");
    assert_eq!(config.reconcile_seconds, 13);
    assert_eq!(config.launcher_id, "env-launcher");

    let missing_default = temp.path().join("absent.toml");
    let env_only = lookup_from(vec![
        ("MA_LAUNCHER_API_URL", "http://127.0.0.1:8080".to_owned()),
        ("MA_LAUNCHER_CREDENTIAL_FILE", "/tmp/cred".to_owned()),
    ]);
    let error = load_config(None, &env_only, &missing_default)
        .await
        .expect_err("profiles required without file");
    assert!(format!("{error}").contains("profiles"), "{error}");

    let missing_cli = temp.path().join("missing-cli.toml");
    let error = load_config(Some(&missing_cli), &lookup_from(vec![]), &default_file)
        .await
        .expect_err("missing cli config");
    assert!(format!("{error}").contains("--config"), "{error}");

    let env_lookup = lookup_from(vec![(
        "MA_LAUNCHER_CONFIG_FILE",
        temp.path().join("missing-env.toml").display().to_string(),
    )]);
    let error = load_config(None, &env_lookup, &default_file)
        .await
        .expect_err("missing env config");
    assert!(
        format!("{error}").contains("MA_LAUNCHER_CONFIG_FILE"),
        "{error}"
    );
}

#[tokio::test]
async fn parses_full_profiles_and_defaults() {
    let temp = TempDir::new("profiles");
    let work_root = temp.path().join("work");
    let credential = temp.path().join("launcher.credential");
    let body = format!(
        r#"
api_url = "https://runtide.internal:8443"
launcher_id = "launcher-a"
credential_file = {credential:?}
worker_binary = "/usr/local/bin/ma-worker"
work_root = {work_root:?}
default_profile = "default"
reconcile_seconds = 5
claim_batch = 6
max_concurrent = 8
online_timeout_seconds = 120
reaper_batch = 16
shutdown_grace_seconds = 30
probe_addr = "127.0.0.1:9090"

[[profiles]]
name = "default"
provider = "local-process"
worker_args = ["--poll-block-ms", "900", "--environment-id", "{{environment_id}}"]
worker_env = {{ MA_WORKER_CONCURRENCY = "1" }}

[[profiles]]
name = "docker-python"
provider = "external-spec"
command = "/usr/bin/docker"
run_args = ["run", "--rm", "-d", "--label", "runtide-launch-request-id={{launch_request_id}}", "--label", "runtide-environment-id={{environment_id}}", "-v", "{{credential_file}}:/run/runtide/environment.key:ro", "{{image}}", "--base-url", "{{api_url}}", "--worker-id", "{{worker_id}}"]
remove_args = ["rm", "-f", "{{provider_ref}}"]
inspect_args = ["inspect", "-f", "{{{{.State.Status}}}}", "{{provider_ref}}"]
list_args = ["ps", "--format", "{{{{.ID}}}}"]
image = "registry.example/runtide-worker:0.1.0"
sandbox_provider = "container"
deployment_profile = "production"
"#,
        credential = credential.display().to_string(),
        work_root = work_root.display().to_string(),
    );
    let file = write_config(temp.path(), "launcher.toml", &body);
    let config = load_config(Some(&file), &lookup_from(vec![]), &file)
        .await
        .expect("full config");
    assert_eq!(config.reconcile_seconds, 5);
    assert_eq!(config.claim_batch, 6);
    assert_eq!(config.reaper_batch, 16);
    assert_eq!(config.probe_addr, "127.0.0.1:9090".parse().ok());
    let local = config.profiles.get("default").expect("default profile");
    assert_eq!(local.provider, ProfileProvider::LocalProcess);
    assert_eq!(local.deployment_profile, DeploymentProfile::Development);
    assert_eq!(local.sandbox_provider, SandboxProvider::Local);
    assert!(!local.stop_on_release);
    assert_eq!(local.worker_args.len(), 4);
    assert_eq!(
        local
            .worker_env
            .get("MA_WORKER_CONCURRENCY")
            .map(String::as_str),
        Some("1")
    );
    let external = config
        .profiles
        .get("docker-python")
        .expect("external profile");
    assert_eq!(external.provider, ProfileProvider::ExternalSpec);
    assert_eq!(external.deployment_profile, DeploymentProfile::Production);
    assert_eq!(external.sandbox_provider, SandboxProvider::Container);
    assert!(external.stop_on_release);
    assert_eq!(
        external.image.as_deref(),
        Some("registry.example/runtide-worker:0.1.0")
    );
    assert_eq!(
        external.inspect_args.get(2).map(String::as_str),
        Some("{{.State.Status}}")
    );
    assert_eq!(external.list_args.as_ref().map(Vec::len), Some(3));
}

async fn load_invalid(body: &str) -> ConfigError {
    let temp = TempDir::new("invalid");
    let file = write_config(temp.path(), "launcher.toml", body);
    load_config(Some(&file), &lookup_from(vec![]), &file)
        .await
        .expect_err("expected invalid config")
}

fn base_config(extra_profiles: &str) -> String {
    format!(
        "api_url = \"http://127.0.0.1:8080\"\ncredential_file = \"/tmp/launcher.credential\"\n{extra_profiles}"
    )
}

#[tokio::test]
async fn rejects_bad_profiles_placeholders_and_executables() {
    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\nworker_args = [\"{bogus}\"]\n",
    ))
    .await;
    assert!(
        format!("{error}").contains("unknown placeholder"),
        "{error}"
    );
    assert!(format!("{error}").contains("worker_args"), "{error}");

    let error = load_invalid(&base_config("[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\nworker_args = [\"{provider_ref}\"]\n")).await;
    assert!(format!("{error}").contains("not available"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"external-spec\"\ncommand = \"/usr/bin/{worker_binary}\"\nrun_args = [\"run\"]\ninspect_args = [\"inspect\", \"{provider_ref}\"]\nremove_args = [\"rm\", \"{provider_ref}\"]\n",
    ))
    .await;
    assert!(
        format!("{error}").contains("executable position"),
        "{error}"
    );

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"external-spec\"\ncommand = \"docker\"\nrun_args = [\"run\"]\ninspect_args = [\"inspect\", \"{provider_ref}\"]\nremove_args = [\"rm\", \"{provider_ref}\"]\n",
    ))
    .await;
    assert!(format!("{error}").contains("absolute"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"external-spec\"\ncommand = \"/usr/bin/docker\"\nrun_args = [\"run\"]\ninspect_args = [\"inspect\"]\nremove_args = [\"rm\", \"{provider_ref}\"]\n",
    ))
    .await;
    assert!(format!("{error}").contains("provider_ref"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"external-spec\"\ncommand = \"/usr/bin/docker\"\nrun_args = [\"run\", \"{image}\"]\ninspect_args = [\"inspect\", \"{provider_ref}\"]\nremove_args = [\"rm\", \"{provider_ref}\"]\n",
    ))
    .await;
    assert!(format!("{error}").contains("image"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\ndeployment_profile = \"production\"\nsandbox_provider = \"local\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("production"), "{error}");
    assert!(format!("{error}").contains("sandbox_provider"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\ncommand = \"/usr/bin/docker\"\n",
    ))
    .await;
    assert!(
        format!("{error}").contains("not allowed for local-process"),
        "{error}"
    );

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"external-spec\"\ncommand = \"/usr/bin/docker\"\nworker_args = [\"x\"]\nrun_args = [\"run\"]\ninspect_args = [\"inspect\", \"{provider_ref}\"]\nremove_args = [\"rm\", \"{provider_ref}\"]\n",
    ))
    .await;
    assert!(format!("{error}").contains("worker_args"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"BadName\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("name"), "{error}");

    let error = load_invalid(&base_config(
        "[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("duplicate"), "{error}");

    let error = load_invalid(&base_config(
        "default_profile = \"missing\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("default_profile"), "{error}");

    let error = load_invalid(
        "api_url = \"http://127.0.0.1:8080\"\ncredential_file = \"/tmp/k\"\nwork_root = \"/tmp/w\"\n",
    )
    .await;
    assert!(format!("{error}").contains("profiles"), "{error}");

    let error = load_invalid("credential_file = \"/tmp/k\"\nwork_root = \"/tmp/w\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n").await;
    assert!(format!("{error}").contains("api_url"), "{error}");

    let error = load_invalid("api_url = \"http://127.0.0.1:8080\"\nwork_root = \"/tmp/w\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n").await;
    assert!(format!("{error}").contains("credential_file"), "{error}");

    let error = load_invalid(&base_config(
        "worker_binary = \"relative/ma-worker\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("worker_binary"), "{error}");

    let error = load_invalid(&base_config(
        "worker_binary = \"/usr/bin/{ma-worker}\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(
        format!("{error}").contains("executable position"),
        "{error}"
    );

    let error = load_invalid(&base_config(
        "claim_batch = 9\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("claim_batch"), "{error}");

    let error = load_invalid(&base_config(
        "reconcile_seconds = 0\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("reconcile_seconds"), "{error}");

    let error = load_invalid(&base_config(
        "probe_addr = \"127.0.0.1:0\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("probe_addr"), "{error}");

    let error = load_invalid(&base_config(
        "work_root = \"relative\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("work_root"), "{error}");

    let error = load_invalid(&base_config(
        "launcher_id = \"bad id\"\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(format!("{error}").contains("launcher_id"), "{error}");

    let error = load_invalid(&base_config(
        "unknown_key = 1\n[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\n",
    ))
    .await;
    assert!(matches!(error, ConfigError::Parse { .. }), "{error}");
}

#[tokio::test]
async fn rejects_credential_leaks_in_profile_environment_and_argv() {
    for key in [
        ma_domain::worker_contract::WORKER_ENV_ENVIRONMENT_KEY,
        ma_domain::worker_contract::WORKER_ENV_DEPLOYMENT_PROFILE,
        ma_domain::worker_contract::WORKER_ENV_SANDBOX_PROVIDER,
    ] {
        let error = load_invalid(&base_config(&format!(
            "[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\nworker_env = {{ {key} = \"x\" }}\n"
        )))
        .await;
        assert!(format!("{error}").contains("worker_env"), "{error}");
    }
    let error = load_invalid(&base_config(&format!(
        "[[profiles]]\nname = \"default\"\nprovider = \"local-process\"\nworker_args = [\"{}\", \"ma_env_secret\"]\n",
        ma_domain::worker_contract::WORKER_FLAG_ENVIRONMENT_KEY
    )))
    .await;
    assert!(format!("{error}").contains("credential"), "{error}");
    let error = load_invalid(&base_config(&format!(
        "[[profiles]]\nname = \"default\"\nprovider = \"external-spec\"\ncommand = \"/usr/bin/docker\"\nrun_args = [\"run\", \"{}=ma_env_secret\"]\ninspect_args = [\"inspect\", \"{{provider_ref}}\"]\nremove_args = [\"rm\", \"{{provider_ref}}\"]\n",
        ma_domain::worker_contract::WORKER_FLAG_ENVIRONMENT_KEY
    )))
    .await;
    assert!(format!("{error}").contains("credential"), "{error}");
}

#[tokio::test]
async fn rejects_invalid_env_values_naming_the_variable() {
    let temp = TempDir::new("env-invalid");
    let work_root = temp.path().join("work");
    let credential = temp.path().join("launcher.credential");
    let file = write_config(
        temp.path(),
        "launcher.toml",
        &minimal_config(&work_root, &credential),
    );
    let lookup = lookup_from(vec![("MA_LAUNCHER_CLAIM_BATCH", "not-a-number".to_owned())]);
    let error = load_config(Some(&file), &lookup, &file)
        .await
        .expect_err("invalid env number");
    assert!(
        format!("{error}").contains("MA_LAUNCHER_CLAIM_BATCH"),
        "{error}"
    );

    let lookup = lookup_from(vec![(
        "MA_LAUNCHER_API_URL",
        "http://user:password@example.test".to_owned(),
    )]);
    let error = load_config(Some(&file), &lookup, &file)
        .await
        .expect_err("credentials in api url");
    assert!(format!("{error}").contains("api_url"), "{error}");
    assert!(!format!("{error}").contains("password"), "{error}");
}

#[tokio::test]
async fn debug_outputs_redact_worker_environment_values() {
    let temp = TempDir::new("debug");
    let work_root = temp.path().join("work");
    let credential = temp.path().join("launcher.credential");
    let body = minimal_config(&work_root, &credential).replace(
        "provider = \"local-process\"",
        "provider = \"local-process\"\nworker_env = { SOME_TOKEN = \"super-secret-env-value\" }",
    );
    let file = write_config(temp.path(), "launcher.toml", &body);
    let config: LauncherConfig = load_config(Some(&file), &lookup_from(vec![]), &file)
        .await
        .expect("config");
    let debug = format!("{config:?}");
    assert!(!debug.contains("super-secret-env-value"), "{debug}");
    assert!(debug.contains("SOME_TOKEN"), "{debug}");
    assert_eq!(config.profiles.len(), 1);
}

fn credential_text() -> String {
    format!("ma_lau_{}", "a".repeat(43))
}

#[test]
fn credential_text_validation_and_redaction() {
    let text = credential_text();
    let credential = parse_credential_text(&format!("  {text}\n\n")).expect("valid credential");
    let debug = format!("{credential:?}");
    assert!(!debug.contains(&text), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    let error = parse_credential_text("ma_lau_short").expect_err("short credential");
    assert!(error.contains("43"), "{error}");
    let error = parse_credential_text("not-a-launch-credential").expect_err("prefix");
    assert!(error.contains("ma_lau_"), "{error}");
    let error = parse_credential_text(&format!("{text}\n{text}")).expect_err("multiple");
    assert!(error.contains("exactly one"), "{error}");
    assert!(parse_credential_text("   \n").is_err());
    assert!(LauncherCredential::from_plaintext(&text).is_ok());
}

#[tokio::test]
async fn credential_file_requires_regular_non_symlink_0600() {
    let temp = TempDir::new("cred-file");
    let path = temp.path().join("launcher.credential");
    std::fs::write(&path, credential_text()).expect("write credential");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .expect("chmod 0600");
        let credential = load_credential_file(&path)
            .await
            .expect("valid credential file");
        assert!(!format!("{credential:?}").contains(&credential_text()));

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))
            .expect("chmod 0640");
        let error = load_credential_file(&path)
            .await
            .expect_err("group readable");
        assert!(
            matches!(error, CredentialError::Permissions { .. }),
            "{error}"
        );
        assert!(!format!("{error}").contains(&credential_text()));

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .expect("chmod 0600");
        let link = temp.path().join("credential-link");
        std::os::unix::fs::symlink(&path, &link).expect("symlink");
        let error = load_credential_file(&link).await.expect_err("symlink");
        assert!(
            matches!(error, CredentialError::Permissions { .. }),
            "{error}"
        );
    }
    let directory = temp.path().join("credential-dir");
    std::fs::create_dir_all(&directory).expect("dir");
    let error = load_credential_file(&directory)
        .await
        .expect_err("directory");
    assert!(
        matches!(error, CredentialError::Permissions { .. }),
        "{error}"
    );
    let missing = temp.path().join("missing.credential");
    let error = load_credential_file(&missing).await.expect_err("missing");
    assert!(matches!(error, CredentialError::Read { .. }), "{error}");
}

#[tokio::test]
async fn probe_addr_env_empty_overrides_file_value() {
    let temp = TempDir::new("probe-env");
    let work_root = temp.path().join("work");
    let credential = temp.path().join("launcher.credential");
    let body = minimal_config(&work_root, &credential).replace(
        "[[profiles]]",
        "probe_addr = \"127.0.0.1:9090\"\n[[profiles]]",
    );
    let file = write_config(temp.path(), "launcher.toml", &body);
    let file_only = load_config(Some(&file), &lookup_from(vec![]), &file)
        .await
        .expect("file probe addr");
    assert_eq!(
        file_only.probe_addr,
        Some("127.0.0.1:9090".parse().expect("addr"))
    );
    let empty_env = lookup_from(vec![("MA_LAUNCHER_PROBE_ADDR", String::new())]);
    let disabled = load_config(Some(&file), &empty_env, &file)
        .await
        .expect("empty env disables probe");
    assert_eq!(disabled.probe_addr, None);
    let blank_env = lookup_from(vec![("MA_LAUNCHER_PROBE_ADDR", "   ".to_owned())]);
    let disabled = load_config(Some(&file), &blank_env, &file)
        .await
        .expect("blank env disables probe");
    assert_eq!(disabled.probe_addr, None);
}

#[test]
fn cli_parses_config_flag_and_rejects_unknown_flags() {
    let parsed =
        Cli::try_parse_from(["ma-worker-launcher", "--config", "/tmp/x.toml"]).expect("cli");
    assert_eq!(parsed.config.as_deref(), Some(Path::new("/tmp/x.toml")));
    assert!(Cli::try_parse_from(["ma-worker-launcher", "--unknown"]).is_err());
}
