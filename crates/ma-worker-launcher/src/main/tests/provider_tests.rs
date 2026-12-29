// SPDX-License-Identifier: Apache-2.0
//! Provider tests for local-process and external-spec implementations.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use ma_worker_launcher::provider::{
    ExternalSpecProvider, LocalProcessProvider, OwnedResource, Provider, ProviderResource,
    ProviderStatus, StartRequest,
};
use ma_worker_launcher::work_root::{
    self, ensure_launch_dir, read_provider_file, write_launch_credential,
};
use secrecy::SecretString;

use super::support::{TempDir, test_profile};

fn write_executable(path: &Path, body: &str) {
    std::fs::write(path, body).expect("write stub");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("chmod stub");
    }
}

fn start_request(_work_root: &Path, credential_file: PathBuf) -> StartRequest {
    StartRequest {
        launch_request_id: "launch_abcdef123456".to_owned(),
        workspace_id: "ws_test".to_owned(),
        environment_id: "env_test".to_owned(),
        worker_id: "ma-worker-launcher-abcdef123456".to_owned(),
        profile: "default".to_owned(),
        credential_file,
        api_url: "http://127.0.0.1:8080".to_owned(),
    }
}

fn resource() -> ProviderResource {
    ProviderResource {
        launch_request_id: "launch_abcdef123456".to_owned(),
        provider_ref: "container-abc".to_owned(),
        workspace_id: Some("ws_test".to_owned()),
        environment_id: Some("env_test".to_owned()),
        worker_id: Some("ma-worker-launcher-abcdef123456".to_owned()),
        labels: BTreeMap::new(),
    }
}

fn local_stub() -> &'static str {
    r#"#!/usr/bin/env python3
import os
import sys
import time

with open(os.environ["STUB_ARGS_FILE"], "w", encoding="utf-8") as handle:
    for arg in sys.argv[1:]:
        handle.write(f"{arg}\n")
with open(os.environ["STUB_ENV_FILE"], "w", encoding="utf-8") as handle:
    for key, value in os.environ.items():
        handle.write(f"{key}={value}\n")
if os.environ.get("STUB_SLEEP"):
    time.sleep(30)
sys.exit(int(os.environ.get("STUB_EXIT_CODE", "0")))
"#
}

fn external_profile(stub: &Path, with_list: bool) -> ma_worker_launcher::config::ProfileConfig {
    let mut profile = test_profile("docker");
    profile.provider = ma_worker_launcher::config::ProfileProvider::ExternalSpec;
    profile.command = Some(stub.to_path_buf());
    profile.image = Some("registry.example/worker:1".to_owned());
    profile.run_args = vec![
        "run".to_owned(),
        "--label".to_owned(),
        "runtide-launch-request-id={launch_request_id}".to_owned(),
        "--label".to_owned(),
        "runtide-environment-id={environment_id}".to_owned(),
        "{workspace_id}".to_owned(),
        "{worker_id}".to_owned(),
        "{credential_file}".to_owned(),
        "{api_url}".to_owned(),
        "{image}".to_owned(),
        "; touch".to_owned(),
        "shell-injection-marker".to_owned(),
    ];
    profile.inspect_args = vec![
        "inspect".to_owned(),
        "{{.State.Status}}".to_owned(),
        "{provider_ref}".to_owned(),
    ];
    profile.remove_args = vec!["remove".to_owned(), "{provider_ref}".to_owned()];
    profile.list_args = with_list.then(|| vec!["list".to_owned()]);
    profile.deployment_profile = ma_worker_launcher::config::DeploymentProfile::Production;
    profile.sandbox_provider = ma_worker_launcher::config::SandboxProvider::Container;
    profile
}

fn external_stub() -> &'static str {
    r#"#!/bin/sh
dir=$(dirname "$0")
case "$1" in
  run)
    printf '%s\n' "$@" > "$dir/run.log"
    env > "$dir/env.log"
    if [ -f "$dir/run_fail" ]; then printf 'boom\n' >&2; exit 1; fi
    if [ -f "$dir/run.txt" ]; then cat "$dir/run.txt"; else cat "$dir/default_run.txt"; fi
    ;;
  inspect)
    printf '%s\n' "$@" > "$dir/inspect.log"
    if [ -f "$dir/inspect.txt" ]; then cat "$dir/inspect.txt"; fi
    ;;
  remove)
    printf '%s\n' "$@" >> "$dir/remove.log"
    if [ -f "$dir/remove_fail" ]; then cat "$dir/remove_error.txt" >&2; exit 1; fi
    ;;
  list)
    printf '%s\n' "$@" > "$dir/list.log"
    if [ -f "$dir/list.txt" ]; then cat "$dir/list.txt"; fi
    ;;
esac
"#
}

#[tokio::test]
async fn local_process_spawns_records_argv_env_and_labels_without_shell() {
    let temp = TempDir::new("local-process");
    let script = temp.path().join("stub.sh");
    write_executable(&script, local_stub());
    let work_root = temp.path().join("work");
    let args_file = temp.path().join("args.txt");
    let env_file = temp.path().join("env.txt");
    let marker = temp.path().join("shell-marker");
    let mut profile = test_profile("default");
    profile.worker_args = vec![
        "--poll-block-ms".to_owned(),
        "900".to_owned(),
        format!("; touch {}", marker.display()),
    ];
    profile.worker_env = BTreeMap::from([
        ("STUB_ARGS_FILE".to_owned(), args_file.display().to_string()),
        ("STUB_ENV_FILE".to_owned(), env_file.display().to_string()),
        ("STUB_SLEEP".to_owned(), String::new()),
        ("STUB_EXIT_CODE".to_owned(), "3".to_owned()),
        ("MA_WORKER_CONCURRENCY".to_owned(), "1".to_owned()),
    ]);
    let provider = LocalProcessProvider::new(script, profile, work_root.clone());
    let credential_file = work_root.join("launch_abcdef123456").join("credential");
    ensure_launch_dir(&work_root, "launch_abcdef123456")
        .await
        .expect("launch dir");
    let secret = "ma_env_test_secret_value";
    write_launch_credential(
        &work_root,
        "launch_abcdef123456",
        &SecretString::from(secret.to_owned()),
    )
    .await
    .expect("credential file");
    let request = start_request(&work_root, credential_file.clone());
    let started = provider.start(&request).await.expect("start");
    assert!(
        started.provider_ref.starts_with("local-"),
        "{}",
        started.provider_ref
    );
    assert_eq!(started.worker_id, request.worker_id);
    let exit = provider
        .wait_for_exit("launch_abcdef123456")
        .await
        .expect("tracked exit");
    assert_eq!(exit, Some(3));
    let probe = provider.probe(&resource()).await;
    assert_eq!(probe, ProviderStatus::Exited { code: Some(3) });

    let args = std::fs::read_to_string(&args_file).expect("args log");
    let args: Vec<&str> = args.lines().collect();
    assert!(args.contains(&"--base-url"), "{args:?}");
    assert!(args.contains(&"--environment-id"), "{args:?}");
    assert!(args.contains(&"--worker-id"), "{args:?}");
    assert!(args.contains(&"--environment-key-file"), "{args:?}");
    assert!(args.contains(&"--poll-block-ms"), "{args:?}");
    assert!(args.contains(&"900"), "{args:?}");
    assert!(
        args.iter().any(|arg| arg.starts_with("; touch ")),
        "{args:?}"
    );
    assert!(!args.contains(&secret), "{args:?}");
    assert!(!marker.exists(), "launcher must not use a shell");

    let env = std::fs::read_to_string(&env_file).expect("env log");
    assert!(env.contains("runtide-workspace-id=ws_test"), "{env}");
    assert!(env.contains("runtide-environment-id=env_test"), "{env}");
    assert!(
        env.contains("runtide-launch-request-id=launch_abcdef123456"),
        "{env}"
    );
    assert!(env.contains("runtide-profile=default"), "{env}");
    assert!(env.contains("MA_WORKER_CONCURRENCY=1"), "{env}");
    assert!(env.contains("MA_DEPLOYMENT_PROFILE=development"), "{env}");
    assert!(env.contains("MA_SANDBOX_PROVIDER=local"), "{env}");
    assert!(
        !env.contains(secret),
        "credential must not enter child environment"
    );

    let stored = read_provider_file(&work_root, "launch_abcdef123456")
        .await
        .expect("provider file")
        .expect("provider file present");
    assert_eq!(stored.provider_ref, started.provider_ref);
    assert_eq!(stored.profile, "default");
    assert_eq!(stored.worker_id, request.worker_id);
    assert_eq!(
        stored
            .labels
            .get("runtide-launch-request-id")
            .map(String::as_str),
        Some("launch_abcdef123456")
    );

    let owned = provider.list_owned().await.expect("list owned");
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].launch_request_id, "launch_abcdef123456");
    assert_eq!(owned[0].provider_ref, started.provider_ref);

    provider.stop(&resource()).await.expect("stop exited child");
    assert_eq!(provider.probe(&resource()).await, ProviderStatus::Missing);
}

#[cfg(unix)]
#[tokio::test]
async fn local_process_rejects_unrelated_process_with_reused_pid() {
    let temp = TempDir::new("local-pid-reuse");
    let provider = LocalProcessProvider::new(
        PathBuf::from("/usr/bin/true"),
        test_profile("default"),
        temp.path().join("work"),
    );
    let mut sleeper = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .expect("spawn sleeper");
    let pid = sleeper.id();
    let resource = ProviderResource {
        launch_request_id: "launch_reused1234".to_owned(),
        provider_ref: format!("local-{pid}"),
        workspace_id: None,
        environment_id: None,
        worker_id: Some("ma-worker-launcher-reused1234".to_owned()),
        labels: BTreeMap::new(),
    };
    assert_eq!(provider.probe(&resource).await, ProviderStatus::Missing);
    provider
        .stop(&resource)
        .await
        .expect("stop must not signal");
    let still_alive = sleeper.try_wait().expect("try_wait").is_none();
    let _ = sleeper.kill();
    let _ = sleeper.wait();
    assert!(still_alive, "unrelated pid must not be killed");
}

#[tokio::test]
async fn local_process_adopts_worker_verified_by_command_line() {
    let temp = TempDir::new("local-adopt-verified");
    let script = temp.path().join("stub.sh");
    write_executable(&script, local_stub());
    let work_root = temp.path().join("work");
    let args_file = temp.path().join("args.txt");
    let env_file = temp.path().join("env.txt");
    let mut profile = test_profile("default");
    profile.worker_env = BTreeMap::from([
        ("STUB_ARGS_FILE".to_owned(), args_file.display().to_string()),
        ("STUB_ENV_FILE".to_owned(), env_file.display().to_string()),
        ("STUB_SLEEP".to_owned(), "1".to_owned()),
    ]);
    let provider = LocalProcessProvider::new(script.clone(), profile.clone(), work_root.clone());
    let credential_file = work_root.join("launch_abcdef123456").join("credential");
    ensure_launch_dir(&work_root, "launch_abcdef123456")
        .await
        .expect("launch dir");
    let request = start_request(&work_root, credential_file);
    let started = provider.start(&request).await.expect("start");
    let observer = LocalProcessProvider::new(script, profile, work_root);
    let resource = ProviderResource {
        launch_request_id: "launch_abcdef123456".to_owned(),
        provider_ref: started.provider_ref.clone(),
        workspace_id: None,
        environment_id: None,
        worker_id: Some(started.worker_id.clone()),
        labels: BTreeMap::new(),
    };
    assert_eq!(observer.probe(&resource).await, ProviderStatus::Running);
    provider.stop(&resource).await.expect("stop tracked child");
    assert_eq!(observer.probe(&resource).await, ProviderStatus::Missing);
}

#[tokio::test]
async fn local_process_running_probe_stop_and_missing_pid_are_idempotent() {
    let temp = TempDir::new("local-running");
    let script = temp.path().join("stub.sh");
    write_executable(&script, local_stub());
    let work_root = temp.path().join("work");
    let args_file = temp.path().join("args.txt");
    let env_file = temp.path().join("env.txt");
    let mut profile = test_profile("default");
    profile.worker_env = BTreeMap::from([
        ("STUB_ARGS_FILE".to_owned(), args_file.display().to_string()),
        ("STUB_ENV_FILE".to_owned(), env_file.display().to_string()),
        ("STUB_SLEEP".to_owned(), "1".to_owned()),
    ]);
    let provider = LocalProcessProvider::new(script, profile, work_root.clone());
    let credential_file = work_root.join("launch_abcdef123456").join("credential");
    ensure_launch_dir(&work_root, "launch_abcdef123456")
        .await
        .expect("launch dir");
    let request = start_request(&work_root, credential_file);
    let started = provider.start(&request).await.expect("start");
    let resource = ProviderResource {
        launch_request_id: "launch_abcdef123456".to_owned(),
        provider_ref: started.provider_ref.clone(),
        workspace_id: None,
        environment_id: None,
        worker_id: None,
        labels: BTreeMap::new(),
    };
    assert_eq!(provider.probe(&resource).await, ProviderStatus::Running);
    provider.stop(&resource).await.expect("stop running");
    provider.stop(&resource).await.expect("stop idempotent");
    assert_ne!(provider.probe(&resource).await, ProviderStatus::Running);
    let missing = ProviderResource {
        launch_request_id: "launch_missing".to_owned(),
        provider_ref: "local-999999999".to_owned(),
        workspace_id: None,
        environment_id: None,
        worker_id: None,
        labels: BTreeMap::new(),
    };
    provider
        .stop(&missing)
        .await
        .expect("stop missing pid is ok");
    assert_eq!(provider.probe(&missing).await, ProviderStatus::Missing);

    let invalid = StartRequest {
        launch_request_id: "launch bad".to_owned(),
        ..request
    };
    let error = provider
        .start(&invalid)
        .await
        .expect_err("invalid id rejected");
    assert!(format!("{error}").contains("label"), "{error}");
}

#[tokio::test]
async fn local_process_list_owned_filters_profile_and_corrupt_entries() {
    let temp = TempDir::new("local-list");
    let work_root = temp.path().join("work");
    let provider = LocalProcessProvider::new(
        PathBuf::from("/usr/bin/true"),
        test_profile("default"),
        work_root.clone(),
    );
    let file = work_root::ProviderFile {
        provider_ref: "local-123".to_owned(),
        labels: BTreeMap::from([
            (
                "runtide-launch-request-id".to_owned(),
                "launch_valid".to_owned(),
            ),
            ("runtide-profile".to_owned(), "default".to_owned()),
        ]),
        profile: "default".to_owned(),
        worker_id: "worker-1".to_owned(),
    };
    work_root::write_provider_file(&work_root, "launch_valid", &file)
        .await
        .expect("provider file");
    let other = work_root::ProviderFile {
        profile: "other".to_owned(),
        ..file.clone()
    };
    work_root::write_provider_file(&work_root, "launch_other", &other)
        .await
        .expect("other provider file");
    let corrupt_dir = work_root.join("launch_corrupt");
    std::fs::create_dir_all(&corrupt_dir).expect("corrupt dir");
    std::fs::write(corrupt_dir.join("provider.json"), "not json").expect("corrupt file");
    let owned = provider.list_owned().await.expect("list owned");
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].launch_request_id, "launch_valid");
    assert_eq!(owned[0].worker_id.as_deref(), Some("worker-1"));
}

#[tokio::test]
async fn external_spec_renders_argv_records_provider_ref_and_probes() {
    let temp = TempDir::new("external");
    let stub = temp.path().join("runtime.sh");
    write_executable(&stub, external_stub());
    std::fs::write(temp.path().join("default_run.txt"), "container-abc\n").expect("run output");
    let work_root = temp.path().join("work");
    let credential_file = work_root.join("launch_abcdef123456").join("credential");
    ensure_launch_dir(&work_root, "launch_abcdef123456")
        .await
        .expect("launch dir");
    let mut profile = external_profile(&stub, true);
    profile.worker_env = BTreeMap::from([(
        "EXTERNAL_WORKER_ENV".to_owned(),
        "must-not-be-forwarded".to_owned(),
    )]);
    let marker = temp.path().join("external-shell-marker");
    profile
        .run_args
        .push(format!("; touch {}", marker.display()));
    let provider = ExternalSpecProvider::new(
        profile,
        work_root.clone(),
        "http://127.0.0.1:8080".to_owned(),
    );
    let request = StartRequest {
        profile: "docker".to_owned(),
        ..start_request(&work_root, credential_file.clone())
    };
    let started = provider.start(&request).await.expect("start");
    assert_eq!(started.provider_ref, "container-abc");
    assert_eq!(started.worker_id, request.worker_id);
    let run_log = std::fs::read_to_string(temp.path().join("run.log")).expect("run log");
    let args: Vec<&str> = run_log.lines().collect();
    assert!(
        args.contains(&"runtide-launch-request-id=launch_abcdef123456"),
        "{args:?}"
    );
    assert!(
        args.contains(&"runtide-environment-id=env_test"),
        "{args:?}"
    );
    assert!(args.contains(&"ws_test"), "{args:?}");
    assert!(
        args.contains(&"ma-worker-launcher-abcdef123456"),
        "{args:?}"
    );
    assert!(
        args.contains(&credential_file.to_string_lossy().as_ref()),
        "{args:?}"
    );
    assert!(args.contains(&"http://127.0.0.1:8080"), "{args:?}");
    assert!(args.contains(&"registry.example/worker:1"), "{args:?}");
    assert!(!args.contains(&"ma_env_test_secret_value"), "{args:?}");
    assert!(
        args.iter().any(|arg| arg.starts_with("; touch ")),
        "{args:?}"
    );
    assert!(!marker.exists(), "launcher must not use a shell");
    let env_log = std::fs::read_to_string(temp.path().join("env.log")).expect("env log");
    assert!(
        !env_log.contains("EXTERNAL_WORKER_ENV"),
        "external-spec must not inject worker_env: {env_log}"
    );
    assert!(
        !env_log
            .lines()
            .any(|line| line == "MA_DEPLOYMENT_PROFILE=production"),
        "external-spec must not inject deployment profile: {env_log}"
    );
    assert!(
        !env_log
            .lines()
            .any(|line| line == "MA_SANDBOX_PROVIDER=container"),
        "external-spec must not inject sandbox provider: {env_log}"
    );
    assert_eq!(
        read_provider_file(&work_root, "launch_abcdef123456")
            .await
            .expect("provider file")
            .map(|file| file.provider_ref),
        Some("container-abc".to_owned())
    );

    let resource = ProviderResource {
        provider_ref: "container-abc".to_owned(),
        workspace_id: Some("ws_test".to_owned()),
        environment_id: Some("env_test".to_owned()),
        worker_id: Some("ma-worker-launcher-abcdef123456".to_owned()),
        ..resource()
    };
    std::fs::write(temp.path().join("inspect.txt"), "running\n").expect("inspect");
    assert_eq!(provider.probe(&resource).await, ProviderStatus::Running);
    let inspect_log =
        std::fs::read_to_string(temp.path().join("inspect.log")).expect("inspect log");
    let inspect_args: Vec<&str> = inspect_log.lines().collect();
    assert_eq!(inspect_args.get(1).copied(), Some("{{.State.Status}}"));
    assert_eq!(inspect_args.get(2).copied(), Some("container-abc"));
    for (output, status) in [
        ("exited\n", ProviderStatus::Exited { code: None }),
        ("exited:7\n", ProviderStatus::Exited { code: Some(7) }),
        ("exited 4\n", ProviderStatus::Exited { code: Some(4) }),
        ("missing\n", ProviderStatus::Missing),
        ("mystery\n", ProviderStatus::Unreachable),
        ("", ProviderStatus::Unreachable),
    ] {
        std::fs::write(temp.path().join("inspect.txt"), output).expect("inspect");
        assert_eq!(provider.probe(&resource).await, status, "output {output:?}");
    }

    provider.stop(&resource).await.expect("stop");
    let remove_log = std::fs::read_to_string(temp.path().join("remove.log")).expect("remove log");
    assert_eq!(remove_log.trim(), "remove\ncontainer-abc");
    std::fs::write(temp.path().join("remove_fail"), "").expect("fail marker");
    std::fs::write(
        temp.path().join("remove_error.txt"),
        "Error: No such container\n",
    )
    .expect("missing error");
    provider
        .stop(&resource)
        .await
        .expect("missing resource stop is idempotent");
    std::fs::write(temp.path().join("remove_error.txt"), "daemon unavailable\n")
        .expect("other error");
    assert!(provider.stop(&resource).await.is_err());
    std::fs::remove_file(temp.path().join("remove_fail")).expect("remove marker");
}

#[tokio::test]
async fn external_spec_start_errors_and_list_owned_parsing() {
    let temp = TempDir::new("external-errors");
    let stub = temp.path().join("runtime.sh");
    write_executable(&stub, external_stub());
    let work_root = temp.path().join("work");
    let credential_file = work_root.join("launch_abcdef123456").join("credential");
    ensure_launch_dir(&work_root, "launch_abcdef123456")
        .await
        .expect("launch dir");
    let provider = ExternalSpecProvider::new(
        external_profile(&stub, true),
        work_root.clone(),
        "http://127.0.0.1:8080".to_owned(),
    );
    let request = StartRequest {
        profile: "docker".to_owned(),
        ..start_request(&work_root, credential_file)
    };
    std::fs::write(temp.path().join("run.txt"), "not a label\n").expect("run output");
    let error = provider
        .start(&request)
        .await
        .expect_err("invalid provider ref");
    assert!(format!("{error}").contains("provider_ref"), "{error}");
    std::fs::write(temp.path().join("run_fail"), "").expect("fail marker");
    let error = provider.start(&request).await.expect_err("run failure");
    assert!(format!("{error}").contains("exit status 1"), "{error}");
    assert!(format!("{error}").contains("boom"), "{error}");
    std::fs::remove_file(temp.path().join("run_fail")).expect("remove marker");
    std::fs::write(temp.path().join("run.txt"), "container-ok\n").expect("run output");
    let started = provider.start(&request).await.expect("start");
    assert_eq!(started.provider_ref, "container-ok");

    std::fs::write(
        temp.path().join("list.txt"),
        "launch_one\tcontainer-1\n\nlaunch_two\tcontainer-2\n",
    )
    .expect("list output");
    let owned = provider.list_owned().await.expect("list owned");
    assert_eq!(
        owned,
        vec![
            OwnedResource {
                launch_request_id: "launch_one".to_owned(),
                provider_ref: "container-1".to_owned(),
                worker_id: None,
                labels: BTreeMap::from([(
                    "runtide-launch-request-id".to_owned(),
                    "launch_one".to_owned()
                )]),
            },
            OwnedResource {
                launch_request_id: "launch_two".to_owned(),
                provider_ref: "container-2".to_owned(),
                worker_id: None,
                labels: BTreeMap::from([(
                    "runtide-launch-request-id".to_owned(),
                    "launch_two".to_owned()
                )]),
            }
        ]
    );
    let list_log = std::fs::read_to_string(temp.path().join("list.log")).expect("list log");
    assert_eq!(list_log.trim(), "list");
    std::fs::write(temp.path().join("list.txt"), "not-a-valid-line\n").expect("bad list");
    assert!(provider.list_owned().await.is_err());

    let no_list = ExternalSpecProvider::new(
        external_profile(&stub, false),
        work_root,
        "http://127.0.0.1:8080".to_owned(),
    );
    assert!(
        no_list
            .list_owned()
            .await
            .expect("disabled list")
            .is_empty()
    );

    let invalid = StartRequest {
        environment_id: "env bad".to_owned(),
        ..request
    };
    let error = no_list.start(&invalid).await.expect_err("invalid label");
    assert!(format!("{error}").contains("environment_id"), "{error}");
}
