// SPDX-License-Identifier: Apache-2.0

//! Unit tests for CLI backend error/pull/inspect/network paths and container egress provisioning.

use std::os::unix::fs::PermissionsExt;

use futures_util::StreamExt;
use secrecy::SecretString;

use super::*;
use crate::sandbox::SandboxBindingState;
use crate::sandbox::container::SandboxEgressMode;
use crate::sandbox::container::backend::{ContainerRuntime, ExecChunk};
use crate::sandbox::container::cli::{CliBackend, bounded_detail};
use crate::sandbox::runtime::{ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason};

fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("meta").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path
}

fn cli_options_for(script: &Path) -> ContainerSandboxOptions {
    let mut opts = ContainerSandboxOptions::new("alpine:3.20", LocalSandboxOptions::default());
    opts.runtime = script.display().to_string();
    opts.docker_host = Some("unix:///tmp/test-docker.sock".to_owned());
    opts.container_host = Some("unix:///tmp/test-podman.sock".to_owned());
    opts
}

#[test]
fn bounded_detail_truncates_utf8_cleanly() {
    let short = bounded_detail(b"  hello  \n");
    assert_eq!(short, "hello");
    let long = "é".repeat(700);
    let truncated = bounded_detail(long.as_bytes());
    assert!(truncated.len() <= 1024);
    assert!(truncated.is_char_boundary(truncated.len()));
    assert!(truncated.ends_with('é'));
}

#[tokio::test]
async fn cli_backend_covers_probe_inspect_list_pull_exec_and_errors() {
    let dir = fresh_root("cli-backend-paths");
    std::fs::create_dir_all(&dir).expect("dir");
    let state = dir.join("state");
    std::fs::create_dir_all(&state).expect("state");

    // Script driven by arguments + marker files in `state`.
    let script = write_script(
        &dir,
        "fake-cli.sh",
        &format!(
            r#"
STATE="{}"
cmd="$1"
case "$cmd" in
  info)
    if [ -f "$STATE/info-fail" ]; then echo "daemon down" >&2; exit 1; fi
    echo "ok"
    ;;
  create)
    if [ -f "$STATE/create-missing-once" ]; then
      rm -f "$STATE/create-missing-once"
      echo "Unable to find image alpine:3.20 locally" >&2
      exit 1
    fi
    if [ -f "$STATE/create-fail" ]; then echo "create err" >&2; exit 1; fi
    echo "cid"
    ;;
  pull)
    if [ -f "$STATE/pull-fail" ]; then echo "registry err" >&2; exit 1; fi
    echo "pulled"
    ;;
  image)
    if [ "$2" = "inspect" ]; then
      if [ -f "$STATE/image-missing" ]; then echo "Error: No such image" >&2; exit 1; fi
      echo '[{{"Id":"sha256:fake"}}]'
      exit 0
    fi
    echo "unsupported image command" >&2
    exit 1
    ;;
  start)
    if [ -f "$STATE/start-fail" ]; then echo "start err" >&2; exit 1; fi
    echo "started"
    ;;
  inspect)
    name="$2"
    case "$name" in
      missing) echo "Error: No such object: missing" >&2; exit 1 ;;
      boom) echo "permission denied" >&2; exit 1 ;;
      badjson) echo "not-json" ;;
      status-running) echo '[{{"State":{{"Status":"running"}},"Config":{{"Labels":{{"k":"v"}}}}}}]' ;;
      *) echo '{{"State":{{"Running":false}},"Config":{{"Labels":{{"runtide.managed":"true"}}}}}}' ;;
    esac
    ;;
  ps)
    if [ -f "$STATE/info-fail" ] || [ -f "$STATE/ps-fail" ]; then echo "ps err" >&2; exit 1; fi
    printf '/c-b\n/c-a\n/c-a\n'
    ;;
  rm)
    name="$3"
    case "$name" in
      gone) echo "No such container" >&2; exit 1 ;;
      boom) echo "cannot remove" >&2; exit 1 ;;
      *) exit 0 ;;
    esac
    ;;
  exec)
    echo "stdout-line"
    echo "stderr-line" >&2
    exit 7
    ;;
  *)
    echo "unknown $cmd" >&2; exit 1 ;;
esac
"#,
            state.display()
        ),
    );

    let backend = CliBackend::new(cli_options_for(&script));

    // probe ok + failure.
    assert_eq!(
        backend.probe().await,
        ContainerRuntimeAvailability::Available
    );
    std::fs::write(state.join("info-fail"), b"1").expect("flag");
    assert_eq!(
        backend.probe().await,
        ContainerRuntimeAvailability::Unavailable(
            ContainerRuntimeUnavailableReason::ConnectionFailed
        )
    );
    let _ = std::fs::remove_file(state.join("info-fail"));

    // inspect: missing -> None, boom -> Err, badjson -> Err, status-running -> running=true.
    assert!(backend.inspect("missing").await.expect("missing").is_none());
    assert!(backend.inspect("boom").await.is_err());
    assert!(backend.inspect("badjson").await.is_err());
    let running = backend
        .inspect("status-running")
        .await
        .expect("status-running")
        .expect("some");
    assert!(running.running);
    assert_eq!(running.labels.get("k").map(String::as_str), Some("v"));

    // list_managed sorted + deduped + error path.
    let listed = backend.list_managed().await.expect("list");
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].name, "c-a");
    assert_eq!(listed[1].name, "c-b");
    std::fs::write(state.join("ps-fail"), b"1").expect("ps-fail");
    assert!(backend.list_managed().await.is_err());
    let _ = std::fs::remove_file(state.join("ps-fail"));

    // ensure_image inspects first and pulls only when the image is missing.
    backend
        .ensure_image("alpine:3.20")
        .await
        .expect("present image");
    std::fs::write(state.join("image-missing"), b"1").expect("image-missing");
    backend
        .ensure_image("alpine:3.20")
        .await
        .expect("missing image pulls");
    std::fs::write(state.join("pull-fail"), b"1").expect("flag");
    assert!(backend.ensure_image("alpine:3.20").await.is_err());
    let _ = std::fs::remove_file(state.join("pull-fail"));
    let _ = std::fs::remove_file(state.join("image-missing"));

    // create_and_start: missing image triggers pull + retry; pull failure; create failure; start failure.
    let spec = spec::build_session_spec(
        &cli_options_for(&script),
        "ma-worker-cli-test",
        &dir,
        "1000:1000",
        &[],
        &labels(),
    )
    .expect("spec");
    std::fs::write(state.join("create-missing-once"), b"1").expect("flag");
    backend
        .create_and_start(&spec)
        .await
        .expect("pull+retry ok");

    std::fs::write(state.join("create-missing-once"), b"1").expect("flag");
    std::fs::write(state.join("pull-fail"), b"1").expect("flag");
    assert!(backend.create_and_start(&spec).await.is_err());
    let _ = std::fs::remove_file(state.join("pull-fail"));

    std::fs::write(state.join("create-fail"), b"1").expect("flag");
    assert!(backend.create_and_start(&spec).await.is_err());
    let _ = std::fs::remove_file(state.join("create-fail"));

    std::fs::write(state.join("start-fail"), b"1").expect("flag");
    assert!(backend.create_and_start(&spec).await.is_err());
    let _ = std::fs::remove_file(state.join("start-fail"));

    // remove_force: ok, gone (idempotent), boom (err).
    backend.remove_force("ok-name").await.expect("rm ok");
    backend.remove_force("gone").await.expect("rm gone");
    assert!(backend.remove_force("boom").await.is_err());

    // start_exec: captures both stdout & stderr chunks and non-zero exit code.
    let exec_spec = tool_exec_spec("ok-name", "1000:1000", "/workspace", vec![], "echo hi");
    let mut proc = backend.start_exec(&exec_spec).await.expect("exec");
    let mut saw_out = false;
    let mut saw_err = false;
    while let Some(item) = proc.output.next().await {
        match item.expect("chunk") {
            ExecChunk::Stdout(b) if String::from_utf8_lossy(&b).contains("stdout-line") => {
                saw_out = true;
            }
            ExecChunk::Stderr(b) if String::from_utf8_lossy(&b).contains("stderr-line") => {
                saw_err = true;
            }
            _ => {}
        }
    }
    assert!(saw_out && saw_err);
    assert_eq!(proc.exit.await.expect("exit"), 7);

    // Nonexistent binary returns spawn error cleanly.
    let mut bad_opts = cli_options_for(&dir.join("no-such-binary"));
    bad_opts.runtime = dir.join("no-such-binary").display().to_string();
    let bad_backend = CliBackend::new(bad_opts);
    assert!(bad_backend.inspect("any").await.is_err());
    assert!(bad_backend.start_exec(&exec_spec).await.is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn egress_container_env_sets_proxy_and_standard_ca_trust_variables() {
    let addr: std::net::SocketAddr = "127.0.0.1:3128".parse().expect("socket address");
    let config = crate::sandbox::egress::EgressConfig::default();
    let env = provision::egress_container_env(addr, &config);
    let ca_file = spec::CONTAINER_EGRESS_CA_FILE;
    let mut expected = vec![
        "HTTPS_PROXY=http://127.0.0.1:3128".to_owned(),
        "https_proxy=http://127.0.0.1:3128".to_owned(),
    ];
    for name in [
        "SSL_CERT_FILE",
        "GIT_SSL_CAINFO",
        "NODE_EXTRA_CA_CERTS",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "PIP_CERT",
    ] {
        expected.push(format!("{name}={ca_file}"));
    }
    assert_eq!(env, expected);
    assert!(env.iter().all(|entry| !entry.contains("PRIVATE KEY")));
    assert!(env.iter().all(|entry| !entry.contains("TLS_REJECT")));

    let mut plaintext = config;
    plaintext.allow_plaintext_http = true;
    let env = provision::egress_container_env(addr, &plaintext);
    assert_eq!(
        &env[expected.len()..],
        [
            "HTTP_PROXY=http://127.0.0.1:3128",
            "http_proxy=http://127.0.0.1:3128"
        ]
    );
    assert_eq!(&env[..expected.len()], expected.as_slice());
}

#[tokio::test]
async fn container_sandbox_proxied_credential_registration_and_validation() {
    let runtime = FakeContainerRuntime::new("prov-cred");
    let base = fresh_root("prov-cred");
    std::fs::create_dir_all(&base).expect("base");

    // Non-proxied sandbox rejects credential registration cleanly.
    let mut none_opts = fake_options(&runtime);
    none_opts.egress = SandboxEgressMode::None;
    let none_sb = ContainerSandbox::create(base.join("none"), none_opts)
        .await
        .expect("none sandbox");
    assert!(
        none_sb
            .register_proxied_credential(
                "api.github.com",
                443,
                "gh-token",
                SecretString::from("secret-val".to_owned()),
            )
            .await
            .is_err()
    );
    none_sb.shutdown_egress_proxy().await;

    // Proxied sandbox validates destination/binding, stores deduplicated bindings, and clears on shutdown.
    let mut proxied_opts = fake_options(&runtime);
    proxied_opts.egress = SandboxEgressMode::Proxied;
    proxied_opts.egress_config = crate::sandbox::egress::EgressConfig::default();
    proxied_opts
        .egress_config
        .allow_https("api.github.com")
        .expect("allow");
    let proxied_sb = ContainerSandbox::create(base.join("proxied"), proxied_opts)
        .await
        .expect("proxied sandbox");

    // Rejects invalid host (IP literal) and invalid credential id.
    assert!(
        proxied_sb
            .register_proxied_credential(
                "127.0.0.1",
                443,
                "gh-token",
                SecretString::from("s1".to_owned()),
            )
            .await
            .is_err()
    );
    assert!(
        proxied_sb
            .register_proxied_credential(
                "api.github.com",
                443,
                "",
                SecretString::from("s1".to_owned()),
            )
            .await
            .is_err()
    );

    // Valid registration + duplicate idempotent registration + shutdown cleanup.
    proxied_sb
        .register_proxied_credential(
            "api.github.com",
            443,
            "gh-token",
            SecretString::from("s1".to_owned()),
        )
        .await
        .expect("register ok");
    proxied_sb
        .register_proxied_credential(
            "api.github.com",
            443,
            "gh-token",
            SecretString::from("s2".to_owned()),
        )
        .await
        .expect("update ok");
    proxied_sb.shutdown_egress_proxy().await;

    let _ = std::fs::remove_dir_all(&base);
    runtime.cleanup();
}

#[tokio::test]
async fn cleanup_provision_retries_network_removal_until_network_disappears() {
    let runtime = FakeContainerRuntime::new("prov-net-retry");
    runtime.seed_network("runtide-net-retry", &[("runtide.managed", "true")]);
    runtime.fail_once("network-rm");
    let backend = CliBackend::new(fake_options(&runtime));
    let cleanup = provision::ProvisionCleanup {
        network: Some("runtide-net-retry".to_owned()),
        proxy: None,
        ca_dir: None,
    };
    provision::cleanup_provision(&backend, cleanup, Duration::from_millis(2_000)).await;
    assert!(
        !runtime
            .network_names()
            .contains(&"runtide-net-retry".to_owned()),
        "network must be removed after retry"
    );
    assert_eq!(
        runtime.count("network rm"),
        2,
        "transient network removal failure is retried"
    );
    runtime.cleanup();
}

#[tokio::test]
async fn reuse_rebuilds_proxied_container_when_egress_proxy_listener_died() {
    let runtime = FakeContainerRuntime::new("prov-proxy-reuse");
    let base = fresh_root("prov-proxy-reuse");
    std::fs::create_dir_all(&base).expect("base");
    let mut opts = fake_options(&runtime);
    opts.egress = SandboxEgressMode::Proxied;
    opts.egress_config = crate::sandbox::egress::EgressConfig::default();
    opts.egress_config.proxy_port = 0;
    opts.egress_resolver = Some(Arc::new(crate::sandbox::egress::SystemEgressResolver));
    let sandbox = ContainerSandbox::create(base.join("root"), opts)
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute("bash", &json!({"command": "printf first"}), &mut stop)
        .await;
    assert!(!first.is_error, "{}", first.content);
    assert_eq!(runtime.count("create "), 1);
    let old_name = runtime.container_names()[0].clone();
    let proxy = sandbox
        .active_proxy
        .lock()
        .expect("proxy lock")
        .clone()
        .expect("active proxy");
    proxy.shutdown().await.expect("shutdown proxy");
    assert!(!proxy.is_running());
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "printf second", "restart": true}),
            &mut stop,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "second");
    assert_eq!(
        runtime.count("create "),
        2,
        "dead proxy listener forces a fresh provision"
    );
    assert_ne!(runtime.container_names()[0], old_name);
    let new_proxy = sandbox
        .active_proxy
        .lock()
        .expect("proxy lock")
        .clone()
        .expect("active proxy");
    assert!(new_proxy.is_running());
    sandbox.cleanup().await.expect("cleanup");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(base);
}

pub(super) async fn assert_replaced_container_binding(
    runtime: &FakeContainerRuntime,
    sandbox: &dyn Sandbox,
    first_identity: &str,
) {
    let container_name = runtime.container_names()[0].clone();
    let id_path = runtime.state.join(format!("{container_name}.id"));
    std::fs::write(&id_path, "replaced-container-id\n").expect("replace id");
    assert!(matches!(
        sandbox.verify_binding().await.expect("verify replaced"),
        SandboxBindingState::Replaced { expected, actual }
            if expected == first_identity && actual == "replaced-container-id"
    ));
    std::fs::write(&id_path, format!("{first_identity}\n")).expect("restore id");
}
