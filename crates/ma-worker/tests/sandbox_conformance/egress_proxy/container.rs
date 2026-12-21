// SPDX-License-Identifier: Apache-2.0

//! Proxied container provisioning: per-session internal network, proxy env/CA binding, cleanup,
//! fail-closed network failures, and managed network orphan reconciliation.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ma_worker::LocalSandboxOptions;
use ma_worker::sandbox::{
    ContainerSandboxFactory, ContainerSandboxOptions, SandboxEgressMode, SandboxFactory,
    SessionClaim,
};
use serde_json::json;
use tokio::net::TcpStream;
use tokio::sync::watch;

use super::super::fake_runtime_support::FakeContainerRuntime;
use super::config_with_https;

fn fresh_base(label: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "runtide-proxied-container-{label}-{}",
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&base).expect("base dir");
    base
}

fn claim(work_id: &str) -> SessionClaim {
    SessionClaim {
        worker_id: "worker-1".to_owned(),
        session_id: "session-1".to_owned(),
        work_id: work_id.to_owned(),
        claim_generation: 3,
    }
}

fn proxied_options(
    runtime: &FakeContainerRuntime,
    allow_plaintext_http: bool,
) -> ContainerSandboxOptions {
    let mut options = ContainerSandboxOptions::new("alpine:3.20", LocalSandboxOptions::default());
    options.runtime = runtime.runtime_path();
    options.egress = SandboxEgressMode::Proxied;
    let mut config = config_with_https("api.example.test");
    config.allow_plaintext_http = allow_plaintext_http;
    config.proxy_port = 0;
    options.egress_config = config;
    options.egress_proxy_executable = Some(PathBuf::from(env!("CARGO_BIN_EXE_ma-worker")));
    options
}

fn ca_dirs(base: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(base) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(".runtide-egress-ca-"))
        })
        .collect()
}

fn extract_proxy_addr(create_line: &str) -> SocketAddr {
    let marker = "HTTPS_PROXY=http://";
    let start = create_line
        .find(marker)
        .map(|index| index + marker.len())
        .expect("HTTPS_PROXY env present in container create arguments");
    let rest = &create_line[start..];
    let end = rest.find(' ').unwrap_or(rest.len());
    rest[..end].parse().expect("proxy address parses")
}

#[tokio::test]
async fn proxied_container_uses_internal_network_proxy_env_and_cleans_up_everything() {
    let runtime = FakeContainerRuntime::new("proxied-lifecycle");
    let base = fresh_base("proxied-lifecycle");
    let factory = ContainerSandboxFactory::new(proxied_options(&runtime, false));
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-proxied"))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf ok"}), &mut stop)
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert_eq!(result.content, "ok");

    let create_line = runtime
        .invocations("create ")
        .into_iter()
        .next()
        .expect("container create invocation");
    for expected in [
        "--network ma-worker-net-",
        "--dns 127.0.0.1",
        "HTTPS_PROXY=http://127.0.0.1:",
        "https_proxy=http://127.0.0.1:",
        "SSL_CERT_FILE=/run/runtide/ca.pem",
        "GIT_SSL_CAINFO=/run/runtide/ca.pem",
        "NODE_EXTRA_CA_CERTS=/run/runtide/ca.pem",
        "REQUESTS_CA_BUNDLE=/run/runtide/ca.pem",
        "CURL_CA_BUNDLE=/run/runtide/ca.pem",
        "PIP_CERT=/run/runtide/ca.pem",
        ":/run/runtide:ro",
    ] {
        assert!(
            create_line.contains(expected),
            "missing {expected}: {create_line}"
        );
    }
    assert!(
        !create_line.contains("HTTP_PROXY="),
        "plaintext HTTP proxy env is not enabled by default: {create_line}"
    );
    assert!(
        !create_line.to_ascii_lowercase().contains("token"),
        "container environment must not contain a credential token: {create_line}"
    );
    let network_invocations = runtime.invocations("network ");
    assert!(
        network_invocations
            .iter()
            .any(|line| line.contains("network create --driver bridge --internal")),
        "internal network was not created: {network_invocations:?}"
    );
    assert!(
        network_invocations
            .iter()
            .any(|line| line.contains("--label runtide.managed=true")),
        "network labels missing: {network_invocations:?}"
    );
    assert_eq!(runtime.network_names().len(), 1);
    let proxy_addr = extract_proxy_addr(&create_line);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(proxy_addr))
            .await
            .expect("proxy connect timeout")
            .is_ok(),
        "session proxy listener must be reachable while the container exists"
    );
    let dirs = ca_dirs(&base);
    assert_eq!(dirs.len(), 1, "one read-only CA trust directory expected");
    let ca_file = dirs[0].join("ca.pem");
    let ca_pem = std::fs::read_to_string(&ca_file).expect("read public CA trust file");
    assert!(ca_pem.starts_with("-----BEGIN CERTIFICATE-----"));
    assert!(!ca_pem.contains("PRIVATE KEY"));
    assert!(
        !base.join("root").join("ca.pem").exists(),
        "CA trust file must not live in the writable workdir"
    );

    sandbox
        .cleanup_containers()
        .await
        .expect("cleanup containers");
    assert!(runtime.container_names().is_empty());
    assert!(runtime.network_names().is_empty());
    assert!(ca_dirs(&base).is_empty());
    assert!(
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(proxy_addr))
            .await
            .expect("proxy connect timeout")
            .is_err(),
        "proxy listener must stop when the container is removed"
    );
    let _ = tokio::fs::remove_dir_all(&base).await;
    factory.shutdown().await.expect("shutdown");
    runtime.cleanup();
}

#[tokio::test]
async fn proxied_container_network_failure_fails_closed_without_container_or_network() {
    let runtime = FakeContainerRuntime::new("proxied-fail");
    runtime.fail_always("network-create");
    let base = fresh_base("proxied-fail");
    let factory = ContainerSandboxFactory::new(proxied_options(&runtime, false));
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-fail"))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute("bash", &json!({"command": "printf nope"}), &mut stop)
        .await;
    assert!(result.is_error);
    assert!(
        result.content.contains("container setup failed")
            && result.content.contains("egress network"),
        "{}",
        result.content
    );
    assert_eq!(runtime.count("create "), 0);
    assert!(runtime.container_names().is_empty());
    assert!(runtime.network_names().is_empty());
    assert!(ca_dirs(&base).is_empty());
    sandbox.cleanup().await.expect("cleanup");
    factory.shutdown().await.expect("shutdown");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn startup_reconciliation_removes_only_own_stale_egress_networks() {
    let runtime = FakeContainerRuntime::new("proxied-networks");
    runtime.seed_network(
        "ma-worker-net-own",
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-1"),
            ("runtide.work_id", "work_old"),
            ("runtide.claim_generation", "1"),
        ],
    );
    runtime.seed_network(
        "ma-worker-net-foreign",
        &[
            ("runtide.managed", "true"),
            ("runtide.worker_id", "worker-2"),
            ("runtide.work_id", "work_other"),
            ("runtide.claim_generation", "2"),
        ],
    );
    runtime.seed_network("ma-worker-net-malformed", &[("runtide.managed", "true")]);
    let mut options = proxied_options(&runtime, false);
    options.egress = SandboxEgressMode::None;
    let factory = ContainerSandboxFactory::new(options);
    factory
        .reconcile_startup("worker-1")
        .await
        .expect("reconcile");
    let remaining = runtime.network_names();
    assert!(!remaining.contains(&"ma-worker-net-own".to_owned()));
    assert!(remaining.contains(&"ma-worker-net-foreign".to_owned()));
    assert!(remaining.contains(&"ma-worker-net-malformed".to_owned()));
    runtime.cleanup();
}

#[tokio::test]
async fn proxied_container_rebuilds_proxy_network_and_ca_after_idle_reclamation() {
    let runtime = FakeContainerRuntime::new("proxied-idle-rebuild");
    let base = fresh_base("proxied-idle-rebuild");
    let lifecycle = ma_worker::sandbox::SessionLifecyclePolicy {
        idle_timeout: Duration::from_nanos(1),
        ..ma_worker::sandbox::SessionLifecyclePolicy::default()
    };
    let factory =
        ContainerSandboxFactory::with_lifecycle(proxied_options(&runtime, false), lifecycle)
            .expect("factory");
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-idle"))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute("bash", &json!({"command": "printf first"}), &mut stop)
        .await;
    assert!(!first.is_error, "{}", first.content);
    let first_create = runtime.invocations("create ")[0].clone();
    let first_proxy = extract_proxy_addr(&first_create);
    assert_eq!(runtime.network_names().len(), 1);
    assert_eq!(ca_dirs(&base).len(), 1);

    factory.reap_idle().await.expect("reap idle");
    assert!(runtime.container_names().is_empty());
    assert!(runtime.network_names().is_empty());
    assert!(ca_dirs(&base).is_empty());
    assert!(
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(first_proxy))
            .await
            .expect("probe timeout")
            .is_err(),
        "idle cleanup must stop the old proxy listener"
    );

    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "printf second", "restart": true}),
            &mut stop,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "second");
    assert_eq!(runtime.count("create "), 2);
    assert_eq!(runtime.network_names().len(), 1);
    assert_eq!(ca_dirs(&base).len(), 1);
    let second_create = runtime.invocations("create ")[1].clone();
    let second_proxy = extract_proxy_addr(&second_create);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(second_proxy))
            .await
            .expect("probe timeout")
            .is_ok(),
        "rebuilt container must have a reachable new proxy listener"
    );
    sandbox.cleanup_containers().await.expect("cleanup");
    assert!(runtime.container_names().is_empty());
    assert!(runtime.network_names().is_empty());
    assert!(ca_dirs(&base).is_empty());
    factory.shutdown().await.expect("shutdown");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn proxied_container_rebuilds_after_missing_container_and_read_only_mount_change() {
    let runtime = FakeContainerRuntime::new("proxied-rebuild");
    let base = fresh_base("proxied-rebuild");
    let factory = ContainerSandboxFactory::new(proxied_options(&runtime, false));
    let sandbox = factory
        .create_for_claim(base.join("root"), &claim("work-rebuild"))
        .await
        .expect("sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let first = sandbox
        .execute("bash", &json!({"command": "printf one"}), &mut stop)
        .await;
    assert!(!first.is_error, "{}", first.content);
    let first_name = runtime
        .container_names()
        .into_iter()
        .next()
        .expect("container name");
    assert_eq!(runtime.count("create "), 1);
    assert_eq!(runtime.network_names().len(), 1);

    // Simulate a lost/broken container: the next exec must provision a fresh
    // container, internal network, proxy process, and public CA trust file.
    runtime.mark_stopped(&first_name);
    let second = sandbox
        .execute(
            "bash",
            &json!({"command": "printf two", "restart": true}),
            &mut stop,
        )
        .await;
    assert!(!second.is_error, "{}", second.content);
    assert_eq!(second.content, "two");
    assert_eq!(runtime.count("create "), 2);
    assert_eq!(runtime.network_names().len(), 1);
    assert_eq!(ca_dirs(&base).len(), 1);
    let second_create = runtime.invocations("create ")[1].clone();
    let second_proxy = extract_proxy_addr(&second_create);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(second_proxy))
            .await
            .expect("probe timeout")
            .is_ok()
    );

    // Re-registering a read-only root removes the container; the next exec must rebuild
    // the container and proxy session again in the same claim.
    sandbox
        .write_file("ro/note.txt", b"readonly")
        .await
        .expect("write ro");
    sandbox
        .register_read_only_root("ro")
        .await
        .expect("register ro");
    let third = sandbox
        .execute("bash", &json!({"command": "printf three"}), &mut stop)
        .await;
    assert!(!third.is_error, "{}", third.content);
    assert_eq!(third.content, "three");
    assert_eq!(runtime.count("create "), 3);
    assert_eq!(runtime.network_names().len(), 1);
    assert_eq!(ca_dirs(&base).len(), 1);
    let third_create = runtime.invocations("create ")[2].clone();
    assert!(third_create.contains(":/workspace/ro:ro"), "{third_create}");
    let third_proxy = extract_proxy_addr(&third_create);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(third_proxy))
            .await
            .expect("probe timeout")
            .is_ok()
    );
    sandbox.cleanup().await.expect("cleanup");
    factory.shutdown().await.expect("shutdown");
    runtime.cleanup();
    let _ = std::fs::remove_dir_all(&base);
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires a Docker daemon, sandbox image, and allowlisted git URL; manual acceptance gate"]
async fn real_docker_proxied_egress_manual_gate() {
    assert_eq!(
        std::env::var("MA_SANDBOX_PROXY_E2E").as_deref(),
        Ok("1"),
        "set MA_SANDBOX_PROXY_E2E=1 to run the manual Docker proxied-egress gate"
    );
    let image = std::env::var("MA_SANDBOX_CONTAINER_IMAGE")
        .expect("MA_SANDBOX_CONTAINER_IMAGE is required for the manual gate");
    let runtime =
        std::env::var("MA_SANDBOX_CONTAINER_RUNTIME").unwrap_or_else(|_| "docker".to_owned());
    let allowlist = std::env::var("MA_SANDBOX_PROXY_E2E_ALLOWLIST")
        .expect("MA_SANDBOX_PROXY_E2E_ALLOWLIST is required for the manual gate");
    let git_url = std::env::var("MA_SANDBOX_PROXY_E2E_GIT_URL")
        .expect("MA_SANDBOX_PROXY_E2E_GIT_URL is required for the manual gate");
    let mut options = ContainerSandboxOptions::new(image, LocalSandboxOptions::default());
    options.runtime = runtime;
    options.egress = SandboxEgressMode::Proxied;
    options.egress_config.allowed =
        ma_worker::sandbox::parse_egress_allowlist(&allowlist).expect("manual allowlist parses");
    options.egress_proxy_executable = Some(PathBuf::from(env!("CARGO_BIN_EXE_ma-worker")));
    let base = fresh_base("docker-manual");
    let factory = ContainerSandboxFactory::new(options);
    let sandbox = factory
        .create(base.join("root"))
        .await
        .expect("proxied container sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let env_check = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '%s\n' \"$HTTPS_PROXY\" \"$SSL_CERT_FILE\" \"$GIT_SSL_CAINFO\" \"$NODE_EXTRA_CA_CERTS\" \"$REQUESTS_CA_BUNDLE\" \"$CURL_CA_BUNDLE\" \"$PIP_CERT\"; for f in \"$SSL_CERT_FILE\" \"$GIT_SSL_CAINFO\" \"$NODE_EXTRA_CA_CERTS\" \"$REQUESTS_CA_BUNDLE\" \"$CURL_CA_BUNDLE\" \"$PIP_CERT\"; do test \"$f\" = /run/runtide/ca.pem && test -r \"$f\" && ! grep -q 'PRIVATE KEY' \"$f\" || exit 1; done; test -z \"$ALL_PROXY$all_proxy\"; grep -Eq '^nameserver[[:space:]]+127\\.0\\.0\\.1$' /etc/resolv.conf"}),
            &mut stop,
        )
        .await;
    assert!(!env_check.is_error, "{}", env_check.content);
    assert!(
        env_check.content.contains("http://127.0.0.1:")
            || env_check.content.contains("http://172.")
            || env_check.content.contains("http://10."),
        "{}",
        env_check.content
    );
    let proxy_url = env_check
        .content
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .to_owned();
    let gateway = proxy_url
        .strip_prefix("http://")
        .and_then(|rest| rest.split(':').next())
        .expect("manual gate proxy URL host");
    let gateway_probe = sandbox
        .execute(
            "bash",
            &json!({"command": format!(
                "timeout 2 bash -c 'exec 3<>/dev/tcp/{gateway}/1'"
            )}),
            &mut stop,
        )
        .await;
    assert!(
        gateway_probe.is_error,
        "host gateway port 1 must be blocked by the operator firewall prerequisite; got: {}",
        gateway_probe.content
    );
    let denied = sandbox
        .execute(
            "bash",
            &json!({"command": "git ls-remote --heads https://example.com/repo.git"}),
            &mut stop,
        )
        .await;
    assert!(
        denied.is_error,
        "non-allowlisted host must be denied by the proxy; got: {}",
        denied.content
    );
    assert!(env_check.content.contains("/run/runtide/ca.pem"));
    let command = format!(
        "git ls-remote --heads '{}' | head -n 5",
        git_url.replace('\'', "'\\''")
    );
    let result = sandbox
        .execute("bash", &json!({"command": command}), &mut stop)
        .await;
    assert!(
        !result.is_error && !result.content.trim().is_empty(),
        "git fetch through the proxied egress gate failed: {}",
        result.content
    );
    sandbox.cleanup().await.expect("cleanup");
    factory.shutdown().await.expect("shutdown");
    let _ = std::fs::remove_dir_all(&base);
}
