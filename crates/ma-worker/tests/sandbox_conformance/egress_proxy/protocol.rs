// SPDX-License-Identifier: Apache-2.0

//! Policy, SSRF/DNS, protocol, and lifecycle tests for the egress proxy data plane.

use std::net::SocketAddr;
use std::sync::Arc;

use ma_worker::sandbox::{
    CredentialBinding, EgressAllowEntry, EgressCredentialProvider, EgressCredentialScope,
    EgressCredentialStore, EgressError, EgressProxySession,
};
use secrecy::{ExposeSecret, SecretString};
use tokio::net::TcpStream;

use super::{
    FakeResolver, RecordingUpstream, ResolverAnswer, config_with_https, connect_proxy_response,
    global_ip, identity, plain_response, start_proxy, tls_request,
};

#[tokio::test]
async fn connect_denies_unlisted_ip_literal_and_port_mismatch_before_dns() {
    let resolver = FakeResolver::with(
        "evil.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"ok");
    let (proxy, addr) = start_proxy(
        "deny-before-dns",
        config_with_https("api.example.test"),
        resolver.clone(),
        upstream.clone(),
    )
    .await;
    for (host, port) in [
        ("evil.example.test", 443),
        ("203.0.113.10", 443),
        ("localhost", 443),
        ("api.example.test", 8443),
        ("api.example.test", 0),
        ("*.example.test", 443),
        ("api.example.test.", 443),
    ] {
        let response = connect_proxy_response(addr, host, port).await;
        assert_eq!(response.status, 403, "{host}:{port}");
        assert!(response.body_text().contains("egress request denied"));
    }
    assert!(
        resolver.calls().is_empty(),
        "policy denials must not query DNS: {:?}",
        resolver.calls()
    );
    assert!(upstream.requests().is_empty());
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn connect_denies_non_global_and_failed_dns_answers() {
    let resolver = FakeResolver::new();
    let upstream = RecordingUpstream::responding(200, vec![], b"should not be reached");
    let (proxy, addr) = start_proxy(
        "non-global-dns",
        config_with_https("api.example.test"),
        resolver.clone(),
        upstream.clone(),
    )
    .await;
    let cases = vec![
        ResolverAnswer::Addresses(vec!["127.0.0.1".parse().expect("loopback")]),
        ResolverAnswer::Addresses(vec!["10.0.0.5".parse().expect("private")]),
        ResolverAnswer::Addresses(vec!["169.254.169.254".parse().expect("metadata")]),
        ResolverAnswer::Addresses(vec!["::ffff:127.0.0.1".parse().expect("mapped")]),
        ResolverAnswer::Addresses(vec![
            global_ip(),
            "192.168.1.10".parse().expect("mixed private"),
        ]),
        ResolverAnswer::Empty,
        ResolverAnswer::Timeout,
        ResolverAnswer::Failed,
    ];
    for answer in cases {
        resolver.set("api.example.test", vec![answer]);
        let response = connect_proxy_response(addr, "api.example.test", 443).await;
        assert_eq!(
            response.status, 403,
            "denied answer must return generic error"
        );
        assert!(!response.body_text().contains("10.0.0.5"));
        assert!(!response.body_text().contains("169.254.169.254"));
    }
    assert!(upstream.requests().is_empty());
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn dns_rebinding_is_pinned_to_the_first_checked_global_address() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![
            ResolverAnswer::Addresses(vec![global_ip()]),
            ResolverAnswer::Addresses(vec!["10.0.0.5".parse().expect("rebind private")]),
        ],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"pinned");
    let (proxy, addr) = start_proxy(
        "dns-rebind",
        config_with_https("api.example.test"),
        resolver.clone(),
        upstream.clone(),
    )
    .await;
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca,
        "api.example.test",
        "api.example.test",
        443,
        b"GET /path HTTP/1.1\r\nHost: api.example.test\r\n\r\n",
    )
    .await
    .expect("tls request");
    assert_eq!(response.status, 200);
    assert_eq!(
        resolver.calls().len(),
        1,
        "proxy must resolve once and never re-resolve for connect"
    );
    let requests = upstream.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].pinned, vec![global_ip()]);
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn non_http_protocols_and_plaintext_http_default_deny() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"ok");
    let (proxy, addr) = start_proxy(
        "non-http",
        config_with_https("api.example.test"),
        resolver.clone(),
        upstream.clone(),
    )
    .await;
    let ssh = plain_response(addr, b"SSH-2.0-OpenSSH_9.0\r\n\r\n")
        .await
        .expect("non-HTTP request must be rejected with a generic error");
    assert_eq!(ssh.status, 400);
    let h2 = plain_response(addr, b"PRI * HTTP/2.0\r\n\r\n")
        .await
        .expect("prior-knowledge HTTP/2 preface must be rejected");
    assert_eq!(h2.status, 400);
    let http = plain_response(
        addr,
        b"GET http://api.example.test/ HTTP/1.1\r\nHost: api.example.test\r\n\r\n",
    )
    .await
    .expect("HTTP denial response");
    assert_eq!(http.status, 403);
    assert!(http.body_text().contains("plaintext_http_disabled"));
    assert!(resolver.calls().is_empty());
    assert!(upstream.requests().is_empty());
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn explicit_allowlisted_http_forwarding_works_in_development_mode() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(
        201,
        vec![("x-upstream".to_owned(), "yes".to_owned())],
        b"created",
    );
    let mut config = ma_worker::sandbox::EgressConfig {
        allow_plaintext_http: true,
        ..ma_worker::sandbox::EgressConfig::default()
    };
    config.allow_entry(EgressAllowEntry::new("api.example.test", 80).expect("entry"));
    let (proxy, addr) = start_proxy("plain-http", config, resolver.clone(), upstream.clone()).await;
    let response = plain_response(
        addr,
        b"POST http://api.example.test/v1/items?q=1 HTTP/1.1\r\nHost: api.example.test\r\nContent-Length: 4\r\nX-Custom: kept\r\n\r\nbody",
    )
    .await
    .expect("plain response");
    assert_eq!(response.status, 201);
    assert_eq!(response.body_text(), "created");
    let requests = upstream.requests();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].https);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/v1/items?q=1");
    assert_eq!(requests[0].body, b"body");
    assert_eq!(requests[0].header("x-custom"), Some("kept"));
    let ambiguous = plain_response(
        addr,
        b"POST http://api.example.test/a/../admin HTTP/1.1\r\nHost: api.example.test\r\nContent-Length: 0\r\n\r\n",
    )
    .await
    .expect("ambiguous response");
    assert_eq!(ambiguous.status, 400);
    assert!(ambiguous.body_text().contains("ambiguous_path"));
    assert_eq!(upstream.requests().len(), 1);
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn upstream_redirects_are_returned_and_never_followed() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(
        302,
        vec![(
            "location".to_owned(),
            "https://elsewhere.example.test/".to_owned(),
        )],
        b"redirect",
    );
    let (proxy, addr) = start_proxy(
        "redirect",
        config_with_https("api.example.test"),
        resolver,
        upstream.clone(),
    )
    .await;
    let ca = proxy.ca_der().expect("ca der");
    let response = tls_request(
        addr,
        ca,
        "api.example.test",
        "api.example.test",
        443,
        b"GET /start HTTP/1.1\r\nHost: api.example.test\r\n\r\n",
    )
    .await
    .expect("tls request");
    assert_eq!(response.status, 302);
    assert_eq!(
        upstream.requests().len(),
        1,
        "proxy must not follow redirects"
    );
    proxy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn upstream_failures_return_generic_errors_without_leaking_details() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    for (error, expected_status) in [
        (ma_worker::sandbox::UpstreamError::Timeout, 504),
        (ma_worker::sandbox::UpstreamError::TooLarge, 502),
        (ma_worker::sandbox::UpstreamError::Connect, 502),
    ] {
        let upstream = RecordingUpstream::failing(error);
        let (proxy, addr) = start_proxy(
            "upstream-errors",
            config_with_https("api.example.test"),
            resolver.clone(),
            upstream.clone(),
        )
        .await;
        let ca = proxy.ca_der().expect("ca der");
        let response = tls_request(
            addr,
            ca,
            "api.example.test",
            "api.example.test",
            443,
            b"GET / HTTP/1.1\r\nHost: api.example.test\r\nAuthorization: Bearer attacker-secret\r\n\r\n",
        )
        .await
        .expect("tls response");
        assert_eq!(response.status, expected_status);
        assert!(!response.body_text().contains("attacker-secret"));
        assert!(response.body_text().contains("egress request denied"));
        assert_eq!(upstream.requests().len(), 1);
        proxy.shutdown().await.expect("shutdown");
    }
}

#[tokio::test]
async fn proxy_shutdown_drops_credentials_ca_and_listener_fail_closed() {
    let resolver = FakeResolver::with(
        "api.example.test",
        vec![ResolverAnswer::Addresses(vec![global_ip()])],
    );
    let upstream = RecordingUpstream::responding(200, vec![], b"ok");
    let (proxy, addr) = start_proxy(
        "shutdown",
        config_with_https("api.example.test"),
        resolver,
        upstream,
    )
    .await;
    let binding = CredentialBinding::authorization("git:resource").expect("binding");
    proxy
        .register_credential(
            "api.example.test",
            443,
            binding,
            SecretString::from("synthetic-secret".to_owned()),
        )
        .expect("register");
    assert_eq!(proxy.credential_count(), 1);
    assert!(proxy.ca_pem().is_ok());
    assert!(proxy.is_running());
    proxy.shutdown().await.expect("shutdown");
    assert!(!proxy.is_running());
    assert_eq!(proxy.credential_count(), 0);
    assert!(proxy.ca_pem().is_err());
    assert!(proxy.local_addr().is_none());
    let refused = TcpStream::connect(addr).await;
    assert!(refused.is_err(), "stopped listener must refuse connections");
    let binding = CredentialBinding::authorization("git:resource").expect("binding");
    assert!(
        proxy
            .register_credential(
                "api.example.test",
                443,
                binding,
                SecretString::from("synthetic-secret".to_owned()),
            )
            .is_err(),
        "stopped proxy must reject new credentials"
    );
}

#[test]
fn credential_store_tracks_scope_redacts_debug_and_clears() {
    let scope = EgressCredentialScope {
        session_id: "session-1".to_owned(),
        work_id: "work-1".to_owned(),
        claim_generation: 3,
    };
    let store = EgressCredentialStore::new(scope.clone());
    let binding = CredentialBinding::authorization("git:res").expect("binding");
    store
        .insert(
            &binding,
            SecretString::from("synthetic-store-secret".to_owned()),
        )
        .expect("insert");
    assert_eq!(store.scope(), &scope);
    assert_eq!(store.len(), 1);
    let resolved = store.resolve(&binding).expect("resolve");
    assert_eq!(resolved.expose_secret(), "synthetic-store-secret");
    let debug = format!("{store:?}");
    assert!(!debug.contains("synthetic-store-secret"), "{debug}");
    assert!(debug.contains("session-1"));
    store.clear();
    assert!(store.is_empty());
    assert!(matches!(
        store.resolve(&binding),
        Err(EgressError::CredentialUnavailable)
    ));
}

#[test]
fn proxy_identity_and_ca_are_available_without_private_keys_in_debug() {
    let identity = identity("debug");
    let proxy = EgressProxySession::new(identity.clone(), config_with_https("api.example.test"))
        .expect("proxy");
    assert_eq!(proxy.identity(), &identity);
    let debug = format!("{proxy:?}");
    assert!(!debug.contains("PRIVATE KEY"));
    let ca = proxy.ca_pem().expect("ca pem");
    assert!(ca.starts_with("-----BEGIN CERTIFICATE-----"));
    assert!(!ca.contains("PRIVATE KEY"));
    let _ = Arc::new(proxy);
    let _: SocketAddr = SocketAddr::from(([127, 0, 0, 1], 1));
}

#[test]
fn ephemeral_ca_issues_leaf_certificate() {
    let ca = ma_worker::sandbox::EphemeralEgressCa::generate(
        std::time::Duration::from_secs(3600),
        ma_worker::sandbox::EphemeralEgressCa::now_unix().expect("now"),
    )
    .expect("ca");
    let leaf = ca.issue_leaf(
        "api.example.test",
        ma_worker::sandbox::EphemeralEgressCa::now_unix().expect("now"),
    );
    assert!(leaf.is_ok(), "{:?}", leaf.err());
}

#[test]
fn egress_config_parses_allowlists_and_enforces_bounds() {
    let defaults = ma_worker::sandbox::EgressConfig::default();
    defaults.validate().expect("default config is bounded");
    assert!(defaults.allowed.is_empty());
    assert!(!defaults.allow_plaintext_http);
    let parsed =
        ma_worker::sandbox::parse_egress_allowlist("API.Example.test, registry.example.test:8443 ")
            .expect("allowlist parses");
    assert_eq!(parsed.len(), 2);
    assert!(
        parsed
            .iter()
            .any(|entry| { entry.host() == "api.example.test" && entry.port() == 443 })
    );
    assert!(
        parsed
            .iter()
            .any(|entry| { entry.host() == "registry.example.test" && entry.port() == 8443 })
    );
    assert!(
        ma_worker::sandbox::parse_egress_allowlist("")
            .expect("empty")
            .is_empty()
    );
    for bad in [
        "203.0.113.10",
        "2001:db8::1",
        "*.example.test",
        "api.example.test,",
        "api.example.test:0",
        "api.example.test:70000",
        "api.example.test:bad",
    ] {
        assert!(
            ma_worker::sandbox::parse_egress_allowlist(bad).is_err(),
            "invalid allowlist {bad:?} must be rejected"
        );
    }
    let invalid = ma_worker::sandbox::EgressConfig {
        dns_timeout: std::time::Duration::from_millis(1),
        ..ma_worker::sandbox::EgressConfig::default()
    };
    assert!(invalid.validate().is_err());
    let invalid = ma_worker::sandbox::EgressConfig {
        max_connections: 0,
        ..ma_worker::sandbox::EgressConfig::default()
    };
    assert!(invalid.validate().is_err());
    let invalid = ma_worker::sandbox::EgressConfig {
        max_request_bytes: 10,
        ..ma_worker::sandbox::EgressConfig::default()
    };
    assert!(invalid.validate().is_err());
    let invalid = ma_worker::sandbox::EgressConfig {
        ca_validity: std::time::Duration::from_secs(1),
        ..ma_worker::sandbox::EgressConfig::default()
    };
    assert!(invalid.validate().is_err());
    assert_eq!(ma_worker::sandbox::EgressConfig::default().proxy_port, 3128);
    let invalid = ma_worker::sandbox::EgressConfig {
        proxy_port: 80,
        ..ma_worker::sandbox::EgressConfig::default()
    };
    assert!(invalid.validate().is_err());
    let test_ephemeral = ma_worker::sandbox::EgressConfig {
        proxy_port: 0,
        ..ma_worker::sandbox::EgressConfig::default()
    };
    test_ephemeral
        .validate()
        .expect("ephemeral test port allowed by library");
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_child_process_reports_cleared_env_and_root_cwd() {
    use std::process::Stdio;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_ma-worker"))
        .arg("__egress_proxy_child")
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn proxy child");
    let mut stdin = child.stdin.take().expect("stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));
    let init = serde_json::json!({
        "type": "init",
        "identity": {
            "worker_id": "worker-1",
            "session_id": "session-1",
            "work_id": "work-1",
            "claim_generation": 1,
        },
        "config": {
            "allowed": [],
            "allow_plaintext_http": false,
            "dns_timeout_ms": 5000,
            "connect_timeout_ms": 10000,
            "request_timeout_ms": 120000,
            "max_connections": 32,
            "max_header_bytes": 32768,
            "max_request_bytes": 16777216,
            "max_response_bytes": 67108864,
            "ca_validity_ms": 86400000,
            "proxy_port": 0,
        },
    });
    stdin
        .write_all(format!("{}\n", serde_json::to_string(&init).expect("json")).as_bytes())
        .await
        .expect("write init");
    stdin.flush().await.expect("flush init");
    let mut line = String::new();
    stdout
        .read_line(&mut line)
        .await
        .expect("read init response");
    let response: serde_json::Value = serde_json::from_str(line.trim()).expect("init json");
    assert_eq!(
        response.get("ok").and_then(serde_json::Value::as_bool),
        Some(true)
    );
    assert_eq!(
        response
            .get("env_cleared")
            .and_then(serde_json::Value::as_bool),
        Some(true),
        "child process must observe an empty environment"
    );
    assert_eq!(
        response
            .get("cwd_root")
            .and_then(serde_json::Value::as_bool),
        Some(true),
        "child process must run from /"
    );
    let ca = response
        .get("ca_pem")
        .and_then(serde_json::Value::as_str)
        .expect("ca pem");
    assert!(ca.starts_with("-----BEGIN CERTIFICATE-----"));
    assert!(!ca.contains("PRIVATE KEY"));
    stdin
        .write_all(b"{\"type\":\"shutdown\"}\n")
        .await
        .expect("write shutdown");
    stdin.flush().await.expect("flush shutdown");
    let status = tokio::time::timeout(std::time::Duration::from_secs(5), child.wait())
        .await
        .expect("child exit timeout")
        .expect("child wait");
    assert!(status.success());
}
