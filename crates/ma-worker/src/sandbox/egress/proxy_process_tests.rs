// SPDX-License-Identifier: Apache-2.0

//! In-process protocol and lifecycle unit tests for the isolated egress proxy child handler.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use secrecy::SecretString;
use serde_json::json;

use std::path::Path;

use crate::sandbox::egress::{
    CredentialBinding, EgressConfig, EgressProxyIdentity, EgressProxySession,
};
use crate::sandbox::proxy_process::{
    ProxyProcess, SessionProxyHandle, config_json, handle_child_command, identity_json,
    run_egress_proxy_child_if_requested,
};

fn sample_identity() -> EgressProxyIdentity {
    EgressProxyIdentity {
        worker_id: "worker-test".to_owned(),
        session_id: "session-test".to_owned(),
        work_id: "work-test".to_owned(),
        claim_generation: 2,
    }
}

fn sample_config() -> EgressConfig {
    let mut config = EgressConfig::default();
    config.allow_https("api.github.com").expect("allow https");
    config
}

#[tokio::test]
async fn child_control_protocol_handles_init_register_start_shutdown_and_errors() {
    assert!(run_egress_proxy_child_if_requested().await.is_none());

    let mut session: Option<EgressProxySession> = None;

    // Commands before init fail cleanly without stopping.
    let (resp, stop) = handle_child_command(&mut session, &json!({ "type": "unknown" })).await;
    assert_eq!(resp["ok"], false);
    assert!(!stop);

    let (resp, stop) =
        handle_child_command(&mut session, &json!({ "type": "register_credential" })).await;
    assert_eq!(resp["ok"], false);
    assert!(!stop);

    let (resp, stop) = handle_child_command(&mut session, &json!({ "type": "start" })).await;
    assert_eq!(resp["ok"], false);
    assert!(!stop);

    // Invalid init payloads (missing identity, missing config, non-array allowed).
    let (resp, _) = handle_child_command(&mut session, &json!({ "type": "init" })).await;
    assert_eq!(resp["ok"], false);

    let (resp, _) = handle_child_command(
        &mut session,
        &json!({
            "type": "init",
            "identity": identity_json(&sample_identity()),
            "config": { "allowed": "not-an-array" }
        }),
    )
    .await;
    assert_eq!(resp["ok"], false);

    // Valid init round-trips identity_json + config_json and returns PEM CA.
    let init_cmd = json!({
        "type": "init",
        "identity": identity_json(&sample_identity()),
        "config": config_json(&sample_config()),
    });
    let (resp, stop) = handle_child_command(&mut session, &init_cmd).await;
    assert_eq!(resp["ok"], true);
    assert!(!stop);
    let ca_pem = resp["ca_pem"].as_str().expect("ca_pem");
    assert!(ca_pem.contains("BEGIN CERTIFICATE"));
    assert!(session.is_some());

    // register_credential: valid and invalid payloads.
    let (resp, _) = handle_child_command(
        &mut session,
        &json!({
            "type": "register_credential",
            "host": "api.github.com",
            "port": 443,
            "credential_id": "gh-cred",
            "header": "authorization",
            "secret": "synthetic-secret"
        }),
    )
    .await;
    assert_eq!(resp["ok"], true);

    let (resp, _) = handle_child_command(
        &mut session,
        &json!({
            "type": "register_credential",
            "host": "api.github.com",
            "port": 443,
            "credential_id": "gh-cred",
            "header": "cookie",
            "secret": "synthetic-secret"
        }),
    )
    .await;
    assert_eq!(resp["ok"], false);

    // start: invalid bind_addr fails; valid loopback bind succeeds.
    let (resp, _) = handle_child_command(
        &mut session,
        &json!({ "type": "start", "bind_addr": "not-a-socket-addr" }),
    )
    .await;
    assert_eq!(resp["ok"], false);

    let (resp, _) = handle_child_command(
        &mut session,
        &json!({ "type": "start", "bind_addr": "127.0.0.1:0" }),
    )
    .await;
    assert_eq!(resp["ok"], true);
    let bound = resp["addr"].as_str().expect("bound addr");
    assert!(bound.starts_with("127.0.0.1:"));

    // shutdown stops the loop cleanly.
    let (resp, stop) = handle_child_command(&mut session, &json!({ "type": "shutdown" })).await;
    assert_eq!(resp["ok"], true);
    assert!(stop);
}

#[cfg(unix)]
#[test]
fn accept_error_classification_keeps_transient_failures_listening() {
    use crate::sandbox::egress::proxy::accept_error_is_fatal;
    use nix::errno::Errno;
    assert!(accept_error_is_fatal(&std::io::Error::from_raw_os_error(
        Errno::EBADF as i32
    )));
    for errno in [
        Errno::EMFILE,
        Errno::ENFILE,
        Errno::ENOBUFS,
        Errno::ECONNABORTED,
    ] {
        assert!(
            !accept_error_is_fatal(&std::io::Error::from_raw_os_error(errno as i32)),
            "{errno:?} must be retried"
        );
    }
}

#[tokio::test]
async fn in_process_session_proxy_handle_and_spawn_error_work() {
    let session = EgressProxySession::new(sample_identity(), sample_config()).expect("session");
    let handle: &dyn SessionProxyHandle = &session;
    assert!(!handle.is_running());
    assert!(handle.ca_pem().expect("ca").contains("BEGIN CERTIFICATE"));
    handle
        .register_credential(
            "api.github.com",
            443,
            CredentialBinding::authorization("cred-1").expect("binding"),
            SecretString::from("synthetic-token".to_owned()),
        )
        .await
        .expect("register");
    let addr = handle
        .start_on(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .expect("start_on");
    assert_ne!(addr.port(), 0);
    assert!(handle.is_running());
    handle.shutdown().await.expect("shutdown");
    assert!(!handle.is_running());

    // Spawning a nonexistent binary returns EgressProxyError::Process.
    assert!(
        ProxyProcess::spawn(
            Path::new("/nonexistent/runtide-proxy-binary"),
            sample_identity(),
            sample_config(),
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn read_chunked_bounded_accepts_crlf_split_across_buffers() {
    let raw = b"5\r\nhello\r\n0\r\n\r\n";
    let mut reader = tokio::io::BufReader::with_capacity(1, &raw[..]);
    let body = crate::sandbox::egress::proxy::io::read_chunked_bounded(&mut reader, 1024, 64)
        .await
        .expect("chunked body");
    assert_eq!(body, b"hello");
}
