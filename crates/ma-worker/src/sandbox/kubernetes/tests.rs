// SPDX-License-Identifier: Apache-2.0

//! Unit tests for Kubernetes WebSocket framing, exec transport, and REST API error paths.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::sandbox::contract::LocalSandboxOptions;
use crate::sandbox::kubernetes::api::KubernetesApiRuntime;
use crate::sandbox::kubernetes::exec_transport::{ExecEndpoint, parse_exec_status, start_exec};
use crate::sandbox::kubernetes::options::{KubernetesPodSandboxOptions, KubernetesWorkVolume};
use crate::sandbox::kubernetes::runtime::{PodExecChunk, PodRuntime, PodSpec};
use crate::sandbox::kubernetes::ws::{WsConn, WsFrame, accept_key, new_client_key};
use crate::sandbox::runtime::{ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason};

fn ws_server_frame(fin: bool, opcode: u8, masked: bool, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push((if fin { 0x80 } else { 0 }) | (opcode & 0x0f));
    let mask_bit = if masked { 0x80 } else { 0 };
    if payload.len() < 126 {
        out.push(mask_bit | payload.len() as u8);
    } else if payload.len() <= usize::from(u16::MAX) {
        out.push(mask_bit | 126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        out.push(mask_bit | 127);
        out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    if masked {
        out.extend_from_slice(&[1, 2, 3, 4]);
    }
    out.extend_from_slice(payload);
    out
}

#[tokio::test]
async fn ws_conn_reads_all_frame_types_lengths_and_rejects_protocol_errors() {
    // 1. Short binary + 16-bit extended binary (200 bytes) + Ping + Pong + Text(Other) + Close.
    let (client_io, mut server_io) = tokio::io::duplex(8192);
    let mut leftover = ws_server_frame(true, 0x2, false, b"hi");
    let big = vec![b'x'; 200];
    leftover.extend_from_slice(&ws_server_frame(true, 0x2, false, &big));
    let mut wire = Vec::new();
    // 64-bit extended length (127) small payload test:
    wire.push(0x82);
    wire.push(127);
    wire.extend_from_slice(&4u64.to_be_bytes());
    wire.extend_from_slice(b"64bt");
    wire.extend_from_slice(&ws_server_frame(true, 0x9, false, b"ping"));
    wire.extend_from_slice(&ws_server_frame(true, 0xa, false, b""));
    wire.extend_from_slice(&ws_server_frame(true, 0x1, false, b"text"));
    wire.extend_from_slice(&ws_server_frame(true, 0x8, false, b""));
    server_io.write_all(&wire).await.expect("write");

    let conn = WsConn::new(Box::new(client_io), leftover);
    assert!(format!("{conn:?}").contains("WsConn"));
    let (mut reader, mut writer) = conn.split();
    assert!(matches!(reader.read_frame().await.expect("f1"), WsFrame::Binary(b) if b == b"hi"));
    assert!(matches!(reader.read_frame().await.expect("f2"), WsFrame::Binary(b) if b.len() == 200));
    assert!(matches!(reader.read_frame().await.expect("f3"), WsFrame::Binary(b) if b == b"64bt"));
    assert!(matches!(reader.read_frame().await.expect("f4"), WsFrame::Ping(b) if b == b"ping"));
    assert!(matches!(
        reader.read_frame().await.expect("f5"),
        WsFrame::Pong
    ));
    assert!(matches!(
        reader.read_frame().await.expect("f6"),
        WsFrame::Other
    ));
    assert!(matches!(
        reader.read_frame().await.expect("f7"),
        WsFrame::Close
    ));

    // Write masked pong (short + 126-byte extended) and close.
    writer.pong(b"ok").await.expect("short pong");
    writer.pong(&[b'p'; 130]).await.expect("extended pong");
    writer.close().await.expect("close");
    let mut client_written = vec![0u8; 256];
    let n = server_io.read(&mut client_written).await.expect("read");
    assert!(n > 130);

    // 2. Reject oversized frame (> MAX_FRAME_BYTES).
    let (c, _s) = tokio::io::duplex(64);
    let mut huge = vec![0x82, 127];
    huge.extend_from_slice(&(20 * 1024 * 1024_u64).to_be_bytes());
    let (mut reader, _writer) = WsConn::new(Box::new(c), huge).split();
    assert!(reader.read_frame().await.is_err());

    // 3. Reject masked server frame.
    let (c, _s) = tokio::io::duplex(64);
    let (mut reader, _writer) =
        WsConn::new(Box::new(c), ws_server_frame(true, 0x2, true, b"a")).split();
    assert!(reader.read_frame().await.is_err());

    // 4. Reject fragmented data frame.
    let (c, _s) = tokio::io::duplex(64);
    let (mut reader, _writer) =
        WsConn::new(Box::new(c), ws_server_frame(false, 0x2, false, b"a")).split();
    assert!(reader.read_frame().await.is_err());

    // 5. Reject unsupported opcode (0x3).
    let (c, _s) = tokio::io::duplex(64);
    let (mut reader, _writer) =
        WsConn::new(Box::new(c), ws_server_frame(true, 0x3, false, b"")).split();
    assert!(reader.read_frame().await.is_err());

    // 6. Unexpected EOF returns error.
    let (c, s) = tokio::io::duplex(64);
    drop(s);
    let (mut reader, _writer) = WsConn::new(Box::new(c), vec![0x82]).split();
    assert!(reader.read_frame().await.is_err());

    let key = new_client_key().expect("key");
    assert!(!accept_key(&key).is_empty());
}

#[test]
fn exec_transport_status_and_debug_redaction() {
    let ep = ExecEndpoint {
        url: "https://k8s.example/exec".to_owned(),
        token: "super-secret-sa-token".to_owned(),
        ca_cert_file: None,
    };
    let dbg = format!("{ep:?}");
    assert!(dbg.contains("<redacted>"));
    assert!(!dbg.contains("super-secret-sa-token"));

    assert_eq!(
        parse_exec_status(br#"{"status":"Success"}"#).expect("ok"),
        0
    );
    assert_eq!(
        parse_exec_status(
            br#"{"status":"Failure","details":{"causes":[{"reason":"ExitCode","message":"42"}]}}"#
        )
        .expect("exit 42"),
        42
    );
    assert_eq!(
        parse_exec_status(br#"{"status":"Failure","details":{}}"#).expect("no cause"),
        -1
    );
    assert!(parse_exec_status(b"not-json").is_err());
    assert!(parse_exec_status(br#"{"status":"Unknown"}"#).is_err());
}

async fn read_ws_key(stream: &mut tokio::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let n = stream.read(&mut chunk).await.expect("read req");
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8_lossy(&buf);
    head.lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| v.trim().to_owned())
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn exec_transport_handles_upgrade_errors_tls_validation_and_channels() {
    // 1. Invalid URL, unsupported scheme, and https missing/invalid CA cert.
    assert!(
        start_exec(ExecEndpoint {
            url: "not a url".to_owned(),
            token: "t".to_owned(),
            ca_cert_file: None,
        })
        .await
        .is_err()
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let mode = Arc::new(AtomicUsize::new(0));
    let mode_clone = mode.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let current = mode_clone.load(Ordering::SeqCst);
            let key = read_ws_key(&mut stream).await;
            let accept = accept_key(&key);
            match current {
                0 => {
                    // Reject non-101.
                    let _ = stream
                        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                        .await;
                }
                1 => {
                    // Unsupported subprotocol.
                    let resp = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: wrong.proto\r\n\r\n"
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
                2 => {
                    // Close before headers complete.
                    let _ = stream.write_all(b"HTTP/1.1 101").await;
                }
                3 => {
                    // Valid upgrade with stdout, stderr, ping, pong, text, empty ch, and status=7.
                    let mut resp = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: v4.channel.k8s.io\r\n\r\n"
                    )
                    .into_bytes();
                    resp.extend_from_slice(&ws_server_frame(true, 0x2, false, b"\x01hello"));
                    resp.extend_from_slice(&ws_server_frame(true, 0x2, false, b"\x02warn"));
                    resp.extend_from_slice(&ws_server_frame(true, 0x2, false, b""));
                    resp.extend_from_slice(&ws_server_frame(true, 0x2, false, b"\x09ignored"));
                    resp.extend_from_slice(&ws_server_frame(true, 0x9, false, b"hb"));
                    resp.extend_from_slice(&ws_server_frame(true, 0xa, false, b""));
                    resp.extend_from_slice(&ws_server_frame(true, 0x1, false, b"txt"));
                    let mut status_frame = vec![3u8];
                    status_frame.extend_from_slice(
                        br#"{"status":"Failure","details":{"causes":[{"reason":"ExitCode","message":"7"}]}}"#,
                    );
                    resp.extend_from_slice(&ws_server_frame(true, 0x2, false, &status_frame));
                    let _ = stream.write_all(&resp).await;
                    let mut sink = [0u8; 256];
                    let _ = stream.read(&mut sink).await;
                }
                4 => {
                    // Valid upgrade that closes before sending status frame.
                    let mut resp = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                    )
                    .into_bytes();
                    resp.extend_from_slice(&ws_server_frame(true, 0x8, false, b""));
                    let _ = stream.write_all(&resp).await;
                }
                5 => {
                    // Invalid status JSON on channel 3.
                    let mut resp = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                    )
                    .into_bytes();
                    resp.extend_from_slice(&ws_server_frame(true, 0x2, false, b"\x03{bad"));
                    let _ = stream.write_all(&resp).await;
                }
                _ => {
                    // Bad TLS client will fail handshake on raw TCP.
                    let _ = stream.write_all(b"not-tls").await;
                }
            }
        }
    });

    let http_url = format!("http://{addr}/api/v1/namespaces/ns/pods/p/exec");

    // Mode 0: 403 rejected.
    mode.store(0, Ordering::SeqCst);
    assert!(
        start_exec(ExecEndpoint {
            url: http_url.clone(),
            token: "tok".to_owned(),
            ca_cert_file: None,
        })
        .await
        .is_err()
    );

    // Mode 1: unsupported subprotocol.
    mode.store(1, Ordering::SeqCst);
    assert!(
        start_exec(ExecEndpoint {
            url: http_url.clone(),
            token: "tok".to_owned(),
            ca_cert_file: None,
        })
        .await
        .is_err()
    );

    // Mode 2: closed during upgrade.
    mode.store(2, Ordering::SeqCst);
    assert!(
        start_exec(ExecEndpoint {
            url: http_url.clone(),
            token: "tok".to_owned(),
            ca_cert_file: None,
        })
        .await
        .is_err()
    );

    // Mode 3: full channel exercise + exit code 7.
    mode.store(3, Ordering::SeqCst);
    let mut proc = start_exec(ExecEndpoint {
        url: http_url.clone(),
        token: "tok".to_owned(),
        ca_cert_file: None,
    })
    .await
    .expect("exec mode 3");
    let mut chunks = Vec::new();
    while let Some(item) = proc.output.next().await {
        chunks.push(item.expect("chunk"));
    }
    assert!(
        matches!(chunks.as_slice(), [PodExecChunk::Stdout(o), PodExecChunk::Stderr(e)] if o == b"hello" && e == b"warn")
    );
    assert_eq!(proc.exit.await.expect("exit"), 7);

    // Mode 4: close before status -> error.
    mode.store(4, Ordering::SeqCst);
    let mut proc = start_exec(ExecEndpoint {
        url: http_url.clone(),
        token: "tok".to_owned(),
        ca_cert_file: None,
    })
    .await
    .expect("exec mode 4");
    while proc.output.next().await.is_some() {}
    assert!(proc.exit.await.is_err());

    // Mode 5: malformed status JSON -> error.
    mode.store(5, Ordering::SeqCst);
    let mut proc = start_exec(ExecEndpoint {
        url: http_url.clone(),
        token: "tok".to_owned(),
        ca_cert_file: None,
    })
    .await
    .expect("exec mode 5");
    while proc.output.next().await.is_some() {}
    assert!(proc.exit.await.is_err());

    // Mode 6: https CA validation error branches (missing file, empty PEM, invalid base64).
    mode.store(6, Ordering::SeqCst);
    let https_url = format!("https://{addr}/api/v1/namespaces/ns/pods/p/exec");
    assert!(
        start_exec(ExecEndpoint {
            url: https_url.clone(),
            token: "tok".to_owned(),
            ca_cert_file: None,
        })
        .await
        .is_err()
    );
    let tmp = PathBuf::from(format!(
        "/tmp/rt-k8s-ca-{}",
        &uuid::Uuid::now_v7().simple().to_string()[..10]
    ));
    std::fs::create_dir_all(&tmp).expect("tmp");
    let empty_ca = tmp.join("empty.pem");
    std::fs::write(&empty_ca, "no certs here").expect("empty ca");
    assert!(
        start_exec(ExecEndpoint {
            url: https_url.clone(),
            token: "tok".to_owned(),
            ca_cert_file: Some(empty_ca),
        })
        .await
        .is_err()
    );
    let bad_b64_ca = tmp.join("bad.pem");
    std::fs::write(
        &bad_b64_ca,
        "-----BEGIN CERTIFICATE-----\n@@@not-base64@@@\n-----END CERTIFICATE-----\n",
    )
    .expect("bad ca");
    assert!(
        start_exec(ExecEndpoint {
            url: https_url,
            token: "tok".to_owned(),
            ca_cert_file: Some(bad_b64_ca),
        })
        .await
        .is_err()
    );
    let _ = std::fs::remove_dir_all(&tmp);
    server.abort();
}

#[tokio::test]
async fn kubernetes_api_runtime_covers_tls_token_and_http_error_paths() {
    let tmp = PathBuf::from(format!(
        "/tmp/rt-k8s-api-{}",
        &uuid::Uuid::now_v7().simple().to_string()[..10]
    ));
    std::fs::create_dir_all(&tmp).expect("tmp");
    let empty_tok = tmp.join("empty.tok");
    std::fs::write(&empty_tok, "   \n").expect("empty tok");
    let good_tok = tmp.join("good.tok");
    std::fs::write(&good_tok, "sa-token-123").expect("good tok");
    let bad_ca = tmp.join("bad.pem");
    std::fs::write(&bad_ca, "not a pem bundle").expect("bad ca");

    // 1. Empty token & missing token fail cleanly.
    let mut opts = KubernetesPodSandboxOptions::new(
        "alpine:3.20",
        tmp.clone(),
        LocalSandboxOptions::default(),
    );
    opts.api_url = "http://127.0.0.1:9".to_owned();
    opts.service_account_token_file = empty_tok;
    let rt_empty = KubernetesApiRuntime::new(&opts);
    assert!(format!("{rt_empty:?}").contains("KubernetesApiRuntime"));
    assert!(rt_empty.inspect("p1").await.is_err());

    opts.service_account_token_file = tmp.join("missing.tok");
    let rt_missing = KubernetesApiRuntime::new(&opts);
    assert!(rt_missing.inspect("p1").await.is_err());

    // 2. HTTPS client CA validation errors (missing ca_cert_file, invalid PEM).
    opts.api_url = "https://127.0.0.1:9".to_owned();
    opts.service_account_token_file = good_tok.clone();
    opts.ca_cert_file = None;
    assert!(
        KubernetesApiRuntime::new(&opts)
            .inspect("p1")
            .await
            .is_err()
    );
    opts.ca_cert_file = Some(bad_ca);
    assert!(
        KubernetesApiRuntime::new(&opts)
            .inspect("p1")
            .await
            .is_err()
    );

    // 3. Local HTTP mock server exercising 404, 500, invalid JSON, and rollback on Pod create failure.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let recorded_for_server = Arc::clone(&recorded);
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let first = req.lines().next().unwrap_or_default();
            recorded_for_server
                .lock()
                .expect("recorded lock")
                .push(first.to_owned());
            let (status, body) = if first.starts_with("GET ") && first.contains("/pods/missing") {
                (404, r#"{"kind":"Status"}"#.to_owned())
            } else if first.starts_with("GET ") && first.contains("/pods/badjson") {
                (200, "not-json".to_owned())
            } else if first.starts_with("GET ") && first.contains("/pods/err") {
                (500, r#"{"message":"boom"}"#.to_owned())
            } else if first.starts_with("GET ") && first.contains("/pods/stuck") {
                (500, r#"{"message":"terminating"}"#.to_owned())
            } else if first.starts_with("GET ") && first.contains("/networkpolicies?") {
                (
                    200,
                    json!({
                        "items": [
                            { "metadata": { "name": "policy-b", "labels": { "runtide.managed": "true" } } },
                            { "metadata": { "name": "policy-a", "labels": { "runtide.managed": "true" } } }
                        ]
                    })
                    .to_string(),
                )
            } else if first.starts_with("GET ") && first.contains("/pods?") {
                (
                    200,
                    json!({
                        "items": [
                            { "metadata": { "name": "pod-b", "labels": { "runtide.managed": "true" } } },
                            { "metadata": { "name": "pod-a", "labels": { "runtide.managed": "true" } } }
                        ]
                    })
                    .to_string(),
                )
            } else if first.starts_with("POST ") && first.contains("/networkpolicies") {
                (409, r#"{"reason":"AlreadyExists"}"#.to_owned())
            } else if first.starts_with("POST ") && first.contains("/pods") {
                (500, r#"{"message":"quota exceeded"}"#.to_owned())
            } else if first.starts_with("DELETE ") && first.contains("/networkpolicies/stuck") {
                (200, r#"{}"#.to_owned())
            } else if first.starts_with("DELETE ") && first.contains("/pods/stuck") {
                (202, r#"{}"#.to_owned())
            } else if first.starts_with("DELETE ")
                && (first.contains("/networkpolicies/") || first.contains("/pods/gone"))
            {
                (404, r#"{}"#.to_owned())
            } else {
                (500, r#"{}"#.to_owned())
            };
            let resp = format!(
                "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    opts.api_url = format!("http://{addr}");
    opts.ca_cert_file = None;
    let rt = KubernetesApiRuntime::new(&opts);

    assert_eq!(rt.probe().await, ContainerRuntimeAvailability::Available);
    assert!(rt.inspect("missing").await.expect("404").is_none());
    assert!(rt.inspect("badjson").await.is_err());
    assert!(rt.inspect("err").await.is_err());
    let listed = rt.list_managed().await.expect("list");
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].name, "pod-a");
    assert_eq!(listed[1].name, "pod-b");
    let policies = rt.list_managed_network_policies().await.expect("policies");
    assert_eq!(policies.len(), 2);
    assert_eq!(policies[0].name, "policy-a");
    assert_eq!(policies[1].name, "policy-b");

    // remove_force: 404 pod + 404 netpol succeeds idempotently; 500 pod fails.
    rt.remove_force("gone").await.expect("404 ok");
    assert!(rt.remove_force("err").await.is_err());
    // A Pod wait failure still attempts NetworkPolicy deletion before returning.
    assert!(rt.remove_force("stuck").await.is_err());
    {
        let requests = recorded.lock().expect("recorded lock");
        assert!(
            requests
                .iter()
                .any(|line| line.starts_with("DELETE ") && line.contains("/networkpolicies/stuck")),
            "policy delete must be attempted after Pod wait failure: {requests:?}"
        );
        assert!(
            requests
                .iter()
                .any(|line| line.starts_with("DELETE ") && line.contains("/pods/stuck")),
            "Pod delete must be attempted: {requests:?}"
        );
    }

    // create_and_start: 409 netpol accepted, 500 pod triggers rollback delete_network_policy.
    let mut pod_labels = BTreeMap::new();
    pod_labels.insert("runtide.managed".to_owned(), "true".to_owned());
    let spec = PodSpec {
        name: "pod-fail".to_owned(),
        image: "alpine:3.20".to_owned(),
        labels: pod_labels,
        env: vec![],
        workdir: "/workspace".to_owned(),
        work_sub_path: "work".to_owned(),
        read_only_mounts: vec![],
        work_volume: KubernetesWorkVolume::HostPath {
            path: "/tmp".to_owned(),
        },
        node_name: None,
        run_as_user: 1000,
        run_as_group: 1000,
        cpus: 1.0,
        memory_mb: 512,
        disk_mb: 1024,
    };
    assert!(rt.create_and_start(&spec).await.is_err());

    // Probe against closed port returns ConnectionFailed.
    server.abort();
    opts.api_url = "http://127.0.0.1:1".to_owned();
    assert_eq!(
        KubernetesApiRuntime::new(&opts).probe().await,
        ContainerRuntimeAvailability::Unavailable(
            ContainerRuntimeUnavailableReason::ConnectionFailed
        )
    );

    let _ = std::fs::remove_dir_all(&tmp);
}
