// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the KMS trait, providers, and AES-256-GCM helpers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

#[derive(Debug)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: serde_json::Value,
}

async fn spawn_vault_mock() -> (
    String,
    Arc<Mutex<Vec<RecordedRequest>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock vault");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let recorded_task = recorded.clone();
    let ciphertexts: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let handle = tokio::spawn(async move {
        let mut counter = 0usize;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];
            let header_end = loop {
                let read = match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(read) => read,
                };
                buffer.extend_from_slice(&chunk[..read]);
                if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    break position + 4;
                }
            };
            let header_text = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let mut lines = header_text.lines();
            let request_line = lines.next().unwrap_or_default();
            let mut request_parts = request_line.split_whitespace();
            let method = request_parts.next().unwrap_or_default().to_owned();
            let path = request_parts.next().unwrap_or_default().to_owned();
            let mut headers = HashMap::new();
            for line in lines {
                if let Some((name, value)) = line.split_once(':') {
                    headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
                }
            }
            let content_length = headers
                .get("content-length")
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            while buffer.len() < header_end + content_length {
                let read = match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => read,
                };
                buffer.extend_from_slice(&chunk[..read]);
            }
            let body_end = buffer.len().min(header_end + content_length);
            let body: serde_json::Value =
                serde_json::from_slice(&buffer[header_end..body_end]).unwrap_or_default();
            recorded_task
                .lock()
                .expect("recorded requests")
                .push(RecordedRequest {
                    method,
                    path: path.clone(),
                    headers,
                    body: body.clone(),
                });
            let (status, reason, response_body) = if path.starts_with("/v1/transit/encrypt/") {
                if path.ends_with("/denied") {
                    (403, "Forbidden", serde_json::json!({"errors": ["denied"]}))
                } else {
                    counter += 1;
                    let ciphertext = format!("vault:v1:mock-{counter}");
                    let plaintext = body
                        .get("plaintext")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    ciphertexts
                        .lock()
                        .expect("ciphertexts")
                        .insert(ciphertext.clone(), plaintext);
                    (
                        200,
                        "OK",
                        serde_json::json!({"data": {"ciphertext": ciphertext}}),
                    )
                }
            } else if path.starts_with("/v1/transit/decrypt/") {
                let ciphertext = body
                    .get("ciphertext")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                let plaintext = ciphertexts
                    .lock()
                    .expect("ciphertexts")
                    .get(ciphertext)
                    .cloned();
                match plaintext {
                    Some(plaintext) => (
                        200,
                        "OK",
                        serde_json::json!({"data": {"plaintext": plaintext}}),
                    ),
                    None => (
                        400,
                        "Bad Request",
                        serde_json::json!({"errors": ["unknown ciphertext"]}),
                    ),
                }
            } else {
                (
                    404,
                    "Not Found",
                    serde_json::json!({"errors": ["not found"]}),
                )
            };
            let payload = response_body.to_string();
            let response = format!(
                "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                payload.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    (format!("http://{addr}"), recorded, handle)
}

#[tokio::test]
async fn local_kms_round_trips_dek() {
    let kms = LocalKms::new("dev master secret");
    assert_eq!(kms.provider_id(), "local");
    assert_eq!(kms.kek_id(), "local");
    assert_eq!(kms.kek_version(), "v1");
    let dek = [7u8; 32];
    let wrapped = kms.wrap_dek("ws_1", &dek).await.expect("wrap");
    assert_ne!(wrapped, dek);
    assert_eq!(kms.unwrap_dek("ws_1", &wrapped).await.expect("unwrap"), dek);
    assert!(kms.unwrap_dek("ws_2", &wrapped).await.is_err());
}

#[tokio::test]
async fn vault_transit_kms_round_trips_bound_dek_and_sends_headers() {
    let (address, recorded, server) = spawn_vault_mock().await;
    let kms = VaultTransitKms::new(VaultTransitConfig {
        address: format!("{address}/"),
        token: "vault-secret-token".into(),
        transit_key: "runtide-workspace".to_owned(),
        namespace: Some("tenant-a".to_owned()),
    })
    .expect("vault kms");
    assert_eq!(kms.provider_id(), "vault");
    assert_eq!(kms.kek_id(), "runtide-workspace");
    assert_eq!(kms.kek_version(), "v1");
    let dek = [7u8; 32];
    let wrapped = kms.wrap_dek("ws_1", &dek).await.expect("wrap");
    assert_eq!(wrapped, b"vault:v1:mock-1");
    assert_eq!(kms.kek_version_for_wrapped(&wrapped), "v1");
    assert_eq!(kms.kek_version_for_wrapped(b"vault:v3:cipher"), "v3");
    assert_eq!(kms.unwrap_dek("ws_1", &wrapped).await.expect("unwrap"), dek);
    assert!(kms.unwrap_dek("ws_2", &wrapped).await.is_err());

    let requests = recorded.lock().expect("requests");
    assert_eq!(requests.len(), 3);
    for request in &*requests {
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.headers.get("x-vault-token").map(String::as_str),
            Some("vault-secret-token")
        );
        assert_eq!(
            request.headers.get("x-vault-namespace").map(String::as_str),
            Some("tenant-a")
        );
    }
    assert_eq!(requests[0].path, "/v1/transit/encrypt/runtide-workspace");
    assert_eq!(requests[1].path, "/v1/transit/decrypt/runtide-workspace");
    let encoded = requests[0]
        .body
        .get("plaintext")
        .and_then(serde_json::Value::as_str)
        .expect("plaintext");
    let decoded = STANDARD.decode(encoded).expect("decode plaintext");
    let payload = String::from_utf8(decoded).expect("payload utf8");
    let (workspace_id, encoded_dek) = payload.split_once(':').expect("workspace prefix");
    assert_eq!(workspace_id, "ws_1");
    assert_eq!(STANDARD.decode(encoded_dek).expect("dek"), dek);
    drop(requests);
    server.abort();
}

#[tokio::test]
async fn vault_transit_kms_maps_http_errors_without_leaking_token() {
    let (address, _recorded, server) = spawn_vault_mock().await;
    let kms = VaultTransitKms::new(VaultTransitConfig {
        address,
        token: "vault-secret-token".into(),
        transit_key: "denied".to_owned(),
        namespace: None,
    })
    .expect("vault kms");
    let error = kms
        .wrap_dek("ws_1", &[1u8; 32])
        .await
        .expect_err("denied status");
    let message = error.to_string();
    assert!(message.contains("403"), "{message}");
    assert!(!message.contains("vault-secret-token"), "{message}");
    server.abort();
}

#[test]
fn vault_transit_config_validates_and_redacts() {
    assert!(
        VaultTransitKms::new(VaultTransitConfig {
            address: "not a url".to_owned(),
            token: "token".into(),
            transit_key: "key".to_owned(),
            namespace: None,
        })
        .is_err()
    );
    assert!(
        VaultTransitKms::new(VaultTransitConfig {
            address: "http://127.0.0.1:8200".to_owned(),
            token: " ".into(),
            transit_key: "key".to_owned(),
            namespace: None,
        })
        .is_err()
    );
    let config = VaultTransitConfig {
        address: "http://127.0.0.1:8200".to_owned(),
        token: "vault-secret-token".into(),
        transit_key: "key".to_owned(),
        namespace: Some("ns".to_owned()),
    };
    let debug = format!("{config:?}");
    assert!(!debug.contains("vault-secret-token"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    let kms = VaultTransitKms::new(config).expect("kms");
    let debug = format!("{kms:?}");
    assert!(!debug.contains("vault-secret-token"), "{debug}");
}

#[test]
fn seal_open_round_trip_and_aad_binding() {
    let key = [3u8; 32];
    let (nonce, ciphertext) = seal(&key, b"aad", b"secret").expect("seal");
    assert_ne!(ciphertext, b"secret");
    assert_eq!(
        open(&key, b"aad", &nonce, &ciphertext).expect("open"),
        b"secret"
    );
    assert!(open(&key, b"other", &nonce, &ciphertext).is_err());
    assert!(open(&key, b"aad", &nonce[..11], &ciphertext).is_err());
}

#[test]
fn parse_key_hex_validates_length() {
    assert!(parse_key_hex(&"ab".repeat(32)).is_ok());
    assert!(parse_key_hex("abcd").is_err());
    assert!(parse_key_hex("zz".repeat(32).as_str()).is_err());
}

#[test]
fn debug_redacts_key_material() {
    let kms = LocalKms::new("hidden-master-secret");
    let debug = format!("{kms:?}");
    assert_eq!(debug, "LocalKms { key: \"<redacted>\" }");
    assert!(!debug.contains("hidden-master-secret"), "{debug}");
}

#[test]
fn field_aad_is_bound_to_record() {
    assert_ne!(
        field_aad("ws", "cred_1", "token"),
        field_aad("ws", "cred_2", "token")
    );
}
