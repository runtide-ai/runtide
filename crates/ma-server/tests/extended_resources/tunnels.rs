// SPDX-License-Identifier: Apache-2.0

//! Tunnel token, certificate, and archive HTTP integration tests.

use super::*;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

fn der_length(length: usize) -> Vec<u8> {
    if length < 0x80 {
        return vec![u8::try_from(length).expect("short length")];
    }
    let bytes = length.to_be_bytes();
    let first = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    let significant = &bytes[first..];
    let mut out = vec![0x80 | u8::try_from(significant.len()).expect("length bytes")];
    out.extend_from_slice(significant);
    out
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend(der_length(content.len()));
    out.extend_from_slice(content);
    out
}

fn der_sequence(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut content = Vec::new();
    for part in parts {
        content.extend_from_slice(part);
    }
    der_tlv(0x30, &content)
}

fn der_set(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut content = Vec::new();
    for part in parts {
        content.extend_from_slice(part);
    }
    der_tlv(0x31, &content)
}

fn test_certificate_pem_with_validity(not_before: (u8, &str), not_after: (u8, &str)) -> String {
    let sha256_rsa = der_sequence(&[
        der_tlv(
            0x06,
            &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b],
        ),
        der_tlv(0x05, &[]),
    ]);
    let name = der_sequence(&[der_set(&[der_sequence(&[
        der_tlv(0x06, &[0x55, 0x04, 0x03]),
        der_tlv(0x0c, b"Runtide Test CA"),
    ])])]);
    let tbs = der_sequence(&[
        der_tlv(0xa0, &der_tlv(0x02, &[0x02])),
        der_tlv(0x02, &[0x01]),
        sha256_rsa.clone(),
        name.clone(),
        der_sequence(&[
            der_tlv(not_before.0, not_before.1.as_bytes()),
            der_tlv(not_after.0, not_after.1.as_bytes()),
        ]),
        name,
        der_sequence(&[
            der_sequence(&[
                der_tlv(
                    0x06,
                    &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01],
                ),
                der_tlv(0x05, &[]),
            ]),
            der_tlv(0x03, &[0x00, 0x01, 0x02]),
        ]),
    ]);
    let der = der_sequence(&[tbs, sha256_rsa, der_tlv(0x03, &[0x00, 0x03, 0x04])]);
    let encoded = STANDARD.encode(der);
    let mut out = String::from("-----BEGIN CERTIFICATE-----\n");
    for chunk in encoded.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).expect("ascii"));
        out.push('\n');
    }
    out.push_str("-----END CERTIFICATE-----\n");
    out
}

fn test_certificate_pem() -> String {
    test_certificate_pem_with_validity((0x17, "000101000000Z"), (0x17, "491231235959Z"))
}

#[tokio::test]
async fn tunnels_are_disabled_by_default() {
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    state.extensions.tunnels_enabled = false;
    let server = TestServer {
        router: ma_server::build_router(state),
        store: context.store,
        workspace_id: context.workspace_id,
        admin_key: context.admin_key,
        blob_dir: context.blob_dir,
    };
    let (status, body) = srv_send_with_headers(
        &server,
        "GET",
        "/v1/tunnels?beta=true",
        None,
        &[("anthropic-beta", TUNNEL_BETA)],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["details"]["error_code"], "tunnels_disabled");

    let (status, context) = srv_send(&server, "GET", "/v1/runtide/context", None).await;
    assert_eq!(status, StatusCode::OK, "{context}");
    assert_eq!(
        context["capabilities"]["extensions"]["tunnels"],
        json!({"tier": "extension_preview", "enabled": false, "data_plane": false})
    );
}

#[tokio::test]
async fn tunnels_tokens_certificates_archive_and_isolate() {
    let server = setup().await;
    let pem = test_certificate_pem();

    // Tunnel routes require the mcp-tunnels beta header.
    let (status, missing_beta) =
        srv_send(&server, "POST", "/v1/tunnels?beta=true", Some(json!({}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{missing_beta}");

    let (status, created) = send_tunnel(
        &server,
        "POST",
        "/v1/tunnels?beta=true",
        Some(json!({"display_name": "Internal MCP"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "tunnel");
    let tunnel_id = created["id"].as_str().expect("tunnel id").to_owned();
    assert!(tunnel_id.starts_with("tnl_"));
    let domain = created["domain"].as_str().expect("domain").to_owned();
    assert!(!domain.is_empty());
    assert_eq!(created["display_name"], "Internal MCP");
    assert!(created["archived_at"].is_null());

    let (status, second) = send_tunnel(&server, "POST", "/v1/tunnels", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert!(second["display_name"].is_null());
    assert_ne!(second["domain"], created["domain"]);
    let second_id = second["id"].as_str().expect("second id").to_owned();

    let (status, bad_name) = send_tunnel(
        &server,
        "POST",
        "/v1/tunnels",
        Some(json!({"display_name": "x".repeat(256)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_name}");
    let (status, unknown) = send_tunnel(
        &server,
        "POST",
        "/v1/tunnels",
        Some(json!({"display_name": "ok", "extra": 1})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown}");

    let (status, fetched) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], tunnel_id);

    let (status, listed) = send_tunnel(&server, "GET", "/v1/tunnels?beta=true", None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);
    assert!(listed["next_page"].is_null());
    let (status, page) = send_tunnel(&server, "GET", "/v1/tunnels?limit=1", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["data"].as_array().expect("page").len(), 1);
    let next_page = page["next_page"].as_str().expect("next").to_owned();
    let (status, page_two) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels?limit=1&page={next_page}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("page two").len(), 1);
    for uri in [
        "/v1/tunnels?limit=0",
        "/v1/tunnels?limit=1001",
        "/v1/tunnels?include_archived=maybe",
        "/v1/tunnels?unknown=1",
    ] {
        let (status, body) = send_tunnel(&server, "GET", uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }

    // Token reveal is stable until rotation and never stored plaintext.
    let (status, revealed) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed}");
    assert_eq!(revealed["type"], "tunnel_token");
    let token_id = revealed["id"].as_str().expect("token id").to_owned();
    let token = revealed["tunnel_token"].as_str().expect("token").to_owned();
    assert!(!token.is_empty());
    let (status, revealed_again) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed_again}");
    assert_eq!(revealed_again["id"], token_id);
    assert_eq!(revealed_again["tunnel_token"], token);

    let workspace_id = server.workspace_id.clone();
    let token_id_for_db = tunnel_id.clone();
    let token_for_db = token.clone();
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            let (nonce, ciphertext): (Vec<u8>, Vec<u8>) = sqlx::query_as(
                "SELECT token_nonce, token_ciphertext FROM tunnels \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&token_id_for_db)
            .fetch_one(server.store.pool())
            .await
            .expect("load tunnel token ciphertext");
            assert_eq!(nonce.len(), 12);
            assert!(
                !ciphertext
                    .windows(token_for_db.len())
                    .any(|window| window == token_for_db.as_bytes()),
                "tunnel token must not be stored in plaintext"
            );
        })
        .await;

    let (status, rotated) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token?beta=true"),
        Some(json!({"reason": "scheduled rotation"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    let rotated_id = rotated["id"].as_str().expect("rotated id").to_owned();
    let rotated_token = rotated["tunnel_token"]
        .as_str()
        .expect("rotated token")
        .to_owned();
    assert_ne!(rotated_id, token_id);
    assert_ne!(rotated_token, token);
    let (status, revealed_new) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revealed_new}");
    assert_eq!(revealed_new["id"], rotated_id);
    assert_eq!(revealed_new["tunnel_token"], rotated_token);
    let (status, bad_reason) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token"),
        Some(json!({"reason": "x".repeat(1025)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_reason}");
    let (status, unknown_reason) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token"),
        Some(json!({"reason": "ok", "extra": 1})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown_reason}");
    let audit_reason: Option<String> = server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query_scalar(
                "SELECT details->>'reason' FROM audit_log \
                 WHERE workspace_id = $1 AND action = 'tunnel.rotate_token' \
                 ORDER BY id DESC LIMIT 1",
            )
            .bind(&workspace_id)
            .fetch_one(server.store.pool())
            .await
        })
        .await
        .expect("audit reason");
    assert_eq!(audit_reason.as_deref(), Some("scheduled rotation"));

    // Certificate registration, validation, cap, listing, and archive.
    let (status, cert_one) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates?beta=true"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_one}");
    assert_eq!(cert_one["type"], "tunnel_certificate");
    let cert_one_id = cert_one["id"].as_str().expect("cert one").to_owned();
    assert!(cert_one_id.starts_with("tcrt_"));
    assert_eq!(cert_one["tunnel_id"], tunnel_id);
    assert_eq!(cert_one["fingerprint"].as_str().expect("fp").len(), 64);
    assert!(cert_one["expires_at"].is_string());
    assert!(cert_one["archived_at"].is_null());
    let (status, cert_two) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_two}");
    let (status, cert_three) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{cert_three}");

    for bad_pem in [
        "not a certificate".to_owned(),
        format!("{pem}\n{pem}"),
        format!("{pem}-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
    ] {
        let (status, bad) = send_tunnel(
            &server,
            "POST",
            &format!("/v1/tunnels/{tunnel_id}/certificates"),
            Some(json!({"ca_certificate_pem": bad_pem})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
    let (status, unknown_cert) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem, "extra": true})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown_cert}");

    let (status, certificates) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{certificates}");
    assert_eq!(certificates["data"].as_array().expect("data").len(), 2);
    let (status, cert_page) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?limit=1"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_page}");
    let cert_next = cert_page["next_page"]
        .as_str()
        .expect("cert next")
        .to_owned();
    let (status, cert_page_two) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?limit=1&page={cert_next}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_page_two}");
    assert_eq!(cert_page_two["data"].as_array().expect("data").len(), 1);

    let (status, fetched_cert) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates/{cert_one_id}?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched_cert}");
    assert_eq!(fetched_cert["id"], cert_one_id);
    let (status, wrong_tunnel) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{second_id}/certificates/{cert_one_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{wrong_tunnel}");

    let (status, archived_cert) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates/{cert_one_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_cert}");
    let archived_cert_at = archived_cert["archived_at"]
        .as_str()
        .expect("cert archived_at")
        .to_owned();
    let (status, archived_cert_again) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates/{cert_one_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_cert_again}");
    assert_eq!(archived_cert_again["archived_at"], archived_cert_at);
    let (status, active_certificates) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{active_certificates}");
    assert_eq!(
        active_certificates["data"].as_array().expect("data").len(),
        1
    );
    let (status, all_certificates) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?include_archived=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all_certificates}");
    assert_eq!(all_certificates["data"].as_array().expect("data").len(), 2);
    let (status, cert_replacement) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cert_replacement}");

    // Archive archives all certificates, invalidates the token, and is idempotent.
    let (status, archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/archive?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let archived_at = archived["archived_at"]
        .as_str()
        .expect("archived_at")
        .to_owned();
    let (status, archived_again) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_again}");
    assert_eq!(archived_again["archived_at"], archived_at);
    let (status, active_after_archive) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{active_after_archive}");
    assert_eq!(active_after_archive["data"], json!([]));
    let (status, all_after_archive) = send_tunnel(
        &server,
        "GET",
        &format!("/v1/tunnels/{tunnel_id}/certificates?include_archived=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all_after_archive}");
    assert_eq!(all_after_archive["data"].as_array().expect("data").len(), 3);
    assert!(
        all_after_archive["data"]
            .as_array()
            .expect("data")
            .iter()
            .all(|certificate| certificate["archived_at"].is_string())
    );
    let (status, reveal_archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{reveal_archived}");
    let (status, rotate_archived) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/rotate_token"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rotate_archived}");
    let (status, cert_archived_tunnel) = send_tunnel(
        &server,
        "POST",
        &format!("/v1/tunnels/{tunnel_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{cert_archived_tunnel}");
    let (status, without_archived) = send_tunnel(&server, "GET", "/v1/tunnels", None).await;
    assert_eq!(status, StatusCode::OK, "{without_archived}");
    assert_eq!(without_archived["data"].as_array().expect("data").len(), 1);
    let (status, with_archived) =
        send_tunnel(&server, "GET", "/v1/tunnels?include_archived=true", None).await;
    assert_eq!(status, StatusCode::OK, "{with_archived}");
    assert_eq!(with_archived["data"].as_array().expect("data").len(), 2);
    let (status, third) = send_tunnel(&server, "POST", "/v1/tunnels", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{third}");
    assert_ne!(third["domain"], archived["domain"]);

    // Cross-workspace isolation.
    let other = setup().await;
    let (status, body) =
        send_tunnel(&other, "GET", &format!("/v1/tunnels/{second_id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send_tunnel(
        &other,
        "POST",
        &format!("/v1/tunnels/{second_id}/reveal_token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send_tunnel(
        &other,
        "POST",
        &format!("/v1/tunnels/{second_id}/certificates"),
        Some(json!({"ca_certificate_pem": pem})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send_tunnel(&other, "GET", "/v1/tunnels", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
}

#[tokio::test]
async fn tunnel_certificate_registration_rejects_invalid_validity_and_missing_field() {
    let server = setup().await;
    let (status, tunnel) = send_tunnel(&server, "POST", "/v1/tunnels", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{tunnel}");
    let tunnel_id = tunnel["id"].as_str().expect("tunnel id");
    let certificates = format!("/v1/tunnels/{tunnel_id}/certificates");

    let expired =
        test_certificate_pem_with_validity((0x17, "991231000000Z"), (0x17, "000101000000Z"));
    let future =
        test_certificate_pem_with_validity((0x18, "99990101000000Z"), (0x18, "99991231235959Z"));
    let reversed =
        test_certificate_pem_with_validity((0x17, "491231235959Z"), (0x17, "000101000000Z"));
    let malformed_time =
        test_certificate_pem_with_validity((0x17, "001301000000Z"), (0x17, "491231235959Z"));
    for (pem, message) in [
        (expired, "ca_certificate_pem has expired"),
        (future, "ca_certificate_pem is not yet valid"),
        (
            reversed,
            "ca_certificate_pem has an invalid validity period",
        ),
        (malformed_time, "ca_certificate_pem has an invalid month"),
    ] {
        let (status, body) = send_tunnel(
            &server,
            "POST",
            &certificates,
            Some(json!({"ca_certificate_pem": pem})),
        )
        .await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &body,
            "invalid_request_error",
            message,
        );
        assert_eq!(body["error"]["message"], message);
        assert!(!body.to_string().contains("BEGIN CERTIFICATE"));
    }

    let (status, missing) = send_tunnel(&server, "POST", &certificates, Some(json!({}))).await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &missing,
        "invalid_request_error",
        "",
    );
    let (status, null_pem) = send_tunnel(
        &server,
        "POST",
        &certificates,
        Some(json!({"ca_certificate_pem": null})),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &null_pem,
        "invalid_request_error",
        "",
    );
    assert!(!missing.to_string().contains("BEGIN CERTIFICATE"));
    assert!(!null_pem.to_string().contains("BEGIN CERTIFICATE"));

    let (status, listed) = send_tunnel(&server, "GET", &certificates, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"], json!([]));
}
