// SPDX-License-Identifier: Apache-2.0

//! Dreams, tunnels, user profiles, and legacy completion wire validation.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CompleteRequest, CreateDreamRequest, CreateTunnelCertificateRequest, CreateTunnelRequest,
    CreateUserProfileRequest, DreamListResponse, DreamModelConfig, DreamSpeed, DreamStatus,
    DreamType, DreamUsage, EnrollmentUrlResponse, EnrollmentUrlType, RotateTunnelTokenRequest,
    TrustGrantStatus, TunnelCertificateResponse, TunnelCertificateType, TunnelListResponse,
    TunnelResponse, TunnelTokenResponse, TunnelTokenType, TunnelType, UpdateUserProfileRequest,
    UserProfileListOrder, UserProfileListResponse, UserProfileRelationship, UserProfileResponse,
    UserProfileTrustGrant, UserProfileType, parse_tunnel_certificate_pem,
    parse_tunnel_certificate_pem_at,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

fn invalid(result: Result<(), ApiError>) -> bool {
    matches!(result, Err(ApiError::InvalidRequest(_)))
}

#[test]
fn dream_create_validates_inputs_model_and_instructions() {
    let request: CreateDreamRequest = serde_json::from_value(json!({
        "inputs": [
            {"type": "memory_store", "memory_store_id": "memstore_1"},
            {"type": "sessions", "session_ids": ["sesn_1"]}
        ],
        "model": "claude-opus-4-7",
        "instructions": "consolidate"
    }))
    .expect("deserialize");
    let validated = request.validate().expect("valid");
    assert_eq!(validated.inputs.len(), 2);
    assert_eq!(validated.model.id, "claude-opus-4-7");
    assert_eq!(validated.model.speed, DreamSpeed::Standard);
    assert_eq!(validated.instructions.as_deref(), Some("consolidate"));

    let object_model: CreateDreamRequest = serde_json::from_value(json!({
        "inputs": [],
        "model": {"id": "claude-opus-4-7", "speed": "fast"},
        "instructions": null
    }))
    .expect("deserialize");
    let validated = object_model.validate().expect("valid");
    assert_eq!(validated.model.speed, DreamSpeed::Fast);
    assert!(validated.instructions.is_none());

    let null_speed: CreateDreamRequest = serde_json::from_value(json!({
        "inputs": [],
        "model": {"id": "claude-opus-4-7", "speed": null}
    }))
    .expect("deserialize");
    assert_eq!(
        null_speed.validate().expect("valid").model.speed,
        DreamSpeed::Standard
    );

    assert!(
        serde_json::from_value::<CreateDreamRequest>(json!({
            "inputs": [],
            "model": "claude-opus-4-7",
            "extra": true
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<CreateDreamRequest>(json!({
            "inputs": [{"type": "memory_store", "memory_store_id": "x", "bogus": 1}],
            "model": "claude-opus-4-7"
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<CreateDreamRequest>(json!({
            "inputs": [],
            "model": {"id": "claude-opus-4-7", "speed": "warp"}
        }))
        .is_err()
    );

    for body in [
        json!({"inputs": [{"type": "memory_store"}], "model": "m"}),
        json!({"inputs": [{"type": "memory_store", "memory_store_id": ""}], "model": "m"}),
        json!({"inputs": [{"type": "sessions"}], "model": "m"}),
        json!({"inputs": [{"type": "sessions", "session_ids": [""]}], "model": "m"}),
        json!({"inputs": [{"type": "unknown"}], "model": "m"}),
        json!({"inputs": [{"type": "memory_store", "memory_store_id": "m", "session_ids": []}], "model": "m"}),
        json!({"inputs": [], "model": ""}),
        json!({"inputs": [], "model": "m", "instructions": ""}),
        json!({"inputs": [], "model": "m", "instructions": "x".repeat(4097)}),
    ] {
        let request: CreateDreamRequest = serde_json::from_value(body).expect("shape");
        assert!(invalid(request.validate().map(|_| ())), "body should fail");
    }
}

#[test]
fn dream_response_serializes_required_nullable_fields() {
    let response = DreamListResponse {
        data: vec![ma_api::resources::DreamResponse {
            kind: DreamType::Dream,
            id: "drm_1".to_owned(),
            inputs: vec![],
            outputs: vec![],
            status: DreamStatus::Pending,
            created_at: "2026-01-01T00:00:00.000Z".to_owned(),
            ended_at: None,
            archived_at: None,
            error: None,
            model: DreamModelConfig {
                id: "claude-opus-4-7".to_owned(),
                speed: DreamSpeed::Standard,
            },
            instructions: None,
            session_id: None,
            usage: DreamUsage::default(),
        }],
        next_page: None,
    };
    let value = serde_json::to_value(&response).expect("serialize");
    assert_eq!(value["next_page"], Value::Null);
    let dream = &value["data"][0];
    assert_eq!(dream["type"], "dream");
    assert_eq!(dream["status"], "pending");
    assert!(dream.get("ended_at").is_some_and(Value::is_null));
    assert!(dream.get("archived_at").is_some_and(Value::is_null));
    assert!(dream.get("error").is_some_and(Value::is_null));
    assert!(dream.get("instructions").is_some_and(Value::is_null));
    assert!(dream.get("session_id").is_some_and(Value::is_null));
    assert_eq!(dream["usage"]["input_tokens"], 0);
    // Round-trips through the strict response type.
    let decoded: DreamListResponse = serde_json::from_value(value).expect("decode");
    assert_eq!(decoded, response);
}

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

fn test_certificate_der_with_validity(not_before: (u8, &str), not_after: (u8, &str)) -> Vec<u8> {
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
    der_sequence(&[tbs, sha256_rsa, der_tlv(0x03, &[0x00, 0x03, 0x04])])
}

fn test_certificate_der() -> Vec<u8> {
    test_certificate_der_with_validity((0x17, "000101000000Z"), (0x17, "491231235959Z"))
}

fn test_certificate_pem_with_validity(not_before: (u8, &str), not_after: (u8, &str)) -> String {
    let der = test_certificate_der_with_validity(not_before, not_after);
    let encoded = STANDARD.encode(&der);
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

#[test]
fn tunnel_requests_validate_display_name_and_rotation_reason() {
    let request: CreateTunnelRequest =
        serde_json::from_value(json!({"display_name": "Internal MCP"})).expect("deserialize");
    assert!(request.validate().is_ok());
    let request: CreateTunnelRequest = serde_json::from_value(json!({})).expect("deserialize");
    assert!(request.validate().is_ok());
    let request: CreateTunnelRequest =
        serde_json::from_value(json!({"display_name": null})).expect("deserialize");
    assert!(request.validate().is_ok());
    assert!(serde_json::from_value::<CreateTunnelRequest>(json!({"unknown": 1})).is_err());
    for body in [
        json!({"display_name": ""}),
        json!({"display_name": "x".repeat(256)}),
    ] {
        let request: CreateTunnelRequest = serde_json::from_value(body).expect("shape");
        assert!(invalid(request.validate()));
    }

    let request: RotateTunnelTokenRequest =
        serde_json::from_value(json!({"reason": "rotation"})).expect("deserialize");
    assert!(request.validate().is_ok());
    let request: RotateTunnelTokenRequest =
        serde_json::from_value(json!({"reason": null})).expect("deserialize");
    assert!(request.validate().is_ok());
    assert!(serde_json::from_value::<RotateTunnelTokenRequest>(json!({"bogus": 1})).is_err());
    let too_long: RotateTunnelTokenRequest =
        serde_json::from_value(json!({"reason": "x".repeat(1025)})).expect("shape");
    assert!(invalid(too_long.validate()));
}

#[test]
fn tunnel_certificate_parser_validates_pem_der_and_fingerprint() {
    let pem = test_certificate_pem();
    let parsed = parse_tunnel_certificate_pem(&pem).expect("valid certificate");
    assert_eq!(
        parsed.fingerprint,
        hex::encode(Sha256::digest(test_certificate_der()))
    );
    assert_eq!(parsed.fingerprint.len(), 64);
    assert!(
        parsed
            .fingerprint
            .chars()
            .all(|c| matches!(c, '0'..='9' | 'a'..='f'))
    );
    assert_eq!(
        parsed.expires_at,
        Some(OffsetDateTime::parse("2049-12-31T23:59:59Z", &Rfc3339).expect("parse"))
    );

    let request: CreateTunnelCertificateRequest =
        serde_json::from_value(json!({"ca_certificate_pem": pem})).expect("deserialize");
    assert_eq!(
        request.validate().expect("valid").fingerprint,
        parsed.fingerprint
    );
    assert!(
        serde_json::from_value::<CreateTunnelCertificateRequest>(json!({
            "ca_certificate_pem": pem,
            "extra": true
        }))
        .is_err()
    );

    // CRLF padding around a single block is accepted.
    let crlf = format!("\r\n{}\r\n", test_certificate_pem().replace('\n', "\r\n"));
    assert!(parse_tunnel_certificate_pem(&crlf).is_ok());

    let pem_no_trailing = test_certificate_pem().trim().to_owned();
    let private_key = format!(
        "{pem_no_trailing}\n-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"
    );
    for bad in [
        "",
        "not a certificate",
        &format!("{pem_no_trailing}\n{pem_no_trailing}"),
        &format!("prefix\n{pem_no_trailing}"),
        &private_key,
        "-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        &format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----",
            STANDARD.encode(vec![0u8; 9000])
        ),
    ] {
        assert!(
            parse_tunnel_certificate_pem(bad).is_err(),
            "expected rejection for {bad:.20}"
        );
    }
}

#[test]
fn tunnel_certificate_validity_window_is_inclusive_and_timezone_aware() {
    let pem = test_certificate_pem();
    let at = |timestamp: &str| OffsetDateTime::parse(timestamp, &Rfc3339).expect("parse timestamp");
    let expected_expiry = Some(at("2049-12-31T23:59:59Z"));
    for instant in [
        "2000-01-01T00:00:00Z",
        "2000-01-01T08:00:00+08:00",
        "2049-12-31T23:59:59Z",
        "2049-12-31T23:59:59.000000000Z",
    ] {
        let parsed = parse_tunnel_certificate_pem_at(&pem, at(instant))
            .unwrap_or_else(|error| panic!("{instant} must be valid: {error}"));
        assert_eq!(parsed.expires_at, expected_expiry);
    }

    assert_eq!(
        parse_tunnel_certificate_pem_at(&pem, at("1999-12-31T23:59:59Z"))
            .expect_err("before notBefore"),
        ApiError::InvalidRequest("ca_certificate_pem is not yet valid".to_owned())
    );
    assert_eq!(
        parse_tunnel_certificate_pem_at(&pem, at("2050-01-01T00:00:00Z"))
            .expect_err("after notAfter"),
        ApiError::InvalidRequest("ca_certificate_pem has expired".to_owned())
    );
    assert_eq!(
        parse_tunnel_certificate_pem_at(&pem, at("2049-12-31T23:59:59.000000001Z"))
            .expect_err("past notAfter"),
        ApiError::InvalidRequest("ca_certificate_pem has expired".to_owned())
    );
}

#[test]
fn tunnel_certificate_registration_rejects_bad_validity_and_missing_certificate() {
    let expired =
        test_certificate_pem_with_validity((0x17, "991231000000Z"), (0x17, "000101000000Z"));
    assert_eq!(
        parse_tunnel_certificate_pem(&expired).expect_err("expired certificate"),
        ApiError::InvalidRequest("ca_certificate_pem has expired".to_owned())
    );
    let request: CreateTunnelCertificateRequest =
        serde_json::from_value(json!({"ca_certificate_pem": expired})).expect("deserialize");
    assert_eq!(
        request.validate().expect_err("expired request"),
        ApiError::InvalidRequest("ca_certificate_pem has expired".to_owned())
    );

    let future =
        test_certificate_pem_with_validity((0x18, "99990101000000Z"), (0x18, "99991231235959Z"));
    assert_eq!(
        parse_tunnel_certificate_pem(&future).expect_err("not yet valid certificate"),
        ApiError::InvalidRequest("ca_certificate_pem is not yet valid".to_owned())
    );
    let request: CreateTunnelCertificateRequest =
        serde_json::from_value(json!({"ca_certificate_pem": future})).expect("deserialize");
    assert_eq!(
        request.validate().expect_err("not yet valid request"),
        ApiError::InvalidRequest("ca_certificate_pem is not yet valid".to_owned())
    );

    let reversed =
        test_certificate_pem_with_validity((0x17, "491231235959Z"), (0x17, "000101000000Z"));
    assert_eq!(
        parse_tunnel_certificate_pem(&reversed).expect_err("reversed validity"),
        ApiError::InvalidRequest("ca_certificate_pem has an invalid validity period".to_owned())
    );

    let malformed_time =
        test_certificate_pem_with_validity((0x17, "001301000000Z"), (0x17, "491231235959Z"));
    assert_eq!(
        parse_tunnel_certificate_pem(&malformed_time).expect_err("invalid month"),
        ApiError::InvalidRequest("ca_certificate_pem has an invalid month".to_owned())
    );

    assert!(serde_json::from_value::<CreateTunnelCertificateRequest>(json!({})).is_err());
    assert!(
        serde_json::from_value::<CreateTunnelCertificateRequest>(json!({
            "ca_certificate_pem": null
        }))
        .is_err()
    );
}

#[test]
fn tunnel_responses_serialize_nullable_fields_and_redact_debug() {
    let token = TunnelTokenResponse {
        kind: TunnelTokenType::TunnelToken,
        id: "ttok_1".to_owned(),
        tunnel_token: "tnt_secret_value".to_owned(),
    };
    let debug = format!("{token:?}");
    assert!(!debug.contains("tnt_secret_value"), "{debug}");
    let value = serde_json::to_value(&token).expect("serialize");
    assert_eq!(value["type"], "tunnel_token");
    assert_eq!(value["tunnel_token"], "tnt_secret_value");

    let tunnel = TunnelResponse {
        kind: TunnelType::Tunnel,
        id: "tnl_1".to_owned(),
        domain: "t-1.tunnels.runtide.internal".to_owned(),
        display_name: None,
        created_at: "2026-01-01T00:00:00.000Z".to_owned(),
        archived_at: None,
    };
    let value = serde_json::to_value(TunnelListResponse {
        data: vec![tunnel],
        next_page: None,
    })
    .expect("serialize");
    assert!(value["next_page"].is_null());
    assert!(value["data"][0]["display_name"].is_null());
    assert!(value["data"][0]["archived_at"].is_null());

    let certificate = TunnelCertificateResponse {
        kind: TunnelCertificateType::TunnelCertificate,
        id: "tcrt_1".to_owned(),
        tunnel_id: "tnl_1".to_owned(),
        fingerprint: "a".repeat(64),
        expires_at: None,
        created_at: "2026-01-01T00:00:00.000Z".to_owned(),
        archived_at: None,
    };
    let value = serde_json::to_value(certificate).expect("serialize");
    assert!(value["expires_at"].is_null());
    assert!(value["archived_at"].is_null());
}

#[test]
fn user_profile_requests_validate_relationships_names_and_metadata() {
    let request: CreateUserProfileRequest =
        serde_json::from_value(json!({"external_id": "user_1", "metadata": {"team": "ops"}}))
            .expect("deserialize");
    let validated = request.validate().expect("valid");
    assert_eq!(validated.relationship, UserProfileRelationship::External);
    assert_eq!(
        validated.metadata.get("team").map(String::as_str),
        Some("ops")
    );

    let resold = serde_json::from_value::<CreateUserProfileRequest>(json!({
        "relationship": "resold",
        "name": "Example Co"
    }))
    .expect("deserialize");
    assert_eq!(
        resold.validate().expect("valid").relationship,
        UserProfileRelationship::Resold
    );
    let missing_name = serde_json::from_value::<CreateUserProfileRequest>(json!({
        "relationship": "resold"
    }))
    .expect("deserialize");
    assert!(invalid(missing_name.validate().map(|_| ())));
    let null_relationship = serde_json::from_value::<CreateUserProfileRequest>(json!({
        "relationship": null
    }))
    .expect("deserialize");
    assert!(invalid(null_relationship.validate().map(|_| ())));

    assert!(serde_json::from_value::<CreateUserProfileRequest>(json!({"bogus": 1})).is_err());
    assert!(
        serde_json::from_value::<CreateUserProfileRequest>(json!({"metadata": {"a": 1}})).is_err()
    );
    for body in [
        json!({"external_id": ""}),
        json!({"external_id": "x".repeat(256)}),
        json!({"name": ""}),
        json!({"metadata": {"": "v"}}),
        json!({"metadata": {"k".repeat(65): "v"}}),
        json!({"metadata": {"k": ""}}),
        json!({"metadata": {"k": "v".repeat(513)}}),
        json!({"metadata": (0..17).map(|i| (format!("k{i}"), Value::String("v".into()))).collect::<serde_json::Map<_, _>>()}),
    ] {
        let request: CreateUserProfileRequest = serde_json::from_value(body).expect("shape");
        assert!(invalid(request.validate().map(|_| ())));
    }
    assert!(
        serde_json::from_value::<CreateUserProfileRequest>(json!({"relationship": "other"}))
            .is_err()
    );
}

#[test]
fn user_profile_updates_distinguish_present_null_and_merge_metadata() {
    let request: UpdateUserProfileRequest = serde_json::from_value(json!({
        "external_id": null,
        "name": "Renamed",
        "relationship": null,
        "metadata": {"team": "", "owner": "ops"}
    }))
    .expect("deserialize");
    let update = request.validate().expect("valid");
    assert_eq!(update.external_id, Some(None));
    assert_eq!(update.name, Some(Some("Renamed".to_owned())));
    assert_eq!(update.relationship, Some(UserProfileRelationship::External));
    let metadata = update.metadata.expect("metadata");
    assert_eq!(metadata.get("team").map(String::as_str), Some(""));
    assert_eq!(metadata.get("owner").map(String::as_str), Some("ops"));

    let empty: UpdateUserProfileRequest = serde_json::from_value(json!({})).expect("deserialize");
    let update = empty.validate().expect("valid");
    assert!(update.external_id.is_none());
    assert!(update.name.is_none());
    assert!(update.relationship.is_none());
    assert!(update.metadata.is_none());

    assert!(serde_json::from_value::<UpdateUserProfileRequest>(json!({"bogus": 1})).is_err());
    let null_metadata: UpdateUserProfileRequest =
        serde_json::from_value(json!({"metadata": null})).expect("deserialize");
    assert!(invalid(null_metadata.validate().map(|_| ())));
    for body in [
        json!({"external_id": ""}),
        json!({"name": "x".repeat(256)}),
        json!({"metadata": {"k".repeat(65): "v"}}),
        json!({"metadata": {"k": "v".repeat(513)}}),
    ] {
        let request: UpdateUserProfileRequest = serde_json::from_value(body).expect("shape");
        assert!(invalid(request.validate().map(|_| ())));
    }
}

#[test]
fn user_profile_responses_and_enrollment_url_match_wire_shape() {
    let response = UserProfileListResponse {
        data: vec![UserProfileResponse {
            id: "uprof_1".to_owned(),
            kind: UserProfileType::UserProfile,
            external_id: None,
            name: None,
            relationship: UserProfileRelationship::Internal,
            trust_grants: std::collections::BTreeMap::from([(
                "cyber".to_owned(),
                UserProfileTrustGrant {
                    status: TrustGrantStatus::Active,
                },
            )]),
            created_at: "2026-01-01T00:00:00.000Z".to_owned(),
            metadata: std::collections::BTreeMap::new(),
            updated_at: "2026-01-01T00:00:00.000Z".to_owned(),
        }],
        next_page: None,
    };
    let value = serde_json::to_value(&response).expect("serialize");
    assert_eq!(value["data"][0]["type"], "user_profile");
    assert_eq!(value["data"][0]["relationship"], "internal");
    assert_eq!(
        value["data"][0]["trust_grants"]["cyber"]["status"],
        "active"
    );
    assert!(value["data"][0]["external_id"].is_null());
    assert!(value["data"][0]["name"].is_null());
    assert!(value["next_page"].is_null());
    let decoded: UserProfileListResponse = serde_json::from_value(value).expect("decode");
    assert_eq!(decoded, response);

    let enrollment = EnrollmentUrlResponse {
        url: "https://api.example.test/user-profiles/enrollment/token".to_owned(),
        expires_at: "2026-01-02T00:00:00.000Z".to_owned(),
        kind: EnrollmentUrlType::EnrollmentUrl,
    };
    let value = serde_json::to_value(enrollment).expect("serialize");
    assert_eq!(value["type"], "enrollment_url");
    assert_eq!(UserProfileListOrder::Asc.as_str(), "asc");
    assert_eq!(UserProfileListOrder::Desc.as_str(), "desc");

    let pending = ma_api::resources::EnrollmentContextResponse {
        kind: ma_api::resources::UserProfileEnrollmentType::UserProfileEnrollment,
        status: ma_api::resources::UserProfileEnrollmentStatus::Pending,
        user_profile: ma_api::resources::EnrollmentProfileContext {
            id: "uprof_1".to_owned(),
            external_id: Some("ext_1".to_owned()),
            name: Some("Example".to_owned()),
            relationship: UserProfileRelationship::External,
            metadata: std::collections::BTreeMap::from([("team".to_owned(), "ops".to_owned())]),
            trust_grants: std::collections::BTreeMap::new(),
        },
        expires_at: "2026-01-02T00:00:00.000Z".to_owned(),
    };
    let value = serde_json::to_value(&pending).expect("serialize pending");
    assert_eq!(value["type"], "user_profile_enrollment");
    assert_eq!(value["status"], "pending");
    assert_eq!(value["user_profile"]["relationship"], "external");
    assert_eq!(value["user_profile"]["trust_grants"], json!({}));
    let decoded: ma_api::resources::EnrollmentContextResponse =
        serde_json::from_value(value).expect("decode pending");
    assert_eq!(decoded, pending);

    let completed = ma_api::resources::EnrollmentCompleteResponse {
        kind: ma_api::resources::UserProfileEnrollmentType::UserProfileEnrollment,
        status: ma_api::resources::UserProfileEnrollmentStatus::Completed,
        user_profile_id: "uprof_1".to_owned(),
        completed_at: "2026-01-01T12:00:00.000Z".to_owned(),
    };
    let value = serde_json::to_value(&completed).expect("serialize completed");
    assert_eq!(value["type"], "user_profile_enrollment");
    assert_eq!(value["status"], "completed");
    assert_eq!(value["user_profile_id"], "uprof_1");
    let decoded: ma_api::resources::EnrollmentCompleteResponse =
        serde_json::from_value(value).expect("decode completed");
    assert_eq!(decoded, completed);
}

#[test]
fn complete_request_validates_schema_limits_and_payload() {
    let request: CompleteRequest = serde_json::from_value(json!({
        "model": "claude-2.1",
        "prompt": "\n\nHuman: hi\n\nAssistant:",
        "max_tokens_to_sample": 256,
        "stop_sequences": ["\n\nHuman:"],
        "temperature": 0.5,
        "top_p": 0.9,
        "top_k": 5,
        "metadata": {"user_id": "user_1"},
        "stream": false
    }))
    .expect("deserialize");
    request.validate().expect("valid");
    let payload = request.provider_payload();
    assert_eq!(payload["model"], "claude-2.1");
    assert_eq!(payload["stop_sequences"][0], "\n\nHuman:");
    assert_eq!(payload["temperature"], 0.5);
    assert_eq!(payload["metadata"]["user_id"], "user_1");
    assert!(payload.get("stream").is_none());

    assert!(
        serde_json::from_value::<CompleteRequest>(json!({
            "model": "m",
            "prompt": "p",
            "max_tokens_to_sample": 1,
            "bogus": true
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<CompleteRequest>(json!({
            "model": "m",
            "prompt": "p",
            "max_tokens_to_sample": 1,
            "metadata": {"other": "x"}
        }))
        .is_err()
    );

    for body in [
        json!({"model": "", "prompt": "p", "max_tokens_to_sample": 1}),
        json!({"model": "m", "prompt": "", "max_tokens_to_sample": 1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 0}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "temperature": 1.1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "temperature": -0.1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "top_p": 1.1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "top_k": -1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "metadata": {"user_id": "x".repeat(513)}}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "stream": true}),
    ] {
        let request: CompleteRequest = serde_json::from_value(body).expect("shape");
        assert!(invalid(request.validate()));
    }
}

#[test]
fn extended_resource_identifier_prefixes_match_pinned_examples() {
    for (prefix, expected) in [
        (IdPrefix::Dream, "drm_"),
        (IdPrefix::Tunnel, "tnl_"),
        (IdPrefix::TunnelToken, "ttok_"),
        (IdPrefix::TunnelCertificate, "tcrt_"),
        (IdPrefix::UserProfile, "uprof_"),
        (IdPrefix::UserProfileEnrollment, "upe_"),
    ] {
        assert!(new_id(prefix).starts_with(expected));
    }
}

#[test]
fn launcher_wire_types_reject_unknown_fields_and_round_trip_timestamps() {
    use ma_api::launcher::{ClaimsRequestBody, ReportResponseWire, parse_timestamp};

    let parsed: ClaimsRequestBody =
        serde_json::from_str(r#"{"limit": 18446744073709551615, "lease_owner": "l1"}"#)
            .expect("parse claims");
    assert_eq!(parsed.limit, Some(i64::MAX));
    assert_eq!(parsed.lease_owner.as_deref(), Some("l1"));

    assert!(serde_json::from_str::<ClaimsRequestBody>(r#"{"extra": 1}"#).is_err());
    assert!(serde_json::from_str::<ClaimsRequestBody>(r#"{"limit": 1.5}"#).is_err());

    let ts = parse_timestamp("2026-12-26T10:00:00Z").expect("ts");
    let response = ReportResponseWire {
        state: "provisioning".to_owned(),
        attempt_count: 1,
        consecutive_failures: 0,
        next_attempt_at: None,
        lease_ttl_seconds: 60,
        lease_expires_at: Some(ts),
        lease_generation: 1,
        cleanup_required: false,
        last_error_code: None,
        last_error_message: None,
    };
    let encoded = serde_json::to_value(&response).expect("encode");
    assert_eq!(encoded["lease_expires_at"], "2026-12-26T10:00:00.000Z");
    assert!(encoded["next_attempt_at"].is_null());
    let decoded: ReportResponseWire = serde_json::from_value(encoded).expect("decode");
    assert_eq!(decoded, response);
}

#[test]
fn launcher_wire_debug_output_redacts_plaintext_secrets() {
    use ma_api::launcher::{
        ClaimedLaunchWire, CredentialRequestBody, CredentialResponseWire, ReportRequestBody,
        parse_timestamp,
    };
    let ts = parse_timestamp("2026-12-26T10:00:00Z").expect("ts");
    let report = ReportRequestBody {
        lease_token: "ma_lau_lease_secret".to_owned(),
        event: "worker_started".to_owned(),
        worker_id: Some("worker-1".to_owned()),
        provider_ref: None,
        error_code: None,
        error_message: None,
    };
    let request = CredentialRequestBody {
        lease_token: "ma_lau_lease_secret".to_owned(),
        worker_id: Some("worker-1".to_owned()),
        rotate: Some(false),
    };
    let claimed = ClaimedLaunchWire {
        launch_request_id: "launch_1".to_owned(),
        workspace_id: "ws_1".to_owned(),
        environment_id: "env_1".to_owned(),
        revision: 1,
        profile: "default".to_owned(),
        state: "provisioning".to_owned(),
        cleanup_only: false,
        worker_id: None,
        provider_ref: None,
        lease_token: "ma_lau_lease_secret".to_owned(),
        lease_owner: Some("launcher-1".to_owned()),
        lease_generation: 1,
        lease_ttl_seconds: 60,
        lease_expires_at: Some(ts),
        next_attempt_at: None,
        attempt_count: 1,
        consecutive_failures: 0,
        last_error_code: None,
        last_error_message: None,
        credential_active: false,
        labels: std::collections::BTreeMap::new(),
    };
    let response = CredentialResponseWire {
        launch_request_id: "launch_1".to_owned(),
        credential_id: "launchcred_1".to_owned(),
        environment_key: "ma_env_worker_secret".to_owned(),
        environment_id: "env_1".to_owned(),
        revoked_credential_id: None,
        issued_at: ts,
    };
    for rendered in [
        format!("{report:?}"),
        format!("{request:?}"),
        format!("{claimed:?}"),
        format!("{response:?}"),
    ] {
        assert!(rendered.contains("<redacted>"), "{rendered}");
        assert!(!rendered.contains("ma_lau_lease_secret"), "{rendered}");
        assert!(!rendered.contains("ma_env_worker_secret"), "{rendered}");
    }
}
