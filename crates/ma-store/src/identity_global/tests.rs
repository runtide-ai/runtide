// SPDX-License-Identifier: Apache-2.0

use crate::StoreError;
use crate::identity_global::*;

#[test]
fn derive_user_id_matches_cross_language_fixture() {
    assert_eq!(
        derive_user_id("https://issuer.example", "alice"),
        "usr_171b1260116d06f96598af10d2304e26"
    );
}

#[test]
fn issuer_normalization_trims_ascii_space_and_trailing_slashes_only() {
    assert_eq!(
        normalize_oidc_issuer("  https://issuer.example///  ").expect("normalize"),
        "https://issuer.example"
    );
    assert_eq!(
        normalize_oidc_issuer("https://issuer.example/Path/Case").expect("case preserved"),
        "https://issuer.example/Path/Case"
    );
    assert_eq!(
        normalize_oidc_issuer("\u{00a0}https://issuer.example\u{2003}")
            .expect("unicode space kept"),
        "\u{00a0}https://issuer.example\u{2003}"
    );
    assert!(matches!(
        normalize_oidc_issuer("   ///   "),
        Err(IdentityNormalizationError::EmptyIssuer)
    ));
    assert!(matches!(
        normalize_oidc_issuer(""),
        Err(IdentityNormalizationError::EmptyIssuer)
    ));
    assert!(matches!(
        normalize_oidc_issuer("https://issuer.example\u{1f}"),
        Err(IdentityNormalizationError::ControlIssuer)
    ));
    assert!(matches!(
        normalize_oidc_issuer("https://issuer.example\u{7f}"),
        Err(IdentityNormalizationError::ControlIssuer)
    ));
}

#[test]
fn subject_normalization_preserves_exact_string_and_rejects_controls_or_empty() {
    assert_eq!(
        normalize_oidc_subject("  alice  ").expect("normalize"),
        "  alice  "
    );
    assert_ne!(
        normalize_oidc_subject(" alice").expect("padded"),
        normalize_oidc_subject("alice").expect("plain")
    );
    assert_eq!(
        normalize_oidc_subject("\u{00a0}alice\u{2003}").expect("unicode space kept"),
        "\u{00a0}alice\u{2003}"
    );
    assert_eq!(
        normalize_oidc_subject("alice/").expect("subject keeps slash"),
        "alice/"
    );
    assert!(matches!(
        normalize_oidc_subject("   "),
        Err(IdentityNormalizationError::EmptySubject)
    ));
    assert!(matches!(
        normalize_oidc_subject("alice\n"),
        Err(IdentityNormalizationError::ControlSubject)
    ));
    assert!(matches!(
        normalize_oidc_subject("alice\u{7f}"),
        Err(IdentityNormalizationError::ControlSubject)
    ));
}

#[test]
fn preflight_mismatch_uses_normalized_configured_issuer() {
    let observed = vec![
        "https://issuer.example".to_owned(),
        "https://other.example".to_owned(),
    ];
    assert_eq!(
        identity_issuer_preflight(" https://issuer.example/ ", &observed).expect("compare"),
        IdentityIssuerPreflight {
            configured_issuer: "https://issuer.example".to_owned(),
            mismatched_issuers: vec!["https://other.example".to_owned()],
        }
    );
    assert!(
        identity_issuer_preflight(
            "https://issuer.example",
            &["https://issuer.example".to_owned()]
        )
        .expect("compare")
        .mismatched_issuers
        .is_empty()
    );
    assert!(matches!(
        identity_issuer_preflight("  ", &observed),
        Err(IdentityNormalizationError::EmptyIssuer)
    ));
}

#[test]
fn validate_principal_identity_requires_complete_pair_for_users() {
    assert!(matches!(
        validate_principal_identity("user", None, Some("alice")),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        validate_principal_identity("user", Some("https://issuer.example"), None),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        validate_principal_identity("user", None, None),
        Err(StoreError::Invalid(_))
    ));
}

#[test]
fn validate_principal_identity_normalizes_issuer_and_preserves_subject() {
    assert_eq!(
        validate_principal_identity(
            "user",
            Some("  https://issuer.example///  "),
            Some(" alice ")
        )
        .expect("valid pair"),
        (
            Some("https://issuer.example".to_owned()),
            Some(" alice ".to_owned())
        )
    );
}

#[test]
fn validate_principal_identity_rejects_control_characters_and_empty_values() {
    assert!(matches!(
        validate_principal_identity("user", Some("https://issuer.example"), Some("   ")),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        validate_principal_identity("user", Some("https://issuer.example\u{1f}"), Some("alice")),
        Err(StoreError::Invalid(_))
    ));
}

#[test]
fn validate_principal_identity_rejects_mapping_for_non_user() {
    for (provider, subject) in [
        (Some("https://issuer.example"), None),
        (None, Some("alice")),
        (Some("https://issuer.example"), Some("alice")),
    ] {
        assert!(matches!(
            validate_principal_identity("service_account", provider, subject),
            Err(StoreError::Invalid(_))
        ));
        assert!(matches!(
            validate_principal_identity("system", provider, subject),
            Err(StoreError::Invalid(_))
        ));
    }
}

#[test]
fn validate_principal_identity_treats_blank_non_user_mapping_as_absent() {
    for (provider, subject) in [
        (Some("   "), None),
        (None, Some("   ")),
        (Some("   "), Some(" ")),
    ] {
        assert_eq!(
            validate_principal_identity("service_account", provider, subject).expect("absent"),
            (None, None)
        );
    }
}

#[test]
fn validate_principal_identity_enforces_255_character_limit() {
    let too_long = "a".repeat(256);
    assert!(matches!(
        validate_principal_identity("user", Some(too_long.as_str()), Some("alice")),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        validate_principal_identity(
            "user",
            Some("https://issuer.example"),
            Some(too_long.as_str())
        ),
        Err(StoreError::Invalid(_))
    ));
    let at_limit = "a".repeat(255);
    assert_eq!(
        validate_principal_identity("user", Some(at_limit.as_str()), Some(at_limit.as_str()))
            .expect("255 characters accepted"),
        (Some(at_limit.clone()), Some(at_limit))
    );
}
