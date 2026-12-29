// SPDX-License-Identifier: Apache-2.0

use ma_domain::Principal;

use crate::middleware::idempotency::principal_key;

#[test]
fn principal_key_separates_distinct_principals_and_is_stable_per_principal() {
    let api_key_a = Principal::ApiKey {
        id: "key_a".to_owned(),
        principal_id: Some("prin_a".to_owned()),
        role: ma_domain::identity::Role::Developer,
    };
    let api_key_a_rotated = Principal::ApiKey {
        id: "key_a2".to_owned(),
        principal_id: Some("prin_a".to_owned()),
        role: ma_domain::identity::Role::Developer,
    };
    let api_key_b = Principal::ApiKey {
        id: "key_b".to_owned(),
        principal_id: Some("prin_b".to_owned()),
        role: ma_domain::identity::Role::Developer,
    };
    assert_eq!(principal_key(&api_key_a), "principal:prin_a");
    assert_eq!(principal_key(&api_key_a), principal_key(&api_key_a_rotated));
    assert_ne!(principal_key(&api_key_a), principal_key(&api_key_b));

    let legacy_key = Principal::ApiKey {
        id: "key_legacy".to_owned(),
        principal_id: None,
        role: ma_domain::identity::Role::Developer,
    };
    assert_eq!(principal_key(&legacy_key), "api_key:key_legacy");

    let oidc = Principal::Oidc {
        id: "prin_user".to_owned(),
        identity_provider: "https://issuer.example".to_owned(),
        external_subject: "subject-1".to_owned(),
        role: ma_domain::identity::Role::Viewer,
    };
    assert_eq!(principal_key(&oidc), "principal:prin_user");

    let session = Principal::SessionClaim {
        work_id: "work_1".to_owned(),
    };
    assert_eq!(principal_key(&session), "session_claim:work_1");

    let environment = Principal::EnvironmentKey {
        id: "envkey_1".to_owned(),
    };
    assert_eq!(principal_key(&environment), "environment_key:envkey_1");
}
