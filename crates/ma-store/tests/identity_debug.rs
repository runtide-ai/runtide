// SPDX-License-Identifier: Apache-2.0

//! Verifies newly issued bearer keys are redacted from Debug output.

use ma_domain::Scope;
use ma_store::identity::IssuedKey;

#[test]
fn issued_key_debug_redacts_plaintext() {
    let key = IssuedKey {
        id: "key_test".to_owned(),
        principal_id: Some("prin_test".to_owned()),
        key: "ma_key_super-secret-plaintext".to_owned(),
        prefix: "ma_key_secret".to_owned(),
        scopes: vec![Scope::WorkspaceRead],
    };
    let debug = format!("{key:?}");
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(debug.contains("key_test"), "{debug}");
    assert!(!debug.contains("ma_key_super-secret-plaintext"), "{debug}");
}
