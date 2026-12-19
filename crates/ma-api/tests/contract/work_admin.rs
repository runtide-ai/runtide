// SPDX-License-Identifier: Apache-2.0

//! Work-item and admin credential request bodies: the validation each wire
//! type owns, and the defaults a caller gets when it omits a field.

use ma_api::work::{
    CreateApiKeyRequest, CreateEnvironmentKeyRequest, MAX_WORK_METADATA_KEY,
    MAX_WORK_METADATA_PAIRS, MAX_WORK_METADATA_VALUE, UpdateWorkspaceRequest, WorkStopRequest,
    WorkUpdateRequest,
};
use serde_json::{Value, json};

fn validate_body(body: Value) -> Result<Vec<(String, Value)>, String> {
    serde_json::from_value::<WorkUpdateRequest>(body)
        .expect("deserialize work body")
        .validate()
        .map(|metadata| metadata.into_iter().collect())
        .map_err(|error| error.message().to_owned())
}

/// Validates a `PATCH /work/{id}` body carrying exactly this metadata patch.
fn work_metadata(entries: Vec<(&str, Value)>) -> Result<Vec<(String, Value)>, String> {
    validate_body(json!({"metadata": Value::Object(serde_json::Map::from_iter(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value)),
    ))}))
}

fn reject_metadata(entries: Vec<(&str, Value)>) -> String {
    work_metadata(entries).expect_err("metadata patch must be rejected")
}

#[test]
fn work_metadata_is_required_but_may_be_empty() {
    // The field is optional in JSON yet required by the route contract, so both
    // an absent key and an explicit null answer 400 rather than clearing keys.
    for body in [json!({}), json!({"metadata": null})] {
        assert_eq!(
            validate_body(body.clone()),
            Err("metadata is required".to_owned()),
            "{body} must not clear work metadata",
        );
    }
    assert_eq!(validate_body(json!({"metadata": {}})), Ok(Vec::new()));
    assert_eq!(
        work_metadata(vec![("owner", json!("ada"))]),
        Ok(vec![("owner".to_owned(), json!("ada"))])
    );
}

#[test]
fn work_metadata_bounds_are_character_counts() {
    let at_limit: Vec<(String, Value)> = (0..MAX_WORK_METADATA_PAIRS)
        .map(|index| (format!("k{index}"), json!("v")))
        .collect();
    assert!(
        work_metadata(
            at_limit
                .iter()
                .map(|(key, value)| (key.as_str(), value.clone()))
                .collect()
        )
        .is_ok()
    );
    let over_limit: Vec<(String, Value)> = (0..=MAX_WORK_METADATA_PAIRS)
        .map(|index| (format!("k{index}"), json!("v")))
        .collect();
    assert_eq!(
        reject_metadata(
            over_limit
                .iter()
                .map(|(key, value)| (key.as_str(), value.clone()))
                .collect()
        ),
        format!("metadata must contain at most {MAX_WORK_METADATA_PAIRS} pairs"),
    );
    assert_eq!(
        reject_metadata(vec![("", json!("v"))]),
        format!("metadata keys must be 1-{MAX_WORK_METADATA_KEY} characters"),
    );
    assert_eq!(
        reject_metadata(vec![(
            "k".repeat(MAX_WORK_METADATA_KEY + 1).as_str(),
            json!("v")
        )]),
        format!("metadata keys must be 1-{MAX_WORK_METADATA_KEY} characters"),
    );
    assert_eq!(
        reject_metadata(vec![("k", json!("é".repeat(MAX_WORK_METADATA_VALUE + 1)),)]),
        format!("metadata values must be at most {MAX_WORK_METADATA_VALUE} characters"),
    );
    assert!(
        work_metadata(vec![(
            "k".repeat(MAX_WORK_METADATA_KEY).as_str(),
            json!("é".repeat(MAX_WORK_METADATA_VALUE)),
        )])
        .is_ok()
    );
    // A null tombstone removes one key; every other non-string is a rejection.
    assert!(work_metadata(vec![("ticket", Value::Null)]).is_ok());
    for value in [json!(7), json!(true), json!(["a"]), json!({"a": 1})] {
        assert_eq!(
            reject_metadata(vec![("k", value.clone())]),
            "metadata values must be strings or null",
            "{value} must be rejected",
        );
    }
    // Unknown keys never silently widen the patch.
    assert!(serde_json::from_value::<WorkUpdateRequest>(json!({"meta": {}})).is_err());
}

#[test]
fn work_stop_defaults_to_a_graceful_stop() {
    let graceful: WorkStopRequest = serde_json::from_value(json!({})).expect("empty body");
    assert!(!graceful.force, "an omitted flag must stop gracefully");
    let explicit: WorkStopRequest =
        serde_json::from_value(json!({"force": true})).expect("force body");
    assert!(explicit.force);
    for body in [
        json!({"force": null}),
        json!({"force": "true"}),
        json!({"reason": "stuck"}),
        json!(""),
    ] {
        assert!(
            serde_json::from_value::<WorkStopRequest>(body.clone()).is_err(),
            "{body} must not decode as a stop request",
        );
    }
}

#[test]
fn admin_key_requests_carry_defaults_without_validating_scope_names() {
    let defaults: CreateApiKeyRequest =
        serde_json::from_value(json!({})).expect("empty admin key body");
    // The route turns all-None into workspace read + write; the wire type keeps
    // the caller's intent instead of inventing scopes here.
    assert_eq!(defaults.name, None);
    assert_eq!(defaults.scopes, None);
    assert_eq!(defaults.admin, None);
    let explicit_nulls: CreateApiKeyRequest = serde_json::from_value(json!({
        "name": null,
        "scopes": null,
        "admin": null,
    }))
    .expect("explicit null body");
    assert_eq!(explicit_nulls.scopes, None);
    let scoped: CreateApiKeyRequest = serde_json::from_value(json!({
        "name": "ci",
        "scopes": ["workspace_read", "not_a_scope"],
        "admin": true,
    }))
    .expect("scoped body");
    // Scope names are named by the domain layer (`ma_domain::identity::Scope`),
    // which rejects unknown values; this layer only carries the array verbatim.
    assert_eq!(
        scoped.scopes,
        Some(vec!["workspace_read".to_owned(), "not_a_scope".to_owned()])
    );
    assert_eq!(scoped.admin, Some(true));
    assert_eq!(scoped.name.as_deref(), Some("ci"));
    let empty_scopes: CreateApiKeyRequest =
        serde_json::from_value(json!({"scopes": []})).expect("empty scope body");
    assert_eq!(
        empty_scopes.scopes,
        Some(Vec::new()),
        "an empty array is a request for no scopes, not the default",
    );
    for body in [
        json!({"scopes": "workspace_read"}),
        json!({"admin": "yes"}),
        json!({"name": 7}),
        json!({"role": "owner"}),
    ] {
        assert!(
            serde_json::from_value::<CreateApiKeyRequest>(body.clone()).is_err(),
            "{body} must not decode as an admin key request",
        );
    }
}

#[test]
fn workspace_rename_requires_a_string_name() {
    let renamed: UpdateWorkspaceRequest =
        serde_json::from_value(json!({"name": "Production"})).expect("rename body");
    assert_eq!(renamed.name, "Production");
    for body in [
        json!({}),
        json!({"name": null}),
        json!({"name": 7}),
        json!({"workspace_name": "Production"}),
    ] {
        assert!(
            serde_json::from_value::<UpdateWorkspaceRequest>(body.clone()).is_err(),
            "{body} must not decode as a rename request",
        );
    }
}

#[test]
fn environment_key_requests_accept_only_an_empty_object() {
    let _body: CreateEnvironmentKeyRequest =
        serde_json::from_value(json!({})).expect("empty environment key body");
    for body in [
        json!({"scopes": ["environment_work"]}),
        json!({"environment_id": "env_1"}),
        json!(null),
        Value::String(String::new()),
    ] {
        assert!(
            serde_json::from_value::<CreateEnvironmentKeyRequest>(body.clone()).is_err(),
            "{body} must not decode as an environment key request",
        );
    }
}
