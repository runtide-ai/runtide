// SPDX-License-Identifier: Apache-2.0

//! Session update PATCH semantics: an omitted field, an explicit null, and a
//! supplied value are three different instructions, and `vault_ids` is refused
//! whenever it appears in the body.

use ma_api::error::ApiError;
use ma_api::sessions::{
    CreateSessionRequest, SessionResourceParams, SessionUpdate, UpdateSessionRequest,
    UpdateSessionResourceRequest,
};
use serde_json::{Value, json};

fn update(body: Value) -> SessionUpdate {
    let request: UpdateSessionRequest =
        serde_json::from_value(body).expect("deserialize update body");
    request.validate().expect("valid update")
}

fn reject_update(body: Value) -> String {
    let request: UpdateSessionRequest =
        serde_json::from_value(body).expect("deserialize update body");
    match request.validate() {
        Err(ApiError::InvalidRequest(message)) => message,
        Err(other) => panic!("expected invalid_request_error, got {other:?}"),
        Ok(_) => panic!("expected rejection"),
    }
}

fn create(body: Value) -> Result<CreateSessionRequest, serde_json::Error> {
    serde_json::from_value::<CreateSessionRequest>(body)
}

fn reject_create(body: Value) -> String {
    create(body)
        .expect("deserialize create body")
        .validate()
        .expect_err("expected rejection")
        .message()
        .to_owned()
}

#[test]
fn an_empty_body_requests_no_changes() {
    let changes = update(json!({}));
    assert_eq!(changes.title, None, "omitted title must not be rewritten");
    assert_eq!(
        changes.metadata, None,
        "omitted metadata must not be cleared"
    );
    assert_eq!(changes.tools, None, "omitted agent must not change tools");
    assert_eq!(changes.mcp_servers, None);
}

#[test]
fn explicit_null_clears_a_field_while_a_value_replaces_it() {
    assert_eq!(
        update(json!({"title": null})).title,
        Some(None),
        "an explicit null clears the title"
    );
    assert_eq!(
        update(json!({"title": "Nightly triage"})).title,
        Some(Some("Nightly triage".to_owned()))
    );
    assert_eq!(
        update(json!({"metadata": null})).metadata,
        Some(None),
        "an explicit null clears the whole metadata map"
    );
    assert_eq!(
        update(json!({"metadata": {}})).metadata,
        Some(Some(serde_json::Map::new())),
        "an empty map clears every key but keeps the map"
    );
    // A patch is stored verbatim, including keys whose value is null: per-key
    // tombstones are applied by the store, not dropped here.
    assert_eq!(
        serde_json::to_value(
            update(json!({"metadata": {"owner": "ada", "ticket": null}}))
                .metadata
                .expect("patch provided")
                .expect("patch is not a clear"),
        )
        .expect("serialize patch"),
        json!({"owner": "ada", "ticket": null})
    );
}

#[test]
fn update_metadata_accepts_tombstones_that_creation_rejects() {
    let created = create(json!({
        "agent": "agent_1",
        "environment_id": "env_1",
        "metadata": {"ticket": null}
    }))
    .expect("deserialize");
    assert_eq!(
        created
            .validate()
            .expect_err("null values are not storable on create")
            .message(),
        "metadata.ticket must be a string of at most 512 characters"
    );
    assert!(
        update(json!({"metadata": {"ticket": null}}))
            .metadata
            .is_some()
    );
}

#[test]
fn title_and_metadata_keep_their_documented_bounds() {
    assert_eq!(
        reject_update(json!({"title": ""})),
        "title must be 1-500 characters or null"
    );
    assert_eq!(
        reject_update(json!({"title": "t".repeat(501)})),
        "title must be 1-500 characters or null"
    );
    assert!(update(json!({"title": "t".repeat(500)})).title.is_some());
    let pairs = serde_json::Map::from_iter(
        (0..17).map(|index| (format!("key{index}"), Value::String("v".to_owned()))),
    );
    assert_eq!(
        reject_update(json!({"metadata": pairs})),
        "metadata must contain at most 16 pairs"
    );
    let long_key = serde_json::Map::from_iter([("k".repeat(65), Value::String("v".to_owned()))]);
    assert_eq!(
        reject_update(json!({"metadata": long_key})),
        "metadata keys must be 1-64 characters"
    );
    assert_eq!(
        reject_update(json!({"metadata": {"k": "v".repeat(513)}})),
        "metadata.k must be a string of at most 512 characters"
    );
    assert_eq!(
        reject_update(json!({"metadata": {"k": {"nested": true}}})),
        "metadata.k must be a string of at most 512 characters"
    );
}

#[test]
fn vault_ids_are_refused_whenever_the_body_mentions_them() {
    // Absent means "leave vaults alone"; any other encoding is a rejection
    // because session vault attachment is not implemented.
    assert!(update(json!({})).title.is_none());
    for body in [
        json!({"vault_ids": []}),
        json!({"vault_ids": null}),
        json!({"vault_ids": ["vlt_0123456789abcdef0123456789abcdef"]}),
    ] {
        assert_eq!(
            reject_update(body.clone()),
            "vault_ids is not yet supported",
            "{body} must be rejected",
        );
    }
}

#[test]
fn create_session_still_accepts_vault_ids() {
    let request = create(json!({
        "agent": "agent_1",
        "environment_id": "env_1",
        "vault_ids": ["vlt_0123456789abcdef0123456789abcdef"]
    }))
    .expect("deserialize");
    request.validate().expect("create accepts vault_ids");
    assert_eq!(
        reject_create(json!({
            "agent": "agent_1",
            "environment_id": "env_1",
            "vault_ids": [""]
        })),
        "vault_ids entries must not be empty"
    );
}

#[test]
fn the_agent_section_is_its_own_patch() {
    let untouched = update(json!({"agent": {}}));
    assert_eq!(
        untouched.tools, None,
        "an empty agent object changes neither tools nor servers"
    );
    assert_eq!(untouched.mcp_servers, None);
    let cleared = update(json!({"agent": {"tools": []}}));
    assert_eq!(
        cleared.tools,
        Some(Vec::new()),
        "an explicit empty array removes every tool"
    );
    assert_eq!(cleared.mcp_servers, None);
    let servers = update(json!({"agent": {"mcp_servers": []}}));
    assert_eq!(servers.tools, None);
    assert_eq!(servers.mcp_servers, Some(Vec::new()));
    assert_eq!(
        reject_update(json!({"agent": null})),
        "agent must be an object"
    );
    assert_eq!(
        reject_update(json!({"agent": "agent_1"})),
        "agent must be an object"
    );
    assert_eq!(
        reject_update(json!({"agent": {"tools": {}}})),
        "agent.tools must be an array"
    );
    assert_eq!(
        reject_update(json!({"agent": {"model": "claude-opus-4-7"}})),
        "agent.model is not supported"
    );
}

#[test]
fn body_fields_outside_the_patch_are_rejected() {
    // deny_unknown_fields keeps a typo from silently becoming a no-op update.
    let unknown = serde_json::from_value::<UpdateSessionRequest>(json!({"tilte": "x"}));
    assert!(unknown.is_err(), "a misspelled title must not be ignored");
    let status = serde_json::from_value::<UpdateSessionRequest>(json!({"status": "idle"}));
    assert!(status.is_err(), "status is not writable through PATCH");
}

#[test]
fn resource_token_rotation_bounds_never_echo_the_secret() {
    let secret = format!("ghp_{}", "s".repeat(4092));
    assert_eq!(secret.chars().count(), 4096);
    let request = UpdateSessionResourceRequest {
        authorization_token: secret.clone(),
    };
    request.validate().expect("4096 characters fit");
    let too_long = UpdateSessionResourceRequest {
        authorization_token: format!("{secret}x"),
    };
    let error = too_long.validate().expect_err("4097 characters do not fit");
    assert_eq!(
        error.message(),
        "authorization_token must be 1-4096 characters"
    );
    assert!(
        !error.message().contains(&secret[..32]),
        "the rejection must not echo the token",
    );
    let empty = UpdateSessionResourceRequest {
        authorization_token: String::new(),
    };
    assert_eq!(
        empty
            .validate()
            .expect_err("an empty token is rejected")
            .message(),
        "authorization_token must be 1-4096 characters"
    );
    // The field is required, so an empty JSON body is a deserialization error.
    assert!(serde_json::from_value::<UpdateSessionResourceRequest>(json!({})).is_err());
    assert!(
        serde_json::from_value::<UpdateSessionResourceRequest>(json!({
            "authorization_token": null
        }))
        .is_err()
    );
}

#[test]
fn github_resource_creation_enforces_the_same_token_bounds() {
    let resource = |token: String| -> Result<(), ApiError> {
        serde_json::from_value::<SessionResourceParams>(json!({
            "type": "github_repository",
            "url": "https://github.com/example/repo",
            "authorization_token": token,
        }))
        .expect("deserialize resource")
        .validate()
    };
    resource("s".repeat(4096)).expect("4096 characters fit");
    assert_eq!(
        resource("s".repeat(4097))
            .expect_err("4097 characters do not fit")
            .message(),
        "authorization_token must be 1-4096 characters"
    );
    assert_eq!(
        resource(String::new())
            .expect_err("an empty token is rejected")
            .message(),
        "authorization_token must be 1-4096 characters"
    );
    assert_eq!(
        serde_json::from_value::<SessionResourceParams>(json!({
            "type": "github_repository",
            "url": "https://github.com/example/repo",
        }))
        .expect("deserialize resource")
        .validate()
        .expect_err("a repository resource needs a token")
        .message(),
        "authorization_token is required"
    );
}
