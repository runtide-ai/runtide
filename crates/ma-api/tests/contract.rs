// SPDX-License-Identifier: Apache-2.0

//! Wire contract tests: fixture-driven create-request checks plus per-area
//! contract submodules for events, session updates, error semantics, list
//! envelopes, identifiers, and work/admin bodies.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "contract/content_blocks.rs"]
mod content_blocks;
#[path = "contract/error_semantics.rs"]
mod error_semantics;
#[path = "contract/identifiers.rs"]
mod identifiers;
#[path = "contract/list_envelopes.rs"]
mod list_envelopes;
#[path = "contract/send_events.rs"]
mod send_events;
#[path = "contract/session_updates.rs"]
mod session_updates;
#[path = "contract/work_admin.rs"]
mod work_admin;

use std::path::PathBuf;

use ma_api::error::ErrorEnvelope;
use ma_api::resources::{
    CreateAgentRequest, CreateCredentialRequest, CreateEnvironmentRequest, CreateMemoryRequest,
};
use serde_json::Value;

fn fixture(name: &str) -> Value {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("../../spec/fixtures");
    path.push(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|error| panic!("read {path:?}: {error}"));
    serde_json::from_slice(&bytes).expect("valid json fixture")
}

#[test]
fn create_agent_fixture_validates() {
    let request: CreateAgentRequest =
        serde_json::from_value(fixture("create_agent.json")).expect("deserialize");
    request.validate().expect("valid create agent");
}

#[test]
fn create_environment_fixture_validates() {
    let request: CreateEnvironmentRequest =
        serde_json::from_value(fixture("create_environment.json")).expect("deserialize");
    assert_eq!(
        request.validate().expect("valid"),
        serde_json::json!({"type": "self_hosted"})
    );
}

#[test]
fn create_memory_fixture_validates() {
    let request: CreateMemoryRequest =
        serde_json::from_value(fixture("create_memory.json")).expect("deserialize");
    request.validate().expect("valid create memory");
}

#[test]
fn create_credential_fixture_validates() {
    let request: CreateCredentialRequest =
        serde_json::from_value(fixture("create_credential.json")).expect("deserialize");
    request.validate().expect("valid create credential");
}

#[test]
fn error_envelope_fixture_round_trips() {
    let envelope: ErrorEnvelope =
        serde_json::from_value(fixture("error_envelope.json")).expect("deserialize");
    let serialized = serde_json::to_value(&envelope).expect("serialize");
    assert_eq!(serialized, fixture("error_envelope.json"));
}

#[test]
fn unknown_fields_are_rejected() {
    let mut value = fixture("create_agent.json");
    value["unexpected"] = Value::Bool(true);
    assert!(serde_json::from_value::<CreateAgentRequest>(value).is_err());
}
