// SPDX-License-Identifier: Apache-2.0

//! Event-id and stored-wire-payload materialization shared by HTTP handlers and
//! scheduled deployment runs.

use ma_api::ids::{IdPrefix, new_id};
use ma_api::sessions::ParsedEvent;
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// Materializes a validated event into its stored wire payload.
#[must_use]
pub fn materialize_event(parsed: &ParsedEvent, id: String, accepted_at: &str) -> NewSessionEvent {
    let mut map = parsed.params.clone();
    map.insert("id".to_owned(), Value::String(id.clone()));
    map.insert(
        "processed_at".to_owned(),
        Value::String(accepted_at.to_owned()),
    );
    let mut outcome = None;
    if parsed.event_type == "user.define_outcome" {
        let outcome_id = new_id(IdPrefix::Outcome);
        map.insert("outcome_id".to_owned(), Value::String(outcome_id.clone()));
        if !map.contains_key("max_iterations") {
            map.insert("max_iterations".to_owned(), Value::Null);
        }
        let description = map.get("description").cloned().unwrap_or(Value::Null);
        outcome = Some(json!({
            "type": "outcome_evaluation",
            "outcome_id": outcome_id,
            "description": description,
            "result": "pending",
            "iteration": 0,
            "completed_at": null,
            "explanation": null,
        }));
    }
    let thread_id = map
        .get("session_thread_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    NewSessionEvent {
        id,
        event_type: parsed.event_type.clone(),
        payload: Value::Object(map),
        thread_id,
        outcome,
    }
}

/// Resolves the stable event id for one parsed event.
#[must_use]
pub fn event_id_for(
    parsed: &ParsedEvent,
    workspace_id: &str,
    session_id: &str,
    idempotency_key: Option<&str>,
    index: usize,
) -> String {
    if let Some(id) = &parsed.id {
        return id.clone();
    }
    if let Some(key) = idempotency_key {
        let mut hasher = Sha256::new();
        hasher.update(workspace_id.as_bytes());
        hasher.update(b"\n");
        hasher.update(session_id.as_bytes());
        hasher.update(b"\n");
        hasher.update(key.as_bytes());
        hasher.update(b"\n");
        hasher.update(index.to_string().as_bytes());
        let digest = hex::encode(hasher.finalize());
        return format!("sevt_{}", &digest[..32]);
    }
    new_id(IdPrefix::Event)
}
