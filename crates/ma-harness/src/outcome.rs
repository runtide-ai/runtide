// SPDX-License-Identifier: Apache-2.0

//! Outcome definition and evaluation helpers: active-outcome derivation, feedback text,
//! canonical judge evidence, and strict wire event builders (ADR 0047).

use ma_api::ids::{IdPrefix, new_id};
use serde_json::{Map, Value, json};

use crate::events::data_str;
use crate::{EventDraft, StoredEvent};

/// Default number of eval/revision cycles when `max_iterations` is null.
pub const DEFAULT_MAX_ITERATIONS: i64 = 3;
/// Maximum number of eval/revision cycles accepted by the contract.
pub const MAX_OUTCOME_ITERATIONS: i64 = 20;
/// Character budget for canonical judge evidence.
pub const EVIDENCE_CHAR_BUDGET: usize = 50_000;

/// Canonical event type for an evaluation cycle start.
pub const OUTCOME_EVALUATION_START: &str = "span.outcome_evaluation_start";
/// Canonical event type for an evaluation cycle heartbeat.
pub const OUTCOME_EVALUATION_ONGOING: &str = "span.outcome_evaluation_ongoing";
/// Canonical event type for an evaluation cycle end.
pub const OUTCOME_EVALUATION_END: &str = "span.outcome_evaluation_end";

/// Active outcome recovered from the canonical event log.
#[derive(Debug, Clone, PartialEq)]
pub struct ActiveOutcome {
    /// Server-generated `outc_` id.
    pub outcome_id: String,
    /// Event id of the `user.define_outcome` event.
    pub event_id: String,
    /// Task description.
    pub description: String,
    /// Rubric wire object (`text` or `file`).
    pub rubric: Value,
    /// Requested iteration budget (`None` when omitted/null).
    pub max_iterations: Option<i64>,
    /// 0-indexed revision cycle to evaluate next.
    pub iteration: i64,
}

/// Canonical evidence text and integrity flags derived from primary-visible events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalEvidence {
    /// Serialized canonical facts, one JSON object per line.
    pub text: String,
    /// True when evidence is empty, truncated, or malformed.
    pub incomplete: bool,
    /// True when tool/error evidence records a failure.
    pub failed: bool,
}

/// Clamps an outcome iteration budget to the contract default and ceiling.
#[must_use]
pub fn clamp_max_iterations(value: Option<i64>) -> i64 {
    match value {
        Some(value) if value >= 1 => value.min(MAX_OUTCOME_ITERATIONS),
        _ => DEFAULT_MAX_ITERATIONS,
    }
}

pub use ma_domain::outcome::{
    MAX_OUTCOME_EXPLANATION_CHARS, is_outcome_feedback_message, normalize_outcome_explanation,
    outcome_feedback_text,
};

fn is_primary_event(event: &StoredEvent, primary_thread_id: &str) -> bool {
    event
        .thread_id
        .as_deref()
        .is_none_or(|thread| thread == primary_thread_id)
}

/// Derives the active (non-terminal, non-superseded) outcome from canonical session events.
///
/// A later `user.message` supersedes an earlier outcome unless the message is server-injected
/// feedback. `user.interrupt` clears the active outcome. Terminal evaluation end spans clear it;
/// a `needs_revision` end advances the next 0-indexed revision cycle.
#[must_use]
pub fn find_active_outcome(
    events: &[StoredEvent],
    primary_thread_id: &str,
) -> Option<ActiveOutcome> {
    let mut active: Option<ActiveOutcome> = None;
    for event in events {
        if !is_primary_event(event, primary_thread_id) {
            continue;
        }
        match event.event_type.as_str() {
            "user.define_outcome" => {
                let Some(outcome_id) = data_str(&event.data, "outcome_id") else {
                    continue;
                };
                active = Some(ActiveOutcome {
                    outcome_id: outcome_id.to_owned(),
                    event_id: event.id.clone(),
                    description: data_str(&event.data, "description")
                        .unwrap_or_default()
                        .to_owned(),
                    rubric: event.data.get("rubric").cloned().unwrap_or(Value::Null),
                    max_iterations: event.data.get("max_iterations").and_then(Value::as_i64),
                    iteration: 0,
                });
            }
            "user.message" => {
                if active.is_some() && !is_outcome_feedback_message(&event.data) {
                    active = None;
                }
            }
            "user.interrupt" => {
                active = None;
            }
            OUTCOME_EVALUATION_START | OUTCOME_EVALUATION_ONGOING => {
                if let Some(outcome) = active.as_mut()
                    && data_str(&event.data, "outcome_id") == Some(outcome.outcome_id.as_str())
                    && let Some(iteration) = event.data.get("iteration").and_then(Value::as_i64)
                {
                    outcome.iteration = iteration;
                }
            }
            OUTCOME_EVALUATION_END => {
                if let Some(outcome) = active.as_mut()
                    && data_str(&event.data, "outcome_id") == Some(outcome.outcome_id.as_str())
                {
                    match data_str(&event.data, "result") {
                        Some("satisfied" | "max_iterations_reached" | "failed" | "interrupted") => {
                            active = None;
                        }
                        Some("needs_revision") => {
                            let iteration = event
                                .data
                                .get("iteration")
                                .and_then(Value::as_i64)
                                .unwrap_or(outcome.iteration);
                            outcome.iteration = iteration.saturating_add(1);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    active
}

fn base_event(event_type: &str, id: String, timestamp: &str) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("type".to_owned(), Value::String(event_type.to_owned()));
    map.insert("id".to_owned(), Value::String(id));
    map.insert(
        "processed_at".to_owned(),
        Value::String(timestamp.to_owned()),
    );
    map
}

fn draft(event_type: &str, payload: Map<String, Value>) -> EventDraft {
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    EventDraft {
        id,
        event_type: event_type.to_owned(),
        payload: Value::Object(payload),
        thread_id: None,
    }
}

/// Builds `span.outcome_evaluation_start`.
#[must_use]
pub fn outcome_evaluation_start(outcome_id: &str, iteration: i64, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event(OUTCOME_EVALUATION_START, id, timestamp);
    map.insert("iteration".to_owned(), json!(iteration));
    map.insert("outcome_id".to_owned(), json!(outcome_id));
    draft(OUTCOME_EVALUATION_START, map)
}

/// Builds `span.outcome_evaluation_ongoing`.
#[must_use]
pub fn outcome_evaluation_ongoing(outcome_id: &str, iteration: i64, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event(OUTCOME_EVALUATION_ONGOING, id, timestamp);
    map.insert("iteration".to_owned(), json!(iteration));
    map.insert("outcome_id".to_owned(), json!(outcome_id));
    draft(OUTCOME_EVALUATION_ONGOING, map)
}

/// Builds `span.outcome_evaluation_end`.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn outcome_evaluation_end(
    outcome_id: &str,
    start_event_id: &str,
    iteration: i64,
    result: &str,
    explanation: &str,
    usage: &Value,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event(OUTCOME_EVALUATION_END, id, timestamp);
    map.insert(
        "outcome_evaluation_start_id".to_owned(),
        json!(start_event_id),
    );
    map.insert("iteration".to_owned(), json!(iteration));
    map.insert("result".to_owned(), json!(result));
    map.insert("explanation".to_owned(), json!(explanation));
    map.insert("usage".to_owned(), usage.clone());
    map.insert("outcome_id".to_owned(), json!(outcome_id));
    draft(OUTCOME_EVALUATION_END, map)
}

/// Builds the server-injected revision feedback `user.message` event.
#[must_use]
pub fn outcome_feedback_message(feedback: &str, timestamp: &str) -> EventDraft {
    crate::events::user_message(&[feedback.to_owned()], timestamp)
}

/// Renders a `user.define_outcome` event as model-facing user text.
#[must_use]
pub fn render_outcome_message(data: &Value) -> Option<String> {
    let outcome_id = data_str(data, "outcome_id")?;
    let description = data_str(data, "description")?;
    let rubric = match data.get("rubric") {
        Some(Value::String(text)) => text.clone(),
        Some(rubric) => match rubric.get("type").and_then(Value::as_str) {
            Some("text") => rubric
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            Some("file") => format!(
                "[rubric file: {}]",
                rubric
                    .get("file_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            ),
            _ => String::new(),
        },
        None => String::new(),
    };
    Some(format!(
        "<outcome id=\"{outcome_id}\">\n{description}\n\nRubric:\n{rubric}\n</outcome>"
    ))
}

fn is_evidence_event(event_type: &str) -> bool {
    matches!(
        event_type,
        "agent.message"
            | "agent.tool_use"
            | "agent.tool_result"
            | "agent.mcp_tool_use"
            | "agent.mcp_tool_result"
            | "agent.custom_tool_use"
            | "user.tool_result"
            | "user.custom_tool_result"
            | "session.error"
    ) || event_type.starts_with("session.thread_")
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    let auth_segment = lower
        .split(['_', '-', '.'])
        .any(|segment| matches!(segment, "auth" | "authentication" | "authn" | "authz"));
    lower == "env"
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("password")
        || lower.contains("authorization")
        || lower.contains("credential")
        || lower.contains("cookie")
        || lower.contains("apikey")
        || lower.contains("api_key")
        || lower.contains("api-key")
        || auth_segment
        || (lower.starts_with("auth") && !lower.starts_with("author"))
}

fn has_secret_prefix(token: &str) -> bool {
    const PREFIXES: [&str; 5] = ["sk-", "ma_key_", "ma_env_", "ma_st_", "oma_sbx_"];
    PREFIXES.iter().any(|prefix| {
        token
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.chars().count() >= 8)
    })
}

fn trim_token_punctuation(token: &str) -> &str {
    token.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
}

fn token_has_secret_prefix(token: &str) -> bool {
    let trimmed = trim_token_punctuation(token);
    has_secret_prefix(trimmed)
        || trimmed
            .rsplit_once(['=', ':'])
            .is_some_and(|(_, value)| has_secret_prefix(trim_token_punctuation(value)))
}

fn redact_secret_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut redact_next = false;
    for part in text.split_inclusive(char::is_whitespace) {
        let trimmed = part.trim_end();
        let trailing = &part[trimmed.len()..];
        if redact_next && !trimmed.is_empty() {
            out.push_str("[redacted]");
            out.push_str(trailing);
            redact_next = false;
            continue;
        }
        if trimmed.eq_ignore_ascii_case("bearer") {
            out.push_str(trimmed);
            out.push_str(trailing);
            redact_next = true;
            continue;
        }
        if token_has_secret_prefix(trimmed) {
            out.push_str("[redacted]");
            out.push_str(trailing);
            continue;
        }
        out.push_str(part);
    }
    out
}

fn redact_evidence(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(redact_evidence).collect()),
        Value::Object(map) => {
            let mut redacted = Map::new();
            for (key, child) in map {
                let value = if is_sensitive_key(key) {
                    Value::String("[redacted]".to_owned())
                } else {
                    redact_evidence(child)
                };
                redacted.insert(key.clone(), value);
            }
            Value::Object(redacted)
        }
        Value::String(text) => Value::String(redact_secret_text(text)),
        other => other.clone(),
    }
}

const EVIDENCE_KEYS: [&str; 23] = [
    "id",
    "session_thread_id",
    "parent_thread_id",
    "parent_tool_use_id",
    "parentToolUseId",
    "tool_use_id",
    "toolUseId",
    "mcp_tool_use_id",
    "custom_tool_use_id",
    "mcp_server_name",
    "name",
    "input",
    "content",
    "output",
    "is_error",
    "isError",
    "error",
    "status",
    "exit_code",
    "thread_id",
    "parent_thread_use_id",
    "children",
    "agent_name",
];

/// Builds bounded, redacted canonical judge evidence from primary-visible events.
///
/// Only outcome-relevant `agent.*` events, client-executed tool results (`user.tool_result`,
/// `user.custom_tool_result`), and `session.error` / `session.thread_*` events are included.
/// Agent statements are preserved as claims; they never substitute for tool evidence in the
/// judge prompt.
#[must_use]
pub fn build_canonical_evidence(
    events: &[StoredEvent],
    primary_thread_id: &str,
) -> CanonicalEvidence {
    let mut rows: Vec<String> = Vec::new();
    let mut used = 0usize;
    let mut incomplete = false;
    let mut failed = false;
    for event in events {
        if !is_evidence_event(&event.event_type) {
            continue;
        }
        let Some(object) = event.data.as_object() else {
            incomplete = true;
            rows.push(format!("[malformed canonical event seq={}]", event.seq));
            continue;
        };
        let mut facts = Map::new();
        facts.insert("seq".to_owned(), json!(event.seq));
        facts.insert("type".to_owned(), json!(event.event_type));
        for key in EVIDENCE_KEYS {
            if let Some(value) = object.get(key) {
                facts.insert(key.to_owned(), redact_evidence(value));
            }
        }
        if !facts.contains_key("session_thread_id")
            && let Some(thread_id) = event.thread_id.as_deref()
            && thread_id != primary_thread_id
        {
            facts.insert("session_thread_id".to_owned(), json!(thread_id));
        }
        let is_error = object.get("is_error").and_then(Value::as_bool) == Some(true)
            || object.get("isError").and_then(Value::as_bool) == Some(true);
        let exit_failure = object
            .get("exit_code")
            .and_then(Value::as_i64)
            .is_some_and(|code| code != 0);
        if is_error || exit_failure || event.event_type == "session.error" {
            failed = true;
        }
        let row = Value::Object(facts).to_string();
        let row_len = row.chars().count();
        if used.saturating_add(row_len) > EVIDENCE_CHAR_BUDGET {
            incomplete = true;
            rows.push(format!(
                "[truncated canonical evidence: remaining events omitted at seq={}]",
                event.seq
            ));
            break;
        }
        used += row_len;
        rows.push(row);
    }
    if rows.is_empty() {
        incomplete = true;
    }
    CanonicalEvidence {
        text: rows.join("\n"),
        incomplete,
        failed,
    }
}
