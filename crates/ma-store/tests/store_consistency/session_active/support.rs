// SPDX-License-Identifier: Apache-2.0

use ma_store::Store;
use ma_store::sessions::SessionRow;
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::{Duration, OffsetDateTime};

use super::super::{default_agent_config, kms, new_session_input, seed_workspace, unique};

pub(super) async fn idle_session(store: &Store) -> (String, String, String) {
    let workspace_id = unique("ws_active");
    let agent_id = unique("agt_active");
    let env_id = unique("env_active");
    seed_workspace(
        store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let session_id = input.id.clone();
    let row = store
        .create_session(&input, &kms(), "test")
        .await
        .expect("create session");
    assert_eq!(row.active_seconds, 0.0);
    assert!(row.active_since.is_none());
    (workspace_id, session_id, env_id)
}

pub(super) async fn backdate_running_session(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    seconds: i64,
) {
    sqlx::query(
        "UPDATE sessions \
         SET active_since = now() - ($3::double precision * interval '1 second'), \
             created_at = LEAST(created_at, now() - ($3::double precision * interval '1 second')) \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(seconds as f64)
    .execute(store.pool())
    .await
    .expect("backdate running session");
}

pub(super) async fn session_row(store: &Store, workspace_id: &str, session_id: &str) -> SessionRow {
    store
        .get_session(workspace_id, session_id)
        .await
        .expect("read session")
}

pub(super) fn assert_active_within_duration(row: &SessionRow) {
    let end = row.archived_at.unwrap_or_else(OffsetDateTime::now_utc);
    let duration = (end - row.created_at).as_seconds_f64().max(0.0);
    assert!(row.active_seconds >= 0.0, "{row:?}");
    assert!(
        row.active_seconds <= duration + 1e-6,
        "active_seconds {} exceeded duration_seconds {}: {row:?}",
        row.active_seconds,
        duration
    );
}

fn parse_event_time(value: &str) -> OffsetDateTime {
    OffsetDateTime::parse(value, &Rfc3339).expect("event processed_at must be RFC3339")
}

pub(super) fn assert_same_clock(left: OffsetDateTime, right: OffsetDateTime, context: &str) {
    let diff = if left >= right {
        left - right
    } else {
        right - left
    };
    assert!(
        diff <= Duration::microseconds(1),
        "{context}: event/settlement clocks differ by {diff:?}: {left:?} vs {right:?}"
    );
}

pub(super) fn assert_settlement_matches_event(
    active_seconds: f64,
    since: OffsetDateTime,
    event_time: OffsetDateTime,
    context: &str,
) {
    let expected = (event_time - since).as_seconds_f64().max(0.0);
    assert!(
        (active_seconds - expected).abs() < 1e-5,
        "{context}: settled {active_seconds}s vs event interval {expected}s"
    );
}

pub(super) fn event_time(data: &Value) -> OffsetDateTime {
    parse_event_time(
        data["processed_at"]
            .as_str()
            .expect("event processed_at string"),
    )
}

pub(super) async fn latest_event_data(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    event_type: &str,
) -> Value {
    sqlx::query_scalar(
        "SELECT data FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 AND type = $3 \
         ORDER BY seq DESC LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(event_type)
    .fetch_one(store.pool())
    .await
    .expect("session event data")
}

pub(super) async fn thread_event_data(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
    event_type: &str,
) -> Value {
    sqlx::query_scalar(
        "SELECT data FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 AND type = $4 \
         ORDER BY seq DESC LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .bind(event_type)
    .fetch_one(store.pool())
    .await
    .expect("thread event data")
}
