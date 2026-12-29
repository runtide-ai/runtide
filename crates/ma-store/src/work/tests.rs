// SPDX-License-Identifier: Apache-2.0

//! Unit tests for work queue fencing and lease predicates.

use super::heartbeat::{MAX_HEARTBEAT_TTL_SECONDS, MIN_HEARTBEAT_TTL_SECONDS, clamp_heartbeat_ttl};
use super::*;
use ma_domain::WorkState;
use time::OffsetDateTime;

fn session_auth(
    state: &str,
    claim_generation: i64,
    work_claim_generation: i64,
) -> SessionTokenAuth {
    let base = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(900);
    SessionTokenAuth {
        token_id: "stok_1".to_owned(),
        workspace_id: "ws_1".to_owned(),
        session_id: "sesn_1".to_owned(),
        work_id: "work_1".to_owned(),
        claim_generation,
        revoked_at: None,
        work_environment_id: "env_1".to_owned(),
        work_state: state.to_owned(),
        work_claim_generation,
        claimed_at: Some(base),
        acknowledged_at: None,
        latest_heartbeat_at: Some(base),
        heartbeat_ttl_seconds: 90,
        stopped_at: None,
    }
}

#[test]
fn heartbeat_ttl_clamps_to_server_policy_range() {
    assert_eq!(clamp_heartbeat_ttl(1), MIN_HEARTBEAT_TTL_SECONDS);
    assert_eq!(
        clamp_heartbeat_ttl(MIN_HEARTBEAT_TTL_SECONDS),
        MIN_HEARTBEAT_TTL_SECONDS
    );
    assert_eq!(clamp_heartbeat_ttl(90), 90);
    assert_eq!(
        clamp_heartbeat_ttl(MAX_HEARTBEAT_TTL_SECONDS),
        MAX_HEARTBEAT_TTL_SECONDS
    );
    assert_eq!(clamp_heartbeat_ttl(i32::MAX), MAX_HEARTBEAT_TTL_SECONDS);
}

#[test]
fn session_fence_state_predicate_allows_stopping_only_for_memory_writes() {
    for state in [WorkState::Starting.as_str(), WorkState::Active.as_str()] {
        assert!(session_fence_state_allowed(state, false), "{state}");
        assert!(session_fence_state_allowed(state, true), "{state}");
    }
    assert!(!session_fence_state_allowed(
        WorkState::Stopping.as_str(),
        false
    ));
    assert!(session_fence_state_allowed(
        WorkState::Stopping.as_str(),
        true
    ));
    for state in [WorkState::Queued.as_str(), WorkState::Stopped.as_str()] {
        assert!(!session_fence_state_allowed(state, false), "{state}");
        assert!(!session_fence_state_allowed(state, true), "{state}");
    }
}

#[test]
fn session_token_fencing_checks_generation_state_and_lease() {
    let now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(950);
    let stopping = session_auth(WorkState::Stopping.as_str(), 3, 3);
    assert!(!stopping.session_access_allowed(now));
    assert!(!stopping.session_ack_allowed(now));
    assert!(stopping.session_heartbeat_allowed(now));
    assert!(stopping.session_stop_allowed(now));
    assert!(stopping.session_memory_access_allowed(now));

    let queued = session_auth(WorkState::Queued.as_str(), 3, 3);
    assert!(!queued.session_access_allowed(now));
    assert!(queued.session_ack_allowed(now));
    assert!(session_auth(WorkState::Starting.as_str(), 3, 3).session_ack_allowed(now));
    assert!(session_auth(WorkState::Active.as_str(), 3, 3).session_ack_allowed(now));

    let stale = session_auth(WorkState::Active.as_str(), 2, 3);
    assert!(!stale.session_access_allowed(now));
    assert!(!stale.session_ack_allowed(now));
    assert!(!stale.session_memory_access_allowed(now));

    let mut expired = session_auth(WorkState::Active.as_str(), 3, 3);
    expired.latest_heartbeat_at =
        Some(now - time::Duration::seconds(i64::from(expired.heartbeat_ttl_seconds)));
    assert!(!expired.session_access_allowed(now));
    assert!(!expired.session_memory_access_allowed(now));

    let mut revoked = session_auth(WorkState::Active.as_str(), 3, 3);
    revoked.revoked_at = Some(now);
    assert!(!revoked.session_access_allowed(now));
    assert!(!revoked.session_ack_allowed(now));
    let expired_ack = session_auth(WorkState::Queued.as_str(), 3, 3);
    assert!(
        !expired_ack.session_ack_allowed(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(990))
    );
}

fn fence_work(state: &'static str) -> SessionFenceWork<'static> {
    let base = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(900);
    SessionFenceWork {
        state,
        claim_generation: 3,
        data_id: "sesn_1",
        latest_heartbeat_at: Some(base),
        acknowledged_at: None,
        claimed_at: Some(base),
        heartbeat_ttl_seconds: 90,
    }
}

#[test]
fn shared_fence_predicate_requires_claim_state_token_and_live_lease() {
    let base = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(900);
    let live = SessionFenceToken::Present { revoked_at: None };
    let work = fence_work(WorkState::Active.as_str());
    // Lease expiry is exclusive: a lease expiring exactly at `now` is dead.
    assert!(session_fence_live(
        &work,
        3,
        "sesn_1",
        live,
        false,
        base + time::Duration::seconds(89)
    ));
    assert!(!session_fence_live(
        &work,
        3,
        "sesn_1",
        live,
        false,
        base + time::Duration::seconds(90)
    ));
    assert!(!session_fence_live(&work, 2, "sesn_1", live, false, base));
    assert!(!session_fence_live(&work, 3, "sesn_2", live, false, base));
    assert!(!session_fence_live(
        &work,
        3,
        "sesn_1",
        SessionFenceToken::Missing,
        false,
        base
    ));
    assert!(!session_fence_live(
        &work,
        3,
        "sesn_1",
        SessionFenceToken::Present {
            revoked_at: Some(base)
        },
        false,
        base
    ));
    let stopping = fence_work(WorkState::Stopping.as_str());
    assert!(!session_fence_live(
        &stopping, 3, "sesn_1", live, false, base
    ));
    assert!(session_fence_live(&stopping, 3, "sesn_1", live, true, base));
    for state in [WorkState::Queued.as_str(), WorkState::Stopped.as_str()] {
        let dead = fence_work(state);
        assert!(
            !session_fence_live(&dead, 3, "sesn_1", live, true, base),
            "{state}"
        );
        assert!(!session_fence_live(&dead, 3, "sesn_1", live, false, base));
    }
}

#[test]
fn heartbeat_lease_uses_latest_timestamp_with_ack_and_claim_fallbacks() {
    let base = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1000);
    let expired = base - time::Duration::seconds(200);
    let now = base + time::Duration::seconds(60);
    assert!(!heartbeat_lease_live(None, None, None, 90, now));
    // Heartbeat takes precedence even when a later ack would still be live.
    assert!(!heartbeat_lease_live(
        Some(expired),
        Some(base),
        Some(base),
        90,
        now
    ));
    assert!(heartbeat_lease_live(
        Some(base),
        Some(expired),
        Some(expired),
        90,
        now
    ));
    // Ack is the fallback when no heartbeat was recorded.
    assert!(heartbeat_lease_live(
        None,
        Some(base),
        Some(expired),
        90,
        now
    ));
    // Claim is the final fallback; the expiry instant itself is dead.
    let claimed = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(500);
    assert!(heartbeat_lease_live(
        None,
        None,
        Some(claimed),
        90,
        claimed + time::Duration::seconds(89)
    ));
    assert!(!heartbeat_lease_live(
        None,
        None,
        Some(claimed),
        90,
        claimed + time::Duration::seconds(90)
    ));
}

#[test]
fn stopping_grace_predicate_stays_aligned_with_grace_constant() {
    let expected_interval = format!("interval '{STOPPING_GRACE_SECONDS} seconds'");
    assert!(
        STOPPING_ACTIVE_PREDICATE.contains(&expected_interval),
        "STOPPING_ACTIVE_PREDICATE must embed {expected_interval:?}, got {STOPPING_ACTIVE_PREDICATE}"
    );
    assert!(
        STOPPING_ACTIVE_PREDICATE.contains(&format!("state = '{}'", WorkState::Stopping.as_str())),
        "predicate must be scoped to stopping rows"
    );
    assert!(
        STOPPING_ACTIVE_PREDICATE.contains("stop_requested_at IS NULL"),
        "predicate must treat missing stop requests as active"
    );
    // A future grace-period change must update the constant, not the literal.
    assert_eq!(STOPPING_GRACE_SECONDS, 300);
}

#[test]
fn work_state_strings_match_schema_and_store_sql() {
    let migration = include_str!("../../../../migrations/0008_environment_work.sql");
    let mut schema_values: Vec<&str> = migration
        .split_once("CHECK (state IN (")
        .expect("environment_work state CHECK constraint present")
        .1
        .split_once("))")
        .expect("closed state CHECK constraint")
        .0
        .split(',')
        .map(|value| value.trim().trim_matches('\''))
        .collect();
    schema_values.sort_unstable();
    let mut domain_values: Vec<&str> = WorkState::ALL
        .into_iter()
        .map(|state| state.as_str())
        .collect();
    domain_values.sort_unstable();
    assert_eq!(domain_values, schema_values);
    for state in WorkState::ALL {
        assert_eq!(WorkState::parse(state.as_str()), Some(state));
    }
    assert_eq!(WorkState::parse("unknown"), None);
    for state in [WorkState::Starting, WorkState::Active] {
        assert!(
            HEARTBEAT_PREDICATE.contains(&format!("'{}'", state.as_str())),
            "heartbeat predicate must include {state:?}: {HEARTBEAT_PREDICATE}"
        );
    }
    for sql in [reaper::DISCOVERY_SQL, reaper::UPDATE_SQL] {
        assert!(
            sql.contains(&format!("'{}'", WorkState::Stopping.as_str())),
            "reaper query must scope to stopping rows: {sql}"
        );
    }
    assert!(
        reaper::UPDATE_SQL.contains(&format!("state = '{}'", WorkState::Stopped.as_str())),
        "reaper update must set stopped: {}",
        reaper::UPDATE_SQL
    );
}

#[test]
fn reaper_queries_exclude_archived_environments_and_use_sargable_cutoff() {
    let now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1_000);
    assert_eq!(
        reaper::reaper_cutoff(now),
        OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1_000 - STOPPING_GRACE_SECONDS)
    );
    for (name, sql) in [
        ("discovery", reaper::DISCOVERY_SQL),
        ("update", reaper::UPDATE_SQL),
    ] {
        assert!(
            sql.contains("e.archived_at IS NULL"),
            "{name} query must exclude archived environments: {sql}"
        );
        assert!(
            sql.contains("w.stop_requested_at <="),
            "{name} query must keep stop_requested_at sargable for environment_work_stopping_grace_idx: {sql}"
        );
        assert!(
            !sql.contains("stop_requested_at +"),
            "{name} query must not apply arithmetic to stop_requested_at: {sql}"
        );
    }
}
