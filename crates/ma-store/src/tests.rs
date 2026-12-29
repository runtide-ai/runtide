// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `ma-store` pool configuration, migrations, metadata, and DEK cache.

use std::time::Duration;

use sqlx::{Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::identity::validate_workspace_name;
use crate::pagination::push_created_at_bounds;
use crate::{
    DEFAULT_ACQUIRE_TIMEOUT_MS, DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
    DEFAULT_LOCK_CONNECTIONS, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_LIFETIME_MS,
    DEFAULT_STATEMENT_TIMEOUT_MS, DEFAULT_WORKSPACE_LIMITS_CACHE_TTL_SECONDS, DatabasePoolMode,
    MAX_CONNECTION_LIFETIME_MS, MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
    MAX_STATEMENT_TIMEOUT_MS, Store, StoreConfig, StoreError, applied_migrations_match,
    merge_metadata,
};

#[path = "dek/tests.rs"]
mod dek_tests;

#[path = "identity_global/tests.rs"]
mod identity_global_tests;

#[test]
fn workspace_name_length_counts_characters() {
    assert_eq!(
        validate_workspace_name("  acme  ").expect("trimmed name"),
        "acme"
    );
    assert!(validate_workspace_name(&"界".repeat(255)).is_ok());
    assert!(validate_workspace_name(&"界".repeat(256)).is_err());
    assert!(validate_workspace_name("   ").is_err());
}

#[test]
fn rejects_unparseable_database_url() {
    let error = Store::connect_lazy("not a database url").expect_err("must reject");
    assert!(matches!(error, StoreError::Config(_)), "{error:?}");
}

#[tokio::test]
async fn accepts_postgres_url_without_connecting() {
    let store =
        Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide").expect("lazy");
    assert!(std::ptr::eq(store.pool(), store.pool()));
    assert!(std::ptr::eq(store.lock_pool(), store.lock_pool()));
}

#[tokio::test]
async fn debug_redacts_database_url() {
    let store =
        Store::connect_lazy("postgres://user:super-secret@localhost/runtide").expect("lazy store");
    let debug = format!("{store:?}");
    assert!(!debug.contains("super-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    let config = StoreConfig::new("postgres://user:super-secret@localhost/runtide");
    let debug = format!("{config:?}");
    assert!(!debug.contains("super-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
}

#[tokio::test]
async fn store_config_defaults_and_custom_pools() {
    let defaults = StoreConfig::new("postgres://localhost/runtide");
    assert_eq!(defaults.max_connections, DEFAULT_MAX_CONNECTIONS);
    assert_eq!(defaults.lock_connections, DEFAULT_LOCK_CONNECTIONS);
    assert_eq!(
        defaults.acquire_timeout,
        Duration::from_millis(DEFAULT_ACQUIRE_TIMEOUT_MS)
    );
    assert_eq!(
        defaults.statement_timeout,
        Duration::from_millis(DEFAULT_STATEMENT_TIMEOUT_MS)
    );
    assert_eq!(
        defaults.idle_in_transaction_session_timeout,
        Duration::from_millis(DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS)
    );
    assert_eq!(
        defaults.max_lifetime,
        Duration::from_millis(DEFAULT_MAX_LIFETIME_MS)
    );

    let mut custom = StoreConfig::new("postgres://user:super-secret@localhost/runtide");
    custom.max_connections = 32;
    custom.lock_connections = 8;
    custom.acquire_timeout = Duration::from_millis(12_500);
    custom.statement_timeout = Duration::from_secs(7);
    custom.idle_in_transaction_session_timeout = Duration::from_secs(13);
    custom.max_lifetime = Duration::from_secs(900);
    assert_eq!(custom.max_connections, 32);
    assert_eq!(custom.lock_connections, 8);
    assert_eq!(custom.acquire_timeout, Duration::from_millis(12_500));
    assert_eq!(custom.statement_timeout, Duration::from_secs(7));
    assert_eq!(
        custom.idle_in_transaction_session_timeout,
        Duration::from_secs(13)
    );
    assert_eq!(custom.max_lifetime, Duration::from_secs(900));

    let debug = format!("{custom:?}");
    assert!(!debug.contains("super-secret"), "{debug}");
    assert!(debug.contains("max_connections: 32"), "{debug}");
    assert!(debug.contains("lock_connections: 8"), "{debug}");
    assert!(debug.contains("acquire_timeout: 12.5s"), "{debug}");
    assert!(debug.contains("statement_timeout: 7s"), "{debug}");
    assert!(
        debug.contains("idle_in_transaction_session_timeout: 13s"),
        "{debug}"
    );
    assert!(debug.contains("max_lifetime: 900s"), "{debug}");

    let store = Store::connect_lazy_with_config(custom).expect("lazy store");
    assert!(std::ptr::eq(store.pool(), store.pool()));
    assert!(std::ptr::eq(store.lock_pool(), store.lock_pool()));
    assert_eq!(
        store.pool().options().get_max_lifetime(),
        Some(Duration::from_secs(900))
    );
    assert_eq!(
        store.lock_pool().options().get_max_lifetime(),
        Some(Duration::from_secs(900))
    );
}

fn assert_timeout_rejected(field: &str, config: StoreConfig) {
    let error = Store::connect_lazy_with_config(config).expect_err("must reject timeout");
    match error {
        StoreError::Config(message) => {
            assert!(message.contains(field), "{field}: {message}");
        }
        other => panic!("unexpected error for {field}: {other:?}"),
    }
}

fn timeout_config() -> StoreConfig {
    StoreConfig::new("postgres://localhost/runtide")
}

#[tokio::test]
async fn store_config_rejects_zero_and_out_of_range_pool_timeouts() {
    let mut config = timeout_config();
    config.statement_timeout = Duration::ZERO;
    assert_timeout_rejected("statement_timeout", config);

    let mut config = timeout_config();
    config.statement_timeout = Duration::from_micros(500);
    assert_timeout_rejected("statement_timeout", config);

    let mut config = timeout_config();
    config.statement_timeout = Duration::from_millis(MAX_STATEMENT_TIMEOUT_MS + 1);
    assert_timeout_rejected("statement_timeout", config);

    let mut config = timeout_config();
    config.idle_in_transaction_session_timeout = Duration::ZERO;
    assert_timeout_rejected("idle_in_transaction_session_timeout", config);

    let mut config = timeout_config();
    config.idle_in_transaction_session_timeout =
        Duration::from_millis(MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS + 1);
    assert_timeout_rejected("idle_in_transaction_session_timeout", config);

    let mut config = timeout_config();
    config.max_lifetime = Duration::ZERO;
    assert_timeout_rejected("max_lifetime", config);

    let mut config = timeout_config();
    config.max_lifetime = Duration::from_millis(MAX_CONNECTION_LIFETIME_MS + 1);
    assert_timeout_rejected("max_lifetime", config);

    let mut boundary = StoreConfig::new("postgres://localhost/runtide");
    boundary.statement_timeout = Duration::from_millis(MAX_STATEMENT_TIMEOUT_MS);
    boundary.idle_in_transaction_session_timeout =
        Duration::from_millis(MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS);
    boundary.max_lifetime = Duration::from_millis(MAX_CONNECTION_LIFETIME_MS);
    Store::connect_lazy_with_config(boundary).expect("upper bounds are accepted");
}

#[tokio::test]
async fn connect_with_config_rejects_invalid_timeouts_before_connecting() {
    let mut config = StoreConfig::new("postgres://127.0.0.1:1/runtide");
    config.statement_timeout = Duration::ZERO;
    let error = Store::connect_with_config(config)
        .await
        .expect_err("invalid timeout must fail before connecting");
    assert!(matches!(error, StoreError::Config(_)), "{error:?}");
}

#[test]
fn store_config_workspace_limits_cache_ttl_defaults_and_overrides() {
    let defaults = StoreConfig::new("postgres://localhost/runtide");
    assert_eq!(
        defaults.workspace_limits_cache_ttl,
        Duration::from_secs(DEFAULT_WORKSPACE_LIMITS_CACHE_TTL_SECONDS)
    );

    let mut disabled = StoreConfig::new("postgres://localhost/runtide");
    disabled.workspace_limits_cache_ttl = Duration::ZERO;
    assert_eq!(disabled.workspace_limits_cache_ttl, Duration::ZERO);

    let mut custom = StoreConfig::new("postgres://localhost/runtide");
    custom.workspace_limits_cache_ttl = Duration::from_millis(2_500);
    assert_eq!(
        custom.workspace_limits_cache_ttl,
        Duration::from_millis(2_500)
    );
    assert!(
        format!("{custom:?}").contains("workspace_limits_cache_ttl: 2.5s"),
        "{custom:?}"
    );
}

#[test]
fn migration_match_requires_exact_set_order_and_checksums() {
    let expected = vec![(1, b"one".to_vec()), (2, b"two".to_vec())];
    let matching = vec![(1, b"one".to_vec(), true), (2, b"two".to_vec(), true)];
    assert!(applied_migrations_match(&expected, &matching));
    assert!(!applied_migrations_match(
        &expected,
        &[(1, b"one".to_vec(), true)]
    ));
    assert!(!applied_migrations_match(
        &expected,
        &[
            (1, b"one".to_vec(), true),
            (2, b"two".to_vec(), true),
            (3, b"three".to_vec(), true),
        ]
    ));
    assert!(!applied_migrations_match(
        &expected,
        &[(1, b"one".to_vec(), true), (2, b"two".to_vec(), false)]
    ));
    assert!(!applied_migrations_match(
        &expected,
        &[(1, b"one".to_vec(), true), (2, b"changed".to_vec(), true)]
    ));
    assert!(!applied_migrations_match(
        &expected,
        &[(2, b"two".to_vec(), true), (1, b"one".to_vec(), true)]
    ));
}

#[test]
fn memory_store_errors_have_clear_display_messages() {
    assert_eq!(
        StoreError::MemoryPathConflict.to_string(),
        "memory path conflict"
    );
    assert_eq!(
        StoreError::MemoryPreconditionFailed.to_string(),
        "memory precondition failed"
    );
}

#[test]
fn metadata_patch_upserts_and_deletes() {
    let current = serde_json::json!({"a": "1", "b": "2"});
    let patch = serde_json::json!({"b": null, "c": "3"});
    let patch = patch.as_object().expect("object");
    let merged = merge_metadata(&current, patch);
    assert_eq!(merged, serde_json::json!({"a": "1", "c": "3"}));
}

#[test]
fn metadata_patch_preserves_empty_strings() {
    let current = serde_json::json!({"a": "1", "b": "2"});
    let patch = serde_json::json!({"a": "", "b": null});
    let patch = patch.as_object().expect("object");
    let merged = merge_metadata(&current, patch);
    assert_eq!(merged, serde_json::json!({"a": ""}));
}

#[test]
fn database_pool_mode_parses_and_formats() {
    assert_eq!(
        DatabasePoolMode::parse("direct").expect("direct"),
        DatabasePoolMode::Direct
    );
    assert_eq!(
        DatabasePoolMode::parse("  direct  ").expect("trimmed direct"),
        DatabasePoolMode::Direct
    );
    assert_eq!(
        DatabasePoolMode::parse("transaction_pooler").expect("transaction_pooler"),
        DatabasePoolMode::TransactionPooler
    );
    assert!(matches!(
        DatabasePoolMode::parse("session_pooler"),
        Err(StoreError::Config(_))
    ));
    assert!(matches!(
        DatabasePoolMode::parse(""),
        Err(StoreError::Config(_))
    ));

    assert_eq!(DatabasePoolMode::Direct.as_str(), "direct");
    assert_eq!(
        DatabasePoolMode::TransactionPooler.as_str(),
        "transaction_pooler"
    );
    assert_eq!(DatabasePoolMode::default(), DatabasePoolMode::Direct);
}

#[tokio::test]
async fn connect_lazy_supports_transaction_pooler_and_validates_listen_url() {
    let mut config = StoreConfig::new("postgres://pgbouncer:6432/runtide");
    config.pool_mode = DatabasePoolMode::TransactionPooler;
    config.listen_database_url = Some("postgres://pg-direct:5432/runtide".to_owned());
    let store = Store::connect_lazy_with_config(config).expect("transaction pooler lazy store");
    assert_eq!(store.pool_mode(), DatabasePoolMode::TransactionPooler);

    let mut missing_listen = StoreConfig::new("postgres://pgbouncer:6432/runtide");
    missing_listen.pool_mode = DatabasePoolMode::TransactionPooler;
    let error = Store::connect_lazy_with_config(missing_listen)
        .expect_err("transaction_pooler without listen_database_url must fail");
    assert!(matches!(error, StoreError::Config(_)), "{error:?}");

    let mut blank_listen = StoreConfig::new("postgres://pgbouncer:6432/runtide");
    blank_listen.pool_mode = DatabasePoolMode::TransactionPooler;
    blank_listen.listen_database_url = Some("   ".to_owned());
    let error = Store::connect_lazy_with_config(blank_listen)
        .expect_err("blank listen_database_url must fail");
    assert!(matches!(error, StoreError::Config(_)), "{error:?}");
}

#[test]
fn store_config_debug_redacts_listen_url() {
    let mut config = StoreConfig::new("postgres://user:primary-secret@pgbouncer/runtide");
    config.listen_database_url = Some("postgres://listen:listen-secret@pg/runtide".to_owned());
    config.pool_mode = DatabasePoolMode::TransactionPooler;
    let debug = format!("{config:?}");
    assert!(!debug.contains("primary-secret"), "{debug}");
    assert!(!debug.contains("listen-secret"), "{debug}");
    assert!(debug.contains("TransactionPooler"), "{debug}");
}

#[test]
fn oauth_refresh_public_projection_and_projection_sync_cover_branches() {
    let full = serde_json::json!({
        "refresh_token": "secret",
        "token_endpoint": "https://example.test/token",
        "client_id": "client",
        "resource": "https://resource.test",
        "scope": "read write",
        "token_endpoint_auth": {
            "type": "client_secret_basic",
            "client_secret": "client-secret"
        }
    });
    let projected = crate::vaults::public_oauth_refresh(&full).expect("projection");
    assert_eq!(projected["token_endpoint"], "https://example.test/token");
    assert_eq!(projected["client_id"], "client");
    assert_eq!(projected["resource"], "https://resource.test");
    assert_eq!(projected["scope"], "read write");
    assert_eq!(
        projected["token_endpoint_auth"]["type"],
        "client_secret_basic"
    );
    assert!(!projected.to_string().contains("client-secret"));
    assert!(
        projected["token_endpoint_auth"]
            .get("client_secret")
            .is_none()
    );

    let minimal = serde_json::json!({
        "token_endpoint": "https://example.test/token",
        "client_id": "client",
        "resource": null,
        "scope": null,
        "token_endpoint_auth": {"type": "none"}
    });
    let projected = crate::vaults::public_oauth_refresh(&minimal).expect("minimal projection");
    assert!(projected.get("resource").is_none());
    assert!(projected.get("scope").is_none());

    assert!(crate::vaults::public_oauth_refresh(&serde_json::json!("not-an-object")).is_none());
    assert!(
        crate::vaults::public_oauth_refresh(&serde_json::json!({
            "client_id": "client",
            "token_endpoint_auth": {"type": "none"}
        }))
        .is_none()
    );
    assert!(
        crate::vaults::public_oauth_refresh(&serde_json::json!({
            "token_endpoint": "https://example.test/token",
            "token_endpoint_auth": {"type": "none"}
        }))
        .is_none()
    );
    assert!(
        crate::vaults::public_oauth_refresh(&serde_json::json!({
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"other": "none"}
        }))
        .is_none()
    );

    let mut public = serde_json::Map::new();
    let secret = serde_json::json!({"refresh": full});
    crate::vaults::sync_oauth_public_projection(
        &mut public,
        secret.as_object().expect("secret object"),
    );
    assert!(public.contains_key("refresh"));
    crate::vaults::sync_oauth_public_projection(&mut public, &serde_json::Map::new());
    assert!(!public.contains_key("refresh"));
}

#[test]
fn merged_oauth_secret_validation_covers_required_fields_and_types() {
    let valid = serde_json::json!({
        "expires_at": "2030-01-01T00:00:00Z",
        "refresh": {
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"type": "none"}
        }
    });
    assert!(
        crate::vaults::validate_merged_oauth_secret(valid.as_object().expect("valid map")).is_ok()
    );
    for kind in ["client_secret_basic", "client_secret_post"] {
        let value = serde_json::json!({
            "refresh": {
                "refresh_token": "token",
                "token_endpoint": "https://example.test/token",
                "client_id": "client",
                "token_endpoint_auth": {"type": kind, "client_secret": "secret"}
            }
        });
        assert!(
            crate::vaults::validate_merged_oauth_secret(value.as_object().expect("map")).is_ok()
        );
    }
    assert!(
        crate::vaults::validate_merged_oauth_secret(
            serde_json::json!({"expires_at": null})
                .as_object()
                .expect("map")
        )
        .is_ok()
    );
    assert!(
        crate::vaults::validate_merged_oauth_secret(
            serde_json::json!({"expires_at": "not-a-time"})
                .as_object()
                .expect("map")
        )
        .is_err()
    );
    assert!(
        crate::vaults::validate_merged_oauth_secret(
            serde_json::json!({"expires_at": 42})
                .as_object()
                .expect("map")
        )
        .is_err()
    );
    for field in ["refresh_token", "token_endpoint", "client_id"] {
        let mut refresh = serde_json::json!({
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"type": "none"}
        });
        refresh[field] = serde_json::json!("");
        assert!(
            crate::vaults::validate_merged_oauth_secret(
                serde_json::json!({"refresh": refresh})
                    .as_object()
                    .expect("map")
            )
            .is_err()
        );
    }
    for refresh in [
        serde_json::json!({
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client"
        }),
        serde_json::json!({
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"client_secret": "secret"}
        }),
        serde_json::json!({
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"type": "unsupported"}
        }),
        serde_json::json!({
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"type": "client_secret_basic"}
        }),
        serde_json::json!({
            "refresh_token": "token",
            "token_endpoint": "https://example.test/token",
            "client_id": "client",
            "token_endpoint_auth": {"type": "client_secret_post"}
        }),
    ] {
        assert!(
            crate::vaults::validate_merged_oauth_secret(
                serde_json::json!({"refresh": refresh})
                    .as_object()
                    .expect("map")
            )
            .is_err()
        );
    }
    assert!(
        crate::vaults::validate_merged_oauth_secret(
            serde_json::json!({"refresh": "not-an-object"})
                .as_object()
                .expect("map")
        )
        .is_err()
    );
    assert!(
        crate::vaults::validate_merged_oauth_secret(
            serde_json::json!({"refresh": null})
                .as_object()
                .expect("map")
        )
        .is_ok()
    );
}

#[test]
fn refresh_lease_helpers_cover_null_token_and_duration_edges() {
    assert!(!crate::vaults::update_supersedes_refresh_lease(
        &serde_json::json!("not-an-object")
    ));
    assert!(crate::vaults::update_supersedes_refresh_lease(
        &serde_json::json!({"refresh": null})
    ));
    assert!(crate::vaults::update_supersedes_refresh_lease(
        &serde_json::json!({"refresh": {"refresh_token": "token"}})
    ));
    assert!(!crate::vaults::update_supersedes_refresh_lease(
        &serde_json::json!({"refresh": {"client_id": "client"}})
    ));
    assert!(!crate::vaults::update_supersedes_refresh_lease(
        &serde_json::json!({"refresh": "not-an-object"})
    ));
    assert_eq!(crate::vaults::duration_millis(Duration::ZERO), 1);
    assert_eq!(
        crate::vaults::duration_millis(Duration::from_millis(25)),
        25
    );
}

#[test]
fn harness_batch_dedupes_attempts_and_tool_calls_like_sequential_upserts() {
    use crate::harness::commit_batch::{batch_attempts, batch_tool_calls};
    use crate::harness::{HarnessAttemptWrite, HarnessToolCallWrite};
    use serde_json::json;

    let attempt_row = |id: &str, state: &str, provider: &str, manifest: bool| HarnessAttemptWrite {
        id: id.to_owned(),
        start_event_id: format!("sevt_start_{id}"),
        provider_id: provider.to_owned(),
        wire_model: "-".to_owned(),
        request_manifest: json!({"first": manifest}),
        state: state.to_owned(),
        provider_state: json!({}),
        usage: json!({"input_tokens": if manifest { 1 } else { 2 }}),
        error: None,
    };
    let attempts = vec![
        attempt_row("dup", "started", "mock", true),
        attempt_row("other", "started", "mock", true),
        attempt_row("dup", "completed", "alt", false),
    ];
    let rows = batch_attempts(&attempts);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].first.provider_id, "mock");
    assert_eq!(rows[0].first.request_manifest, json!({"first": true}));
    assert_eq!(rows[0].last.provider_id, "alt");
    assert_eq!(rows[0].last.state, "completed");
    assert_eq!(rows[0].last.usage, json!({"input_tokens": 2}));
    assert!(rows[0].terminal);
    assert_eq!(rows[1].first.id, "other");
    assert!(!rows[1].terminal);

    let call_row = |id: &str,
                    family: &str,
                    name: &str,
                    state: &str,
                    work_id: Option<&str>,
                    claim_generation: Option<i64>| HarnessToolCallWrite {
        tool_use_id: id.to_owned(),
        family: family.to_owned(),
        name: name.to_owned(),
        state: state.to_owned(),
        work_id: work_id.map(str::to_owned),
        claim_generation,
        result_event_id: None,
        mcp_snapshot_sha256: Some("snap".to_owned()),
        child_thread_id: None,
    };
    let mut duplicate = call_row("t1", "mcp", "renamed", "dispatched", None, Some(7));
    duplicate.result_event_id = Some("evt_result".to_owned());
    duplicate.mcp_snapshot_sha256 = None;
    duplicate.child_thread_id = Some("thr_child".to_owned());
    let calls = vec![
        call_row(
            "t1",
            "builtin",
            "first_name",
            "pending_confirmation",
            Some("work_initial"),
            None,
        ),
        call_row(
            "t2",
            "builtin",
            "second_name",
            "dispatched",
            Some("work_second"),
            Some(1),
        ),
        duplicate,
    ];
    let rows = batch_tool_calls(&calls);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].first.family, "builtin");
    assert_eq!(rows[0].first.name, "first_name");
    assert_eq!(rows[0].last.state, "dispatched");
    assert_eq!(rows[0].work_id, Some("work_initial"));
    assert_eq!(rows[0].claim_generation, Some(7));
    assert_eq!(rows[0].result_event_id, Some("evt_result"));
    assert_eq!(rows[0].mcp_snapshot_sha256, Some("snap"));
    assert_eq!(rows[0].child_thread_id, Some("thr_child"));
    assert_eq!(rows[1].first.name, "second_name");
    assert_eq!(rows[1].work_id, Some("work_second"));
    assert_eq!(rows[1].claim_generation, Some(1));
}

#[test]
fn created_at_bounds_preserve_predicate_order_and_operators() {
    let base = OffsetDateTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let mut builder = QueryBuilder::<Postgres>::new("WHERE TRUE");
    push_created_at_bounds(
        &mut builder,
        "s.created_at",
        Some(base),
        Some(base + Duration::from_secs(1)),
        Some(base + Duration::from_secs(2)),
        Some(base + Duration::from_secs(3)),
    );
    assert_eq!(
        builder.sql(),
        "WHERE TRUE AND s.created_at >= $1 AND s.created_at > $2 \
         AND s.created_at <= $3 AND s.created_at < $4"
    );
}

#[test]
fn created_at_bounds_skip_absent_filters_without_reordering_binds() {
    let base = OffsetDateTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let mut builder = QueryBuilder::<Postgres>::new("WHERE TRUE");
    push_created_at_bounds(
        &mut builder,
        "m.created_at",
        Some(base),
        None,
        Some(base + Duration::from_secs(2)),
        None,
    );
    assert_eq!(
        builder.sql(),
        "WHERE TRUE AND m.created_at >= $1 AND m.created_at <= $2"
    );

    let mut builder = QueryBuilder::<Postgres>::new("WHERE TRUE");
    push_created_at_bounds(
        &mut builder,
        "d.created_at",
        None,
        Some(base),
        None,
        Some(base + Duration::from_secs(3)),
    );
    assert_eq!(
        builder.sql(),
        "WHERE TRUE AND d.created_at > $1 AND d.created_at < $2"
    );

    let mut builder = QueryBuilder::<Postgres>::new("WHERE TRUE");
    push_created_at_bounds(&mut builder, "created_at", None, None, None, None);
    assert_eq!(builder.sql(), "WHERE TRUE");
}

#[test]
fn pool_acquire_tracker_buckets_observations_and_counts_overflows() {
    let tracker = crate::pool_acquire::PoolAcquireTracker::default();
    tracker.observe(Duration::from_micros(750));
    tracker.observe(Duration::from_secs(10));
    let stats = tracker.snapshot();
    assert_eq!(stats.count, 2);
    assert_eq!(stats.total_micros, 10_000_750);
    assert_eq!(stats.buckets[1], 1);
    let other_total: u64 = stats
        .buckets
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 1)
        .map(|(_, count)| *count)
        .sum();
    assert_eq!(other_total, 0);
}

#[test]
fn request_hash_is_stable_and_query_order_independent() {
    let first =
        crate::idempotency::request_hash("POST", "/v1/agents", "b=2&a=1", b"{\"name\":\"x\"}");
    let second =
        crate::idempotency::request_hash("POST", "/v1/agents", "a=1&b=2", b"{\"name\":\"x\"}");
    assert_eq!(first, second);
    assert_eq!(first.len(), 32);
}

#[test]
fn request_hash_distinguishes_method_path_and_body() {
    let base = crate::idempotency::request_hash("POST", "/v1/agents", "", b"{}");
    assert_ne!(
        base,
        crate::idempotency::request_hash("PUT", "/v1/agents", "", b"{}")
    );
    assert_ne!(
        base,
        crate::idempotency::request_hash("POST", "/v1/environments", "", b"{}")
    );
    assert_ne!(
        base,
        crate::idempotency::request_hash("POST", "/v1/agents", "", b"{\"a\":1}")
    );
}
