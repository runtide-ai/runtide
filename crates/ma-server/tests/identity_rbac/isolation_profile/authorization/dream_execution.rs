// SPDX-License-Identifier: Apache-2.0

//! Background dream execution re-checks the recorded creator after it claims a
//! lease: a creator who lost access fails closed with zero usage and an
//! `authorization_revoked` audit row before any input is read or the model is
//! called, and what the execution writes belongs to the Dream, not the executor.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    TextDeltaEvent, TextEndEvent, TextStartEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_runtime::isolation::IsolationGuard;
use ma_server::dream_executor::{DreamExecutor, DreamExecutorSettings, DreamExecutorSummary};
use ma_store::attribution::ResourceAttribution;
use ma_store::dream_execution::DreamOutputIds;
use ma_store::dreams::NewDream;
use serde_json::{Value, json};
use time::OffsetDateTime;
use tokio::sync::Notify;

use super::matrix::{expect_error, expect_ok};
use super::support::{
    Fixture, VIEWER, audit_rows, create_dream, create_memory_store, fixture, revoke_grants,
    set_grant,
};

/// Provider resolver that records every resolution attempt and refuses the call, so
/// a test fails if execution reaches the model.
#[derive(Default)]
struct ForbiddenResolver {
    resolutions: AtomicUsize,
}

impl ModelRouteResolver for ForbiddenResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        self.resolutions.fetch_add(1, Ordering::Relaxed);
        Err(ProviderFailure {
            message: "the model must not be called".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "api_error".to_owned(),
            context_overflow: false,
        })
    }
}

/// One-shot model route that returns a successful stream, optionally gated so a
/// test can revoke access while the model call is in flight.
struct SuccessRoute {
    gate: Option<Arc<Gate>>,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl ModelProviderRoute for SuccessRoute {
    fn provider_id(&self) -> &str {
        "anthropic"
    }

    fn route(&self) -> &str {
        "test://dream-success"
    }

    fn wire_model(&self) -> &str {
        "test-dream-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        Ok(ModelEventStream::new(tokio_stream::iter(success_events())))
    }
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

struct SuccessResolver {
    gate: Option<Arc<Gate>>,
    resolutions: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
}

impl ModelRouteResolver for SuccessResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        self.resolutions.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(SuccessRoute {
            gate: self.gate.clone(),
            calls: Arc::clone(&self.calls),
        }))
    }
}

fn success_events() -> Vec<Result<ModelStreamEvent, ProviderFailure>> {
    vec![
        Ok(ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: "# Consolidated output".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t1".to_owned(),
            text: None,
            native: None,
        })),
        Ok(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(FinishReason::Stop),
            usage: Some(ModelUsage {
                input_tokens: Some(12),
                output_tokens: Some(5),
                cache_read_input_tokens: Some(2),
                cache_write_input_tokens: Some(1),
            }),
            message: None,
            native: None,
        })),
    ]
}

fn success_executor(
    fixture: &Fixture,
    profile: IsolationProfile,
    gate: Option<Arc<Gate>>,
) -> (DreamExecutor, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let resolutions = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let resolver = Arc::new(SuccessResolver {
        gate,
        resolutions: Arc::clone(&resolutions),
        calls: Arc::clone(&calls),
    });
    let executor = DreamExecutor::new(
        fixture.context.store.clone(),
        resolver,
        "test-dream-executor",
        DreamExecutorSettings::new(30, Duration::from_secs(5), 1, 4),
        Arc::new(IsolationGuard::new(profile)),
    );
    (executor, resolutions, calls)
}

fn executor(
    fixture: &Fixture,
    profile: IsolationProfile,
) -> (DreamExecutor, Arc<ForbiddenResolver>) {
    let resolver = Arc::new(ForbiddenResolver::default());
    let executor = DreamExecutor::new(
        fixture.context.store.clone(),
        resolver.clone(),
        "test-dream-executor",
        DreamExecutorSettings::new(30, Duration::from_secs(5), 1, 4),
        Arc::new(IsolationGuard::new(profile)),
    );
    (executor, resolver)
}

async fn run_once(fixture: &Fixture, profile: IsolationProfile) -> (DreamExecutorSummary, usize) {
    let (executor, resolver) = executor(fixture, profile);
    let summary = executor
        .run_workspace_tick(&fixture.context.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("executor tick");
    (summary, resolver.resolutions.load(Ordering::Relaxed))
}

async fn dream_columns(fixture: &Fixture, dream_id: &str) -> (String, Option<Value>, Value, Value) {
    sqlx::query_as(
        "SELECT status, error, usage, outputs FROM dreams \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(dream_id)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("dream columns")
}

async fn store_count(fixture: &Fixture) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_stores WHERE workspace_id = $1")
        .bind(&fixture.context.workspace_id)
        .fetch_one(fixture.context.store.pool())
        .await
        .expect("memory store count")
}

async fn usage_ledger_count(fixture: &Fixture) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM usage_ledger WHERE workspace_id = $1")
        .bind(&fixture.context.workspace_id)
        .fetch_one(fixture.context.store.pool())
        .await
        .expect("usage ledger count")
}

async fn assert_denied(
    fixture: &Fixture,
    dream_id: &str,
    cause: &str,
    creator_principal_id: Option<&str>,
    denied_input: Option<(&str, &str)>,
) {
    let (status, error, usage, outputs) = dream_columns(fixture, dream_id).await;
    assert_eq!(status, "failed", "denied dream status");
    assert_eq!(outputs, json!([]), "denied dream writes no output");
    assert_eq!(
        error,
        Some(json!({
            "type": "dream_authorization_failed",
            "message": "dream creator no longer has access to its inputs",
        }))
    );
    assert_eq!(
        usage,
        json!({"input_tokens": 0, "output_tokens": 0, "cache_read_input_tokens": 0,
               "cache_creation_input_tokens": 0}),
        "denied dream records no usage"
    );
    let rows = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "dream.use",
        Some(dream_id),
    )
    .await;
    assert_eq!(rows.len(), 1, "one denial audit row");
    let row = &rows[0];
    assert_eq!(row.outcome, "deny");
    assert_eq!(row.reason.as_deref(), Some("authorization_revoked"));
    assert_eq!(row.execution_identity.as_deref(), Some("dream_executor"));
    assert_eq!(row.actor, "system:dream_executor");
    assert_eq!(row.principal_id.as_deref(), creator_principal_id);
    assert_eq!(row.subject_id.as_deref(), creator_principal_id);
    let details = row.details.clone().unwrap_or_else(|| json!({}));
    assert_eq!(details["cause"], cause, "audit cause");
    if let Some((resource_type, resource_id)) = denied_input {
        assert_eq!(details["input_resource_type"], resource_type);
        assert_eq!(details["input_resource_id"], resource_id);
    }
}

#[tokio::test]
async fn revoked_grant_fails_the_dream_before_its_inputs_are_read() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let workspace_id = fixture.context.workspace_id.clone();
    let store_id = create_memory_store(&fixture.router, &fixture.owner.key, "dream-source").await;
    set_grant(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &store_id,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let dream_id = create_dream(&fixture.router, &fixture.peer.key, &store_id).await;
    revoke_grants(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &store_id,
    )
    .await;

    let stores_before = store_count(&fixture).await;
    let (summary, resolutions) = run_once(&fixture, profile).await;
    assert_eq!(summary.claimed, 1);
    assert_eq!(summary.failed, 1, "revoked creator fails closed");
    assert_eq!(summary.completed, 0);
    assert_eq!(resolutions, 0, "a denied execution never resolves a model");
    assert_eq!(
        store_count(&fixture).await,
        stores_before,
        "no output store"
    );
    assert_eq!(usage_ledger_count(&fixture).await, 0, "no billed usage");

    assert_denied(
        &fixture,
        &dream_id,
        "input_access_revoked",
        Some(fixture.peer.principal_id.as_str()),
        Some(("memory_store", store_id.as_str())),
    )
    .await;
    // The failure is observable through the pinned Dream API shape.
    let body = expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/dreams/{dream_id}"),
        &fixture.peer.key,
        None,
    )
    .await;
    assert_eq!(body["status"], "failed");
    assert_eq!(body["error"]["type"], "dream_authorization_failed");
    assert_eq!(body["outputs"].as_array().expect("outputs").len(), 0);
}

#[tokio::test]
async fn removed_creator_membership_fails_the_dream() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let store_id = create_memory_store(&fixture.router, &fixture.peer.key, "own-source").await;
    let dream_id = create_dream(&fixture.router, &fixture.peer.key, &store_id).await;
    sqlx::query(
        "UPDATE workspace_memberships SET removed_at = now() \
         WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&fixture.peer.principal_id)
    .execute(fixture.context.store.pool())
    .await
    .expect("remove membership");

    let (summary, resolutions) = run_once(&fixture, profile).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(resolutions, 0);
    assert_denied(
        &fixture,
        &dream_id,
        "membership_removed",
        Some(fixture.peer.principal_id.as_str()),
        None,
    )
    .await;
}

#[tokio::test]
async fn disabled_human_creator_fails_the_dream() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let store_id = create_memory_store(&fixture.router, &fixture.owner.key, "disabled-owner").await;
    let dream_id = create_dream(&fixture.router, &fixture.owner.key, &store_id).await;
    sqlx::query("UPDATE principals SET disabled_at = now() WHERE workspace_id = $1 AND id = $2")
        .bind(&fixture.context.workspace_id)
        .bind(&fixture.owner.principal_id)
        .execute(fixture.context.store.pool())
        .await
        .expect("disable owner principal");

    let (summary, resolutions) = run_once(&fixture, profile).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(resolutions, 0);
    assert_eq!(usage_ledger_count(&fixture).await, 0);
    assert_denied(
        &fixture,
        &dream_id,
        "creator_unavailable",
        Some(fixture.owner.principal_id.as_str()),
        None,
    )
    .await;
}

#[tokio::test]
async fn revoked_grant_is_checked_before_input_validation() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let workspace_id = fixture.context.workspace_id.clone();
    let store_id =
        create_memory_store(&fixture.router, &fixture.owner.key, "archived-source").await;
    set_grant(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &store_id,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let dream_id = create_dream(&fixture.router, &fixture.peer.key, &store_id).await;
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/archive"),
        &fixture.owner.key,
        None,
    )
    .await;
    revoke_grants(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &store_id,
    )
    .await;

    let stores_before = store_count(&fixture).await;
    let (summary, resolutions) = run_once(&fixture, profile).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(resolutions, 0);
    assert_eq!(store_count(&fixture).await, stores_before);
    assert_eq!(usage_ledger_count(&fixture).await, 0);
    // Input validation would report `dream_input_archived`; the authorization
    // failure proves the re-check ran before inputs were validated or read.
    assert_denied(
        &fixture,
        &dream_id,
        "input_access_revoked",
        Some(fixture.peer.principal_id.as_str()),
        Some(("memory_store", store_id.as_str())),
    )
    .await;
}

#[tokio::test]
async fn disabled_service_creator_fails_the_dream() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let store_id = create_memory_store(&fixture.router, &fixture.service_key, "svc-source").await;
    let dream_id = create_dream(&fixture.router, &fixture.service_key, &store_id).await;
    let creator: Option<String> = sqlx::query_scalar(
        "SELECT created_by_principal_id FROM dreams \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&dream_id)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("dream creator");
    assert!(creator.is_some(), "a keyed dream records its creator");
    sqlx::query("UPDATE principals SET disabled_at = now() WHERE id = $1")
        .bind(creator.as_deref().expect("creator id"))
        .execute(fixture.context.store.pool())
        .await
        .expect("disable creator");

    let (summary, resolutions) = run_once(&fixture, profile).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(resolutions, 0);
    assert_denied(
        &fixture,
        &dream_id,
        "creator_unavailable",
        creator.as_deref(),
        None,
    )
    .await;
}

/// A Dream with no recorded creator may only run over inputs nobody owns.
#[tokio::test]
async fn creator_null_dream_fails_over_an_owned_input() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let store_id = create_memory_store(&fixture.router, &fixture.owner.key, "owned-source").await;
    let dream_id = format!("drm_historical_{}", uuid::Uuid::now_v7().simple());
    fixture
        .context
        .store
        .create_dream(
            &dream_id,
            &fixture.context.workspace_id,
            &NewDream {
                inputs: json!([{"type": "memory_store", "memory_store_id": store_id}]),
                model: json!("claude-sonnet-4-6"),
                instructions: None,
            },
            ResourceAttribution::background("test:historical"),
        )
        .await
        .expect("create historical dream");

    let (summary, resolutions) = run_once(&fixture, IsolationProfile::OwnerScoped).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(resolutions, 0);
    assert_denied(
        &fixture,
        &dream_id,
        "owned_input_without_creator",
        None,
        Some(("memory_store", store_id.as_str())),
    )
    .await;
}

/// An execution that passes the re-check writes its output store as the Dream's
/// owner, so the creator reads it and other members cannot.
#[tokio::test]
async fn dream_output_store_follows_the_dream_owner() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let store_id = create_memory_store(&fixture.router, &fixture.owner.key, "output-source").await;
    let dream_id = create_dream(&fixture.router, &fixture.owner.key, &store_id).await;
    let leases = fixture
        .context
        .store
        .claim_dreams_for_workspace(
            &fixture.context.workspace_id,
            "test-dream-executor",
            60,
            OffsetDateTime::now_utc(),
            8,
        )
        .await
        .expect("claim");
    let lease = leases.first().expect("one lease");
    let output_store = format!("memstore_output_{}", uuid::Uuid::now_v7().simple());
    fixture
        .context
        .store
        .complete_dream(
            lease,
            DreamOutputIds {
                memory_store_id: &output_store,
                memory_id: &format!("mem_{}", uuid::Uuid::now_v7().simple()),
                memory_version_id: &format!("mver_{}", uuid::Uuid::now_v7().simple()),
            },
            "# consolidated",
            &json!({
                "input_tokens": 3,
                "output_tokens": 4,
                "cache_read_input_tokens": 0,
                "cache_creation_input_tokens": 0,
            }),
        )
        .await
        .expect("complete");

    let body = expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/dreams/{dream_id}"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(body["status"], "completed");
    assert_eq!(body["outputs"][0]["memory_store_id"], output_store);
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{output_store}"),
        &fixture.owner.key,
        None,
    )
    .await;
    let memories = expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{output_store}/memories"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(memories["data"].as_array().expect("data").len(), 1);
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{output_store}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
}

/// A job that passed the re-check finishes even when the creator's grant is
/// revoked while model inference is in flight.
#[tokio::test]
async fn passed_recheck_completes_after_grant_revocation_in_flight() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let workspace_id = fixture.context.workspace_id.clone();
    let store_id =
        create_memory_store(&fixture.router, &fixture.owner.key, "inflight-source").await;
    set_grant(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &store_id,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let dream_id = create_dream(&fixture.router, &fixture.peer.key, &store_id).await;
    let gate = Arc::new(Gate::default());
    let (executor, resolutions, calls) = success_executor(&fixture, profile, Some(gate.clone()));
    let task_workspace = workspace_id.clone();
    let task = tokio::spawn(async move {
        executor
            .run_workspace_tick(&task_workspace, OffsetDateTime::now_utc())
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("model call entered");
    revoke_grants(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &store_id,
    )
    .await;
    gate.release.notify_one();
    let summary = task.await.expect("executor task").expect("executor tick");
    assert_eq!(summary.claimed, 1, "{summary:?}");
    assert_eq!(summary.completed, 1, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    assert_eq!(resolutions.load(Ordering::Relaxed), 1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let (status, error, usage, outputs) = dream_columns(&fixture, &dream_id).await;
    assert_eq!(status, "completed");
    assert_eq!(error, None);
    assert_eq!(outputs.as_array().expect("outputs").len(), 1);
    assert_eq!(usage["input_tokens"], 12);
    let output_store = outputs[0]["memory_store_id"]
        .as_str()
        .expect("output store id")
        .to_owned();
    let attribution: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM memory_stores WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&output_store)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("output store attribution");
    assert_eq!(
        attribution,
        (
            Some("principal".to_owned()),
            Some(fixture.peer.principal_id.clone()),
            Some(fixture.peer.principal_id.clone())
        )
    );
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{output_store}"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{output_store}"),
        &fixture.owner.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert_eq!(usage_ledger_count(&fixture).await, 1, "usage billed once");
}

/// A creator-null Dream still runs when every input is owner-null, and its
/// output store stays owner-null.
#[tokio::test]
async fn creator_null_dream_completes_over_owner_null_inputs() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let null_store =
        create_memory_store(&fixture.router, &fixture.service_key, "null-source").await;
    let dream_id = format!("drm_historical_{}", uuid::Uuid::now_v7().simple());
    fixture
        .context
        .store
        .create_dream(
            &dream_id,
            &fixture.context.workspace_id,
            &NewDream {
                inputs: json!([{"type": "memory_store", "memory_store_id": null_store}]),
                model: json!("claude-sonnet-4-6"),
                instructions: None,
            },
            ResourceAttribution::background("test:historical"),
        )
        .await
        .expect("create historical dream");
    let (executor, resolutions, _calls) = success_executor(&fixture, profile, None);
    let summary = executor
        .run_workspace_tick(&fixture.context.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("executor tick");
    assert_eq!(summary.claimed, 1, "{summary:?}");
    assert_eq!(summary.completed, 1, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    assert_eq!(resolutions.load(Ordering::Relaxed), 1);

    let (status, error, _usage, outputs) = dream_columns(&fixture, &dream_id).await;
    assert_eq!(status, "completed");
    assert_eq!(error, None);
    let output_store = outputs[0]["memory_store_id"]
        .as_str()
        .expect("output store id")
        .to_owned();
    let attribution: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM memory_stores WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&output_store)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("output store attribution");
    assert_eq!(attribution, (None, None, None));
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{output_store}"),
        &fixture.owner.key,
        None,
    )
    .await;
}
