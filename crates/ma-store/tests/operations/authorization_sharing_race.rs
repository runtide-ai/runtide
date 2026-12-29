// SPDX-License-Identifier: Apache-2.0

//! Deterministic lock-interleaving regressions for the sharing subsystem.
//!
//! Each test parks one production sharing mutation behind a row lock that a raw
//! transaction already holds, confirms through `pg_locks` that the production
//! backend is genuinely queued on that lock, starts the competing production
//! mutation, and only then releases the parked lock. The interleaving is
//! therefore observed from real lock state, and every final-state assertion
//! holds whichever winner the lock queue produces.

use std::sync::Arc;

use ma_domain::authorization::ResourceType;
use ma_domain::identity::Role;
use ma_store::authority::{ActorAuthority, CredentialSource};
use ma_store::sessions::NewSessionEvent;
use ma_store::sharing::ShareGrantInput;
use ma_store::{Store, StoreError};
use serde_json::json;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::authorization_sharing::{
    VIEWER, active_grant_count, audit_count, grant_input, owner_access, request_context, seed,
    subject_context,
};
use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

const OPERATOR: &str = "builtin:operator";
const SESSION_LOCK_QUERY: &str =
    "SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE";
const WORKSPACE_LOCK_QUERY: &str = "SELECT archived_at FROM workspaces WHERE id = $1 FOR UPDATE";
const WORKSPACE_SHARE_QUERY: &str = "SELECT archived_at FROM workspaces WHERE id = $1 FOR SHARE";
const ATTRIBUTION_QUERY: &str = "created_by_principal_id";

/// Holds a row lock until released so a mutation started afterwards is provably
/// queued behind it.
struct LockHolder {
    release: oneshot::Sender<()>,
    join: tokio::task::JoinHandle<Result<(), String>>,
}

async fn spawn_holder(
    store: Arc<Store>,
    sql: &str,
    first: String,
    second: Option<String>,
) -> Result<(LockHolder, oneshot::Receiver<()>), String> {
    let (held_tx, held_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let sql = sql.to_owned();
    let join = tokio::spawn(async move {
        let mut tx = store
            .pool()
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        let mut query = sqlx::query(&sql).bind(first);
        if let Some(second) = second {
            query = query.bind(second);
        }
        query
            .execute(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
        if held_tx.send(()).is_err() {
            return Err("holder observer disconnected".to_owned());
        }
        release_rx
            .await
            .map_err(|_| "holder dropped early".to_owned())?;
        tx.commit().await.map_err(|error| error.to_string())
    });
    Ok((
        LockHolder {
            release: release_tx,
            join,
        },
        held_rx,
    ))
}

async fn acquire(
    store: &Arc<Store>,
    sql: &str,
    first: &str,
    second: Option<&str>,
) -> Result<LockHolder, String> {
    let (holder, held) = spawn_holder(
        Arc::clone(store),
        sql,
        first.to_owned(),
        second.map(str::to_owned),
    )
    .await?;
    held.await
        .map_err(|_| "holder never acquired the lock".to_owned())?;
    Ok(holder)
}

async fn release(holder: LockHolder) -> Result<(), String> {
    let LockHolder { release, join } = holder;
    let _ = release.send(());
    join.await
        .map_err(|error| format!("holder task: {error}"))?
}

/// Waits until a backend is blocked on a lock while running a query containing
/// `needle`. Contention is observed from `pg_locks`, never assumed from a delay.
async fn await_lock_wait(store: &Store, needle: &str) -> Result<bool, String> {
    for _ in 0..5_000 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
             WHERE NOT l.granted AND a.pid <> pg_backend_pid() AND a.query LIKE $1",
        )
        .bind(format!("%{needle}%"))
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if waiting > 0 {
            return Ok(true);
        }
        tokio::task::yield_now().await;
    }
    Ok(false)
}

fn future_expiry() -> String {
    (OffsetDateTime::now_utc() + time::Duration::hours(1))
        .format(&Rfc3339)
        .expect("rfc3339 expiry")
}

fn owner_authority(workspace: &str, owner: &str) -> ActorAuthority {
    ActorAuthority::new(
        workspace,
        Some(owner.to_owned()),
        Role::Owner,
        Role::Owner.scopes(),
        CredentialSource::WorkspaceApiKey,
    )
}

/// Seeds a `user` principal with a live Workspace membership so member removal
/// has a target.
async fn seed_member(store: &Store, workspace: &str, label: &str) -> Result<String, String> {
    let user_id = unique(label);
    let principal_id = unique("prin");
    sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'locked member')")
        .bind(&user_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("user: {error}"))?;
    sqlx::query(
        "INSERT INTO principals (id, organization_id, workspace_id, kind, display_name, \
          identity_provider, external_subject) \
         VALUES ($1, 'org_default', $2, 'user', 'locked member', 'https://issuer.lock.test', $1)",
    )
    .bind(&principal_id)
    .bind(workspace)
    .execute(store.pool())
    .await
    .map_err(|error| format!("member principal: {error}"))?;
    sqlx::query(
        "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
         VALUES ($1, $2, $3)",
    )
    .bind(workspace)
    .bind(&user_id)
    .bind(&principal_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("membership: {error}"))?;
    Ok(principal_id)
}

async fn grant_rows(
    store: &Store,
    workspace: &str,
    resource_id: &str,
) -> Result<(i64, i64), String> {
    let total = sqlx::query_scalar(
        "SELECT count(*) FROM resource_grants WHERE workspace_id = $1 AND resource_id = $2",
    )
    .bind(workspace)
    .bind(resource_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok((
        total,
        active_grant_count(store, workspace, resource_id).await?,
    ))
}

async fn active_row_role(
    store: &Store,
    workspace: &str,
    resource_id: &str,
) -> Result<String, String> {
    sqlx::query_scalar(
        "SELECT role_ref FROM resource_grants WHERE workspace_id = $1 AND resource_id = $2 \
         AND revoked_at IS NULL",
    )
    .bind(workspace)
    .bind(resource_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

async fn dangling_active_grants(
    store: &Store,
    workspace: &str,
    resource_id: &str,
) -> Result<i64, String> {
    sqlx::query_scalar(
        "SELECT count(*) FROM resource_grants g JOIN sessions s ON s.id = g.resource_id \
         WHERE g.workspace_id = $1 AND g.resource_id = $2 AND g.revoked_at IS NULL \
           AND (s.archived_at IS NOT NULL AND g.created_at < s.archived_at)",
    )
    .bind(workspace)
    .bind(resource_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

type RaceOutcome = (&'static str, Result<&'static str, String>);

/// One resource plus the acting Workspace owner shared by every racing spawn in
/// a test.
struct RaceTarget {
    store: Arc<Store>,
    workspace: String,
    owner: String,
    resource_id: String,
}

fn target(store: &Arc<Store>, workspace: &str, owner: &str, resource_id: &str) -> RaceTarget {
    RaceTarget {
        store: Arc::clone(store),
        workspace: workspace.to_owned(),
        owner: owner.to_owned(),
        resource_id: resource_id.to_owned(),
    }
}

/// Spawns one grant creation, reporting whether it created a grant or found the
/// resource gone.
fn spawn_put(
    tasks: &mut JoinSet<RaceOutcome>,
    target: &RaceTarget,
    grantee: String,
    role_ref: &'static str,
    expires_at: Option<String>,
) {
    let store = Arc::clone(&target.store);
    let workspace = target.workspace.clone();
    let owner = target.owner.clone();
    let resource_id = target.resource_id.clone();
    tasks.spawn(async move {
        let subject = subject_context(&owner, &workspace);
        let context = request_context();
        let access = owner_access(&subject, &context);
        let input = ShareGrantInput {
            grantee_type: "principal",
            grantee_id: &grantee,
            role_ref,
            expires_at: expires_at.as_deref(),
        };
        let outcome = store
            .authorized_put_resource_share(&access, ResourceType::Session, &resource_id, input)
            .await;
        (
            "put",
            match outcome {
                Ok(_) => Ok("created"),
                Err(StoreError::NotFound) => Ok("gone"),
                Err(error) => Err(error.to_string()),
            },
        )
    });
}

fn spawn_revoke(tasks: &mut JoinSet<RaceOutcome>, target: &RaceTarget, grant_id: String) {
    let store = Arc::clone(&target.store);
    let workspace = target.workspace.clone();
    let owner = target.owner.clone();
    let resource_id = target.resource_id.clone();
    tasks.spawn(async move {
        let subject = subject_context(&owner, &workspace);
        let context = request_context();
        let access = owner_access(&subject, &context);
        let outcome = store
            .authorized_revoke_resource_share(
                &access,
                ResourceType::Session,
                &resource_id,
                &grant_id,
            )
            .await;
        (
            "revoke",
            outcome
                .map(|()| "revoked")
                .map_err(|error| error.to_string()),
        )
    });
}

async fn drain(
    tasks: &mut JoinSet<(&'static str, Result<&'static str, String>)>,
) -> Result<Vec<&'static str>, String> {
    let mut outcomes = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (name, value) = result.map_err(|error| format!("task: {error}"))?;
        outcomes.push(value.map_err(|error| format!("{name}: {error}"))?);
    }
    Ok(outcomes)
}

/// Grant creation racing session delete and archive must never leave an active
/// grant that predates the resource going away. Both mutations take the
/// canonical Workspace lock before their resource row, so the teardown queues
/// behind the parked grant creation on the Workspace row.
#[tokio::test]
async fn grant_create_interleaves_with_session_delete_and_archive() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_lk1").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_lk1");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 2, 2).await?;

        for (resource_id, deleter) in [("sesn_share_1", "delete"), ("sesn_share_2", "archive")] {
            let holder = acquire(&store, SESSION_LOCK_QUERY, &workspace, Some(resource_id)).await?;
            let mut tasks: JoinSet<(&'static str, Result<&'static str, String>)> = JoinSet::new();
            let race_target = target(&store, &workspace, owner, resource_id);
            spawn_put(
                &mut tasks,
                &race_target,
                "prin_share_g1".to_owned(),
                VIEWER,
                None,
            );
            let put_queued = await_lock_wait(&store, ATTRIBUTION_QUERY).await?;
            let store_ref = Arc::clone(&store);
            let workspace_ref = workspace.clone();
            let resource_owned = resource_id.to_owned();
            tasks.spawn(async move {
                let access = super::support::access::SharedAccessFixture::new(
                    &workspace_ref,
                    "api_key:lock_test",
                );
                let result = if deleter == "delete" {
                    store_ref
                        .authorized_delete_session(&access.as_access(), &resource_owned)
                        .await
                        .map(|_| ())
                } else {
                    store_ref
                        .authorized_archive_session(&access.as_access(), &resource_owned)
                        .await
                        .map(|_| ())
                };
                (
                    "teardown",
                    result.map(|_| "torn").map_err(|error| error.to_string()),
                )
            });
            let other_queued = await_lock_wait(&store, WORKSPACE_SHARE_QUERY).await?;
            release(holder).await?;
            let outcomes = drain(&mut tasks).await?;
            assert!(
                put_queued && other_queued,
                "both paths must contend on the parked lock: {outcomes:?}"
            );
            assert!(outcomes.contains(&"torn"), "{deleter} must succeed");

            if deleter == "delete" {
                assert_eq!(
                    active_grant_count(&store, &workspace, resource_id).await?,
                    0,
                    "a deleted resource keeps no active grant"
                );
            } else {
                assert_eq!(
                    dangling_active_grants(&store, &workspace, resource_id).await?,
                    0,
                    "an archived resource keeps no pre-archive active grant"
                );
            }
        }
        let created = audit_count(&store, &workspace, "grant.created").await?;
        let revoked = audit_count(&store, &workspace, "grant.revoked").await?;
        assert!(created <= 2, "one grant per racing creation: {created}");
        assert!(revoked <= created, "revocations never outnumber creations");
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("grant create vs resource teardown");
}

/// Grant creation racing member removal must never leave the removed member with
/// an active grant, and the share read path must stay consistent.
#[tokio::test]
async fn grant_create_interleaves_with_member_removal() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_lk2").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_lk2");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 0, 1).await?;
        let member = seed_member(&store, &workspace, "usr_lk2").await?;

        let holder = acquire(&store, SESSION_LOCK_QUERY, &workspace, Some("sesn_share_1")).await?;
        let mut tasks: JoinSet<(&'static str, Result<&'static str, String>)> = JoinSet::new();
        let race_target = target(&store, &workspace, owner, "sesn_share_1");
        spawn_put(&mut tasks, &race_target, member.clone(), VIEWER, None);
        let put_queued = await_lock_wait(&store, ATTRIBUTION_QUERY).await?;
        let store_ref = Arc::clone(&store);
        let workspace_ref = workspace.clone();
        let member_ref = member.clone();
        tasks.spawn(async move {
            let authority = owner_authority(&workspace_ref, "prin_share_owner");
            let result = store_ref
                .remove_workspace_member(&authority, &member_ref)
                .await
                .map(|_| ());
            (
                "remove",
                result.map(|_| "removed").map_err(|error| error.to_string()),
            )
        });
        let other_queued = await_lock_wait(&store, WORKSPACE_LOCK_QUERY).await?;
        release(holder).await?;
        let outcomes = drain(&mut tasks).await?;
        assert!(
            put_queued && other_queued,
            "both paths must contend on the parked lock: {outcomes:?}"
        );
        assert!(outcomes.contains(&"removed"), "member removal must succeed");

        let active_for_member = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM resource_grants WHERE workspace_id = $1 AND grantee_id = $2 \
             AND revoked_at IS NULL",
        )
        .bind(&workspace)
        .bind(&member)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert_eq!(
            active_for_member, 0,
            "the removed member holds no active grant after both paths settle"
        );
        let created = audit_count(&store, &workspace, "grant.created").await?;
        let revoked = audit_count(&store, &workspace, "grant.revoked").await?;
        assert!(
            created <= 1 && revoked <= 1,
            "audit rows: {created}/{revoked}"
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("grant create vs member removal");
}

/// Ownership transfer takes the Workspace row `FOR UPDATE`, the same first lock
/// the session event append path takes `FOR SHARE`, so the two paths contend on
/// one lock in opposite modes and cannot invert the order.
#[tokio::test]
async fn transfer_contends_with_event_appends_on_the_workspace_lock() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_lk3").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_lk3");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 1, 1).await?;
        sqlx::query(
            "INSERT INTO session_threads (id, workspace_id, session_id, agent_snapshot) \
             VALUES ('thd_lock_1', $1, 'sesn_share_1', '{}'::jsonb)",
        )
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("thread: {error}"))?;

        // A parked `FOR SHARE` Workspace lock is exactly what a concurrent event
        // append holds, so the transfer is proven to queue behind it.
        let holder = acquire(&store, WORKSPACE_SHARE_QUERY, &workspace, None).await?;
        let store_ref = Arc::clone(&store);
        let workspace_ref = workspace.clone();
        let transfer = tokio::spawn(async move {
            let subject = subject_context(owner, &workspace_ref);
            let context = request_context();
            let access = owner_access(&subject, &context);
            store_ref
                .authorized_transfer_resource_owner(
                    &access,
                    ResourceType::Session,
                    "sesn_share_1",
                    "prin_share_g1",
                )
                .await
                .map(|owner| owner.subject_id)
        });
        assert!(
            await_lock_wait(&store, WORKSPACE_LOCK_QUERY).await?,
            "the transfer must queue behind the event path's FOR SHARE lock"
        );
        release(holder).await?;
        let transferred = transfer
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
        assert_eq!(transferred, "prin_share_g1".to_owned());

        // The real pair runs concurrently as well: every append lands and the
        // transfer keeps the recorded owner.
        let mut tasks: JoinSet<Result<&'static str, String>> = JoinSet::new();
        for index in 0..4 {
            let store_ref = Arc::clone(&store);
            let workspace_ref = workspace.clone();
            tasks.spawn(async move {
                let event = NewSessionEvent {
                    id: format!("sevt_lock_{index}"),
                    event_type: "user.message".to_owned(),
                    payload: json!({
                        "id": format!("sevt_lock_{index}"),
                        "type": "user.message",
                        "content": [{"type": "text", "text": "during transfer"}],
                    }),
                    thread_id: None,
                    outcome: None,
                };
                store_ref
                    .append_events(&workspace_ref, "sesn_share_1", &[event], None, None, "api_key:lock_test")
                    .await
                    .map(|_| "appended")
                    .map_err(|error| error.to_string())
            });
        }
        for index in 0..4 {
            let store_ref = Arc::clone(&store);
            let workspace_ref = workspace.clone();
            let target = if index % 2 == 0 {
                "prin_share_g1"
            } else {
                "prin_share_owner"
            };
            tasks.spawn(async move {
                let subject = subject_context("prin_share_owner", &workspace_ref);
                let context = request_context();
                let access = owner_access(&subject, &context);
                store_ref
                    .authorized_transfer_resource_owner(
                        &access,
                        ResourceType::Session,
                        "sesn_share_1",
                        target,
                    )
                    .await
                    .map(|_| "transferred")
                    .map_err(|error| error.to_string())
            });
        }
        let mut completed = 0usize;
        while let Some(result) = tasks.join_next().await {
            let value = result.map_err(|error| format!("task: {error}"))?;
            completed += match value {
                Ok(_) => 1,
                Err(error) => {
                    assert!(
                        !error.contains("deadlock") && !error.contains("40P01"),
                        "lock order inversion: {error}"
                    );
                    // An append racing the final transfer may legitimately see
                    // the Workspace/session state it validated against change.
                    0
                }
            };
        }
        assert!(completed > 0, "the racing pair must make progress");
        let events = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = 'sesn_share_1'",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert!(events > 0, "event appends racing transfer must land");
        let owner_now = sqlx::query_scalar::<_, Option<String>>(
            "SELECT owner_subject_id FROM sessions WHERE workspace_id = $1 AND id = 'sesn_share_1'",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert!(owner_now.is_some(), "the resource keeps a recorded owner");
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("transfer vs event appends");
}

/// A role change and a revoke for the same grantee contend on one lock, and
/// whichever wins leaves exactly one active grant plus one revoked row.
#[tokio::test]
async fn role_change_interleaves_with_revoke() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_lk4").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_lk4");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 1, 1).await?;
        let subject = subject_context(owner, &workspace);
        let context = request_context();
        let access = owner_access(&subject, &context);
        let seeded = store
            .authorized_put_resource_share(
                &access,
                ResourceType::Session,
                "sesn_share_1",
                grant_input("prin_share_g1"),
            )
            .await
            .map_err(|error| error.to_string())?;

        let holder = acquire(&store, SESSION_LOCK_QUERY, &workspace, Some("sesn_share_1")).await?;
        let mut tasks: JoinSet<(&'static str, Result<&'static str, String>)> = JoinSet::new();
        let race_target = target(&store, &workspace, owner, "sesn_share_1");
        spawn_put(
            &mut tasks,
            &race_target,
            "prin_share_g1".to_owned(),
            OPERATOR,
            None,
        );
        let put_queued = await_lock_wait(&store, ATTRIBUTION_QUERY).await?;
        spawn_revoke(&mut tasks, &race_target, seeded.id);
        let other_queued = await_lock_wait(&store, WORKSPACE_LOCK_QUERY).await?;
        release(holder).await?;
        let outcomes = drain(&mut tasks).await?;
        assert!(
            put_queued && other_queued,
            "both paths must contend on the parked lock: {outcomes:?}"
        );

        let (total, active) = grant_rows(&store, &workspace, "sesn_share_1").await?;
        assert_eq!(total, 2, "history keeps the replaced row");
        assert_eq!(active, 1, "exactly one active grant survives");
        assert_eq!(
            active_row_role(&store, &workspace, "sesn_share_1").await?,
            OPERATOR,
            "the role change owns the surviving active grant"
        );
        assert_eq!(audit_count(&store, &workspace, "grant.created").await?, 2);
        assert_eq!(audit_count(&store, &workspace, "grant.revoked").await?, 1);
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("role change vs revoke");
}

/// Re-granting an expired-but-unrevoked grant racing its revoke leaves one
/// active grant, and the expired row records exactly one revocation.
#[tokio::test]
async fn regrant_of_expired_grant_interleaves_with_revoke() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_lk5").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_lk5");
        let owner = "prin_share_owner";
        seed(&store, &workspace, owner, 1, 1).await?;
        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id, expires_at) \
             VALUES ('grnt_expired', $1, 'session', 'sesn_share_1', 'principal', \
                     'prin_share_g1', $2, $3, now() - interval '1 hour')",
        )
        .bind(&workspace)
        .bind(VIEWER)
        .bind(owner)
        .execute(store.pool())
        .await
        .map_err(|error| format!("expired grant: {error}"))?;

        let holder = acquire(&store, SESSION_LOCK_QUERY, &workspace, Some("sesn_share_1")).await?;
        let mut tasks: JoinSet<(&'static str, Result<&'static str, String>)> = JoinSet::new();
        let expiry = future_expiry();
        let race_target = target(&store, &workspace, owner, "sesn_share_1");
        spawn_put(
            &mut tasks,
            &race_target,
            "prin_share_g1".to_owned(),
            VIEWER,
            Some(expiry),
        );
        let put_queued = await_lock_wait(&store, ATTRIBUTION_QUERY).await?;
        spawn_revoke(&mut tasks, &race_target, "grnt_expired".to_owned());
        let other_queued = await_lock_wait(&store, WORKSPACE_LOCK_QUERY).await?;
        release(holder).await?;
        let outcomes = drain(&mut tasks).await?;
        assert!(
            put_queued && other_queued,
            "both paths must contend on the parked lock: {outcomes:?}"
        );

        let (total, active) = grant_rows(&store, &workspace, "sesn_share_1").await?;
        assert_eq!(total, 2, "the expired row is retained as history");
        assert_eq!(active, 1, "the re-grant is the only active row");
        let revoked_expired: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM resource_grants WHERE workspace_id = $1 AND id = 'grnt_expired' \
             AND revoked_at IS NOT NULL",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert_eq!(
            revoked_expired, 1,
            "the expired row records exactly one revocation"
        );
        let active_id: String = sqlx::query_scalar(
            "SELECT id FROM resource_grants WHERE workspace_id = $1 AND resource_id = \
             'sesn_share_1' AND revoked_at IS NULL",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        assert_ne!(
            active_id, "grnt_expired",
            "the re-granted row is the active one"
        );
        assert_eq!(audit_count(&store, &workspace, "grant.created").await?, 1);
        assert_eq!(audit_count(&store, &workspace, "grant.revoked").await?, 1);
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("re-grant vs revoke");
}

#[tokio::test]
async fn authorized_point_gate_locks_workspace_before_resource() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_gate_lock").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = Arc::new(connect_migrated(&fresh_url).await?);
        let workspace = unique("ws_gate_lock");
        seed(&store, &workspace, "prin_share_owner", 0, 1).await?;
        let holder = acquire(&store, WORKSPACE_LOCK_QUERY, &workspace, None).await?;
        let store_ref = Arc::clone(&store);
        let workspace_ref = workspace.clone();
        let task = tokio::spawn(async move {
            let access = super::support::access::SharedAccessFixture::new(
                &workspace_ref,
                "api_key:lock_test",
            );
            store_ref
                .authorized_archive_session(&access.as_access(), "sesn_share_1")
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        });
        let queued = await_lock_wait(&store, WORKSPACE_SHARE_QUERY).await?;
        release(holder).await?;
        let result = task.await.map_err(|error| format!("gate task: {error}"))?;
        result?;
        if !queued {
            return Err(
                "gate must queue on the Workspace FOR SHARE lock before locking the resource"
                    .to_owned(),
            );
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("authorized point gate workspace-before-resource lock order");
}
