// SPDX-License-Identifier: Apache-2.0

//! Real-Postgres coverage for the recorded-creator re-check and the ownership a
//! background dream execution writes: output stores inherit the dream's owner and
//! creator, and a failed re-check fails closed with zero usage plus structured
//! denial audit inside the fenced terminal transaction.

use ma_domain::authorization::{IsolationProfile, ResourceType};
use ma_store::attribution::ResourceAttribution;
use ma_store::audit::{AuditQuery, AuditRecord};
use ma_store::dream_execution::{
    DREAM_AUTHORIZATION_FAILED, DREAM_AUTHORIZATION_REVOKED_MESSAGE, DREAM_OUTPUT_MEMORY_PATH,
    DreamLease, DreamOutputIds,
};
use ma_store::dreams::NewDream;
use ma_store::{Store, StoreError};
use serde_json::{Value, json};
use time::OffsetDateTime;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

const CREATOR: &str = "prin_exec_creator";
const PEER: &str = "prin_exec_peer";
const ADMIN: &str = "prin_exec_admin";
const SERVICE: &str = "prin_exec_service";
const SYSTEM: &str = "prin_exec_system";

fn attribution(principal_id: &str) -> ResourceAttribution {
    ResourceAttribution {
        audit_actor: format!("test:{principal_id}"),
        principal_id: Some(principal_id.to_owned()),
        owned_by_principal: None,
        inherited: None,
    }
}

/// Seeds one Workspace with two human members, an administrator, a service and a
/// system principal.
async fn seed_workspace(store: &Store) -> Result<String, String> {
    let workspace = unique("ws_drm_exec");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(&workspace)
        .execute(store.pool())
        .await
        .map_err(|error| format!("workspace: {error}"))?;
    for user in ["user_exec_creator", "user_exec_peer", "user_exec_admin"] {
        sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, $1)")
            .bind(user)
            .execute(store.pool())
            .await
            .map_err(|error| format!("user: {error}"))?;
    }
    for (principal, kind, membership) in [
        (CREATOR, "user", Some(("user_exec_creator", "developer"))),
        (PEER, "user", Some(("user_exec_peer", "developer"))),
        (ADMIN, "user", Some(("user_exec_admin", "admin"))),
        (SERVICE, "service_account", None),
        (SYSTEM, "system", None),
    ] {
        let identity = (kind == "user").then_some(("https://issuer.example", principal));
        sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             VALUES ($1, 'org_default', $2, $3, $1, $4, $5)",
        )
        .bind(principal)
        .bind(&workspace)
        .bind(kind)
        .bind(identity.map(|(issuer, _)| issuer))
        .bind(identity.map(|(_, subject)| subject))
        .execute(store.pool())
        .await
        .map_err(|error| format!("principal {principal}: {error}"))?;
        let Some((user, role)) = membership else {
            continue;
        };
        sqlx::query(
            "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
             VALUES ($1, $2, $3)",
        )
        .bind(&workspace)
        .bind(user)
        .bind(principal)
        .execute(store.pool())
        .await
        .map_err(|error| format!("membership: {error}"))?;
        sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) VALUES ($1, $2, $3)",
        )
        .bind(principal)
        .bind(&workspace)
        .bind(role)
        .execute(store.pool())
        .await
        .map_err(|error| format!("role: {error}"))?;
    }
    Ok(workspace)
}

async fn insert_input_store(
    store: &Store,
    workspace_id: &str,
    owner: Option<&str>,
) -> Result<String, String> {
    let id = unique("memstore_exec");
    sqlx::query(
        "INSERT INTO memory_stores \
         (id, workspace_id, name, owner_subject_type, owner_subject_id, \
          created_by_principal_id) \
         VALUES ($1, $2, 'exec-input', $3, $4, $4)",
    )
    .bind(&id)
    .bind(workspace_id)
    .bind(owner.map(|_| "principal"))
    .bind(owner)
    .execute(store.pool())
    .await
    .map_err(|error| format!("memory store: {error}"))?;
    Ok(id)
}

async fn set_grant(
    store: &Store,
    workspace_id: &str,
    resource_id: &str,
    grantee_id: &str,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id) \
         VALUES ($1, $2, 'memory_store', $3, 'principal', $4, 'builtin:viewer', $5)",
    )
    .bind(unique("grant_exec"))
    .bind(workspace_id)
    .bind(resource_id)
    .bind(grantee_id)
    .bind(PEER)
    .execute(store.pool())
    .await
    .map_err(|error| format!("grant: {error}"))?;
    Ok(())
}

async fn revoke_grants(store: &Store, workspace_id: &str, resource_id: &str) -> Result<(), String> {
    sqlx::query(
        "UPDATE resource_grants SET revoked_at = now() \
         WHERE workspace_id = $1 AND resource_type = 'memory_store' AND resource_id = $2 \
           AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("revoke grants: {error}"))?;
    Ok(())
}

async fn set_principal_disabled(
    store: &Store,
    workspace_id: &str,
    principal_id: &str,
) -> Result<(), String> {
    sqlx::query("UPDATE principals SET disabled_at = now() WHERE workspace_id = $1 AND id = $2")
        .bind(workspace_id)
        .bind(principal_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("disable principal: {error}"))?;
    Ok(())
}

async fn remove_member(
    store: &Store,
    workspace_id: &str,
    principal_id: &str,
) -> Result<(), String> {
    sqlx::query(
        "UPDATE workspace_memberships SET removed_at = now() \
         WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .execute(store.pool())
    .await
    .map_err(|error| format!("remove member: {error}"))?;
    Ok(())
}

/// Runs the execution re-check and reports the denial cause with the denied input.
async fn recheck(
    store: &Store,
    workspace_id: &str,
    creator: Option<&str>,
    inputs: &[&str],
    profile: IsolationProfile,
) -> Result<Option<String>, String> {
    let references: Vec<(ResourceType, &str)> = inputs
        .iter()
        .map(|id| (ResourceType::MemoryStore, *id))
        .collect();
    let denial = store
        .recheck_dream_creator_access(workspace_id, creator, &references, profile)
        .await
        .map_err(|error| format!("recheck: {error}"))?;
    Ok(denial.map(|denial| {
        let denied = denial
            .denied_input
            .map(|(_, id)| format!(":{id}"))
            .unwrap_or_default();
        format!("{}{denied}", denial.cause.as_str())
    }))
}

async fn claim_one(store: &Store, workspace_id: &str) -> Result<DreamLease, String> {
    let leases = store
        .claim_dreams_for_workspace(
            workspace_id,
            "test-dream-executor",
            60,
            OffsetDateTime::now_utc(),
            8,
        )
        .await
        .map_err(|error| format!("claim: {error}"))?;
    leases
        .into_iter()
        .next()
        .ok_or_else(|| "expected a claimable dream".to_owned())
}

async fn create_pending_dream(
    store: &Store,
    workspace_id: &str,
    inputs: Value,
    actor: ResourceAttribution,
) -> Result<String, String> {
    let dream_id = unique("drm_exec");
    store
        .create_dream(
            &dream_id,
            workspace_id,
            &NewDream {
                inputs,
                model: json!("test-dream-model"),
                instructions: None,
            },
            actor,
        )
        .await
        .map_err(|error| format!("create dream: {error}"))?;
    Ok(dream_id)
}

async fn completed_dream(
    store: &Store,
    workspace_id: &str,
    inputs: Value,
    actor: ResourceAttribution,
    content: &str,
) -> Result<(String, String), String> {
    let dream_id = create_pending_dream(store, workspace_id, inputs, actor).await?;
    let lease = claim_one(store, workspace_id).await?;
    assert_eq!(lease.dream_id, dream_id);
    let output_store = unique("memstore_out");
    store
        .complete_dream(
            &lease,
            DreamOutputIds {
                memory_store_id: &output_store,
                memory_id: &unique("mem_exec"),
                memory_version_id: &unique("mver_exec"),
            },
            content,
            &json!({"input_tokens": 1, "output_tokens": 2}),
        )
        .await
        .map_err(|error| format!("complete: {error}"))?;
    Ok((dream_id, output_store))
}

async fn privacy_columns(
    store: &Store,
    table: &str,
    id: &str,
) -> Result<(Option<String>, Option<String>, Option<String>), String> {
    sqlx::query_as(&format!(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM {table} WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| format!("{table} attribution: {error}"))
}

async fn audit_rows(
    store: &Store,
    workspace_id: &str,
    dream_id: &str,
) -> Result<Vec<AuditRecord>, String> {
    store
        .list_audit_log(&AuditQuery {
            workspace_id: workspace_id.to_owned(),
            action: Some("dream.use".to_owned()),
            resource_type: None,
            resource_id: Some(dream_id.to_owned()),
            actor: None,
            outcome: None,
            from: None,
            to: None,
            before_id: None,
            limit: 50,
        })
        .await
        .map_err(|error| format!("audit: {error}"))
}

#[tokio::test]
async fn dream_creator_recheck_fails_closed_when_access_is_revoked() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_drm_recheck").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_workspace(&store).await?;
        let peer_store = insert_input_store(&store, &workspace, Some(PEER)).await?;
        let null_store = insert_input_store(&store, &workspace, None).await?;
        let scoped = IsolationProfile::OwnerScoped;

        // No access path to an owned input under an owner-scoped profile.
        let denied_input = format!("input_access_revoked:{peer_store}");
        assert_eq!(
            recheck(&store, &workspace, Some(CREATOR), &[&peer_store], scoped).await?,
            Some(denied_input.clone())
        );
        // A viewer grant is an access path until it is revoked.
        set_grant(&store, &workspace, &peer_store, CREATOR).await?;
        assert_eq!(
            recheck(&store, &workspace, Some(CREATOR), &[&peer_store], scoped).await?,
            None
        );
        revoke_grants(&store, &workspace, &peer_store).await?;
        assert_eq!(
            recheck(&store, &workspace, Some(CREATOR), &[&peer_store], scoped).await?,
            Some(denied_input.clone())
        );
        // Owner-null inputs stay visible to every creator, including the owner.
        assert_eq!(
            recheck(&store, &workspace, Some(CREATOR), &[&null_store], scoped).await?,
            None
        );
        // Every input is checked: an earlier owner-null input cannot mask a later
        // owned one.
        assert_eq!(
            recheck(
                &store,
                &workspace,
                Some(CREATOR),
                &[&null_store, &peer_store],
                scoped
            )
            .await?,
            Some(denied_input.clone())
        );
        // A missing input row is reported by input validation, not the re-check.
        assert_eq!(
            recheck(
                &store,
                &workspace,
                Some(CREATOR),
                &["memstore_gone"],
                scoped
            )
            .await?,
            None
        );
        // An administrator creator keeps the override the equivalent HTTP request
        // gets, and loses it in the strict profile without break-glass.
        assert_eq!(
            recheck(&store, &workspace, Some(ADMIN), &[&peer_store], scoped).await?,
            None
        );
        assert_eq!(
            recheck(
                &store,
                &workspace,
                Some(ADMIN),
                &[&peer_store],
                IsolationProfile::OwnerScopedStrict
            )
            .await?,
            Some(denied_input)
        );
        // The workspace-shared profile keeps its pre-privacy behavior.
        assert_eq!(
            recheck(
                &store,
                &workspace,
                Some(CREATOR),
                &[&peer_store],
                IsolationProfile::WorkspaceShared
            )
            .await?,
            None
        );
        // An active service principal resolves like a principal subject, including
        // grants on owned inputs, and a disabled human or service creator fails.
        assert_eq!(
            recheck(&store, &workspace, Some(SERVICE), &[&null_store], scoped).await?,
            None
        );
        assert_eq!(
            recheck(&store, &workspace, Some(SERVICE), &[&peer_store], scoped).await?,
            Some(format!("input_access_revoked:{peer_store}"))
        );
        set_grant(&store, &workspace, &peer_store, SERVICE).await?;
        assert_eq!(
            recheck(&store, &workspace, Some(SERVICE), &[&peer_store], scoped).await?,
            None
        );
        revoke_grants(&store, &workspace, &peer_store).await?;
        set_principal_disabled(&store, &workspace, PEER).await?;
        assert_eq!(
            recheck(&store, &workspace, Some(PEER), &[&null_store], scoped).await?,
            Some("creator_unavailable".to_owned())
        );
        // Membership removal, disabled principals, and unusable kinds fail closed.
        remove_member(&store, &workspace, CREATOR).await?;
        assert_eq!(
            recheck(&store, &workspace, Some(CREATOR), &[&null_store], scoped).await?,
            Some("membership_removed".to_owned())
        );
        set_principal_disabled(&store, &workspace, SERVICE).await?;
        assert_eq!(
            recheck(&store, &workspace, Some(SERVICE), &[&null_store], scoped).await?,
            Some("creator_unavailable".to_owned())
        );
        assert_eq!(
            recheck(&store, &workspace, Some(SYSTEM), &[&null_store], scoped).await?,
            Some("creator_unavailable".to_owned())
        );
        assert_eq!(
            recheck(
                &store,
                &workspace,
                Some("prin_exec_gone"),
                &[&null_store],
                scoped
            )
            .await?,
            Some("creator_unavailable".to_owned())
        );
        // A creator-null dream may only run over owner-null inputs.
        assert_eq!(
            recheck(&store, &workspace, None, &[&null_store], scoped).await?,
            None
        );
        assert_eq!(
            recheck(&store, &workspace, None, &[&peer_store], scoped).await?,
            Some(format!("owned_input_without_creator:{peer_store}"))
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("dream creator re-check");
}

#[tokio::test]
async fn dream_execution_writes_inherit_dream_ownership() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_drm_output").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_workspace(&store).await?;
        let peer_store = insert_input_store(&store, &workspace, Some(PEER)).await?;

        // A human-owned dream's output store belongs to that human, credited to the
        // creator, and never to the executor.
        let (_, output_store) = completed_dream(
            &store,
            &workspace,
            json!([{"type": "memory_store", "memory_store_id": peer_store}]),
            attribution(CREATOR),
            "# consolidated",
        )
        .await?;
        assert_eq!(
            privacy_columns(&store, "memory_stores", &output_store).await?,
            (
                Some("principal".to_owned()),
                Some(CREATOR.to_owned()),
                Some(CREATOR.to_owned())
            )
        );
        let memories: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM memories WHERE workspace_id = $1 AND memory_store_id = $2 \
             AND path = $3",
        )
        .bind(&workspace)
        .bind(&output_store)
        .bind(DREAM_OUTPUT_MEMORY_PATH)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("memories: {error}"))?;
        assert_eq!(memories, 1, "output memory stays in the output store");

        // A creator-null (background) dream keeps its output store owner-null.
        let (_, null_output_store) = completed_dream(
            &store,
            &workspace,
            json!([]),
            ResourceAttribution::background("test:background"),
            "# consolidated",
        )
        .await?;
        assert_eq!(
            privacy_columns(&store, "memory_stores", &null_output_store).await?,
            (None, None, None)
        );

        // The output store follows the Dream owner current at completion after a
        // transfer, while still crediting the original creator.
        let transferred_dream = create_pending_dream(
            &store,
            &workspace,
            json!([{"type": "memory_store", "memory_store_id": peer_store}]),
            attribution(CREATOR),
        )
        .await?;
        let lease = claim_one(&store, &workspace).await?;
        assert_eq!(lease.dream_id, transferred_dream);
        sqlx::query(
            "UPDATE dreams SET owner_subject_type = 'principal', owner_subject_id = $3 \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace)
        .bind(&transferred_dream)
        .bind(PEER)
        .execute(store.pool())
        .await
        .map_err(|error| format!("transfer dream: {error}"))?;
        let output_store = unique("memstore_transferred_out");
        store
            .complete_dream(
                &lease,
                DreamOutputIds {
                    memory_store_id: &output_store,
                    memory_id: &unique("mem_transferred_exec"),
                    memory_version_id: &unique("mver_transferred_exec"),
                },
                "# consolidated after transfer",
                &json!({"input_tokens": 1, "output_tokens": 1}),
            )
            .await
            .map_err(|error| format!("complete transferred dream: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "memory_stores", &output_store).await?,
            (
                Some("principal".to_owned()),
                Some(PEER.to_owned()),
                Some(CREATOR.to_owned())
            )
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("dream execution ownership");
}

#[tokio::test]
async fn revoked_creator_failure_is_fenced_and_audited() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_drm_denial").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = seed_workspace(&store).await?;
        let peer_store = insert_input_store(&store, &workspace, Some(PEER)).await?;
        let dream_id = create_pending_dream(
            &store,
            &workspace,
            json!([{"type": "memory_store", "memory_store_id": peer_store}]),
            attribution(CREATOR),
        )
        .await?;
        let lease = claim_one(&store, &workspace).await?;
        assert_eq!(lease.dream_id, dream_id);
        assert_eq!(lease.created_by_principal_id.as_deref(), Some(CREATOR));
        let denial = store
            .recheck_dream_creator_access(
                &workspace,
                Some(CREATOR),
                &[(ResourceType::MemoryStore, peer_store.as_str())],
                IsolationProfile::OwnerScoped,
            )
            .await
            .map_err(|error| format!("recheck: {error}"))?
            .ok_or_else(|| "expected an input denial".to_owned())?;

        // A stale claim generation cannot write the failure or its audit row.
        let mut stale = lease.clone();
        stale.generation += 1;
        let rejected = store
            .fail_dream_authorization_revoked(&stale, &denial)
            .await
            .err()
            .is_some_and(|error| matches!(error, StoreError::DreamLeaseLost));
        assert!(rejected, "a stale lease must be rejected as DreamLeaseLost");
        let (status, error) = dream_state(&store, &dream_id).await?;
        assert_eq!(status, "running", "stale failure must not change status");
        assert_eq!(error, None);
        assert!(
            audit_rows(&store, &workspace, &dream_id).await?.is_empty(),
            "a rejected failure must not write audit"
        );

        store
            .fail_dream_authorization_revoked(&lease, &denial)
            .await
            .map_err(|error| format!("fail: {error}"))?;
        let (status, error) = dream_state(&store, &dream_id).await?;
        assert_eq!(status, "failed");
        assert_eq!(
            error,
            Some(json!({
                "type": DREAM_AUTHORIZATION_FAILED,
                "message": DREAM_AUTHORIZATION_REVOKED_MESSAGE,
            }))
        );
        let (outputs, usage): (Value, Value) =
            sqlx::query_as("SELECT outputs, usage FROM dreams WHERE id = $1")
                .bind(&dream_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| format!("dream columns: {error}"))?;
        assert_eq!(outputs, json!([]), "no output may be recorded");
        assert_eq!(
            usage,
            json!({"input_tokens": 0, "output_tokens": 0, "cache_read_input_tokens": 0,
                   "cache_creation_input_tokens": 0}),
            "a denied execution records no usage"
        );
        let rows = audit_rows(&store, &workspace, &dream_id).await?;
        assert_eq!(rows.len(), 1, "exactly one denial audit row");
        let row = &rows[0];
        assert_eq!(row.actor, "system:dream_executor");
        assert_eq!(row.action, "dream.use");
        assert_eq!(row.resource_type.as_deref(), Some("dream"));
        assert_eq!(row.outcome, "deny");
        assert_eq!(row.reason.as_deref(), Some("authorization_revoked"));
        assert_eq!(row.execution_identity.as_deref(), Some("dream_executor"));
        assert_eq!(row.isolation_action.as_deref(), Some("access_denied"));
        assert_eq!(row.principal_id.as_deref(), Some(CREATOR));
        assert_eq!(row.user_id.as_deref(), Some("user_exec_creator"));
        assert_eq!(row.subject_type.as_deref(), Some("principal"));
        assert_eq!(row.subject_id.as_deref(), Some(CREATOR));
        assert_eq!(
            row.details,
            Some(json!({
                "cause": "input_access_revoked",
                "input_resource_type": "memory_store",
                "input_resource_id": peer_store,
            }))
        );
        assert!(row.request_id.is_some(), "audit rows carry a request id");
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("revoked creator failure");
}

async fn dream_state(store: &Store, dream_id: &str) -> Result<(String, Option<Value>), String> {
    sqlx::query_as("SELECT status, error FROM dreams WHERE id = $1")
        .bind(dream_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("dream row: {error}"))
}
