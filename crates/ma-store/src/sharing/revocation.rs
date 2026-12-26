// SPDX-License-Identifier: Apache-2.0

//! Grant revocation for member removal and principal disablement.
//!
//! Owned resources keep their original owner pair and become orphaned; active
//! grants on those resources and active grants held by the removed principal as
//! grantee are revoked in the same transaction.

use ma_domain::authorization::{ResourceType, SubjectType};
use serde_json::json;
use sqlx::{PgConnection, Postgres, Row, Transaction};

use crate::audit::{AuthorizationAudit, AuthorizationOutcome, AuthorizationReason};
use crate::resource_access::resource_table;
use crate::{Store, StoreError};

/// Privacy tables in the canonical `(resource_type, resource_id)` mutation
/// order: the stored `resource_type` strings ascending. Member removal and
/// principal disablement lock owned resource rows in this order so concurrent
/// removals and grant mutations acquire locks in one total order.
const ORPHAN_SCAN_ORDER: &[ResourceType] = &[
    ResourceType::Deployment,
    ResourceType::Dream,
    ResourceType::File,
    ResourceType::MemoryStore,
    ResourceType::Session,
];

struct RevokedGrant {
    id: String,
    resource_type: ResourceType,
    resource_id: String,
    role_ref: String,
    subject_type: String,
    subject_id: String,
}

/// Actor context shared by every revocation audit row written inside one
/// removal or disablement transaction.
struct RemovalContext<'a> {
    store: &'a Store,
    workspace_id: &'a str,
    actor_principal_id: Option<&'a str>,
    actor_user_id: Option<&'a str>,
    actor: &'a str,
}

async fn revoke_grant_row(
    tx: &mut Transaction<'_, Postgres>,
    context: &RemovalContext<'_>,
    grant: &RevokedGrant,
    revocation_reason: &str,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE resource_grants SET revoked_at = now(), \
                revoked_by_principal_id = $3 \
         WHERE workspace_id = $1 AND id = $2 AND revoked_at IS NULL",
    )
    .bind(context.workspace_id)
    .bind(&grant.id)
    .bind(context.actor_principal_id)
    .execute(&mut **tx)
    .await?;
    let details = json!({
        "grant_id": grant.id,
        "role_ref": grant.role_ref,
        "resource_type": grant.resource_type.as_str(),
        "resource_id": grant.resource_id,
        "revocation_reason": revocation_reason,
    });
    context
        .store
        .append_authorization_audit_tx(
            tx,
            &AuthorizationAudit {
                workspace_id: context.workspace_id,
                actor: context.actor,
                action: "grant.revoked",
                resource_type: Some(grant.resource_type.as_str()),
                resource_id: Some(&grant.resource_id),
                outcome: AuthorizationOutcome::Allow,
                request_id: None,
                principal_id: context.actor_principal_id,
                user_id: context.actor_user_id,
                subject_type: Some(&grant.subject_type),
                subject_id: Some(&grant.subject_id),
                execution_identity: None,
                isolation_action: Some("grant.revoked"),
                reason: Some(AuthorizationReason::AuthorizationRevoked),
                details: Some(&details),
            },
        )
        .await
}

async fn owned_resource_ids(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    owner_principal_id: &str,
) -> Result<Vec<String>, StoreError> {
    let table = resource_table(resource_type)?;
    let sql = format!(
        "SELECT id FROM {table} \
         WHERE workspace_id = $1 AND owner_subject_type = 'principal' \
           AND owner_subject_id = $2 \
         ORDER BY id FOR UPDATE"
    );
    sqlx::query_scalar(&sql)
        .bind(workspace_id)
        .bind(owner_principal_id)
        .fetch_all(conn)
        .await
        .map_err(StoreError::from)
}

async fn revoke_owned_resource_grants(
    tx: &mut Transaction<'_, Postgres>,
    context: &RemovalContext<'_>,
    resource_type: ResourceType,
    resource_id: &str,
) -> Result<(), StoreError> {
    let rows = sqlx::query(
        "SELECT id, grantee_type, grantee_id, role_ref FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND revoked_at IS NULL \
         ORDER BY id FOR UPDATE",
    )
    .bind(context.workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_id)
    .fetch_all(&mut **tx)
    .await?;
    for row in rows {
        let grant = RevokedGrant {
            id: row.try_get("id")?,
            resource_type,
            resource_id: resource_id.to_owned(),
            role_ref: row.try_get("role_ref")?,
            subject_type: row.try_get("grantee_type")?,
            subject_id: row.try_get("grantee_id")?,
        };
        revoke_grant_row(tx, context, &grant, "owner_removed").await?;
    }
    Ok(())
}

async fn revoke_grantee_grants(
    tx: &mut Transaction<'_, Postgres>,
    context: &RemovalContext<'_>,
    removed_principal_id: &str,
) -> Result<(), StoreError> {
    let rows = sqlx::query(
        "SELECT id, resource_type, resource_id, role_ref FROM resource_grants \
         WHERE workspace_id = $1 AND grantee_type = 'principal' AND grantee_id = $2 \
           AND revoked_at IS NULL \
         ORDER BY resource_type, resource_id, id FOR UPDATE",
    )
    .bind(context.workspace_id)
    .bind(removed_principal_id)
    .fetch_all(&mut **tx)
    .await?;
    for row in rows {
        let stored_type: String = row.try_get("resource_type")?;
        let resource_type = ResourceType::parse(&stored_type)
            .ok_or_else(|| StoreError::Invalid(format!("unknown resource type {stored_type:?}")))?;
        let grant = RevokedGrant {
            id: row.try_get("id")?,
            resource_type,
            resource_id: row.try_get("resource_id")?,
            role_ref: row.try_get("role_ref")?,
            subject_type: SubjectType::Principal.as_str().to_owned(),
            subject_id: removed_principal_id.to_owned(),
        };
        revoke_grant_row(tx, context, &grant, "grantee_removed").await?;
    }
    Ok(())
}

/// Revokes active grants on resources owned by the removed principal and all
/// active grants held by that principal as grantee.
pub(crate) async fn revoke_grants_for_removed_principal_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    removed_principal_id: &str,
    actor_principal_id: Option<&str>,
    actor_user_id: Option<&str>,
    actor: &str,
) -> Result<(), StoreError> {
    let context = RemovalContext {
        store,
        workspace_id,
        actor_principal_id,
        actor_user_id,
        actor,
    };
    for resource_type in ORPHAN_SCAN_ORDER {
        let resource_ids =
            owned_resource_ids(tx, workspace_id, *resource_type, removed_principal_id).await?;
        for resource_id in resource_ids {
            revoke_owned_resource_grants(tx, &context, *resource_type, &resource_id).await?;
        }
    }
    revoke_grantee_grants(tx, &context, removed_principal_id).await
}
