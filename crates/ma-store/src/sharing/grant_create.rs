// SPDX-License-Identifier: Apache-2.0

//! Grant creation and replacement transaction.
//!
//! Lock order per the authorization design: the `workspaces` row, then the
//! resource row, then the existing grant row for the same grantee, then the
//! insert. Role changes revoke the historical row and insert a new one so grant
//! history is preserved; an identical active grant is idempotent.

use ma_domain::ErrorCode;
use ma_domain::authorization::{
    Action, AuthorizationExplanation, MAX_ACTIVE_GRANTS_PER_GRANTEE,
    MAX_ACTIVE_GRANTS_PER_RESOURCE, ResourceType, Subject, SubjectType,
};
use serde_json::json;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, Transaction};
use time::OffsetDateTime;

use super::validation::{ValidatedShareInput, validate_share_input};
use super::{ShareGrant, ShareGrantInput};
use crate::resource_access::grant_activity::push_active_grant_filter;
use crate::resource_access::resource_authorization::{
    DenialKind, GateAction, GrantSelection, PointGateConfig, WorkspaceGate,
};
use crate::resource_access::{ResourceAccess, parse_timestamp};
use crate::resource_audit::{MutationAudit, append_mutation_audit, mutation_reason};
use crate::{Store, StoreError};

struct ExistingGrant {
    id: String,
    role_ref: String,
    created_at: OffsetDateTime,
    expires_at: Option<OffsetDateTime>,
}

fn new_grant_id() -> String {
    format!("grnt_{}", uuid::Uuid::now_v7().simple())
}

async fn lock_existing_unrevoked_grant(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    grantee_type: SubjectType,
    grantee_id: &str,
) -> Result<Option<ExistingGrant>, StoreError> {
    let row = sqlx::query(
        "SELECT id, role_ref, created_at, expires_at FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND grantee_type = $4 AND grantee_id = $5 AND revoked_at IS NULL \
         FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_id)
    .bind(grantee_type.as_str())
    .bind(grantee_id)
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(ExistingGrant {
        id: row.try_get("id")?,
        role_ref: row.try_get("role_ref")?,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
    }))
}

async fn check_grant_limits(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    input: &ValidatedShareInput,
    replacing_active: bool,
) -> Result<(), StoreError> {
    let replace = i64::from(replacing_active);
    // Active count - replace + 1 > MAX is equivalent to a row existing at offset MAX + replace - 1.
    let resource_offset = MAX_ACTIVE_GRANTS_PER_RESOURCE as i64 + replace - 1;
    let grantee_offset = MAX_ACTIVE_GRANTS_PER_GRANTEE as i64 + replace - 1;
    let mut query =
        QueryBuilder::<Postgres>::new("SELECT EXISTS (SELECT 1 FROM resource_grants g WHERE ");
    query
        .push("g.workspace_id = ")
        .push_bind(workspace_id)
        .push(" AND g.resource_type = ")
        .push_bind(resource_type.as_str())
        .push(" AND g.resource_id = ")
        .push_bind(resource_id)
        .push(" AND ");
    push_active_grant_filter(&mut query);
    query
        .push(" LIMIT 1 OFFSET ")
        .push_bind(resource_offset)
        .push("), EXISTS (SELECT 1 FROM resource_grants g WHERE g.workspace_id = ")
        .push_bind(workspace_id)
        .push(" AND g.grantee_type = ")
        .push_bind(input.grantee_type.as_str())
        .push(" AND g.grantee_id = ")
        .push_bind(&input.grantee_id)
        .push(" AND ");
    push_active_grant_filter(&mut query);
    query
        .push(" LIMIT 1 OFFSET ")
        .push_bind(grantee_offset)
        .push(")");
    let (resource_at_limit, grantee_at_limit): (bool, bool) =
        query.build_query_as().fetch_one(&mut *conn).await?;
    if resource_at_limit {
        return Err(StoreError::invalid(
            ErrorCode::GrantLimitExceeded,
            "active grant limit per resource exceeded",
        ));
    }
    if grantee_at_limit {
        return Err(StoreError::invalid(
            ErrorCode::GrantLimitExceeded,
            "active grant limit per grantee exceeded",
        ));
    }
    Ok(())
}

async fn insert_new_grant(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    input: &ValidatedShareInput,
    created_by_principal_id: &str,
) -> Result<ShareGrant, StoreError> {
    let id = new_grant_id();
    let row = sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
         RETURNING id, created_at, expires_at",
    )
    .bind(&id)
    .bind(workspace_id)
    .bind(resource_type.as_str())
    .bind(resource_id)
    .bind(input.grantee_type.as_str())
    .bind(&input.grantee_id)
    .bind(&input.role_ref)
    .bind(created_by_principal_id)
    .bind(input.expires_at)
    .fetch_one(conn)
    .await?;
    Ok(ShareGrant {
        id: row.try_get("id")?,
        grantee: Subject::new(input.grantee_type, input.grantee_id.clone()),
        role_ref: input.role_ref.clone(),
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
    })
}

/// Shared transaction context for one grant create/replace operation.
struct ShareMutation<'a> {
    store: &'a Store,
    access: &'a ResourceAccess<'a>,
    workspace_id: &'a str,
    resource_type: ResourceType,
    resource_id: &'a str,
    explanation: &'a AuthorizationExplanation,
    now: OffsetDateTime,
}

async fn revoke_existing_grant(
    tx: &mut Transaction<'_, Postgres>,
    context: &ShareMutation<'_>,
    input: &ValidatedShareInput,
    existing: &ExistingGrant,
) -> Result<(), StoreError> {
    let actor = context.access.subject.primary.subject_id.as_str();
    sqlx::query(
        "UPDATE resource_grants SET revoked_at = $3, revoked_by_principal_id = $4 \
         WHERE workspace_id = $1 AND id = $2 AND revoked_at IS NULL",
    )
    .bind(context.workspace_id)
    .bind(&existing.id)
    .bind(context.now)
    .bind(actor)
    .execute(&mut **tx)
    .await?;
    let details = json!({
        "grant_id": existing.id,
        "role_ref": existing.role_ref,
        "grantee_type": input.grantee_type.as_str(),
        "grantee_id": input.grantee_id,
        "revocation_reason": "replaced",
    });
    append_mutation_audit(
        context.store,
        tx,
        context.access,
        &MutationAudit {
            resource_type: context.resource_type,
            resource_id: context.resource_id,
            event: "grant.revoked",
            subject_type: input.grantee_type.as_str(),
            subject_id: &input.grantee_id,
            reason: mutation_reason(context.explanation),
            details: Some(&details),
        },
    )
    .await
}

async fn apply_share_mutation(
    tx: &mut Transaction<'_, Postgres>,
    context: &ShareMutation<'_>,
    input: &ValidatedShareInput,
    existing: Option<ExistingGrant>,
) -> Result<ShareGrant, StoreError> {
    if let Some(row) = &existing
        && row.role_ref == input.role_ref
        && row.expires_at == input.expires_at
    {
        return Ok(ShareGrant {
            id: row.id.clone(),
            grantee: Subject::new(input.grantee_type, input.grantee_id.clone()),
            role_ref: row.role_ref.clone(),
            created_at: row.created_at,
            expires_at: row.expires_at,
        });
    }
    let replacing_active = existing
        .as_ref()
        .is_some_and(|row| row.expires_at.is_none_or(|expiry| expiry > context.now));
    check_grant_limits(
        tx,
        context.workspace_id,
        context.resource_type,
        context.resource_id,
        input,
        replacing_active,
    )
    .await?;
    if let Some(row) = &existing {
        revoke_existing_grant(tx, context, input, row).await?;
    }
    let created = insert_new_grant(
        tx,
        context.workspace_id,
        context.resource_type,
        context.resource_id,
        input,
        context.access.subject.primary.subject_id.as_str(),
    )
    .await?;
    let details = json!({
        "grant_id": created.id,
        "role_ref": created.role_ref,
        "grantee_type": input.grantee_type.as_str(),
        "grantee_id": input.grantee_id,
        "expires_at": created.expires_at.map(parse_timestamp),
    });
    append_mutation_audit(
        context.store,
        tx,
        context.access,
        &MutationAudit {
            resource_type: context.resource_type,
            resource_id: context.resource_id,
            event: "grant.created",
            subject_type: input.grantee_type.as_str(),
            subject_id: &input.grantee_id,
            reason: mutation_reason(context.explanation),
            details: Some(&details),
        },
    )
    .await?;
    Ok(created)
}

impl Store {
    /// Creates or replaces the active grant for one grantee on an owned resource.
    pub async fn authorized_put_resource_share(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        input: ShareGrantInput<'_>,
    ) -> Result<ShareGrant, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point_operation(
                access,
                PointGateConfig {
                    resource_type,
                    resource_id,
                    action: GateAction::Fixed(Action::Share),
                    workspace_gate: WorkspaceGate::LockForMutation,
                    lock_resource: true,
                    post_lock: false,
                    grant_selection: GrantSelection::MatchingSubjects,
                    load_creator: false,
                    load_owner: true,
                    denial: DenialKind::Share,
                },
            )
            .await?;
        let now = gate.auth.now;
        let owner = gate.auth.descriptor.owner.clone();
        let validated = validate_share_input(
            &mut gate.tx,
            workspace_id,
            resource_type,
            access.profile,
            owner.as_ref(),
            &input,
            now,
        )
        .await?;
        let existing = lock_existing_unrevoked_grant(
            &mut gate.tx,
            workspace_id,
            resource_type,
            resource_id,
            validated.grantee_type,
            &validated.grantee_id,
        )
        .await?;
        let context = ShareMutation {
            store: self,
            access,
            workspace_id,
            resource_type,
            resource_id,
            explanation: &gate.auth.explanation,
            now,
        };
        let grant = apply_share_mutation(&mut gate.tx, &context, &validated, existing).await?;
        gate.commit_mutation().await?;
        Ok(grant)
    }
}
