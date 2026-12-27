// SPDX-License-Identifier: Apache-2.0

//! Active-grant predicate, Postgres transaction clock, and grant row mapping.
//!
//! Every authorization path that cares whether a grant is active — point fact
//! loading, the compiled list scope, list audit checks, sharing reads, and the
//! Dream creator re-check — uses the single SQL predicate pushed by
//! [`push_active_grant_filter`] with the transaction-scoped `now()`. Grant rows
//! are decoded once through [`ActiveGrant`] and projected to the domain
//! [`ResourceGrant`] and sharing view types.

use ma_domain::authorization::{ResourceGrant, ResourceType, Subject, SubjectType};
use sqlx::{PgConnection, Postgres, QueryBuilder, Row};
use time::OffsetDateTime;

use crate::StoreError;
use crate::resource_access::parse_timestamp;

const GRANT_COLUMNS: &str = "g.id, g.workspace_id, g.resource_type, g.resource_id, \
     g.grantee_type, g.grantee_id, g.role_ref, g.created_by_principal_id, g.created_at, \
     g.expires_at, g.revoked_at, g.revoked_by_principal_id";

/// Loaded resource grant row with typed identifiers and timestamps.
#[derive(Debug, Clone)]
pub(crate) struct ActiveGrant {
    /// Grant identifier.
    pub(crate) id: String,
    /// Workspace owning the resource and grant.
    pub(crate) workspace_id: String,
    /// Resource type.
    pub(crate) resource_type: ResourceType,
    /// Resource identifier.
    pub(crate) resource_id: String,
    /// Typed grantee.
    pub(crate) grantee: Subject,
    /// Registered resource role reference.
    pub(crate) role_ref: String,
    /// Principal that created the grant.
    pub(crate) created_by_principal_id: String,
    /// Creation timestamp.
    pub(crate) created_at: OffsetDateTime,
    /// Optional expiry timestamp.
    pub(crate) expires_at: Option<OffsetDateTime>,
    /// Revocation timestamp; `None` for active grants.
    pub(crate) revoked_at: Option<OffsetDateTime>,
    /// Principal that revoked the grant.
    pub(crate) revoked_by_principal_id: Option<String>,
}

impl ActiveGrant {
    /// Projects the loaded row into the domain policy grant type.
    pub(crate) fn resource_grant(&self) -> ResourceGrant {
        ResourceGrant {
            id: self.id.clone(),
            workspace_id: self.workspace_id.clone(),
            resource_type: self.resource_type,
            resource_id: self.resource_id.clone(),
            grantee: self.grantee.clone(),
            role_ref: self.role_ref.clone(),
            created_by_principal_id: self.created_by_principal_id.clone(),
            created_at: parse_timestamp(self.created_at),
            expires_at: self.expires_at.map(parse_timestamp),
            revoked_at: self.revoked_at.map(parse_timestamp),
            revoked_by_principal_id: self.revoked_by_principal_id.clone(),
        }
    }
}

/// Pushes the single active-grant predicate over alias `g`.
///
/// A grant is active when it is not revoked and either has no expiry or expires
/// strictly after the Postgres transaction clock (`now()`).
pub(crate) fn push_active_grant_filter(builder: &mut QueryBuilder<'_, Postgres>) {
    builder.push("g.revoked_at IS NULL AND (g.expires_at IS NULL OR g.expires_at > now())");
}

/// Returns the transaction-scoped Postgres `now()` instant so in-process
/// expiry checks match compiled SQL predicates on the same clock.
pub(crate) async fn transaction_now(conn: &mut PgConnection) -> Result<OffsetDateTime, StoreError> {
    sqlx::query_scalar("SELECT now()")
        .fetch_one(conn)
        .await
        .map_err(StoreError::from)
}

fn active_grant_from_row(row: &sqlx::postgres::PgRow) -> Result<ActiveGrant, StoreError> {
    let grantee_type: String = row.try_get("grantee_type")?;
    let grantee_type = SubjectType::parse(&grantee_type)
        .ok_or_else(|| StoreError::Invalid(format!("unknown grantee type {grantee_type:?}")))?;
    let stored_type: String = row.try_get("resource_type")?;
    let resource_type = ResourceType::parse(&stored_type)
        .ok_or_else(|| StoreError::Invalid(format!("unknown resource type {stored_type:?}")))?;
    Ok(ActiveGrant {
        id: row.try_get("id")?,
        workspace_id: row.try_get("workspace_id")?,
        resource_type,
        resource_id: row.try_get("resource_id")?,
        grantee: Subject::new(grantee_type, row.try_get::<String, _>("grantee_id")?),
        role_ref: row.try_get("role_ref")?,
        created_by_principal_id: row.try_get("created_by_principal_id")?,
        created_at: row.try_get("created_at")?,
        expires_at: row.try_get("expires_at")?,
        revoked_at: row.try_get("revoked_at")?,
        revoked_by_principal_id: row.try_get("revoked_by_principal_id")?,
    })
}

/// Loads every active grant on one resource ordered by creation time.
pub(crate) async fn load_active_grants(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
) -> Result<Vec<ActiveGrant>, StoreError> {
    let mut builder = QueryBuilder::<Postgres>::new("SELECT ");
    builder.push(GRANT_COLUMNS);
    builder
        .push(" FROM resource_grants g WHERE g.workspace_id = ")
        .push_bind(workspace_id);
    builder
        .push(" AND g.resource_type = ")
        .push_bind(resource_type.as_str());
    builder.push(" AND g.resource_id = ").push_bind(resource_id);
    builder.push(" AND ");
    push_active_grant_filter(&mut builder);
    builder.push(" ORDER BY g.created_at ASC, g.id ASC");
    let rows = builder.build().fetch_all(conn).await?;
    rows.iter().map(active_grant_from_row).collect()
}

/// Loads active grants on one resource matching `subjects`.
pub(crate) async fn load_matching_active_grants(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
    subjects: &[Subject],
) -> Result<Vec<ActiveGrant>, StoreError> {
    if subjects.is_empty() {
        return Ok(Vec::new());
    }
    let grantee_types: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_type.as_str().to_owned())
        .collect();
    let grantee_ids: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_id.clone())
        .collect();
    let mut builder = QueryBuilder::<Postgres>::new("SELECT ");
    builder.push(GRANT_COLUMNS);
    builder
        .push(" FROM resource_grants g WHERE g.workspace_id = ")
        .push_bind(workspace_id);
    builder
        .push(" AND g.resource_type = ")
        .push_bind(resource_type.as_str());
    builder.push(" AND g.resource_id = ").push_bind(resource_id);
    builder.push(" AND ");
    push_active_grant_filter(&mut builder);
    builder.push(" AND (g.grantee_type, g.grantee_id) IN (SELECT * FROM unnest(");
    builder.push_bind(grantee_types).push("::text[], ");
    builder.push_bind(grantee_ids).push("::text[]))");
    let rows = builder.build().fetch_all(conn).await?;
    rows.iter().map(active_grant_from_row).collect()
}

/// Returns whether any active grant on `resource_ids` matches the subjects and
/// allowed roles used by a list audit check.
pub(crate) async fn has_active_grant_for_resources(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_ids: &[String],
    subjects: &[Subject],
    allowed_roles: &[String],
) -> Result<bool, StoreError> {
    if resource_ids.is_empty() || subjects.is_empty() || allowed_roles.is_empty() {
        return Ok(false);
    }
    let grantee_types: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_type.as_str().to_owned())
        .collect();
    let grantee_ids: Vec<String> = subjects
        .iter()
        .map(|subject| subject.subject_id.clone())
        .collect();
    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT EXISTS (SELECT 1 FROM resource_grants g WHERE g.workspace_id = ",
    );
    builder.push_bind(workspace_id);
    builder
        .push(" AND g.resource_type = ")
        .push_bind(resource_type.as_str());
    builder
        .push(" AND g.resource_id = ANY(")
        .push_bind(resource_ids)
        .push("::text[]) AND ");
    push_active_grant_filter(&mut builder);
    builder.push(" AND (g.grantee_type, g.grantee_id) IN (SELECT * FROM unnest(");
    builder.push_bind(grantee_types).push("::text[], ");
    builder
        .push_bind(grantee_ids)
        .push("::text[])) AND g.role_ref = ANY(");
    builder.push_bind(allowed_roles).push("::text[]))");
    builder
        .build_query_scalar::<bool>()
        .fetch_one(conn)
        .await
        .map_err(StoreError::from)
}
