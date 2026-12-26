// SPDX-License-Identifier: Apache-2.0

//! Validation for grant creation, grantee activity, role references, and expiry.

use ma_domain::ErrorCode;
use ma_domain::authorization::{
    BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, IsolationProfile, ResourceType, RoleRegistry,
    Subject, SubjectType,
};
use sqlx::PgConnection;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::ShareGrantInput;
use crate::StoreError;
use crate::resource_access::load_principal_activity_facts;

/// Validated grant input ready for limit checks and insertion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedShareInput {
    pub(crate) grantee_type: SubjectType,
    pub(crate) grantee_id: String,
    pub(crate) role_ref: String,
    pub(crate) expires_at: Option<OffsetDateTime>,
}

fn invalid_grantee(message: impl Into<String>) -> StoreError {
    StoreError::invalid(ErrorCode::InvalidGrantee, message)
}

fn invalid_role(message: impl Into<String>) -> StoreError {
    StoreError::invalid(ErrorCode::InvalidRoleRef, message)
}

fn invalid_expiry(message: impl Into<String>) -> StoreError {
    StoreError::invalid(ErrorCode::InvalidExpiresAt, message)
}

fn parse_expiry(
    raw: Option<&str>,
    now: OffsetDateTime,
) -> Result<Option<OffsetDateTime>, StoreError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let parsed = OffsetDateTime::parse(raw, &Rfc3339)
        .map_err(|_| invalid_expiry("expires_at must be an RFC 3339 timestamp"))?
        .to_offset(time::UtcOffset::UTC);
    // `timestamptz` stores whole microseconds and the driver encodes by
    // truncating, so sub-microsecond input is normalized before validation and
    // before the idempotency comparison against the stored row.
    let parsed = parsed - time::Duration::nanoseconds(i64::from(parsed.nanosecond() % 1_000));
    if parsed <= now {
        return Err(invalid_expiry("expires_at must be in the future"));
    }
    Ok(Some(parsed))
}

fn validate_role(
    resource_type: ResourceType,
    grantee_type: SubjectType,
    role_ref: &str,
) -> Result<(), StoreError> {
    RoleRegistry::new()
        .validate_for_resource(resource_type, role_ref)
        .map_err(|_| invalid_role("role_ref is not registered for this resource type"))?;
    if grantee_type == SubjectType::WorkspaceMembers
        && role_ref != BUILTIN_VIEWER_ROLE
        && role_ref != BUILTIN_OPERATOR_ROLE
    {
        return Err(invalid_role(
            "workspace_members grants support builtin:viewer and builtin:operator only",
        ));
    }
    Ok(())
}

async fn validate_principal_grantee(
    conn: &mut PgConnection,
    workspace_id: &str,
    grantee_id: &str,
) -> Result<(), StoreError> {
    let Some(facts) = load_principal_activity_facts(conn, workspace_id, grantee_id).await? else {
        return Err(invalid_grantee(
            "grantee principal does not exist in this workspace",
        ));
    };
    if !facts.is_active_grantee() {
        return Err(invalid_grantee(
            "grantee principal is not an active workspace member or service account",
        ));
    }
    Ok(())
}

/// Validates grant fields, grantee activity, role support, expiry, and profile rules.
pub(crate) async fn validate_share_input(
    conn: &mut PgConnection,
    workspace_id: &str,
    resource_type: ResourceType,
    profile: IsolationProfile,
    owner: Option<&Subject>,
    input: &ShareGrantInput<'_>,
    now: OffsetDateTime,
) -> Result<ValidatedShareInput, StoreError> {
    let grantee_type = SubjectType::parse(input.grantee_type)
        .ok_or_else(|| invalid_grantee("grantee_type must be principal or workspace_members"))?;
    let grantee_id = input.grantee_id.trim();
    if grantee_id.is_empty() {
        return Err(invalid_grantee("grantee_id must not be empty"));
    }
    validate_role(resource_type, grantee_type, input.role_ref)?;
    let expires_at = parse_expiry(input.expires_at, now)?;
    if profile.is_strict() && grantee_type == SubjectType::WorkspaceMembers && owner.is_some() {
        return Err(StoreError::invalid(
            ErrorCode::WorkspaceMembersGrantForbidden,
            "workspace_members grants are forbidden on owned resources in owner_scoped_strict",
        ));
    }
    match grantee_type {
        SubjectType::WorkspaceMembers => {
            if grantee_id != workspace_id {
                return Err(invalid_grantee(
                    "workspace_members grantee_id must be the workspace id",
                ));
            }
        }
        SubjectType::Principal => {
            validate_principal_grantee(conn, workspace_id, grantee_id).await?;
        }
    }
    Ok(ValidatedShareInput {
        grantee_type,
        grantee_id: grantee_id.to_owned(),
        role_ref: input.role_ref.to_owned(),
        expires_at,
    })
}
