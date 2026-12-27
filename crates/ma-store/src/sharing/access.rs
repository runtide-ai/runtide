// SPDX-License-Identifier: Apache-2.0

//! Shared actor lookup and capability projection for ownership-management
//! responses. Point authorization, fact loading, and denial mapping live in
//! [`crate::resource_access::resource_authorization`].

use ma_domain::authorization::{
    Action, AuthorizationDecision, CreatorFacts, ResourceDescriptor, ResourceGrant,
};
use sqlx::PgConnection;
use time::OffsetDateTime;

use super::ResourceShareCapabilities;
use crate::StoreError;
use crate::resource_access::resource_policy::explain_resource_action;
use crate::resource_access::{ResourceAccess, load_principal_activity_facts, parse_timestamp};

/// Resolves the global user id for an active human acting principal, for audit rows.
pub(crate) async fn actor_user_id(
    conn: &mut PgConnection,
    workspace_id: &str,
    principal_id: Option<&str>,
) -> Result<Option<String>, StoreError> {
    let Some(principal_id) = principal_id else {
        return Ok(None);
    };
    let facts = load_principal_activity_facts(conn, workspace_id, principal_id).await?;
    Ok(facts
        .filter(|facts| !facts.disabled && facts.active_human_member)
        .and_then(|facts| facts.user_id))
}

/// Builds capabilities for every resource action from the policy provider.
pub(crate) fn evaluate_capabilities(
    access: &ResourceAccess<'_>,
    descriptor: &ResourceDescriptor,
    grants: &[ResourceGrant],
    recorded_creator: Option<CreatorFacts>,
    now: OffsetDateTime,
) -> ResourceShareCapabilities {
    let now = parse_timestamp(now);
    let allows = |action: Action| {
        explain_resource_action(
            access.profile,
            access.subject,
            access.context,
            descriptor,
            action,
            grants,
            recorded_creator.clone(),
            &now,
        )
        .decision
            == AuthorizationDecision::Allow
    };
    let share = allows(Action::Share);
    ResourceShareCapabilities {
        view: allows(Action::View),
        use_capability: allows(Action::Use),
        edit: allows(Action::Edit),
        delete: allows(Action::Delete),
        share,
        transfer: share,
        claim: allows(Action::Claim),
    }
}
