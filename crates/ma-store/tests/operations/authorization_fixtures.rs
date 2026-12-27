// SPDX-License-Identifier: Apache-2.0

//! Shared `SubjectContext` and `ResourceAccess` builders for authorization
//! store tests so fixtures match the shapes built by the server.

use ma_domain::authorization::{
    AuthorizationContext, BreakGlassContext, IsolationProfile, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::resource_access::ResourceAccess;

/// Builds a test subject context through the domain invariant constructor.
pub(super) fn subject_context(
    workspace_id: &str,
    principal_id: &str,
    role: Role,
    active_human_member: bool,
    break_glass: Option<&str>,
) -> SubjectContext {
    SubjectContext::from_principal_facts(
        workspace_id,
        Subject::principal(principal_id),
        role,
        role.scopes().into(),
        break_glass.map(BreakGlassContext::new),
        active_human_member,
    )
}

/// Builds a test resource access view through the store constructor.
pub(super) fn access<'a>(
    subject: &'a SubjectContext,
    context: &'a AuthorizationContext,
    profile: IsolationProfile,
    actor: &'a str,
    user_id: Option<&'a str>,
) -> ResourceAccess<'a> {
    ResourceAccess::from_identity(subject, context, profile, actor, user_id)
}
