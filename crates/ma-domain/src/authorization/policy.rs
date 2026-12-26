// SPDX-License-Identifier: Apache-2.0

//! Pure policy decision point and list-scope builder for the built-in
//! authorization model (ADR 0064).

use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::identity::Permission;

use super::model::{
    AccessScope, AuthorizationDecision, AuthorizationExplanation, AuthorizationFacts,
    AuthorizationReason, AuthorizationRequest, BreakGlassContext, ListAccess, ScopePredicate,
    SubjectContext,
};
use super::registry::RoleRegistry;
use super::types::{
    Action, IsolationProfile, ResourceDescriptor, ResourceGrant, ResourceType, SubjectType,
};

/// Pure authorization decision point shared by handlers and stores.
pub trait PolicyProvider: Send + Sync {
    /// Point decision for get/patch/delete/execute/share/claim. Performs no I/O.
    fn decide(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
    ) -> AuthorizationDecision {
        self.explain(request, facts).decision
    }

    /// Point decision with the reason and visibility details used for audit.
    fn explain(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
    ) -> AuthorizationExplanation;

    /// Pushdown scope for list/get queries; never loads grants into memory.
    fn list_scope(
        &self,
        subject: &SubjectContext,
        resource_type: ResourceType,
        action: Action,
    ) -> AccessScope;

    /// List scope with override and grant context for list audit.
    fn list_access(
        &self,
        subject: &SubjectContext,
        resource_type: ResourceType,
        action: Action,
    ) -> ListAccess {
        ListAccess {
            scope: self.list_scope(subject, resource_type, action),
            reason: None,
            grant_subjects: Vec::new(),
            grant_allowed_roles: Vec::new(),
        }
    }
}

/// Built-in pure policy provider implementing ADR 0064's decision order.
///
/// `profile` configures [`Self::list_scope`] because the trait method has no
/// facts parameter; point decisions additionally receive the profile in
/// [`AuthorizationFacts`]. Callers construct both from the same deployment
/// profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltinPolicyProvider {
    profile: IsolationProfile,
    roles: RoleRegistry,
}

impl Default for BuiltinPolicyProvider {
    fn default() -> Self {
        Self::for_profile(IsolationProfile::WorkspaceShared)
    }
}

impl BuiltinPolicyProvider {
    /// Builds a provider for `profile` with the built-in role registry.
    #[must_use]
    pub fn new(profile: IsolationProfile) -> Self {
        Self::with_roles(profile, RoleRegistry::new())
    }

    /// Builds a provider for `profile` with an explicit role registry.
    #[must_use]
    pub fn with_roles(profile: IsolationProfile, roles: RoleRegistry) -> Self {
        Self { profile, roles }
    }

    /// Builds a provider for `profile` with the built-in role registry.
    #[must_use]
    pub fn for_profile(profile: IsolationProfile) -> Self {
        Self::new(profile)
    }

    /// Returns the profile used for list-scope compilation.
    #[must_use]
    pub const fn profile(&self) -> IsolationProfile {
        self.profile
    }

    /// Borrows the role registry.
    #[must_use]
    pub const fn roles(&self) -> &RoleRegistry {
        &self.roles
    }

    fn explain_regular(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
        now: Option<OffsetDateTime>,
    ) -> AuthorizationExplanation {
        if !facts.profile.is_owner_scoped() {
            return AuthorizationExplanation::allow(AuthorizationReason::WorkspaceShared);
        }
        if request.resource.owner.is_none() {
            return AuthorizationExplanation::allow(AuthorizationReason::OwnerNull);
        }
        if is_owner_primary(&request.resource, &request.subject) {
            return AuthorizationExplanation::allow(AuthorizationReason::Owner);
        }
        if self.grants_action(request, facts, request.action, now) {
            return AuthorizationExplanation::allow(AuthorizationReason::Grant);
        }
        if let Some(reason) = self.admin_override_reason(&request.subject, facts.profile) {
            return AuthorizationExplanation::allow(reason);
        }
        if self.grants_action(request, facts, Action::View, now) {
            return AuthorizationExplanation::deny(
                AuthorizationReason::Grant,
                AuthorizationReason::Grant,
            );
        }
        AuthorizationExplanation::not_found()
    }

    fn explain_share(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
        now: Option<OffsetDateTime>,
    ) -> AuthorizationExplanation {
        if request.resource.owner.is_none() {
            // Owner-null resources are workspace-visible but not shareable.
            return AuthorizationExplanation::deny(
                AuthorizationReason::OwnerNull,
                AuthorizationReason::OwnerNull,
            );
        }
        let owner = is_owner_primary(&request.resource, &request.subject);
        let admin = self.admin_override_reason(&request.subject, facts.profile);
        let share_grant = self.grants_action(request, facts, Action::Share, now);
        let view_grant = self.grants_action(request, facts, Action::View, now);
        let can_see = !facts.profile.is_owner_scoped() || owner || admin.is_some() || view_grant;
        if owner {
            return AuthorizationExplanation::allow(AuthorizationReason::Owner);
        }
        if let Some(reason) = admin {
            return AuthorizationExplanation::allow(reason);
        }
        if share_grant {
            return AuthorizationExplanation::allow(AuthorizationReason::Grant);
        }
        if can_see {
            let via = if !facts.profile.is_owner_scoped() {
                AuthorizationReason::WorkspaceShared
            } else {
                AuthorizationReason::Grant
            };
            return AuthorizationExplanation::deny(via, via);
        }
        AuthorizationExplanation::not_found()
    }

    fn explain_claim(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
        now: Option<OffsetDateTime>,
    ) -> AuthorizationExplanation {
        if request.resource.owner.is_some() {
            let visible = if !facts.profile.is_owner_scoped() {
                Some(AuthorizationReason::WorkspaceShared)
            } else if is_owner_primary(&request.resource, &request.subject) {
                Some(AuthorizationReason::Owner)
            } else if let Some(reason) = self.admin_override_reason(&request.subject, facts.profile)
            {
                Some(reason)
            } else if self.grants_action(request, facts, Action::View, now) {
                Some(AuthorizationReason::Grant)
            } else {
                None
            };
            return match visible {
                Some(via) => AuthorizationExplanation::deny(AuthorizationReason::ClaimDenied, via),
                None => AuthorizationExplanation::not_found(),
            };
        }
        let creator_ok = request.subject.primary.subject_type == SubjectType::Principal
            && facts.recorded_creator.as_ref().is_some_and(|creator| {
                creator.active && creator.principal_id == request.subject.primary.subject_id
            });
        if creator_ok
            || request
                .subject
                .workspace_role
                .allows(Permission::WorkspaceAdmin)
        {
            AuthorizationExplanation::allow(AuthorizationReason::Claim)
        } else {
            AuthorizationExplanation::deny(
                AuthorizationReason::ClaimDenied,
                AuthorizationReason::OwnerNull,
            )
        }
    }

    fn visibility(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
        now: Option<OffsetDateTime>,
    ) -> (bool, Option<AuthorizationReason>) {
        if !facts.profile.is_owner_scoped() {
            return (true, Some(AuthorizationReason::WorkspaceShared));
        }
        if request.resource.owner.is_none() {
            return (true, Some(AuthorizationReason::OwnerNull));
        }
        if is_owner_primary(&request.resource, &request.subject) {
            return (true, Some(AuthorizationReason::Owner));
        }
        if self.grants_action(request, facts, Action::View, now) {
            return (true, Some(AuthorizationReason::Grant));
        }
        (false, None)
    }

    fn grants_action(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
        action: Action,
        now: Option<OffsetDateTime>,
    ) -> bool {
        facts.matching_grants.iter().any(|grant| {
            grant_matches_resource(grant, &request.resource)
                && grant_is_active(grant, now)
                && grant_applies_to_subject(
                    grant,
                    &request.subject,
                    &request.resource,
                    facts.profile,
                )
                && self
                    .roles
                    .grants(request.resource.resource_type, &grant.role_ref, action)
        })
    }

    fn admin_override_reason(
        &self,
        subject: &SubjectContext,
        profile: IsolationProfile,
    ) -> Option<AuthorizationReason> {
        if !subject.workspace_role.allows(Permission::WorkspaceAdmin) {
            return None;
        }
        match profile {
            IsolationProfile::WorkspaceShared | IsolationProfile::OwnerScoped => {
                Some(AuthorizationReason::AdminOverride)
            }
            IsolationProfile::OwnerScopedStrict => {
                has_break_glass(subject).then_some(AuthorizationReason::BreakGlass)
            }
        }
    }

    fn admin_scope_override(&self, subject: &SubjectContext) -> bool {
        if !subject.workspace_role.allows(Permission::WorkspaceAdmin) {
            return false;
        }
        if self.profile.is_strict() {
            has_break_glass(subject)
        } else {
            true
        }
    }
}

impl PolicyProvider for BuiltinPolicyProvider {
    fn explain(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
    ) -> AuthorizationExplanation {
        if request.resource.workspace_id != request.subject.workspace_id {
            return AuthorizationExplanation::not_found();
        }
        if facts.workspace_archived {
            return AuthorizationExplanation::deny_hidden(AuthorizationReason::ArchivedWorkspace);
        }
        if !request
            .resource
            .resource_type
            .supports_action(request.action)
        {
            return AuthorizationExplanation::deny_hidden(AuthorizationReason::UnsupportedAction);
        }
        let now = parse_instant(&facts.now);
        if !request
            .subject
            .workspace_role
            .allows(request.action.workspace_permission())
        {
            let (visible, visible_via) = self.visibility(request, facts, now);
            return AuthorizationExplanation {
                decision: AuthorizationDecision::Deny,
                reason: AuthorizationReason::WorkspaceRoleDenied,
                visible,
                visible_via,
            };
        }
        match request.action {
            Action::Claim => self.explain_claim(request, facts, now),
            Action::Share => self.explain_share(request, facts, now),
            Action::View | Action::Use | Action::Edit | Action::Delete => {
                self.explain_regular(request, facts, now)
            }
        }
    }

    fn list_scope(
        &self,
        subject: &SubjectContext,
        resource_type: ResourceType,
        action: Action,
    ) -> AccessScope {
        self.list_access(subject, resource_type, action).scope
    }

    fn list_access(
        &self,
        subject: &SubjectContext,
        resource_type: ResourceType,
        action: Action,
    ) -> ListAccess {
        let empty = |scope, reason| ListAccess {
            scope,
            reason,
            grant_subjects: Vec::new(),
            grant_allowed_roles: Vec::new(),
        };
        if !resource_type.supports_action(action) {
            return empty(
                AccessScope::None,
                Some(AuthorizationReason::UnsupportedAction),
            );
        }
        if !subject.workspace_role.allows(action.workspace_permission()) {
            return empty(
                AccessScope::None,
                Some(AuthorizationReason::WorkspaceRoleDenied),
            );
        }
        if matches!(action, Action::Claim) {
            // Claim eligibility depends on per-resource recorded creator facts
            // and is always a point decision.
            return empty(AccessScope::None, None);
        }
        match self.profile {
            IsolationProfile::WorkspaceShared => {
                empty(AccessScope::All, Some(AuthorizationReason::WorkspaceShared))
            }
            IsolationProfile::OwnerScoped | IsolationProfile::OwnerScopedStrict => {
                if self.admin_scope_override(subject) {
                    let reason = if self.profile.is_strict() {
                        AuthorizationReason::BreakGlass
                    } else {
                        AuthorizationReason::AdminOverride
                    };
                    return empty(AccessScope::All, Some(reason));
                }
                let subjects: Vec<_> = if self.profile.is_strict() {
                    subject
                        .effective_subjects
                        .iter()
                        .filter(|subject| subject.subject_type != SubjectType::WorkspaceMembers)
                        .cloned()
                        .collect()
                } else {
                    subject.effective_subjects.clone()
                };
                let allowed_roles = self.roles.roles_granting(resource_type, action);
                ListAccess {
                    scope: AccessScope::Match(ScopePredicate::Or(vec![
                        ScopePredicate::OwnerIsNull,
                        ScopePredicate::OwnerIs(subject.primary.clone()),
                        ScopePredicate::HasGrant {
                            subjects: subjects.clone(),
                            allowed_roles: allowed_roles.clone(),
                        },
                    ])),
                    reason: None,
                    grant_subjects: subjects,
                    grant_allowed_roles: allowed_roles,
                }
            }
        }
    }
}

fn has_break_glass(subject: &SubjectContext) -> bool {
    subject
        .break_glass
        .as_ref()
        .is_some_and(BreakGlassContext::has_reason)
}

fn is_owner_primary(resource: &ResourceDescriptor, subject: &SubjectContext) -> bool {
    subject.primary.subject_type == SubjectType::Principal
        && resource.owner.as_ref() == Some(&subject.primary)
}

fn parse_instant(value: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(value, &Rfc3339).ok()
}

fn grant_matches_resource(grant: &ResourceGrant, resource: &ResourceDescriptor) -> bool {
    grant.workspace_id == resource.workspace_id
        && grant.resource_type == resource.resource_type
        && grant.resource_id == resource.resource_id
}

fn grant_is_active(grant: &ResourceGrant, now: Option<OffsetDateTime>) -> bool {
    if grant.revoked_at.is_some() {
        return false;
    }
    match grant.expires_at.as_deref() {
        None => true,
        Some(expires_at) => {
            let (Some(now), Some(expires)) = (now, parse_instant(expires_at)) else {
                return false;
            };
            expires > now
        }
    }
}

fn grant_applies_to_subject(
    grant: &ResourceGrant,
    subject: &SubjectContext,
    resource: &ResourceDescriptor,
    profile: IsolationProfile,
) -> bool {
    if profile.is_strict()
        && resource.owner.is_some()
        && grant.grantee.subject_type == SubjectType::WorkspaceMembers
    {
        return false;
    }
    subject.effective_subjects.contains(&grant.grantee)
}
