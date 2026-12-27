// SPDX-License-Identifier: Apache-2.0

//! Request, fact, decision, and pushdown-scope types for the authorization core.

use serde::{Deserialize, Serialize};

use crate::identity::Role;

use super::types::{
    Action, IsolationProfile, ResourceDescriptor, ResourceGrant, ScopeSet, Subject,
};

/// Explicit break-glass declaration carried by a request in the strict profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakGlassContext {
    /// Non-empty operator-supplied reason.
    pub reason: String,
}

impl BreakGlassContext {
    /// Builds a break-glass declaration.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    /// Returns whether the declaration carries a non-empty reason.
    #[must_use]
    pub fn has_reason(&self) -> bool {
        !self.reason.trim().is_empty()
    }
}

/// Credential family of the authenticated request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialKind {
    /// Human OIDC or BFF-authenticated request.
    HumanOidc,
    /// Workspace API key bound to a human principal.
    HumanBoundKey,
    /// Workspace API key bound to a service principal.
    ServiceKey,
    /// Administrative key credential.
    AdminKey,
}

/// Request-level authorization context outside the subject.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationContext {
    /// Credential family.
    pub credential: CredentialKind,
    /// Optional request identifier for audit correlation.
    pub request_id: Option<String>,
}

/// Authenticated subject context built at request entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectContext {
    /// Workspace the credential belongs to.
    pub workspace_id: String,
    /// Direct request subject; always a `principal` in the core.
    pub primary: Subject,
    /// Expanded subjects: `[primary]` for service principals and
    /// `[primary, workspace_members]` for active human Workspace members.
    pub effective_subjects: Vec<Subject>,
    /// Caller's Workspace RBAC role.
    pub workspace_role: Role,
    /// Credential scopes.
    pub scopes: ScopeSet,
    /// Break-glass declaration, when supplied.
    pub break_glass: Option<BreakGlassContext>,
}

impl SubjectContext {
    /// Builds a subject context from resolved request principal facts.
    ///
    /// Enforces the effective-subject invariant: `effective_subjects` is
    /// `[primary]` for every principal, and only an active human Workspace
    /// member additionally carries `workspace_members(workspace_id)`.
    #[must_use]
    pub fn from_principal_facts(
        workspace_id: impl Into<String>,
        primary: Subject,
        workspace_role: Role,
        scopes: ScopeSet,
        break_glass: Option<BreakGlassContext>,
        active_human_member: bool,
    ) -> Self {
        let workspace_id = workspace_id.into();
        let mut effective_subjects = vec![primary.clone()];
        if active_human_member {
            effective_subjects.push(Subject::workspace_members(workspace_id.as_str()));
        }
        Self {
            workspace_id,
            primary,
            effective_subjects,
            workspace_role,
            scopes,
            break_glass,
        }
    }
}

/// Facts preloaded by the store before calling [`super::PolicyProvider::decide`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizationFacts {
    /// Effective deployment isolation profile.
    pub profile: IsolationProfile,
    /// Whether the Workspace archive gate applies to this request.
    pub workspace_archived: bool,
    /// Grants for the resource matching the caller's effective subjects.
    pub matching_grants: Vec<ResourceGrant>,
    /// Recorded creator facts for claim eligibility.
    pub recorded_creator: Option<CreatorFacts>,
    /// Evaluation instant (RFC 3339) used to check grant expiry.
    pub now: String,
}

/// Recorded creator facts preloaded for the claim rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatorFacts {
    /// Recorded `created_by_principal_id`.
    pub principal_id: String,
    /// Whether the creator is an active human Workspace member or an active
    /// (not disabled) service principal.
    pub active: bool,
}

/// Point authorization decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorizationDecision {
    /// Caller may perform the action.
    Allow,
    /// Resource is visible to the caller but the action is not permitted.
    Deny,
    /// Resource is invisible and treated as absent (404).
    NotFound,
}

/// Audit-usable reason behind a policy decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorizationReason {
    /// Access through resource ownership.
    Owner,
    /// Owner-null resource is workspace-visible under RBAC.
    OwnerNull,
    /// Access through an active resource grant.
    Grant,
    /// Implicit audited admin visibility override in `owner_scoped`.
    AdminOverride,
    /// Explicit audited break-glass visibility in `owner_scoped_strict`.
    BreakGlass,
    /// `workspace_shared` RBAC path; ownership and grants do not filter.
    WorkspaceShared,
    /// Caller's Workspace role lacks the permission for the action.
    WorkspaceRoleDenied,
    /// Resource type does not support the action.
    UnsupportedAction,
    /// Archived-Workspace gate rejected the request.
    ArchivedWorkspace,
    /// Resource is invisible to the caller (404).
    Invisible,
    /// Owner-null claim was rejected for an ordinary member.
    ClaimDenied,
    /// Claim action was allowed on an owner-null resource.
    Claim,
}

/// Point decision with the reason and visibility details used for audit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizationExplanation {
    /// Decision shared with [`super::PolicyProvider::decide`].
    pub decision: AuthorizationDecision,
    /// Reason for the decision; for visible denials this is the visibility path.
    pub reason: AuthorizationReason,
    /// Whether the caller had a visibility path to the resource.
    pub visible: bool,
    /// Visibility path when `visible` is true.
    pub visible_via: Option<AuthorizationReason>,
}

impl AuthorizationExplanation {
    /// Builds an allow explanation.
    #[must_use]
    pub const fn allow(reason: AuthorizationReason) -> Self {
        Self {
            decision: AuthorizationDecision::Allow,
            reason,
            visible: true,
            visible_via: Some(reason),
        }
    }

    /// Builds a visible deny explanation.
    #[must_use]
    pub const fn deny(reason: AuthorizationReason, visible_via: AuthorizationReason) -> Self {
        Self {
            decision: AuthorizationDecision::Deny,
            reason,
            visible: true,
            visible_via: Some(visible_via),
        }
    }

    /// Builds a deny explanation without a visibility path.
    #[must_use]
    pub const fn deny_hidden(reason: AuthorizationReason) -> Self {
        Self {
            decision: AuthorizationDecision::Deny,
            reason,
            visible: false,
            visible_via: None,
        }
    }

    /// Builds an invisible-resource explanation (404).
    #[must_use]
    pub const fn not_found() -> Self {
        Self {
            decision: AuthorizationDecision::NotFound,
            reason: AuthorizationReason::Invisible,
            visible: false,
            visible_via: None,
        }
    }
}

/// Compiled list scope with the override or grant context needed for list audit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListAccess {
    /// Pushdown filter shared with [`super::PolicyProvider::list_scope`].
    pub scope: AccessScope,
    /// Override reason when the scope is widened by admin override or break-glass.
    pub reason: Option<AuthorizationReason>,
    /// Effective grantee subjects compiled into a grant predicate, when any.
    pub grant_subjects: Vec<Subject>,
    /// Grant roles compiled into a grant predicate, when any.
    pub grant_allowed_roles: Vec<String>,
}

/// Request passed to the policy provider's point decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizationRequest {
    /// Caller subject context.
    pub subject: SubjectContext,
    /// Target resource descriptor.
    pub resource: ResourceDescriptor,
    /// Requested action.
    pub action: Action,
    /// Request-level credential context.
    pub context: AuthorizationContext,
}

/// SQL-pushdown filter produced by [`super::PolicyProvider::list_scope`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessScope {
    /// No filter.
    All,
    /// Matches no rows.
    None,
    /// Pushdown predicate evaluated by the single store compiler.
    Match(ScopePredicate),
    /// Controlled extension for an external commercial provider only.
    PostFilter {
        /// Pushdown candidate scope that bounds the post-filter input.
        candidate_scope: Box<AccessScope>,
    },
}

/// Predicate tree compiled to parameterized SQL by `ma-store`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScopePredicate {
    /// Owner pair equals the subject.
    OwnerIs(Subject),
    /// Owner pair is NULL (owner-null historical or service-created row).
    OwnerIsNull,
    /// An active matching grant exists for one of `subjects` with an allowed role.
    HasGrant {
        /// Candidate grantee subjects.
        subjects: Vec<Subject>,
        /// Allowed role references.
        allowed_roles: Vec<String>,
    },
    /// Disjunction; an empty list is false.
    Or(Vec<ScopePredicate>),
    /// Conjunction; an empty list is true.
    And(Vec<ScopePredicate>),
}
