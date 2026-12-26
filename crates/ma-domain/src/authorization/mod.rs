// SPDX-License-Identifier: Apache-2.0

//! Runtime authorization core: typed subjects, resources, built-in roles,
//! pushdown access scopes, and the built-in pure policy provider (ADR 0064).

mod model;
mod policy;
mod registry;
mod types;

pub use model::{
    AccessScope, AuthorizationContext, AuthorizationDecision, AuthorizationExplanation,
    AuthorizationFacts, AuthorizationReason, AuthorizationRequest, BreakGlassContext, CreatorFacts,
    CredentialKind, ListAccess, ScopePredicate, SubjectContext,
};
pub use policy::{BuiltinPolicyProvider, PolicyProvider};
pub use registry::{
    BUILTIN_EDITOR_ROLE, BUILTIN_MANAGER_ROLE, BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE,
    RoleRegistry, RoleRegistryError,
};
pub use types::{
    Action, IsolationProfile, MAX_ACTIVE_GRANTS_PER_GRANTEE, MAX_ACTIVE_GRANTS_PER_RESOURCE,
    ResourceDescriptor, ResourceGrant, ResourceType, ScopeSet, Subject, SubjectType,
};
