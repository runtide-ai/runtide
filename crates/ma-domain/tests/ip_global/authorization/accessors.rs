// SPDX-License-Identifier: Apache-2.0

use ma_domain::authorization::{
    AccessScope, Action, AuthorizationExplanation, AuthorizationFacts, AuthorizationRequest,
    BuiltinPolicyProvider, IsolationProfile, ListAccess, PolicyProvider, ResourceType,
    RoleRegistry, RoleRegistryError, ScopeSet, SubjectType,
};
use ma_domain::identity::{Role, Scope};

use super::{alice, descriptor, facts, request};

struct ScopeOnlyProvider;

impl PolicyProvider for ScopeOnlyProvider {
    fn explain(
        &self,
        _request: &AuthorizationRequest,
        _facts: &AuthorizationFacts,
    ) -> AuthorizationExplanation {
        AuthorizationExplanation::not_found()
    }

    fn list_scope(
        &self,
        _subject: &ma_domain::authorization::SubjectContext,
        _resource_type: ResourceType,
        _action: Action,
    ) -> AccessScope {
        AccessScope::All
    }
}

#[test]
fn policy_provider_default_list_access_uses_list_scope_without_override_context() {
    let provider = ScopeOnlyProvider;
    let subject = alice(Role::Developer);
    let access: ListAccess = provider.list_access(&subject, ResourceType::Session, Action::View);
    assert_eq!(access.scope, AccessScope::All);
    assert_eq!(access.reason, None);
    assert!(access.grant_subjects.is_empty());
    assert!(access.grant_allowed_roles.is_empty());
}

#[test]
fn builtin_policy_provider_exposes_profile_and_role_registry() {
    let mut roles = RoleRegistry::new();
    roles
        .register("custom:reviewer", [Action::View, Action::Use])
        .expect("register role");
    let provider =
        BuiltinPolicyProvider::with_roles(IsolationProfile::OwnerScopedStrict, roles.clone());
    assert_eq!(provider.profile(), IsolationProfile::OwnerScopedStrict);
    assert_eq!(provider.roles(), &roles);
    assert!(provider.roles().is_registered("custom:reviewer"));
}

#[test]
fn display_impls_cover_every_stable_wire_value() {
    for subject_type in [SubjectType::Principal, SubjectType::WorkspaceMembers] {
        assert_eq!(subject_type.to_string(), subject_type.as_str());
    }
    assert_eq!(SubjectType::parse("unknown"), None);
    for resource_type in ResourceType::ALL {
        assert_eq!(resource_type.to_string(), resource_type.as_str());
    }
    for action in Action::ALL {
        assert_eq!(action.to_string(), action.as_str());
    }
    assert_eq!(Action::parse("approve"), None);
    for profile in IsolationProfile::ALL {
        assert_eq!(profile.to_string(), profile.as_str());
    }
    assert_eq!(IsolationProfile::parse("unknown"), None);
}

#[test]
fn scope_set_helpers_and_conversions_preserve_order() {
    let scopes = [
        Scope::WorkspaceRead,
        Scope::WorkspaceWrite,
        Scope::WorkspaceRead,
    ];
    let set = ScopeSet::from_scopes(scopes);
    assert!(!set.is_empty());
    assert!(set.contains(Scope::WorkspaceRead));
    assert!(set.contains(Scope::WorkspaceWrite));
    assert!(!set.contains(Scope::WorkspaceAdmin));
    assert_eq!(set.as_slice(), &scopes);
    assert!(ScopeSet::empty().is_empty());
    assert_eq!(set, ScopeSet::from(scopes.to_vec()));
    assert_eq!(set, ScopeSet::from(scopes.as_slice()));
    let collected: ScopeSet = scopes.into_iter().collect();
    assert_eq!(collected, set);
}

#[test]
fn role_registry_errors_display_and_validate_custom_roles() {
    let cases = [
        (
            RoleRegistryError::EmptyRoleRef,
            "role reference must not be empty".to_owned(),
        ),
        (
            RoleRegistryError::DuplicateRole("custom:dup".to_owned()),
            "role reference \"custom:dup\" is already registered".to_owned(),
        ),
        (
            RoleRegistryError::ClaimNotAResourceRoleAction,
            "claim is not a resource-role action".to_owned(),
        ),
        (
            RoleRegistryError::UnknownRole("custom:missing".to_owned()),
            "unknown role reference \"custom:missing\"".to_owned(),
        ),
        (
            RoleRegistryError::EmptyRoleActions,
            "role must grant at least one action".to_owned(),
        ),
        (
            RoleRegistryError::RoleUnavailableForResource("custom:use".to_owned()),
            "role reference \"custom:use\" grants no action for this resource type".to_owned(),
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(error.to_string(), expected);
    }

    assert_eq!(RoleRegistry::default(), RoleRegistry::new());
    let mut registry = RoleRegistry::new();
    assert_eq!(
        registry.register("   ", [Action::View]),
        Err(RoleRegistryError::EmptyRoleRef)
    );
    registry
        .register("custom:deduped", [Action::View, Action::View])
        .expect("register deduplicated role");
    assert!(registry.grants(ResourceType::Session, "custom:deduped", Action::View));
    registry
        .register("custom:use", [Action::Use])
        .expect("register use-only role");
    assert_eq!(
        registry.validate_for_resource(ResourceType::File, "custom:use"),
        Err(RoleRegistryError::RoleUnavailableForResource(
            "custom:use".to_owned()
        ))
    );
    assert!(
        registry
            .validate_for_resource(ResourceType::Session, "custom:use")
            .is_ok()
    );
}

#[test]
fn builtin_provider_accessors_and_default_factory_are_consistent() {
    let provider = BuiltinPolicyProvider::default();
    assert_eq!(provider.profile(), IsolationProfile::WorkspaceShared);
    assert!(
        provider
            .roles()
            .is_registered(ma_domain::authorization::BUILTIN_MANAGER_ROLE)
    );
    let owned = descriptor(ResourceType::Session, None);
    let facts = facts(IsolationProfile::WorkspaceShared, Vec::new());
    assert_eq!(
        provider.decide(
            &request(alice(Role::Developer), owned, Action::View),
            &facts
        ),
        ma_domain::authorization::AuthorizationDecision::Allow
    );
}
