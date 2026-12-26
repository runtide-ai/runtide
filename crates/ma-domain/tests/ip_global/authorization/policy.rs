// SPDX-License-Identifier: Apache-2.0

use ma_domain::authorization::{
    Action, AuthorizationDecision, AuthorizationFacts, BUILTIN_EDITOR_ROLE, BUILTIN_MANAGER_ROLE,
    BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, BreakGlassContext, BuiltinPolicyProvider,
    IsolationProfile, PolicyProvider, ResourceDescriptor, ResourceGrant, ResourceType,
    RoleRegistry, RoleRegistryError, Subject, SubjectType,
};
use ma_domain::identity::Role;

use super::{
    ALICE, BOB, FUTURE, PAST, WORKSPACE_ID, alice, descriptor, facts, grant, request, service,
    subject_context,
};

fn owned(resource_type: ResourceType, owner: &str) -> ResourceDescriptor {
    descriptor(resource_type, Some(Subject::principal(owner)))
}

fn decide(
    provider: &BuiltinPolicyProvider,
    subject: ma_domain::authorization::SubjectContext,
    resource: ResourceDescriptor,
    action: Action,
    facts: &AuthorizationFacts,
) -> AuthorizationDecision {
    provider.decide(&request(subject, resource, action), facts)
}

fn bob(role: Role) -> ma_domain::authorization::SubjectContext {
    subject_context(BOB, role, true)
}

#[test]
fn canonical_strings_and_ranks_are_pinned() {
    for subject_type in [SubjectType::Principal, SubjectType::WorkspaceMembers] {
        assert_eq!(
            SubjectType::parse(subject_type.as_str()),
            Some(subject_type)
        );
    }
    for resource_type in ResourceType::ALL {
        assert_eq!(
            ResourceType::parse(resource_type.as_str()),
            Some(resource_type)
        );
    }
    assert_eq!(ResourceType::parse("memoryStore"), None);
    for action in Action::ALL {
        assert_eq!(Action::parse(action.as_str()), Some(action));
        assert_eq!(action.is_resource_role_action(), action != Action::Claim);
    }
    assert_eq!(
        [
            IsolationProfile::WorkspaceShared.rank(),
            IsolationProfile::OwnerScoped.rank(),
            IsolationProfile::OwnerScopedStrict.rank(),
        ],
        [0, 1, 2]
    );
    for profile in IsolationProfile::ALL {
        assert_eq!(IsolationProfile::parse(profile.as_str()), Some(profile));
    }
    assert_eq!(
        IsolationProfile::default(),
        IsolationProfile::WorkspaceShared
    );
    assert!(IsolationProfile::OwnerScoped.is_owner_scoped());
    assert!(!IsolationProfile::OwnerScoped.is_strict());
    assert_eq!(
        serde_json::to_string(&Subject::principal("prin_x")).unwrap(),
        r#"{"subject_type":"principal","subject_id":"prin_x"}"#
    );
}

#[test]
fn role_registry_matrix_filters_by_resource_type() {
    let registry = RoleRegistry::new();
    assert_eq!(
        registry.roles_granting(ResourceType::Session, Action::View),
        vec![
            BUILTIN_VIEWER_ROLE,
            BUILTIN_OPERATOR_ROLE,
            BUILTIN_EDITOR_ROLE,
            BUILTIN_MANAGER_ROLE
        ]
    );
    assert_eq!(
        registry.roles_granting(ResourceType::Session, Action::Use),
        vec![
            BUILTIN_OPERATOR_ROLE,
            BUILTIN_EDITOR_ROLE,
            BUILTIN_MANAGER_ROLE
        ]
    );
    assert_eq!(
        registry.roles_granting(ResourceType::Session, Action::Edit),
        vec![BUILTIN_EDITOR_ROLE, BUILTIN_MANAGER_ROLE]
    );
    assert_eq!(
        registry.roles_granting(ResourceType::Session, Action::Delete),
        vec![BUILTIN_MANAGER_ROLE]
    );
    assert_eq!(
        registry.roles_granting(ResourceType::Session, Action::Share),
        vec![BUILTIN_MANAGER_ROLE]
    );
    assert!(
        registry
            .roles_granting(ResourceType::File, Action::Use)
            .is_empty()
    );
    assert!(
        registry
            .roles_granting(ResourceType::File, Action::Edit)
            .is_empty()
    );
    assert_eq!(
        registry.roles_granting(ResourceType::File, Action::Delete),
        vec![BUILTIN_MANAGER_ROLE]
    );
    for resource_type in ResourceType::ALL {
        assert!(
            registry
                .roles_granting(resource_type, Action::Claim)
                .is_empty()
        );
        assert!(registry.grants(resource_type, BUILTIN_VIEWER_ROLE, Action::View));
        assert!(!registry.grants(resource_type, BUILTIN_VIEWER_ROLE, Action::Use));
    }
    assert!(!registry.grants(ResourceType::File, BUILTIN_MANAGER_ROLE, Action::Use));
    assert!(registry.grants(ResourceType::File, BUILTIN_MANAGER_ROLE, Action::Delete));
    assert!(!registry.grants(ResourceType::Session, "builtin:unknown", Action::View));
    assert_eq!(
        registry.validate_for_resource(ResourceType::Session, "builtin:unknown"),
        Err(RoleRegistryError::UnknownRole("builtin:unknown".to_owned()))
    );
}

#[test]
fn custom_roles_register_without_forking_the_compiler() {
    let mut registry = RoleRegistry::new();
    registry
        .register("custom:reviewer", [Action::View, Action::Edit])
        .expect("register custom role");
    assert!(registry.grants(ResourceType::Session, "custom:reviewer", Action::Edit));
    assert!(!registry.grants(ResourceType::File, "custom:reviewer", Action::Edit));
    assert!(registry.is_registered("custom:reviewer"));
    assert_eq!(
        registry.roles_granting(ResourceType::Session, Action::Edit),
        vec![
            BUILTIN_EDITOR_ROLE.to_owned(),
            BUILTIN_MANAGER_ROLE.to_owned(),
            "custom:reviewer".to_owned()
        ]
    );
    assert_eq!(
        registry.register("custom:reviewer", [Action::View]),
        Err(RoleRegistryError::DuplicateRole(
            "custom:reviewer".to_owned()
        ))
    );
    assert_eq!(
        registry.register("custom:claimer", [Action::Claim]),
        Err(RoleRegistryError::ClaimNotAResourceRoleAction)
    );
    assert_eq!(
        registry.register("custom:empty", [] as [Action; 0]),
        Err(RoleRegistryError::EmptyRoleActions)
    );
}

#[test]
fn workspace_shared_keeps_rbac_and_ownership_management_rules() {
    let provider = BuiltinPolicyProvider::default();
    let shared = facts(IsolationProfile::WorkspaceShared, Vec::new());
    let alice_owned = owned(ResourceType::Session, ALICE);
    let bob_owned = owned(ResourceType::Session, BOB);
    assert_eq!(
        decide(
            &provider,
            alice(Role::Viewer),
            bob_owned.clone(),
            Action::View,
            &shared
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Viewer),
            bob_owned.clone(),
            Action::Edit,
            &shared
        ),
        AuthorizationDecision::Deny
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            bob_owned.clone(),
            Action::Edit,
            &shared
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            descriptor(ResourceType::Session, None),
            Action::Delete,
            &shared
        ),
        AuthorizationDecision::Allow
    );
    // Ownership never raises the Workspace RBAC role.
    assert_eq!(
        decide(
            &provider,
            alice(Role::Viewer),
            alice_owned.clone(),
            Action::Edit,
            &shared
        ),
        AuthorizationDecision::Deny
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            alice_owned,
            Action::Share,
            &shared
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            bob_owned.clone(),
            Action::Share,
            &shared
        ),
        AuthorizationDecision::Deny
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Admin),
            bob_owned,
            Action::Share,
            &shared
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Admin),
            descriptor(ResourceType::Session, None),
            Action::Share,
            &shared
        ),
        AuthorizationDecision::Deny
    );
}

#[test]
fn owner_scoped_checks_owner_grants_and_visibility() {
    let provider = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    let alice_owned = owned(ResourceType::Session, ALICE);
    let empty = facts(IsolationProfile::OwnerScoped, Vec::new());
    for action in [Action::View, Action::Use, Action::Edit, Action::Delete] {
        assert_eq!(
            decide(
                &provider,
                bob(Role::Developer),
                alice_owned.clone(),
                action,
                &empty
            ),
            AuthorizationDecision::NotFound,
            "invisible {action}"
        );
        assert_eq!(
            decide(
                &provider,
                bob(Role::Developer),
                descriptor(ResourceType::Session, None),
                action,
                &empty
            ),
            AuthorizationDecision::Allow,
            "owner-null {action}"
        );
    }
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            alice_owned.clone(),
            Action::Delete,
            &empty
        ),
        AuthorizationDecision::Allow
    );

    let with_grant = |role_ref: &str| {
        facts(
            IsolationProfile::OwnerScoped,
            vec![grant(
                ResourceType::Session,
                Subject::principal(BOB),
                role_ref,
            )],
        )
    };
    let viewer = with_grant(BUILTIN_VIEWER_ROLE);
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::View,
            &viewer
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Use,
            &viewer
        ),
        AuthorizationDecision::Deny
    );
    let operator = with_grant(BUILTIN_OPERATOR_ROLE);
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Use,
            &operator
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Edit,
            &operator
        ),
        AuthorizationDecision::Deny
    );
    let manager = with_grant(BUILTIN_MANAGER_ROLE);
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Delete,
            &manager
        ),
        AuthorizationDecision::Allow
    );

    for expires_at in [Some(PAST.to_owned()), Some("not-a-timestamp".to_owned())] {
        let expired = facts(
            IsolationProfile::OwnerScoped,
            vec![ResourceGrant {
                expires_at,
                ..grant(
                    ResourceType::Session,
                    Subject::principal(BOB),
                    BUILTIN_MANAGER_ROLE,
                )
            }],
        );
        assert_eq!(
            decide(
                &provider,
                bob(Role::Developer),
                alice_owned.clone(),
                Action::View,
                &expired
            ),
            AuthorizationDecision::NotFound
        );
    }
    let revoked = facts(
        IsolationProfile::OwnerScoped,
        vec![ResourceGrant {
            revoked_at: Some(PAST.to_owned()),
            ..grant(
                ResourceType::Session,
                Subject::principal(BOB),
                BUILTIN_MANAGER_ROLE,
            )
        }],
    );
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::View,
            &revoked
        ),
        AuthorizationDecision::NotFound
    );
    let future = facts(
        IsolationProfile::OwnerScoped,
        vec![ResourceGrant {
            expires_at: Some(FUTURE.to_owned()),
            ..grant(
                ResourceType::Session,
                Subject::principal(BOB),
                BUILTIN_MANAGER_ROLE,
            )
        }],
    );
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Delete,
            &future
        ),
        AuthorizationDecision::Allow
    );

    // Workspace-members grants reach active human members, not service accounts.
    let members_grant = facts(
        IsolationProfile::OwnerScoped,
        vec![grant(
            ResourceType::Session,
            Subject::workspace_members(WORKSPACE_ID),
            BUILTIN_OPERATOR_ROLE,
        )],
    );
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Use,
            &members_grant
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &provider,
            service(BOB, Role::Developer),
            alice_owned.clone(),
            Action::Use,
            &members_grant
        ),
        AuthorizationDecision::NotFound
    );
    // Admin has an implicit override in owner_scoped.
    assert_eq!(
        decide(
            &provider,
            bob(Role::Admin),
            alice_owned,
            Action::Delete,
            &empty
        ),
        AuthorizationDecision::Allow
    );
}

#[test]
fn strict_profile_requires_break_glass_for_admin_visibility() {
    let provider = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);
    let bob_owned = owned(ResourceType::Session, BOB);
    let empty = facts(IsolationProfile::OwnerScopedStrict, Vec::new());
    let mut admin = alice(Role::Admin);
    assert_eq!(
        decide(
            &provider,
            admin.clone(),
            bob_owned.clone(),
            Action::View,
            &empty
        ),
        AuthorizationDecision::NotFound
    );
    admin.break_glass = Some(BreakGlassContext::new("   "));
    assert_eq!(
        decide(
            &provider,
            admin.clone(),
            bob_owned.clone(),
            Action::View,
            &empty
        ),
        AuthorizationDecision::NotFound
    );
    admin.break_glass = Some(BreakGlassContext::new("incident-42"));
    assert_eq!(
        decide(
            &provider,
            admin.clone(),
            bob_owned.clone(),
            Action::Delete,
            &empty
        ),
        AuthorizationDecision::Allow
    );
    admin.break_glass = None;
    assert_eq!(
        decide(
            &provider,
            admin.clone(),
            descriptor(ResourceType::Session, None),
            Action::Edit,
            &empty
        ),
        AuthorizationDecision::Allow
    );
    // Break-glass never raises the Workspace RBAC role.
    let mut viewer = alice(Role::Viewer);
    viewer.break_glass = Some(BreakGlassContext::new("incident-42"));
    assert_eq!(
        decide(&provider, viewer, bob_owned.clone(), Action::Edit, &empty),
        AuthorizationDecision::Deny
    );

    // Legacy workspace-members grants on owned resources are ignored in strict.
    let members_grant = facts(
        IsolationProfile::OwnerScopedStrict,
        vec![grant(
            ResourceType::Session,
            Subject::workspace_members(WORKSPACE_ID),
            BUILTIN_OPERATOR_ROLE,
        )],
    );
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            bob_owned,
            Action::View,
            &members_grant
        ),
        AuthorizationDecision::NotFound
    );
    assert_eq!(
        decide(
            &provider,
            bob(Role::Developer),
            descriptor(ResourceType::Session, None),
            Action::View,
            &members_grant
        ),
        AuthorizationDecision::Allow
    );
    // Owners keep access without break-glass and admins remain within RBAC.
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            owned(ResourceType::Session, ALICE),
            Action::Delete,
            &empty
        ),
        AuthorizationDecision::Allow
    );
}
