// SPDX-License-Identifier: Apache-2.0

use ma_domain::authorization::{
    AccessScope, Action, AuthorizationDecision, AuthorizationFacts, BUILTIN_MANAGER_ROLE,
    BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, BreakGlassContext, BuiltinPolicyProvider,
    IsolationProfile, PolicyProvider, ResourceDescriptor, ResourceType, ScopePredicate, Subject,
    SubjectType,
};
use ma_domain::identity::Role;

use super::{
    ALICE, BOB, WORKSPACE_ID, alice, creator, descriptor, facts, grant, request, service,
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
fn share_follows_owner_grant_and_admin_override_rules() {
    let shared = BuiltinPolicyProvider::for_profile(IsolationProfile::WorkspaceShared);
    let scoped = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    let strict = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);
    let alice_owned = owned(ResourceType::Session, ALICE);
    let shared_facts = facts(IsolationProfile::WorkspaceShared, Vec::new());
    let scoped_facts = facts(IsolationProfile::OwnerScoped, Vec::new());
    let strict_facts = facts(IsolationProfile::OwnerScopedStrict, Vec::new());

    for role_ref in [
        BUILTIN_MANAGER_ROLE,
        BUILTIN_OPERATOR_ROLE,
        BUILTIN_VIEWER_ROLE,
    ] {
        let with_grant = facts(
            IsolationProfile::OwnerScoped,
            vec![grant(
                ResourceType::Session,
                Subject::principal(BOB),
                role_ref,
            )],
        );
        let expected = if role_ref == BUILTIN_MANAGER_ROLE {
            AuthorizationDecision::Allow
        } else {
            AuthorizationDecision::Deny
        };
        assert_eq!(
            decide(
                &scoped,
                bob(Role::Developer),
                alice_owned.clone(),
                Action::Share,
                &with_grant
            ),
            expected,
            "{role_ref}"
        );
    }
    assert_eq!(
        decide(
            &scoped,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Share,
            &scoped_facts
        ),
        AuthorizationDecision::NotFound
    );
    assert_eq!(
        decide(
            &shared,
            bob(Role::Developer),
            alice_owned.clone(),
            Action::Share,
            &shared_facts
        ),
        AuthorizationDecision::Deny
    );
    assert_eq!(
        decide(
            &shared,
            bob(Role::Developer),
            descriptor(ResourceType::Session, None),
            Action::Share,
            &shared_facts
        ),
        AuthorizationDecision::Deny
    );
    // Owners and admins.
    assert_eq!(
        decide(
            &scoped,
            alice(Role::Developer),
            owned(ResourceType::Session, ALICE),
            Action::Share,
            &scoped_facts
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &shared,
            bob(Role::Admin),
            alice_owned.clone(),
            Action::Share,
            &shared_facts
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &scoped,
            bob(Role::Admin),
            alice_owned.clone(),
            Action::Share,
            &scoped_facts
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &strict,
            bob(Role::Admin),
            alice_owned.clone(),
            Action::Share,
            &strict_facts
        ),
        AuthorizationDecision::NotFound
    );
    let mut admin = bob(Role::Admin);
    admin.break_glass = Some(BreakGlassContext::new("incident-42"));
    assert_eq!(
        decide(
            &strict,
            admin.clone(),
            alice_owned,
            Action::Share,
            &strict_facts
        ),
        AuthorizationDecision::Allow
    );
    assert_eq!(
        decide(
            &strict,
            admin,
            descriptor(ResourceType::Session, None),
            Action::Share,
            &strict_facts
        ),
        AuthorizationDecision::Deny
    );
    // A viewer owner still cannot share because share requires Workspace write.
    assert_eq!(
        decide(
            &shared,
            alice(Role::Viewer),
            owned(ResourceType::Session, ALICE),
            Action::Share,
            &shared_facts
        ),
        AuthorizationDecision::Deny
    );
}

#[test]
fn claim_is_limited_to_owners_creators_and_admins() {
    let owner_null = descriptor(ResourceType::Session, None);
    for profile in IsolationProfile::ALL {
        let provider = BuiltinPolicyProvider::for_profile(profile);
        let empty = facts(profile, Vec::new());
        let mut active_creator = empty.clone();
        active_creator.recorded_creator = Some(creator(ALICE, true));
        assert_eq!(
            decide(
                &provider,
                alice(Role::Developer),
                owner_null.clone(),
                Action::Claim,
                &active_creator
            ),
            AuthorizationDecision::Allow
        );
        let mut inactive_creator = empty.clone();
        inactive_creator.recorded_creator = Some(creator(ALICE, false));
        assert_eq!(
            decide(
                &provider,
                alice(Role::Developer),
                owner_null.clone(),
                Action::Claim,
                &inactive_creator
            ),
            AuthorizationDecision::Deny
        );
        assert_eq!(
            decide(
                &provider,
                alice(Role::Admin),
                owner_null.clone(),
                Action::Claim,
                &empty
            ),
            AuthorizationDecision::Allow
        );
        assert_eq!(
            decide(
                &provider,
                alice(Role::Viewer),
                owner_null.clone(),
                Action::Claim,
                &active_creator
            ),
            AuthorizationDecision::Deny
        );
        assert_eq!(
            decide(
                &provider,
                bob(Role::Developer),
                owner_null.clone(),
                Action::Claim,
                &empty
            ),
            AuthorizationDecision::Deny
        );
        let owned = owned(ResourceType::Session, ALICE);
        let expected = if profile == IsolationProfile::WorkspaceShared {
            AuthorizationDecision::Deny
        } else {
            AuthorizationDecision::NotFound
        };
        assert_eq!(
            decide(
                &provider,
                bob(Role::Developer),
                owned.clone(),
                Action::Claim,
                &active_creator
            ),
            expected
        );
        assert_eq!(
            decide(
                &provider,
                alice(Role::Developer),
                owned.clone(),
                Action::Claim,
                &active_creator
            ),
            AuthorizationDecision::Deny
        );
    }
    let mut service_creator = facts(IsolationProfile::OwnerScoped, Vec::new());
    service_creator.recorded_creator = Some(creator(BOB, true));
    assert_eq!(
        decide(
            &BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped),
            service(BOB, Role::Developer),
            descriptor(ResourceType::Session, None),
            Action::Claim,
            &service_creator
        ),
        AuthorizationDecision::Allow
    );
    // Strict admins need break-glass for an owned resource; the claim is then
    // rejected because the resource is already owned.
    let mut strict_admin = alice(Role::Admin);
    strict_admin.break_glass = Some(BreakGlassContext::new("incident-42"));
    let strict = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);
    let strict_facts = facts(IsolationProfile::OwnerScopedStrict, Vec::new());
    assert_eq!(
        decide(
            &strict,
            strict_admin.clone(),
            owned(ResourceType::Session, BOB),
            Action::Claim,
            &strict_facts
        ),
        AuthorizationDecision::Deny
    );
    strict_admin.break_glass = None;
    assert_eq!(
        decide(
            &strict,
            strict_admin,
            owned(ResourceType::Session, BOB),
            Action::Claim,
            &strict_facts
        ),
        AuthorizationDecision::NotFound
    );
}

#[test]
fn list_scope_returns_pushdown_predicates_per_profile() {
    let shared = BuiltinPolicyProvider::for_profile(IsolationProfile::WorkspaceShared);
    assert_eq!(
        shared.list_scope(&alice(Role::Viewer), ResourceType::Session, Action::View),
        AccessScope::All
    );
    assert_eq!(
        shared.list_scope(&alice(Role::Viewer), ResourceType::Session, Action::Edit),
        AccessScope::None
    );
    assert_eq!(
        shared.list_scope(&alice(Role::Developer), ResourceType::File, Action::Edit),
        AccessScope::None
    );

    let scoped = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    assert_eq!(
        scoped.list_scope(&alice(Role::Developer), ResourceType::Session, Action::View),
        AccessScope::Match(ScopePredicate::Or(vec![
            ScopePredicate::OwnerIsNull,
            ScopePredicate::OwnerIs(Subject::principal(ALICE)),
            ScopePredicate::HasGrant {
                subjects: vec![
                    Subject::principal(ALICE),
                    Subject::workspace_members(WORKSPACE_ID),
                ],
                allowed_roles: vec![
                    BUILTIN_VIEWER_ROLE.to_owned(),
                    BUILTIN_OPERATOR_ROLE.to_owned(),
                    "builtin:editor".to_owned(),
                    BUILTIN_MANAGER_ROLE.to_owned(),
                ],
            },
        ]))
    );

    let strict = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);
    let AccessScope::Match(ScopePredicate::Or(predicates)) =
        strict.list_scope(&alice(Role::Developer), ResourceType::Session, Action::View)
    else {
        panic!("expected strict owner-scoped match");
    };
    assert!(matches!(
        &predicates[2],
        ScopePredicate::HasGrant { subjects, .. }
            if subjects == &vec![Subject::principal(ALICE)]
    ));

    let admin = alice(Role::Admin);
    assert_eq!(
        scoped.list_scope(&admin, ResourceType::Session, Action::View),
        AccessScope::All
    );
    assert!(matches!(
        strict.list_scope(&admin, ResourceType::Session, Action::View),
        AccessScope::Match(_)
    ));
    let mut break_glass_admin = admin;
    break_glass_admin.break_glass = Some(BreakGlassContext::new("incident-42"));
    assert_eq!(
        strict.list_scope(&break_glass_admin, ResourceType::Session, Action::View),
        AccessScope::All
    );
    assert_eq!(
        scoped.list_scope(
            &alice(Role::Developer),
            ResourceType::Session,
            Action::Claim
        ),
        AccessScope::None
    );
    assert_eq!(
        scoped.list_scope(&alice(Role::Developer), ResourceType::File, Action::Use),
        AccessScope::None
    );

    // Service principals never carry the synthetic workspace_members subject.
    let AccessScope::Match(ScopePredicate::Or(service_predicates)) = scoped.list_scope(
        &service(ALICE, Role::Developer),
        ResourceType::Session,
        Action::View,
    ) else {
        panic!("expected owner-scoped match");
    };
    assert!(matches!(
        &service_predicates[2],
        ScopePredicate::HasGrant { subjects, .. }
            if subjects == &vec![Subject::principal(ALICE)]
    ));
}

#[test]
fn archive_cross_workspace_and_unsupported_actions_are_rejected() {
    let provider = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    let mut archived = facts(IsolationProfile::OwnerScoped, Vec::new());
    archived.workspace_archived = true;
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            owned(ResourceType::Session, ALICE),
            Action::View,
            &archived
        ),
        AuthorizationDecision::Deny
    );
    let mut other_workspace = owned(ResourceType::Session, ALICE);
    other_workspace.workspace_id = "ws_other".to_owned();
    assert_eq!(
        decide(
            &provider,
            alice(Role::Developer),
            other_workspace,
            Action::View,
            &facts(IsolationProfile::OwnerScoped, Vec::new())
        ),
        AuthorizationDecision::NotFound
    );
    let empty = facts(IsolationProfile::OwnerScoped, Vec::new());
    for action in [Action::Use, Action::Edit] {
        assert_eq!(
            decide(
                &provider,
                alice(Role::Developer),
                owned(ResourceType::File, ALICE),
                action,
                &empty
            ),
            AuthorizationDecision::Deny
        );
    }
}

#[test]
fn build_predicate_helper_keeps_strict_subject_filtering() {
    let strict = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);
    let scope = strict.list_scope(&bob(Role::Developer), ResourceType::File, Action::Delete);
    let AccessScope::Match(ScopePredicate::Or(predicates)) = scope else {
        panic!("expected match");
    };
    assert!(matches!(
        &predicates[2],
        ScopePredicate::HasGrant { subjects, allowed_roles }
            if subjects == &vec![bob_subject()]
                && allowed_roles == &vec![BUILTIN_MANAGER_ROLE.to_owned()]
    ));
    assert!(bob_subject().subject_type == SubjectType::Principal);
}

fn bob_subject() -> Subject {
    Subject::principal(BOB)
}
