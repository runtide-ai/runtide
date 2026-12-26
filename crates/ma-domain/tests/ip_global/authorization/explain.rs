// SPDX-License-Identifier: Apache-2.0

use ma_domain::authorization::{
    AccessScope, Action, AuthorizationDecision, AuthorizationReason, BUILTIN_EDITOR_ROLE,
    BUILTIN_MANAGER_ROLE, BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, BreakGlassContext,
    BuiltinPolicyProvider, IsolationProfile, PolicyProvider, ResourceDescriptor, ResourceType,
    ScopePredicate, Subject,
};
use ma_domain::identity::Role;

use super::{
    ALICE, BOB, WORKSPACE_ID, alice, descriptor, facts, grant, request, service, subject_context,
};

fn owned(resource_type: ResourceType, owner: &str) -> ResourceDescriptor {
    descriptor(resource_type, Some(Subject::principal(owner)))
}

fn bob(role: Role) -> ma_domain::authorization::SubjectContext {
    subject_context(BOB, role, true)
}

fn explain(
    provider: &BuiltinPolicyProvider,
    subject: ma_domain::authorization::SubjectContext,
    resource: ResourceDescriptor,
    action: Action,
    facts: &ma_domain::authorization::AuthorizationFacts,
) -> ma_domain::authorization::AuthorizationExplanation {
    provider.explain(&request(subject, resource, action), facts)
}

#[test]
fn explain_reports_owner_grant_override_break_glass_and_denial_reasons() {
    let shared = BuiltinPolicyProvider::for_profile(IsolationProfile::WorkspaceShared);
    let scoped = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    let strict = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);
    let shared_facts = facts(IsolationProfile::WorkspaceShared, Vec::new());
    let scoped_facts = facts(IsolationProfile::OwnerScoped, Vec::new());
    let strict_facts = facts(IsolationProfile::OwnerScopedStrict, Vec::new());

    let shared_view = explain(
        &shared,
        alice(Role::Developer),
        owned(ResourceType::Session, BOB),
        Action::View,
        &shared_facts,
    );
    assert_eq!(shared_view.decision, AuthorizationDecision::Allow);
    assert_eq!(shared_view.reason, AuthorizationReason::WorkspaceShared);
    assert!(shared_view.visible);
    let null_view = explain(
        &shared,
        alice(Role::Developer),
        descriptor(ResourceType::Session, None),
        Action::View,
        &shared_facts,
    );
    assert_eq!(null_view.decision, AuthorizationDecision::Allow);
    assert_eq!(null_view.reason, AuthorizationReason::WorkspaceShared);
    assert_eq!(
        null_view.visible_via,
        Some(AuthorizationReason::WorkspaceShared)
    );

    let owner_view = explain(
        &scoped,
        alice(Role::Developer),
        owned(ResourceType::Session, ALICE),
        Action::View,
        &scoped_facts,
    );
    assert_eq!(owner_view.decision, AuthorizationDecision::Allow);
    assert_eq!(owner_view.reason, AuthorizationReason::Owner);
    assert_eq!(
        owner_view.decision,
        scoped.decide(
            &request(
                alice(Role::Developer),
                owned(ResourceType::Session, ALICE),
                Action::View
            ),
            &scoped_facts
        )
    );

    let invisible = explain(
        &scoped,
        bob(Role::Developer),
        owned(ResourceType::Session, ALICE),
        Action::View,
        &scoped_facts,
    );
    assert_eq!(invisible.decision, AuthorizationDecision::NotFound);
    assert_eq!(invisible.reason, AuthorizationReason::Invisible);
    assert!(!invisible.visible);
    assert_eq!(invisible.visible_via, None);

    let viewer_grant = facts(
        IsolationProfile::OwnerScoped,
        vec![grant(
            ResourceType::Session,
            Subject::principal(BOB),
            BUILTIN_VIEWER_ROLE,
        )],
    );
    let grant_view = explain(
        &scoped,
        bob(Role::Developer),
        owned(ResourceType::Session, ALICE),
        Action::View,
        &viewer_grant,
    );
    assert_eq!(grant_view.decision, AuthorizationDecision::Allow);
    assert_eq!(grant_view.reason, AuthorizationReason::Grant);
    assert_eq!(grant_view.visible_via, Some(AuthorizationReason::Grant));
    let grant_deny = explain(
        &scoped,
        bob(Role::Developer),
        owned(ResourceType::Session, ALICE),
        Action::Edit,
        &viewer_grant,
    );
    assert_eq!(grant_deny.decision, AuthorizationDecision::Deny);
    assert_eq!(grant_deny.reason, AuthorizationReason::Grant);
    assert!(grant_deny.visible);
    assert_eq!(grant_deny.visible_via, Some(AuthorizationReason::Grant));

    let admin_view = explain(
        &scoped,
        alice(Role::Admin),
        owned(ResourceType::Session, BOB),
        Action::View,
        &scoped_facts,
    );
    assert_eq!(admin_view.decision, AuthorizationDecision::Allow);
    assert_eq!(admin_view.reason, AuthorizationReason::AdminOverride);

    let strict_admin = explain(
        &strict,
        alice(Role::Admin),
        owned(ResourceType::Session, BOB),
        Action::View,
        &strict_facts,
    );
    assert_eq!(strict_admin.decision, AuthorizationDecision::NotFound);
    assert_eq!(strict_admin.reason, AuthorizationReason::Invisible);
    let mut break_glass_admin = alice(Role::Admin);
    break_glass_admin.break_glass = Some(BreakGlassContext::new("incident-9"));
    let strict_bg = explain(
        &strict,
        break_glass_admin,
        owned(ResourceType::Session, BOB),
        Action::View,
        &strict_facts,
    );
    assert_eq!(strict_bg.decision, AuthorizationDecision::Allow);
    assert_eq!(strict_bg.reason, AuthorizationReason::BreakGlass);
    assert_eq!(strict_bg.visible_via, Some(AuthorizationReason::BreakGlass));

    // Ownership and break-glass never elevate the Workspace RBAC role.
    let viewer_owner_edit = explain(
        &strict,
        alice(Role::Viewer),
        owned(ResourceType::Session, ALICE),
        Action::Edit,
        &strict_facts,
    );
    assert_eq!(viewer_owner_edit.decision, AuthorizationDecision::Deny);
    assert_eq!(
        viewer_owner_edit.reason,
        AuthorizationReason::WorkspaceRoleDenied
    );
    assert!(viewer_owner_edit.visible);
    assert_eq!(
        viewer_owner_edit.visible_via,
        Some(AuthorizationReason::Owner)
    );
    let mut viewer_break_glass = alice(Role::Viewer);
    viewer_break_glass.break_glass = Some(BreakGlassContext::new("incident-9"));
    let viewer_bg_edit = explain(
        &strict,
        viewer_break_glass,
        owned(ResourceType::Session, BOB),
        Action::Edit,
        &strict_facts,
    );
    assert_eq!(viewer_bg_edit.decision, AuthorizationDecision::Deny);
    assert_eq!(
        viewer_bg_edit.reason,
        AuthorizationReason::WorkspaceRoleDenied
    );
    assert!(!viewer_bg_edit.visible);
    assert_eq!(viewer_bg_edit.visible_via, None);

    let mut archived_facts = facts(IsolationProfile::OwnerScoped, Vec::new());
    archived_facts.workspace_archived = true;
    let archived = explain(
        &scoped,
        alice(Role::Developer),
        owned(ResourceType::Session, ALICE),
        Action::View,
        &archived_facts,
    );
    assert_eq!(archived.decision, AuthorizationDecision::Deny);
    assert_eq!(archived.reason, AuthorizationReason::ArchivedWorkspace);
    assert!(!archived.visible);

    let file_edit = explain(
        &scoped,
        alice(Role::Developer),
        owned(ResourceType::File, ALICE),
        Action::Edit,
        &scoped_facts,
    );
    assert_eq!(file_edit.decision, AuthorizationDecision::Deny);
    assert_eq!(file_edit.reason, AuthorizationReason::UnsupportedAction);

    let mut other_workspace = owned(ResourceType::Session, ALICE);
    other_workspace.workspace_id = "ws_other".to_owned();
    let cross = explain(
        &scoped,
        alice(Role::Developer),
        other_workspace,
        Action::View,
        &scoped_facts,
    );
    assert_eq!(cross.decision, AuthorizationDecision::NotFound);
    assert_eq!(cross.reason, AuthorizationReason::Invisible);
}

#[test]
fn list_access_explains_override_and_grant_context() {
    let shared = BuiltinPolicyProvider::for_profile(IsolationProfile::WorkspaceShared);
    let scoped = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    let strict = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScopedStrict);

    let shared_access =
        shared.list_access(&alice(Role::Developer), ResourceType::Session, Action::View);
    assert_eq!(shared_access.scope, AccessScope::All);
    assert_eq!(
        shared_access.reason,
        Some(AuthorizationReason::WorkspaceShared)
    );
    assert!(shared_access.grant_subjects.is_empty());

    let admin_access = scoped.list_access(&alice(Role::Admin), ResourceType::Session, Action::View);
    assert_eq!(admin_access.scope, AccessScope::All);
    assert_eq!(
        admin_access.reason,
        Some(AuthorizationReason::AdminOverride)
    );

    let strict_admin = strict.list_access(&alice(Role::Admin), ResourceType::Session, Action::View);
    assert!(matches!(strict_admin.scope, AccessScope::Match(_)));
    assert_eq!(strict_admin.reason, None);
    let mut admin_bg = alice(Role::Admin);
    admin_bg.break_glass = Some(BreakGlassContext::new("incident-9"));
    let strict_bg = strict.list_access(&admin_bg, ResourceType::Session, Action::View);
    assert_eq!(strict_bg.scope, AccessScope::All);
    assert_eq!(strict_bg.reason, Some(AuthorizationReason::BreakGlass));

    let human = scoped.list_access(&bob(Role::Developer), ResourceType::Session, Action::View);
    assert_eq!(
        human.scope,
        AccessScope::Match(ScopePredicate::Or(vec![
            ScopePredicate::OwnerIsNull,
            ScopePredicate::OwnerIs(Subject::principal(BOB)),
            ScopePredicate::HasGrant {
                subjects: vec![
                    Subject::principal(BOB),
                    Subject::workspace_members(WORKSPACE_ID),
                ],
                allowed_roles: vec![
                    BUILTIN_VIEWER_ROLE.to_owned(),
                    BUILTIN_OPERATOR_ROLE.to_owned(),
                    BUILTIN_EDITOR_ROLE.to_owned(),
                    BUILTIN_MANAGER_ROLE.to_owned(),
                ],
            },
        ]))
    );
    assert_eq!(
        human.grant_subjects,
        vec![
            Subject::principal(BOB),
            Subject::workspace_members(WORKSPACE_ID)
        ]
    );
    assert_eq!(human.grant_allowed_roles.len(), 4);

    let strict_human =
        strict.list_access(&bob(Role::Developer), ResourceType::Session, Action::View);
    assert_eq!(strict_human.grant_subjects, vec![Subject::principal(BOB)]);
    let service_access = scoped.list_access(
        &service(BOB, Role::Developer),
        ResourceType::Session,
        Action::View,
    );
    assert_eq!(service_access.grant_subjects, vec![Subject::principal(BOB)]);

    let denied = scoped.list_access(&alice(Role::Viewer), ResourceType::Session, Action::Edit);
    assert_eq!(denied.scope, AccessScope::None);
    assert_eq!(
        denied.reason,
        Some(AuthorizationReason::WorkspaceRoleDenied)
    );
    let file_edit = scoped.list_access(&alice(Role::Developer), ResourceType::File, Action::Edit);
    assert_eq!(file_edit.scope, AccessScope::None);
    assert_eq!(
        file_edit.reason,
        Some(AuthorizationReason::UnsupportedAction)
    );
    let claim = scoped.list_access(
        &alice(Role::Developer),
        ResourceType::Session,
        Action::Claim,
    );
    assert_eq!(claim.scope, AccessScope::None);
    assert_eq!(claim.reason, None);
}
