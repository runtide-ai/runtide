// SPDX-License-Identifier: Apache-2.0

use ma_domain::authorization::{
    AccessScope, Action, AuthorizationDecision, AuthorizationFacts, BUILTIN_EDITOR_ROLE,
    BUILTIN_MANAGER_ROLE, BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, BreakGlassContext,
    BuiltinPolicyProvider, IsolationProfile, PolicyProvider, ResourceDescriptor, ResourceGrant,
    ResourceType, ScopePredicate, Subject, SubjectType,
};
use ma_domain::identity::Role;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::{
    ALICE, BOB, FUTURE, NOW, PAST, WORKSPACE_ID, descriptor, facts, grant, request, subject_context,
};

fn active_expiry(expires_at: &Option<String>, now: &str) -> bool {
    let Some(expires_at) = expires_at.as_deref() else {
        return true;
    };
    let (Ok(now), Ok(expires_at)) = (
        OffsetDateTime::parse(now, &Rfc3339),
        OffsetDateTime::parse(expires_at, &Rfc3339),
    ) else {
        return false;
    };
    expires_at > now
}

fn scope_matches(
    scope: &AccessScope,
    resource: &ResourceDescriptor,
    facts: &AuthorizationFacts,
) -> bool {
    match scope {
        AccessScope::All => true,
        AccessScope::None => false,
        AccessScope::Match(predicate) => predicate_matches(predicate, resource, facts),
        AccessScope::PostFilter { .. } => {
            panic!("built-in provider must not return PostFilter")
        }
    }
}

fn predicate_matches(
    predicate: &ScopePredicate,
    resource: &ResourceDescriptor,
    facts: &AuthorizationFacts,
) -> bool {
    match predicate {
        ScopePredicate::OwnerIs(owner) => resource.owner.as_ref() == Some(owner),
        ScopePredicate::OwnerIsNull => resource.owner.is_none(),
        ScopePredicate::HasGrant {
            subjects,
            allowed_roles,
        } => facts.matching_grants.iter().any(|grant| {
            grant.workspace_id == resource.workspace_id
                && grant.resource_type == resource.resource_type
                && grant.resource_id == resource.resource_id
                && grant.revoked_at.is_none()
                && active_expiry(&grant.expires_at, &facts.now)
                && subjects.contains(&grant.grantee)
                && allowed_roles.contains(&grant.role_ref)
        }),
        ScopePredicate::Or(predicates) => predicates
            .iter()
            .any(|predicate| predicate_matches(predicate, resource, facts)),
        ScopePredicate::And(predicates) => predicates
            .iter()
            .all(|predicate| predicate_matches(predicate, resource, facts)),
    }
}

fn scenario_grants(resource_type: ResourceType, variant: u8) -> Vec<ResourceGrant> {
    let bob_grant = |role_ref: &str| grant(resource_type, Subject::principal(BOB), role_ref);
    match variant {
        0 => Vec::new(),
        1 => vec![bob_grant(BUILTIN_VIEWER_ROLE)],
        2 => vec![bob_grant(BUILTIN_MANAGER_ROLE)],
        3 => vec![grant(
            resource_type,
            Subject::workspace_members(WORKSPACE_ID),
            BUILTIN_OPERATOR_ROLE,
        )],
        4 => vec![grant(
            resource_type,
            Subject::principal(ALICE),
            BUILTIN_EDITOR_ROLE,
        )],
        5 => vec![ResourceGrant {
            expires_at: Some(PAST.to_owned()),
            ..bob_grant(BUILTIN_MANAGER_ROLE)
        }],
        6 => vec![ResourceGrant {
            revoked_at: Some(PAST.to_owned()),
            ..bob_grant(BUILTIN_MANAGER_ROLE)
        }],
        7 => vec![ResourceGrant {
            expires_at: Some("not-a-timestamp".to_owned()),
            ..bob_grant(BUILTIN_MANAGER_ROLE)
        }],
        8 => vec![ResourceGrant {
            resource_id: "res_other".to_owned(),
            ..bob_grant(BUILTIN_MANAGER_ROLE)
        }],
        9 => vec![
            bob_grant(BUILTIN_VIEWER_ROLE),
            ResourceGrant {
                expires_at: Some(FUTURE.to_owned()),
                ..bob_grant(BUILTIN_MANAGER_ROLE)
            },
        ],
        other => panic!("unknown grant scenario {other}"),
    }
}

#[test]
fn decide_matches_list_scope_for_generated_authorization_states() {
    let actions = [Action::View, Action::Use, Action::Edit, Action::Delete];
    let owners = [None, Some(BOB), Some(ALICE)];
    let break_glass_values = [
        None,
        Some(BreakGlassContext::new("incident-42")),
        Some(BreakGlassContext::new("   ")),
    ];
    let mut cases = 0u32;
    for profile in IsolationProfile::ALL {
        let provider = BuiltinPolicyProvider::for_profile(profile);
        for role in [Role::Viewer, Role::Developer, Role::Admin, Role::Owner] {
            for human_member in [true, false] {
                let mut base_subject = subject_context(BOB, role, human_member);
                for resource_type in ResourceType::ALL {
                    for owner in &owners {
                        let resource = descriptor(resource_type, owner.map(Subject::principal));
                        for action in actions {
                            for variant in 0..10u8 {
                                for break_glass in &break_glass_values {
                                    base_subject.break_glass = break_glass.clone();
                                    let mut facts =
                                        facts(profile, scenario_grants(resource_type, variant));
                                    facts.profile = profile;
                                    facts.now = NOW.to_owned();
                                    let decision = provider.decide(
                                        &request(base_subject.clone(), resource.clone(), action),
                                        &facts,
                                    );
                                    let scope =
                                        provider.list_scope(&base_subject, resource_type, action);
                                    let matches = scope_matches(&scope, &resource, &facts);
                                    assert_eq!(
                                        decision == AuthorizationDecision::Allow,
                                        matches,
                                        "mismatch profile={profile} role={role:?} human={human_member} \
                                         type={resource_type} owner={owner:?} action={action} \
                                         variant={variant} break_glass={break_glass:?} \
                                         decision={decision:?} scope={scope:?}"
                                    );
                                    cases += 1;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(
        cases > 10_000,
        "expected broad property coverage, ran {cases}"
    );
}

#[test]
fn unsupported_resource_actions_never_match_any_scope() {
    let provider = BuiltinPolicyProvider::for_profile(IsolationProfile::OwnerScoped);
    let subject = subject_context(BOB, Role::Owner, true);
    for action in [Action::Use, Action::Edit] {
        assert_eq!(
            provider.list_scope(&subject, ResourceType::File, action),
            AccessScope::None
        );
        let facts = facts(IsolationProfile::OwnerScoped, Vec::new());
        let decision = provider.decide(
            &request(
                subject.clone(),
                descriptor(ResourceType::File, None),
                action,
            ),
            &facts,
        );
        assert_eq!(decision, AuthorizationDecision::Deny);
    }
    // Owner-null with any grant scenario still cannot receive a claim scope.
    assert_eq!(
        provider.list_scope(&subject, ResourceType::Session, Action::Claim),
        AccessScope::None
    );
    assert_eq!(SubjectType::Principal.as_str(), "principal");
}
