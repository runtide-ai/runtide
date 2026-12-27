// SPDX-License-Identifier: Apache-2.0

//! `SubjectContext::from_principal_facts` invariant tests.

use ma_domain::authorization::{BreakGlassContext, ScopeSet, Subject, SubjectContext};
use ma_domain::identity::Role;

#[test]
fn active_human_member_includes_workspace_members() {
    let primary = Subject::principal("prin_alice");
    let context = SubjectContext::from_principal_facts(
        "ws_authz",
        primary.clone(),
        Role::Developer,
        Role::Developer.scopes().into(),
        None,
        true,
    );
    assert_eq!(context.workspace_id, "ws_authz");
    assert_eq!(context.primary, primary);
    assert_eq!(
        context.effective_subjects,
        vec![primary, Subject::workspace_members("ws_authz")]
    );
}

#[test]
fn non_human_principal_keeps_primary_only() {
    let primary = Subject::principal("prin_service");
    let context = SubjectContext::from_principal_facts(
        "ws_authz",
        primary.clone(),
        Role::Viewer,
        Role::Viewer.scopes().into(),
        None,
        false,
    );
    assert_eq!(context.effective_subjects, vec![primary]);
}

#[test]
fn constructor_is_idempotent_from_resolved_facts() {
    let primary = Subject::principal("prin_alice");
    let scopes: ScopeSet = Role::Owner.scopes().into();
    let break_glass = Some(BreakGlassContext::new("incident-7"));
    let first = SubjectContext::from_principal_facts(
        "ws_authz",
        primary.clone(),
        Role::Owner,
        scopes.clone(),
        break_glass.clone(),
        true,
    );
    let second = SubjectContext::from_principal_facts(
        first.workspace_id.clone(),
        first.primary.clone(),
        first.workspace_role,
        first.scopes.clone(),
        first.break_glass.clone(),
        true,
    );
    assert_eq!(first, second);
    assert_eq!(
        second.effective_subjects,
        vec![primary, Subject::workspace_members("ws_authz")]
    );
}
