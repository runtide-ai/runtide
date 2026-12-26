// SPDX-License-Identifier: Apache-2.0

//! Authorization core domain tests: types, role matrix, decision order, and
//! the decide/list_scope consistency property.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

mod accessors;
mod boundaries;
mod explain;
mod policy;
mod property;

use ma_domain::authorization::{
    Action, AuthorizationContext, AuthorizationFacts, AuthorizationRequest, CreatorFacts,
    CredentialKind, IsolationProfile, ResourceDescriptor, ResourceGrant, ResourceType, ScopeSet,
    Subject, SubjectContext,
};
use ma_domain::identity::Role;

pub(super) const WORKSPACE_ID: &str = "ws_authz";
pub(super) const ALICE: &str = "prin_alice";
pub(super) const BOB: &str = "prin_bob";
pub(super) const NOW: &str = "2030-01-01T00:00:00Z";
pub(super) const FUTURE: &str = "2031-01-01T00:00:00Z";
pub(super) const PAST: &str = "2029-01-01T00:00:00Z";

pub(super) fn subject_context(
    principal_id: &str,
    role: Role,
    human_member: bool,
) -> SubjectContext {
    let primary = Subject::principal(principal_id);
    let mut effective_subjects = vec![primary.clone()];
    if human_member {
        effective_subjects.push(Subject::workspace_members(WORKSPACE_ID));
    }
    let scopes: ScopeSet = role.scopes().into();
    SubjectContext {
        workspace_id: WORKSPACE_ID.to_owned(),
        primary,
        effective_subjects,
        workspace_role: role,
        scopes,
        break_glass: None,
    }
}

pub(super) fn alice(role: Role) -> SubjectContext {
    subject_context(ALICE, role, true)
}

pub(super) fn service(principal_id: &str, role: Role) -> SubjectContext {
    subject_context(principal_id, role, false)
}

pub(super) fn descriptor(
    resource_type: ResourceType,
    owner: Option<Subject>,
) -> ResourceDescriptor {
    ResourceDescriptor {
        workspace_id: WORKSPACE_ID.to_owned(),
        resource_type,
        resource_id: "res_1".to_owned(),
        owner,
    }
}

pub(super) fn request(
    subject: SubjectContext,
    resource: ResourceDescriptor,
    action: Action,
) -> AuthorizationRequest {
    AuthorizationRequest {
        subject,
        resource,
        action,
        context: AuthorizationContext {
            credential: CredentialKind::HumanOidc,
            request_id: Some("req_1".to_owned()),
        },
    }
}

pub(super) fn facts(profile: IsolationProfile, grants: Vec<ResourceGrant>) -> AuthorizationFacts {
    AuthorizationFacts {
        profile,
        workspace_archived: false,
        matching_grants: grants,
        recorded_creator: None,
        now: NOW.to_owned(),
    }
}

pub(super) fn grant(
    resource_type: ResourceType,
    grantee: Subject,
    role_ref: &str,
) -> ResourceGrant {
    ResourceGrant {
        id: "grnt_1".to_owned(),
        workspace_id: WORKSPACE_ID.to_owned(),
        resource_type,
        resource_id: "res_1".to_owned(),
        grantee,
        role_ref: role_ref.to_owned(),
        created_by_principal_id: ALICE.to_owned(),
        created_at: PAST.to_owned(),
        expires_at: None,
        revoked_at: None,
        revoked_by_principal_id: None,
    }
}

pub(super) fn creator(principal_id: &str, active: bool) -> CreatorFacts {
    CreatorFacts {
        principal_id: principal_id.to_owned(),
        active,
    }
}
