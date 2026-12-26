// SPDX-License-Identifier: Apache-2.0

//! Test helper for constructing workspace-shared `ResourceAccess` fixtures.

use ma_domain::authorization::{
    AuthorizationContext, CredentialKind, IsolationProfile, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::resource_access::ResourceAccess;
use ma_store::sessions::SessionRow;
use ma_store::{Store, StoreError};

/// Owned storage backing a `ResourceAccess` fixture for `workspace_shared` tests.
pub struct SharedAccessFixture {
    subject: SubjectContext,
    context: AuthorizationContext,
    actor: String,
}

impl SharedAccessFixture {
    /// Builds a workspace-shared admin access fixture for `workspace_id` and `actor`.
    pub fn new(workspace_id: &str, actor: &str) -> Self {
        let primary = Subject::principal("prin_test");
        Self {
            subject: SubjectContext {
                workspace_id: workspace_id.to_owned(),
                primary: primary.clone(),
                effective_subjects: vec![primary, Subject::workspace_members(workspace_id)],
                workspace_role: Role::Admin,
                scopes: Role::Admin.scopes().into(),
                break_glass: None,
            },
            context: AuthorizationContext {
                credential: CredentialKind::ServiceKey,
                request_id: None,
            },
            actor: actor.to_owned(),
        }
    }

    /// Borrows the `ResourceAccess` view for authorized store methods.
    pub fn as_access(&self) -> ResourceAccess<'_> {
        ResourceAccess {
            subject: &self.subject,
            context: &self.context,
            profile: IsolationProfile::WorkspaceShared,
            actor: &self.actor,
            user_id: None,
        }
    }

    /// Archives a session using workspace-shared admin test access.
    pub async fn archive_session(
        store: &Store,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionRow, StoreError> {
        let access = Self::new(workspace_id, "test");
        store
            .authorized_archive_session(&access.as_access(), session_id)
            .await
    }

    /// Deletes a session using workspace-shared admin test access.
    pub async fn delete_session(
        store: &Store,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<String, StoreError> {
        let access = Self::new(workspace_id, "test");
        store
            .authorized_delete_session(&access.as_access(), session_id)
            .await
    }
}
