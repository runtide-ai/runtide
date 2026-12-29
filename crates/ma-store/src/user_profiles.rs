// SPDX-License-Identifier: Apache-2.0

//! User profiles, metadata patches, and enrollment URL persistence.

use std::collections::BTreeMap;

use serde_json::{Map, Value};
use sqlx::{FromRow, Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::attribution::ResourceAttribution;
use crate::identity_global::map_identity_function_error;
use crate::pagination::push_composite_cursor;
use crate::{Store, StoreError, map_unique_conflict};

const USER_PROFILE_COLUMNS: &str = "id, workspace_id, external_id, name, relationship, \
    trust_grants, metadata, created_at, updated_at";

/// Stored user profile row.
#[derive(Debug, Clone, FromRow)]
pub struct UserProfileRow {
    /// Profile identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Optional platform external identifier.
    pub external_id: Option<String>,
    /// Optional display name.
    pub name: Option<String>,
    /// Relationship (`external`, `resold`, or `internal`).
    pub relationship: String,
    /// Trust grant map.
    pub trust_grants: Value,
    /// Metadata map.
    pub metadata: Value,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Inputs for creating a user profile.
#[derive(Debug, Clone)]
pub struct NewUserProfile {
    /// Optional external identifier.
    pub external_id: Option<String>,
    /// Optional display name.
    pub name: Option<String>,
    /// Relationship string.
    pub relationship: String,
    /// Metadata map.
    pub metadata: Value,
}

/// Patch for updating a user profile.
#[derive(Debug, Clone, Default)]
pub struct UserProfileUpdate {
    /// Replacement external identifier: `Some(None)` clears.
    pub external_id: Option<Option<String>>,
    /// Replacement display name: `Some(None)` clears.
    pub name: Option<Option<String>>,
    /// Replacement relationship.
    pub relationship: Option<String>,
    /// Metadata merge patch; empty string values remove keys.
    pub metadata: Option<BTreeMap<String, String>>,
}

/// User profile list filters.
#[derive(Debug, Clone, Default)]
pub struct UserProfileListFilters {
    /// Whether results are ordered oldest first.
    pub ascending: bool,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor profile ID.
    pub after_id: Option<String>,
}

/// Pending public enrollment context resolved by token hash.
#[derive(Debug, Clone, FromRow)]
pub struct PendingEnrollmentRow {
    /// Enrolled user profile.
    pub user_profile_id: String,
    /// Optional external identifier.
    pub external_id: Option<String>,
    /// Optional display name.
    pub name: Option<String>,
    /// Relationship string.
    pub relationship: String,
    /// Metadata map.
    pub metadata: Value,
    /// Enrollment expiry timestamp.
    pub expires_at: OffsetDateTime,
}

/// Result of atomically consuming an enrollment URL.
#[derive(Debug, Clone, FromRow)]
pub struct CompletedEnrollment {
    /// Enrolled user profile.
    pub user_profile_id: String,
    /// Consumption timestamp.
    pub completed_at: OffsetDateTime,
}

impl Store {
    /// Creates a user profile.
    pub async fn create_user_profile(
        &self,
        id: &str,
        workspace_id: &str,
        input: &NewUserProfile,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<UserProfileRow, StoreError> {
        let attribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, UserProfileRow>(&format!(
            "INSERT INTO user_profiles \
             (id, workspace_id, external_id, name, relationship, trust_grants, metadata, \
              created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5, '{{}}'::jsonb, $6, $7) \
             RETURNING {USER_PROFILE_COLUMNS}"
        ))
        .bind(id)
        .bind(workspace_id)
        .bind(&input.external_id)
        .bind(&input.name)
        .bind(&input.relationship)
        .bind(&input.metadata)
        .bind(attribution.created_by_principal_id())
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "user profile already exists"))?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "user_profile.create",
            Some("user_profile"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one user profile.
    pub async fn get_user_profile(
        &self,
        workspace_id: &str,
        id: &str,
    ) -> Result<UserProfileRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, UserProfileRow>(&format!(
            "SELECT {USER_PROFILE_COLUMNS} FROM user_profiles \
             WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists user profiles with order and composite cursor pagination.
    pub async fn list_user_profiles(
        &self,
        workspace_id: &str,
        filters: &UserProfileListFilters,
        limit: i64,
    ) -> Result<Vec<UserProfileRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {USER_PROFILE_COLUMNS} FROM user_profiles WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        if let (Some(created_at), Some(id)) =
            (filters.after_created_at, filters.after_id.as_deref())
        {
            push_composite_cursor(&mut builder, created_at, id, filters.ascending);
        }
        if filters.ascending {
            builder.push(" ORDER BY created_at ASC, id ASC LIMIT ");
        } else {
            builder.push(" ORDER BY created_at DESC, id DESC LIMIT ");
        }
        builder.push_bind(limit);
        builder
            .build_query_as::<UserProfileRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Updates a user profile and validates the resulting relationship/name pair.
    pub async fn update_user_profile(
        &self,
        workspace_id: &str,
        id: &str,
        update: &UserProfileUpdate,
        actor: &str,
    ) -> Result<UserProfileRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, UserProfileRow>(&format!(
            "SELECT {USER_PROFILE_COLUMNS} FROM user_profiles \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let external_id = match &update.external_id {
            None => current.external_id.clone(),
            Some(value) => value.clone(),
        };
        let name = match &update.name {
            None => current.name.clone(),
            Some(value) => value.clone(),
        };
        let relationship = update
            .relationship
            .as_deref()
            .unwrap_or(current.relationship.as_str());
        if relationship == "resold" && name.as_deref().is_none_or(str::is_empty) {
            return Err(StoreError::Invalid(
                "name is required when relationship is resold".to_owned(),
            ));
        }
        let metadata = if let Some(patch) = &update.metadata {
            let mut object: Map<String, Value> =
                current.metadata.as_object().cloned().unwrap_or_default();
            for (key, value) in patch {
                if value.is_empty() {
                    object.remove(key);
                } else {
                    object.insert(key.clone(), Value::String(value.clone()));
                }
            }
            if object.len() > 16 {
                return Err(StoreError::Invalid(
                    "metadata must contain at most 16 pairs".to_owned(),
                ));
            }
            Value::Object(object)
        } else {
            current.metadata.clone()
        };
        let row = sqlx::query_as::<_, UserProfileRow>(&format!(
            "UPDATE user_profiles SET external_id = $3, name = $4, relationship = $5, \
             metadata = $6, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {USER_PROFILE_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .bind(&external_id)
        .bind(&name)
        .bind(relationship)
        .bind(&metadata)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "user_profile.update",
            Some("user_profile"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Resolves a pending, unexpired enrollment token hash in an unarchived
    /// Workspace without consuming it or requiring a Workspace context.
    pub async fn lookup_user_profile_enrollment(
        &self,
        token_hash: &[u8],
    ) -> Result<PendingEnrollmentRow, StoreError> {
        sqlx::query_as::<_, PendingEnrollmentRow>(
            "SELECT user_profile_id, external_id, name, relationship, metadata, expires_at \
             FROM runtide_user_profile_enrollment_lookup($1)",
        )
        .bind(token_hash)
        .fetch_optional(&mut *self.acquire_primary_conn().await?)
        .await
        .map_err(map_identity_function_error)?
        .ok_or(StoreError::NotFound)
    }

    /// Atomically consumes a pending, unexpired enrollment token hash and
    /// appends the completion audit record in the same statement.
    pub async fn complete_user_profile_enrollment(
        &self,
        token_hash: &[u8],
    ) -> Result<CompletedEnrollment, StoreError> {
        let request_id = crate::audit::current_request_id();
        sqlx::query_as::<_, CompletedEnrollment>(
            "SELECT user_profile_id, completed_at \
             FROM runtide_user_profile_enrollment_complete($1, $2)",
        )
        .bind(token_hash)
        .bind(request_id)
        .fetch_optional(&mut *self.acquire_primary_conn().await?)
        .await
        .map_err(map_identity_function_error)?
        .ok_or(StoreError::NotFound)
    }

    /// Persists an enrollment URL token hash for an existing user profile.
    pub async fn create_user_profile_enrollment_url(
        &self,
        id: &str,
        workspace_id: &str,
        user_profile_id: &str,
        token_hash: &[u8],
        expires_at: OffsetDateTime,
        actor: &str,
    ) -> Result<(), StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM user_profiles WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(user_profile_id)
                .fetch_optional(&mut *tx)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        sqlx::query(
            "INSERT INTO user_profile_enrollment_urls \
             (id, workspace_id, user_profile_id, token_hash, expires_at) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(user_profile_id)
        .bind(token_hash)
        .bind(expires_at)
        .execute(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "enrollment URL already exists"))?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "user_profile.enrollment_url.create",
            Some("user_profile"),
            Some(user_profile_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
