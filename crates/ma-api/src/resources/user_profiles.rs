// SPDX-License-Identifier: Apache-2.0

//! User profile request/response wire types and validation rules.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::ApiError;
use crate::sessions::Present;

use super::common::invalid;

/// Maximum metadata entries on a user profile.
pub const MAX_USER_PROFILE_METADATA_PAIRS: usize = 16;
/// Maximum length of a user profile metadata key.
pub const MAX_USER_PROFILE_METADATA_KEY_CHARS: usize = 64;
/// Maximum length of a user profile metadata value.
pub const MAX_USER_PROFILE_METADATA_VALUE_CHARS: usize = 512;
/// Maximum length of `external_id` and `name`.
pub const MAX_USER_PROFILE_TEXT_CHARS: usize = 255;

/// How the entity behind a profile relates to the platform.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserProfileRelationship {
    /// Individual end-user of the platform.
    #[default]
    External,
    /// Company the platform resells Claude access to.
    Resold,
    /// Platform's own usage.
    Internal,
}

impl UserProfileRelationship {
    /// Lowercase wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::External => "external",
            Self::Resold => "resold",
            Self::Internal => "internal",
        }
    }

    /// Parses a wire spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "external" => Some(Self::External),
            "resold" => Some(Self::Resold),
            "internal" => Some(Self::Internal),
            _ => None,
        }
    }
}

/// List order for user profiles.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UserProfileListOrder {
    /// Oldest first.
    Asc,
    /// Newest first (default).
    #[default]
    Desc,
}

impl UserProfileListOrder {
    /// Lowercase wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Asc => "asc",
            Self::Desc => "desc",
        }
    }
}

/// Discriminator for a user profile object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserProfileType {
    /// The only valid user profile object type.
    UserProfile,
}

/// Discriminator for an enrollment URL object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnrollmentUrlType {
    /// The only valid enrollment URL object type.
    EnrollmentUrl,
}

/// Status of a trust grant on a user profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrustGrantStatus {
    /// Grant is active.
    Active,
    /// Grant is pending review.
    Pending,
    /// Grant was rejected.
    Rejected,
}

/// One trust grant entry on a user profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserProfileTrustGrant {
    /// Grant status.
    pub status: TrustGrantStatus,
}

fn validate_optional_text(
    value: &Option<String>,
    field: &str,
    nullable: bool,
) -> Result<(), ApiError> {
    if let Some(text) = value {
        let length = text.chars().count();
        if length == 0 || length > MAX_USER_PROFILE_TEXT_CHARS {
            return Err(invalid(format!(
                "{field} must be 1-{MAX_USER_PROFILE_TEXT_CHARS} characters{}",
                if nullable { " or null" } else { "" }
            )));
        }
    }
    Ok(())
}

fn validate_create_metadata(metadata: &BTreeMap<String, String>) -> Result<(), ApiError> {
    if metadata.len() > MAX_USER_PROFILE_METADATA_PAIRS {
        return Err(invalid(format!(
            "metadata must contain at most {MAX_USER_PROFILE_METADATA_PAIRS} pairs"
        )));
    }
    for (key, value) in metadata {
        let key_length = key.chars().count();
        if key_length == 0 || key_length > MAX_USER_PROFILE_METADATA_KEY_CHARS {
            return Err(invalid(format!(
                "metadata keys must be 1-{MAX_USER_PROFILE_METADATA_KEY_CHARS} characters"
            )));
        }
        let value_length = value.chars().count();
        if value_length == 0 || value_length > MAX_USER_PROFILE_METADATA_VALUE_CHARS {
            return Err(invalid(format!(
                "metadata.{key} must be a non-empty string of at most \
                 {MAX_USER_PROFILE_METADATA_VALUE_CHARS} characters"
            )));
        }
    }
    Ok(())
}

fn validate_metadata_patch(metadata: &BTreeMap<String, String>) -> Result<(), ApiError> {
    if metadata.len() > MAX_USER_PROFILE_METADATA_PAIRS {
        return Err(invalid(format!(
            "metadata must contain at most {MAX_USER_PROFILE_METADATA_PAIRS} pairs"
        )));
    }
    for (key, value) in metadata {
        let key_length = key.chars().count();
        if key_length == 0 || key_length > MAX_USER_PROFILE_METADATA_KEY_CHARS {
            return Err(invalid(format!(
                "metadata keys must be 1-{MAX_USER_PROFILE_METADATA_KEY_CHARS} characters"
            )));
        }
        if value.chars().count() > MAX_USER_PROFILE_METADATA_VALUE_CHARS {
            return Err(invalid(format!(
                "metadata.{key} must be at most {MAX_USER_PROFILE_METADATA_VALUE_CHARS} characters"
            )));
        }
    }
    Ok(())
}

/// Request body for creating a user profile.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateUserProfileRequest {
    /// Platform's own identifier for the user; nullable.
    #[serde(default)]
    pub external_id: Option<String>,
    /// Display name; required when `relationship` is `resold`.
    #[serde(default)]
    pub name: Option<String>,
    /// Relationship enum; omitted means `external`.
    #[serde(default)]
    pub relationship: Present<UserProfileRelationship>,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

/// Validated user profile creation values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedCreateUserProfile {
    /// Optional external identifier.
    pub external_id: Option<String>,
    /// Optional display name.
    pub name: Option<String>,
    /// Relationship.
    pub relationship: UserProfileRelationship,
    /// Metadata map.
    pub metadata: BTreeMap<String, String>,
}

impl CreateUserProfileRequest {
    /// Validates and normalizes the request.
    pub fn validate(&self) -> Result<ValidatedCreateUserProfile, ApiError> {
        validate_optional_text(&self.external_id, "external_id", true)?;
        validate_optional_text(&self.name, "name", true)?;
        let relationship = if self.relationship.present {
            self.relationship
                .value
                .ok_or_else(|| invalid("relationship must not be null"))?
        } else {
            UserProfileRelationship::External
        };
        validate_create_metadata(&self.metadata)?;
        if relationship == UserProfileRelationship::Resold && self.name.is_none() {
            return Err(invalid("name is required when relationship is resold"));
        }
        Ok(ValidatedCreateUserProfile {
            external_id: self.external_id.clone(),
            name: self.name.clone(),
            relationship,
            metadata: self.metadata.clone(),
        })
    }
}

/// Request body for updating a user profile.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateUserProfileRequest {
    /// Replacement external identifier; `null` clears it.
    #[serde(default)]
    pub external_id: Present<String>,
    /// Replacement display name; `null` clears it.
    #[serde(default)]
    pub name: Present<String>,
    /// Replacement relationship; `null` resets to `external`.
    #[serde(default)]
    pub relationship: Present<UserProfileRelationship>,
    /// Metadata merge patch; empty values remove keys.
    #[serde(default)]
    pub metadata: Present<BTreeMap<String, String>>,
}

/// Validated user profile update patch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValidatedUpdateUserProfile {
    /// Replacement external identifier: `Some(None)` clears.
    pub external_id: Option<Option<String>>,
    /// Replacement display name: `Some(None)` clears.
    pub name: Option<Option<String>>,
    /// Replacement relationship; `null` resets to `external`.
    pub relationship: Option<UserProfileRelationship>,
    /// Metadata merge patch; empty values remove keys.
    pub metadata: Option<BTreeMap<String, String>>,
}

impl UpdateUserProfileRequest {
    /// Validates and normalizes the update patch.
    pub fn validate(&self) -> Result<ValidatedUpdateUserProfile, ApiError> {
        let mut update = ValidatedUpdateUserProfile::default();
        if self.external_id.present {
            validate_optional_text(&self.external_id.value, "external_id", true)?;
            update.external_id = Some(self.external_id.value.clone());
        }
        if self.name.present {
            validate_optional_text(&self.name.value, "name", true)?;
            update.name = Some(self.name.value.clone());
        }
        if self.relationship.present {
            update.relationship = Some(
                self.relationship
                    .value
                    .unwrap_or(UserProfileRelationship::External),
            );
        }
        if self.metadata.present {
            let patch = self
                .metadata
                .value
                .as_ref()
                .ok_or_else(|| invalid("metadata must not be null"))?;
            validate_metadata_patch(patch)?;
            update.metadata = Some(patch.clone());
        }
        Ok(update)
    }
}

/// User profile wire response object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserProfileResponse {
    /// Profile identifier.
    pub id: String,
    /// Object type.
    #[serde(rename = "type")]
    pub kind: UserProfileType,
    /// Optional external identifier.
    pub external_id: Option<String>,
    /// Optional display name.
    pub name: Option<String>,
    /// Relationship.
    pub relationship: UserProfileRelationship,
    /// Trust grants keyed by grant name.
    pub trust_grants: BTreeMap<String, UserProfileTrustGrant>,
    /// Creation timestamp.
    pub created_at: String,
    /// Metadata map.
    pub metadata: BTreeMap<String, String>,
    /// Last update timestamp.
    pub updated_at: String,
}

/// Paginated user profile list response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserProfileListResponse {
    /// Profiles on this page.
    pub data: Vec<UserProfileResponse>,
    /// Cursor for the next page, or null.
    pub next_page: Option<String>,
}

/// Enrollment URL wire response object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrollmentUrlResponse {
    /// Enrollment URL under the configured server base URL.
    pub url: String,
    /// Expiry timestamp.
    pub expires_at: String,
    /// Object type.
    #[serde(rename = "type")]
    pub kind: EnrollmentUrlType,
}

/// Discriminator for public enrollment consumption objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserProfileEnrollmentType {
    /// The only valid public enrollment object type.
    UserProfileEnrollment,
}

/// Public enrollment lifecycle status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserProfileEnrollmentStatus {
    /// Token is valid and has not been consumed.
    Pending,
    /// Token was consumed by a completion request.
    Completed,
}

/// Minimal public user profile context returned while enrollment is pending.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrollmentProfileContext {
    /// Profile identifier.
    pub id: String,
    /// Optional external identifier.
    pub external_id: Option<String>,
    /// Optional display name.
    pub name: Option<String>,
    /// Relationship enum.
    pub relationship: UserProfileRelationship,
    /// Metadata map.
    pub metadata: BTreeMap<String, String>,
    /// Trust grants placeholder; always empty in the public projection.
    pub trust_grants: BTreeMap<String, UserProfileTrustGrant>,
}

/// Response body for `GET /user-profiles/enrollment/{token}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrollmentContextResponse {
    /// Object type.
    #[serde(rename = "type")]
    pub kind: UserProfileEnrollmentType,
    /// Enrollment lifecycle status.
    pub status: UserProfileEnrollmentStatus,
    /// Minimal public profile context.
    pub user_profile: EnrollmentProfileContext,
    /// Enrollment expiry timestamp.
    pub expires_at: String,
}

/// Response body for `POST /user-profiles/enrollment/{token}/complete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrollmentCompleteResponse {
    /// Object type.
    #[serde(rename = "type")]
    pub kind: UserProfileEnrollmentType,
    /// Enrollment lifecycle status.
    pub status: UserProfileEnrollmentStatus,
    /// Completed profile identifier.
    pub user_profile_id: String,
    /// Completion timestamp.
    pub completed_at: String,
}
