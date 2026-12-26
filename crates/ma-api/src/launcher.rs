// SPDX-License-Identifier: Apache-2.0

//! Wire contract for the closed internal launcher API (`/internal/launcher/**`).
//!
//! Both `ma-server` and `ma-worker-launcher` serialize and deserialize these
//! exact shapes so field names, RFC 3339 timestamps, and unknown-field
//! rejection cannot drift across the HTTP seam.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::format_timestamp;

/// Default batch size for `POST /internal/launcher/claims`.
pub const DEFAULT_CLAIM_LIMIT: i64 = 4;
/// Maximum batch size for `POST /internal/launcher/claims`.
pub const MAX_CLAIM_LIMIT: i64 = 8;
/// Default page size for `GET /internal/launcher/snapshot`.
pub const DEFAULT_SNAPSHOT_LIMIT: i64 = 200;
/// Maximum page size for `GET /internal/launcher/snapshot`.
pub const MAX_SNAPSHOT_LIMIT: i64 = 500;

/// Request body for `POST /internal/launcher/claims`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimsRequestBody {
    /// Requested claim batch size; clamped by the server to `1..=8`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_saturating_opt_i64"
    )]
    pub limit: Option<i64>,
    /// Stable launcher identity recorded as lease owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_owner: Option<String>,
}

/// Request body for `POST /internal/launcher/launches/{launch_request_id}/reports`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportRequestBody {
    /// Plaintext lease token returned by `/claims`.
    pub lease_token: String,
    /// Lifecycle report event name (`worker_started`, `adopted`, `progress`, etc.).
    pub event: String,
    /// Optional worker identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    /// Optional provider resource reference.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_ref: Option<String>,
    /// Optional closed-set error code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// Optional bounded error message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

/// Request body for `POST /internal/launcher/launches/{launch_request_id}/credentials`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRequestBody {
    /// Plaintext lease token returned by `/claims`.
    pub lease_token: String,
    /// Optional worker identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    /// Whether this request rotates an existing active credential.
    #[serde(default)]
    pub rotate: Option<bool>,
}

/// Query parameters for `GET /internal/launcher/snapshot`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotQueryParams {
    /// Requested page size; clamped by the server to `1..=500`.
    pub limit: i64,
    /// Optional opaque keyset cursor from a previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// One claimed launch row in [`ClaimBatchResponse`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedLaunchWire {
    /// Launch request id.
    pub launch_request_id: String,
    /// Workspace id.
    pub workspace_id: String,
    /// Environment id.
    pub environment_id: String,
    /// Desired-state revision.
    pub revision: i64,
    /// Profile name.
    pub profile: String,
    /// Server launch state wire spelling.
    pub state: String,
    /// Whether this claim is for cleanup-only confirmation.
    pub cleanup_only: bool,
    /// Worker id recorded on the launch row.
    pub worker_id: Option<String>,
    /// Provider reference recorded on the launch row.
    pub provider_ref: Option<String>,
    /// One-time plaintext lease token.
    pub lease_token: String,
    /// Lease owner recorded on the row.
    pub lease_owner: Option<String>,
    /// Monotonic lease generation.
    pub lease_generation: i64,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
    /// Lease expiry timestamp.
    #[serde(default, with = "rfc3339_opt")]
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Server-computed next retry timestamp.
    #[serde(default, with = "rfc3339_opt")]
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Cumulative attempt count.
    pub attempt_count: i32,
    /// Consecutive failure count.
    pub consecutive_failures: i32,
    /// Last failure code.
    pub last_error_code: Option<String>,
    /// Last failure message.
    pub last_error_message: Option<String>,
    /// Whether an active launch credential exists.
    pub credential_active: bool,
    /// Provider labels from the server row.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

/// Response body for `POST /internal/launcher/claims`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimBatchResponse {
    /// Claimed launches in server order.
    pub launches: Vec<ClaimedLaunchWire>,
    /// Global requested queue depth.
    pub queue_depth: i64,
    /// Global active launch count.
    pub global_active: i64,
    /// Global active cap.
    pub global_cap: i64,
}

/// Response body for `POST /internal/launcher/launches/{launch_request_id}/reports`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportResponseWire {
    /// Current launch state wire spelling.
    pub state: String,
    /// Cumulative attempt count.
    pub attempt_count: i32,
    /// Consecutive failure count.
    pub consecutive_failures: i32,
    /// Next retry timestamp.
    #[serde(default, with = "rfc3339_opt")]
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
    /// Lease expiry timestamp.
    #[serde(default, with = "rfc3339_opt")]
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Lease generation after the report.
    pub lease_generation: i64,
    /// Whether provider cleanup is still required.
    pub cleanup_required: bool,
    /// Last failure code.
    pub last_error_code: Option<String>,
    /// Last failure message.
    pub last_error_message: Option<String>,
}

/// Response body for `POST /internal/launcher/launches/{launch_request_id}/credentials`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialResponseWire {
    /// Launch request id.
    pub launch_request_id: String,
    /// Credential id.
    pub credential_id: String,
    /// Plaintext worker credential, returned once.
    pub environment_key: String,
    /// Environment id.
    pub environment_id: String,
    /// Revoked prior credential id, if any.
    pub revoked_credential_id: Option<String>,
    /// Issue timestamp.
    #[serde(with = "rfc3339")]
    pub issued_at: OffsetDateTime,
}

/// One launch row in [`SnapshotResponseWire`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRowWire {
    /// Launch request id.
    pub launch_request_id: String,
    /// Workspace id.
    pub workspace_id: String,
    /// Environment id.
    pub environment_id: String,
    /// Desired-state revision.
    pub revision: i64,
    /// Profile name.
    pub profile: String,
    /// Launch state wire spelling.
    pub state: String,
    /// Whether this is the current launch for the Environment.
    pub is_current: bool,
    /// Desired state wire spelling.
    pub desired_state: String,
    /// Effective desired state after gates.
    pub effective_desired_state: String,
    /// Archive state gate.
    pub state_gate: String,
    /// Whether provider cleanup is pending.
    pub cleanup_required: bool,
    /// Blocking predecessor launch id.
    pub blocked_by_launch_id: Option<String>,
    /// Recorded worker id.
    pub worker_id: Option<String>,
    /// Recorded provider reference.
    pub provider_ref: Option<String>,
    /// Provider labels recorded on the row.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Next retry timestamp.
    #[serde(default, with = "rfc3339_opt")]
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Lease expiry timestamp.
    #[serde(default, with = "rfc3339_opt")]
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Whether an active launch credential exists.
    pub credential_active: bool,
    /// Latest launch-credential presence observation for the Environment.
    #[serde(default, with = "rfc3339_opt")]
    pub presence_last_seen_at: Option<OffsetDateTime>,
    /// Request timestamp.
    #[serde(with = "rfc3339")]
    pub requested_at: OffsetDateTime,
    /// Last update timestamp.
    #[serde(with = "rfc3339")]
    pub updated_at: OffsetDateTime,
}

/// Response body for `GET /internal/launcher/snapshot`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotResponseWire {
    /// Snapshot rows.
    pub launches: Vec<SnapshotRowWire>,
    /// Opaque cursor for the next page, if more rows exist.
    pub next_cursor: Option<String>,
    /// Server timestamp for the snapshot.
    #[serde(with = "rfc3339")]
    pub server_time: OffsetDateTime,
}

impl fmt::Debug for ReportRequestBody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReportRequestBody")
            .field("lease_token", &"<redacted>")
            .field("event", &self.event)
            .field("worker_id", &self.worker_id)
            .field("provider_ref", &self.provider_ref)
            .field("error_code", &self.error_code)
            .field("error_message", &self.error_message)
            .finish()
    }
}

impl fmt::Debug for CredentialRequestBody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialRequestBody")
            .field("lease_token", &"<redacted>")
            .field("worker_id", &self.worker_id)
            .field("rotate", &self.rotate)
            .finish()
    }
}

impl fmt::Debug for ClaimedLaunchWire {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClaimedLaunchWire")
            .field("launch_request_id", &self.launch_request_id)
            .field("workspace_id", &self.workspace_id)
            .field("environment_id", &self.environment_id)
            .field("revision", &self.revision)
            .field("profile", &self.profile)
            .field("state", &self.state)
            .field("cleanup_only", &self.cleanup_only)
            .field("worker_id", &self.worker_id)
            .field("provider_ref", &self.provider_ref)
            .field("lease_token", &"<redacted>")
            .field("lease_owner", &self.lease_owner)
            .field("lease_generation", &self.lease_generation)
            .field("lease_ttl_seconds", &self.lease_ttl_seconds)
            .field("lease_expires_at", &self.lease_expires_at)
            .field("next_attempt_at", &self.next_attempt_at)
            .field("attempt_count", &self.attempt_count)
            .field("consecutive_failures", &self.consecutive_failures)
            .field("last_error_code", &self.last_error_code)
            .field("last_error_message", &self.last_error_message)
            .field("credential_active", &self.credential_active)
            .field("labels", &self.labels)
            .finish()
    }
}

impl fmt::Debug for CredentialResponseWire {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialResponseWire")
            .field("launch_request_id", &self.launch_request_id)
            .field("credential_id", &self.credential_id)
            .field("environment_key", &"<redacted>")
            .field("environment_id", &self.environment_id)
            .field("revoked_credential_id", &self.revoked_credential_id)
            .field("issued_at", &self.issued_at)
            .finish()
    }
}

/// Parses an RFC 3339 wire timestamp.
pub fn parse_timestamp(value: &str) -> Result<OffsetDateTime, String> {
    OffsetDateTime::parse(value, &Rfc3339).map_err(|_| format!("invalid timestamp {value:?}"))
}

fn deserialize_saturating_opt_i64<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(num)) => {
            if let Some(signed) = num.as_i64() {
                Ok(Some(signed))
            } else if let Some(unsigned) = num.as_u64() {
                Ok(Some(i64::try_from(unsigned).unwrap_or(i64::MAX)))
            } else {
                Err(D::Error::custom("limit must be an integer"))
            }
        }
        Some(_) => Err(D::Error::custom("limit must be an integer")),
    }
}

mod rfc3339 {
    use super::{
        DeError, Deserialize, Deserializer, OffsetDateTime, Serializer, format_timestamp,
        parse_timestamp,
    };

    pub(super) fn serialize<S>(value: &OffsetDateTime, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format_timestamp(*value))
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<OffsetDateTime, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = String::deserialize(deserializer)?;
        parse_timestamp(&text).map_err(D::Error::custom)
    }
}

mod rfc3339_opt {
    use super::{
        DeError, Deserialize, Deserializer, OffsetDateTime, Serializer, format_timestamp,
        parse_timestamp,
    };

    pub(super) fn serialize<S>(
        value: &Option<OffsetDateTime>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(ts) => serializer.serialize_some(&format_timestamp(*ts)),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Option<OffsetDateTime>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = Option::<String>::deserialize(deserializer)?;
        text.map(|raw| parse_timestamp(&raw))
            .transpose()
            .map_err(D::Error::custom)
    }
}
