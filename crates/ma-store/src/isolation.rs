// SPDX-License-Identifier: Apache-2.0

//! Deployment-global isolation profile marker storage (ADR 0065).
//!
//! The marker is a single global row that survives backup and restore. Startup
//! compares the local deployment profile with the marker under a row lock:
//! initialization records the local profile, tightening advances the marker
//! atomically, and weakening requires the explicit startup relaxation flag.

use std::cmp::Ordering;

use ma_domain::authorization::IsolationProfile;
use sqlx::Row;

use crate::{Store, StoreError};

/// Action performed while reconciling the local profile with the marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationStartupAction {
    /// The marker row was absent and was inserted with the local profile.
    Initialized,
    /// The marker already matched the local profile.
    Unchanged,
    /// The local profile is stricter and advanced the marker.
    Tightened,
    /// The local profile is weaker and relaxed the marker with the explicit flag.
    Relaxed,
}

/// Outcome of startup marker reconciliation for operational logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsolationStartup {
    /// Effective marker profile after reconciliation.
    pub profile: IsolationProfile,
    /// Profile configured for this process.
    pub local_profile: IsolationProfile,
    /// Profile recorded before this startup changed the marker, when any.
    pub previous_profile: Option<IsolationProfile>,
    /// Reconciliation action.
    pub action: IsolationStartupAction,
    /// Whether the marker was relaxed by this startup.
    pub relaxed: bool,
}

fn parse_marker_profile(value: &str) -> Result<IsolationProfile, StoreError> {
    IsolationProfile::parse(value).ok_or_else(|| {
        StoreError::Invalid(format!("unknown deployment isolation profile {value:?}"))
    })
}

impl Store {
    /// Reconciles the deployment isolation profile marker with `local`.
    ///
    /// Runs in one transaction under a row lock on the single marker row so
    /// concurrent startups cannot regress the marker. A missing marker is
    /// inserted; a stricter local profile advances it; a weaker local profile
    /// is refused with [`StoreError::IsolationProfileRegression`] unless
    /// `allow_relaxation` is set, in which case `previous_profile`, `relaxed_at`,
    /// and `recorded_at` are updated and [`IsolationStartup::relaxed`] is true.
    pub async fn initialize_isolation_profile(
        &self,
        local: IsolationProfile,
        allow_relaxation: bool,
    ) -> Result<IsolationStartup, StoreError> {
        let mut tx = self.begin_primary_tx().await?;
        let mut row = sqlx::query(
            "SELECT profile, previous_profile \
             FROM deployment_isolation_profile WHERE id = 1 FOR UPDATE",
        )
        .fetch_optional(&mut *tx)
        .await?;
        if row.is_none() {
            let inserted = sqlx::query(
                "INSERT INTO deployment_isolation_profile (id, profile) \
                 VALUES (1, $1) ON CONFLICT (id) DO NOTHING",
            )
            .bind(local.as_str())
            .execute(&mut *tx)
            .await?;
            if inserted.rows_affected() == 1 {
                tx.commit().await?;
                return Ok(IsolationStartup {
                    profile: local,
                    local_profile: local,
                    previous_profile: None,
                    action: IsolationStartupAction::Initialized,
                    relaxed: false,
                });
            }
            row = sqlx::query(
                "SELECT profile, previous_profile \
                 FROM deployment_isolation_profile WHERE id = 1 FOR UPDATE",
            )
            .fetch_optional(&mut *tx)
            .await?;
        }
        let Some(row) = row else {
            return Err(StoreError::IsolationProfileMarkerMissing);
        };
        let marker = parse_marker_profile(&row.try_get::<String, _>("profile")?)?;
        let stored_previous = row
            .try_get::<Option<String>, _>("previous_profile")?
            .map(|value| parse_marker_profile(&value))
            .transpose()?;
        let (action, previous_profile, relaxed) = match local.rank().cmp(&marker.rank()) {
            Ordering::Equal => (IsolationStartupAction::Unchanged, stored_previous, false),
            Ordering::Greater => {
                sqlx::query(
                    "UPDATE deployment_isolation_profile \
                     SET profile = $1, previous_profile = $2, recorded_at = now() \
                     WHERE id = 1",
                )
                .bind(local.as_str())
                .bind(marker.as_str())
                .execute(&mut *tx)
                .await?;
                (IsolationStartupAction::Tightened, Some(marker), false)
            }
            Ordering::Less => {
                if !allow_relaxation {
                    return Err(StoreError::IsolationProfileRegression { local, marker });
                }
                sqlx::query(
                    "UPDATE deployment_isolation_profile \
                     SET profile = $1, previous_profile = $2, relaxed_at = now(), \
                         recorded_at = now() \
                     WHERE id = 1",
                )
                .bind(local.as_str())
                .bind(marker.as_str())
                .execute(&mut *tx)
                .await?;
                (IsolationStartupAction::Relaxed, Some(marker), true)
            }
        };
        tx.commit().await?;
        Ok(IsolationStartup {
            profile: local,
            local_profile: local,
            previous_profile,
            action,
            relaxed,
        })
    }

    /// Reads the recorded deployment isolation profile marker.
    ///
    /// Uses the store's own pool: the application role for startup/readiness
    /// paths and the background role for the runtime heartbeat.
    pub async fn read_isolation_profile_marker(&self) -> Result<IsolationProfile, StoreError> {
        let profile = sqlx::query_scalar::<_, String>(
            "SELECT profile FROM deployment_isolation_profile WHERE id = 1",
        )
        .fetch_optional(&mut *self.acquire_primary_conn().await?)
        .await?;
        let Some(profile) = profile else {
            return Err(StoreError::IsolationProfileMarkerMissing);
        };
        parse_marker_profile(&profile)
    }
}
