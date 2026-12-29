// SPDX-License-Identifier: Apache-2.0

//! Startup marker reconciliation and the runtime isolation profile heartbeat.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ma_domain::authorization::IsolationProfile;
use ma_store::isolation::{IsolationStartup, IsolationStartupAction};
use ma_store::{Store, StoreError};
use thiserror::Error;

use crate::config::Config;
use ma_runtime::isolation::{IsolationGuard, IsolationObservation};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
const MARKER_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Errors returned while reconciling the durable isolation profile marker at startup.
#[derive(Debug, Error)]
pub enum IsolationError {
    /// The local isolation profile is weaker than the durable marker and relaxation was not allowed.
    #[error(
        "refusing to start: local isolation profile {local} is weaker than the database marker {marker}; restart with a matching profile or the explicit --allow-isolation-profile-relaxation flag for an intentional downgrade"
    )]
    Regression {
        /// Local profile configured for this process.
        local: IsolationProfile,
        /// Durable marker recorded in the database.
        marker: IsolationProfile,
    },
    /// Initializing the isolation profile marker failed.
    #[error("initialize deployment isolation profile marker: {0}")]
    Store(#[from] StoreError),
}

/// Reconciles the startup marker and emits its operational log.
pub(super) async fn reconcile_startup(
    store: &Store,
    config: &Config,
    allow_relaxation: bool,
) -> Result<(), IsolationError> {
    reconcile_startup_with(
        allow_relaxation,
        store.initialize_isolation_profile(config.http.isolation_profile, allow_relaxation),
    )
    .await
}

/// Reconciles the startup marker supplied by `initialize` and emits its operational log.
pub async fn reconcile_startup_with<Fut>(
    allow_relaxation: bool,
    initialize: Fut,
) -> Result<(), IsolationError>
where
    Fut: Future<Output = Result<IsolationStartup, StoreError>>,
{
    let startup = initialize_marker(allow_relaxation, initialize).await?;
    log_startup(&startup);
    Ok(())
}

/// Reconciles the startup marker, returning a clear error when relaxing
/// requires the explicit flag.
pub async fn initialize_marker<Fut>(
    allow_relaxation: bool,
    initialize: Fut,
) -> Result<IsolationStartup, IsolationError>
where
    Fut: Future<Output = Result<IsolationStartup, StoreError>>,
{
    match initialize.await {
        Ok(startup) => Ok(startup),
        Err(StoreError::IsolationProfileRegression { local, marker }) => {
            tracing::error!(
                local_profile = %local,
                db_marker = %marker,
                allow_relaxation_flag = allow_relaxation,
                reason = "local_profile_weaker_than_database_marker",
                "refusing to start: isolation profile is weaker than the database marker"
            );
            Err(IsolationError::Regression { local, marker })
        }
        Err(error) => Err(IsolationError::Store(error)),
    }
}

/// Emits the structured operational startup log for marker reconciliation.
fn log_startup(startup: &IsolationStartup) {
    let previous_profile = startup.previous_profile.map(|profile| profile.as_str());
    match startup.action {
        IsolationStartupAction::Initialized => tracing::info!(
            profile = %startup.profile,
            ?previous_profile,
            relaxed = false,
            reason = "marker_missing",
            "isolation profile marker initialized"
        ),
        IsolationStartupAction::Unchanged => tracing::info!(
            profile = %startup.profile,
            ?previous_profile,
            relaxed = false,
            reason = "profile_matches_marker",
            "isolation profile marker verified"
        ),
        IsolationStartupAction::Tightened => tracing::info!(
            profile = %startup.profile,
            ?previous_profile,
            relaxed = false,
            reason = "stricter_local_profile",
            "isolation profile marker tightened"
        ),
        IsolationStartupAction::Relaxed => tracing::warn!(
            profile = %startup.profile,
            ?previous_profile,
            relaxed = true,
            allow_relaxation_flag = true,
            reason = "explicit_startup_flag",
            "isolation profile marker relaxed with --allow-isolation-profile-relaxation"
        ),
    }
}

/// Runs the background marker heartbeat task until shutdown.
pub(super) async fn run_heartbeat(
    store: Store,
    guard: Arc<IsolationGuard>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    run_heartbeat_loop(
        guard,
        shutdown,
        HEARTBEAT_INTERVAL,
        MARKER_READ_TIMEOUT,
        move || {
            let store = store.clone();
            async move { store.read_isolation_profile_marker().await }
        },
    )
    .await;
}

/// Reads the marker with `read_marker` until shutdown and feeds the guard.
pub async fn run_heartbeat_loop<R, Fut>(
    guard: Arc<IsolationGuard>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    interval: Duration,
    read_timeout: Duration,
    read_marker: R,
) where
    R: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = Result<IsolationProfile, StoreError>> + Send + 'static,
{
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut previous_read_failed = false;
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {}
        }
        let (observation, read_failed) =
            match tokio::time::timeout(read_timeout, read_marker()).await {
                Ok(Ok(db_marker)) => (guard.classify_marker(db_marker), false),
                Ok(Err(error)) => {
                    log_heartbeat_read_failure(previous_read_failed, &error.to_string());
                    (IsolationObservation::ReadFailed, true)
                }
                Err(_) => {
                    if previous_read_failed {
                        tracing::debug!(
                            timeout_secs = read_timeout.as_secs(),
                            "isolation profile marker heartbeat read timed out"
                        );
                    } else {
                        tracing::warn!(
                            timeout_secs = read_timeout.as_secs(),
                            reason = "marker_read_timeout",
                            "isolation profile marker heartbeat read timed out"
                        );
                    }
                    (IsolationObservation::ReadFailed, true)
                }
            };
        previous_read_failed = read_failed;
        guard.observe(observation, Instant::now());
    }
}

fn log_heartbeat_read_failure(previous_failed: bool, error: &str) {
    if previous_failed {
        tracing::debug!(
            %error,
            "isolation profile marker heartbeat read failed"
        );
    } else {
        tracing::warn!(
            %error,
            reason = "marker_read_failed",
            "isolation profile marker heartbeat read failed"
        );
    }
}
