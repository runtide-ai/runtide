// SPDX-License-Identifier: Apache-2.0

//! Attachment cleanup attempts: final memory sync, provider absence, forced work stop.

use std::sync::Arc;
use std::time::Duration;

use secrecy::ExposeSecret;
use tokio::sync::{Mutex, mpsc};
use tracing::warn;

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::WorkerConfig;
use crate::resources::HydratedResources;
use crate::sandbox::Sandbox;

use super::attachment::{
    CleanupResult, CleanupShared, ControlMessage, StopReason, StopSlot, heartbeat_stopped,
    mark_heartbeat_stopped,
};

const FINAL_MEMORY_SYNC_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn spawn_cleanup_attempt(
    client: WorkerClient,
    config: WorkerConfig,
    work: WorkItem,
    sandbox: Option<Arc<dyn Sandbox>>,
    shared: Arc<Mutex<CleanupShared>>,
    stop_reason: StopReason,
    control_tx: mpsc::Sender<ControlMessage>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let attempt = tokio::spawn(run_cleanup_attempt(
            client,
            config,
            work,
            sandbox,
            shared,
            stop_reason,
        ));
        let result = match attempt.await {
            Ok(result) => result,
            Err(error) => CleanupResult {
                sandbox_error: Some(WorkerError::InvalidResponse(format!(
                    "cleanup task panicked: {error}"
                ))),
                sync_error: None,
                stop_error: None,
            },
        };
        let _ = control_tx
            .send(ControlMessage::CleanupFinished(Box::new(result)))
            .await;
    })
}

async fn run_cleanup_attempt(
    client: WorkerClient,
    config: WorkerConfig,
    work: WorkItem,
    sandbox: Option<Arc<dyn Sandbox>>,
    shared: Arc<Mutex<CleanupShared>>,
    stop_reason: StopReason,
) -> CleanupResult {
    let (mut hydrated, stop_attempt, sandbox_cleaned) = prepare_cleanup(&shared).await;
    sync_final_memory_if_needed(
        &client,
        &work,
        sandbox.as_ref(),
        hydrated.as_mut(),
        stop_reason,
        &shared,
    )
    .await;
    let sandbox_error =
        cleanup_sandbox_containers(&config, sandbox.as_ref(), sandbox_cleaned, &shared).await;
    let stop_error = stop_work_if_needed(&client, &config, &work, stop_attempt, &shared).await;
    if let Some(error) = sandbox_error {
        return CleanupResult {
            sandbox_error: Some(error),
            sync_error: None,
            stop_error,
        };
    }
    if let Some(error) = stop_error {
        return CleanupResult {
            sandbox_error: None,
            sync_error: None,
            stop_error: Some(error),
        };
    }
    let sync_error = shared.lock().await.sync_error.take();
    CleanupResult {
        sandbox_error: None,
        sync_error,
        stop_error: None,
    }
}

async fn prepare_cleanup(
    shared: &Mutex<CleanupShared>,
) -> (Option<HydratedResources>, Option<StopSlot>, bool) {
    let mut state = shared.lock().await;
    let hydrated = state.hydrated.take();
    let stop_attempt = begin_force_stop(&mut state);
    let sandbox_cleaned = state.sandbox_cleaned;
    (hydrated, stop_attempt, sandbox_cleaned)
}

fn begin_force_stop(state: &mut CleanupShared) -> Option<StopSlot> {
    if !state.force_stop || state.stop_confirmed {
        return None;
    }
    if state.stop_attempted && heartbeat_stopped(&state.stop_slot) {
        state.stop_confirmed = true;
        return None;
    }
    state.stop_attempted = true;
    Some(state.stop_slot.clone())
}

async fn sync_final_memory_if_needed(
    client: &WorkerClient,
    work: &WorkItem,
    sandbox: Option<&Arc<dyn Sandbox>>,
    hydrated: Option<&mut HydratedResources>,
    stop_reason: StopReason,
    shared: &Mutex<CleanupShared>,
) {
    let (Some(sandbox), Some(hydrated)) = (sandbox, hydrated) else {
        return;
    };
    if matches!(stop_reason, StopReason::Failure | StopReason::ClaimFailed) {
        return;
    }
    match final_sync_memory(client, work, sandbox.as_ref(), hydrated).await {
        Ok(()) => {}
        Err(error) if stop_reason.sync_error_is_fatal() => {
            let mut state = shared.lock().await;
            if state.sync_error.is_none() {
                state.sync_error = Some(error);
            }
        }
        Err(error) => {
            warn!(work_id = %work.id, error = %error, "final memory sync failed after fatal session end");
        }
    }
}

async fn cleanup_sandbox_containers(
    config: &WorkerConfig,
    sandbox: Option<&Arc<dyn Sandbox>>,
    sandbox_cleaned: bool,
    shared: &Mutex<CleanupShared>,
) -> Option<WorkerError> {
    if sandbox_cleaned {
        return None;
    }
    let mut sandbox_error = None;
    if let Some(sandbox) = sandbox {
        if let Err(error) = sandbox.cleanup_containers().await {
            sandbox_error = Some(error);
        }
        if !config.keep_workdirs
            && let Err(error) = sandbox.cleanup().await
            && sandbox_error.is_none()
        {
            sandbox_error = Some(error);
        }
    }
    if sandbox_error.is_none() {
        shared.lock().await.sandbox_cleaned = true;
    }
    sandbox_error.map(WorkerError::Sandbox)
}

async fn stop_work_if_needed(
    client: &WorkerClient,
    config: &WorkerConfig,
    work: &WorkItem,
    stop_attempt: Option<StopSlot>,
    shared: &Mutex<CleanupShared>,
) -> Option<WorkerError> {
    let stop_slot = stop_attempt?;
    match client
        .stop_work(
            &config.environment_id,
            &work.id,
            work.session_token.expose_secret(),
            true,
        )
        .await
    {
        Ok(()) => {
            shared.lock().await.stop_confirmed = true;
            mark_heartbeat_stopped(&stop_slot);
            None
        }
        Err(error) if error.is_session_fatal() || error.status() == Some(409) => {
            warn!(
                work_id = %work.id,
                error = %error,
                "work stop is already terminal; confirming stop"
            );
            shared.lock().await.stop_confirmed = true;
            mark_heartbeat_stopped(&stop_slot);
            None
        }
        Err(error) if heartbeat_stopped(&stop_slot) => {
            warn!(
                work_id = %work.id,
                error = %error,
                "work stop failed after lease loss or server stop; releasing claim"
            );
            shared.lock().await.stop_confirmed = true;
            None
        }
        Err(error) => {
            warn!(work_id = %work.id, error = %error, "work stop failed; retrying with backoff");
            Some(error)
        }
    }
}

pub(super) async fn final_sync_memory(
    client: &WorkerClient,
    work: &WorkItem,
    sandbox: &dyn Sandbox,
    hydrated: &mut HydratedResources,
) -> Result<(), WorkerError> {
    match tokio::time::timeout(
        FINAL_MEMORY_SYNC_TIMEOUT,
        hydrated.sync_memory(client, work, sandbox, None, true),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(message)) => Err(WorkerError::MemorySync(message)),
        Err(_) => Err(WorkerError::MemorySync(
            "final memory sync timed out".to_owned(),
        )),
    }
}
