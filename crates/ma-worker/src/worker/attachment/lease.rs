// SPDX-License-Identifier: Apache-2.0

//! Claim acknowledgement, first-heartbeat lease validation, and periodic heartbeat task.

use std::time::Duration;

use secrecy::ExposeSecret;
use tokio::sync::{mpsc, watch};
use tracing::warn;

use crate::client::{WorkHeartbeat, WorkItem, WorkerClient, WorkerError};
use crate::config::WorkerConfig;

use super::super::attachment::{ControlMessage, StopReason, StopSlot, signal_stop};

const HEARTBEAT_RETRY_MIN_INTERVAL: Duration = Duration::from_millis(250);

pub(super) fn spawn_lease_task(
    client: WorkerClient,
    config: WorkerConfig,
    work: WorkItem,
    control_tx: mpsc::Sender<ControlMessage>,
    cancel_tx: watch::Sender<bool>,
    stop_slot: StopSlot,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        run_lease_task(client, config, work, control_tx, cancel_tx, stop_slot).await;
    })
}

async fn run_lease_task(
    client: WorkerClient,
    config: WorkerConfig,
    work: WorkItem,
    control_tx: mpsc::Sender<ControlMessage>,
    cancel_tx: watch::Sender<bool>,
    stop_slot: StopSlot,
) {
    if !ack_claim(&client, &config, &work, &control_tx).await {
        return;
    }
    let started = tokio::time::Instant::now();
    let Some(first) = fetch_initial_heartbeat(&client, &config, &work, &control_tx).await else {
        return;
    };
    if !accept_initial_heartbeat(&work, &first, &control_tx, &cancel_tx, &stop_slot).await {
        return;
    }
    let mut deadline = started + Duration::from_secs(first.ttl_seconds as u64);
    if control_tx.send(ControlMessage::ClaimReady).await.is_err() {
        return;
    }
    let configured_interval = Duration::from_secs(config.heartbeat_interval_seconds);
    loop {
        let Some(remaining) = renewal_window(
            &work,
            deadline,
            configured_interval,
            &control_tx,
            &cancel_tx,
            &stop_slot,
        )
        .await
        else {
            return;
        };
        let started = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            remaining,
            client.heartbeat_work(
                &config.environment_id,
                &work.id,
                work.session_token.expose_secret(),
                config.heartbeat_ttl_seconds,
            ),
        )
        .await;
        if handle_heartbeat_outcome(
            &work,
            outcome,
            started,
            &mut deadline,
            &control_tx,
            &cancel_tx,
            &stop_slot,
        )
        .await
            == LeaseStep::Stop
        {
            return;
        }
    }
}

async fn ack_claim(
    client: &WorkerClient,
    config: &WorkerConfig,
    work: &WorkItem,
    control_tx: &mpsc::Sender<ControlMessage>,
) -> bool {
    match client
        .ack_work(
            &config.environment_id,
            config.environment_key.expose_secret(),
            &config.worker_id,
            &work.id,
        )
        .await
    {
        Ok(()) => true,
        Err(error) => {
            let _ = control_tx.send(ControlMessage::ClaimFailed { error }).await;
            false
        }
    }
}

async fn fetch_initial_heartbeat(
    client: &WorkerClient,
    config: &WorkerConfig,
    work: &WorkItem,
    control_tx: &mpsc::Sender<ControlMessage>,
) -> Option<WorkHeartbeat> {
    match client
        .heartbeat_work(
            &config.environment_id,
            &work.id,
            work.session_token.expose_secret(),
            config.heartbeat_ttl_seconds,
        )
        .await
    {
        Ok(heartbeat) => Some(heartbeat),
        Err(error) => {
            let _ = control_tx.send(ControlMessage::ClaimFailed { error }).await;
            None
        }
    }
}

async fn accept_initial_heartbeat(
    work: &WorkItem,
    heartbeat: &WorkHeartbeat,
    control_tx: &mpsc::Sender<ControlMessage>,
    cancel_tx: &watch::Sender<bool>,
    stop_slot: &StopSlot,
) -> bool {
    if matches!(heartbeat.state.as_str(), "stopping" | "stopped") {
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::ServerStopping).await;
        return false;
    }
    if !heartbeat.lease_extended || heartbeat.ttl_seconds <= 0 {
        warn!(work_id = %work.id, "initial heartbeat did not extend the lease; stopping work");
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
        return false;
    }
    true
}

async fn renewal_window(
    work: &WorkItem,
    deadline: tokio::time::Instant,
    configured_interval: Duration,
    control_tx: &mpsc::Sender<ControlMessage>,
    cancel_tx: &watch::Sender<bool>,
    stop_slot: &StopSlot,
) -> Option<Duration> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        warn!(work_id = %work.id, "heartbeat lease expired; stopping work");
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
        return None;
    }
    let delay = next_heartbeat_delay(configured_interval, remaining);
    tokio::time::sleep(delay).await;
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        warn!(work_id = %work.id, "heartbeat lease expired before renewal; stopping work");
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
        return None;
    }
    Some(remaining)
}

async fn handle_heartbeat_outcome(
    work: &WorkItem,
    outcome: Result<Result<WorkHeartbeat, WorkerError>, tokio::time::error::Elapsed>,
    started: tokio::time::Instant,
    deadline: &mut tokio::time::Instant,
    control_tx: &mpsc::Sender<ControlMessage>,
    cancel_tx: &watch::Sender<bool>,
    stop_slot: &StopSlot,
) -> LeaseStep {
    match outcome {
        Ok(Ok(heartbeat)) => {
            apply_heartbeat(
                work, &heartbeat, started, deadline, control_tx, cancel_tx, stop_slot,
            )
            .await
        }
        Ok(Err(error)) if error.is_session_fatal() => {
            warn!(work_id = %work.id, error = %error, "heartbeat rejected; stopping work");
            signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
            LeaseStep::Stop
        }
        Ok(Err(error)) => {
            warn!(work_id = %work.id, error = %error, "heartbeat failed; retrying within lease");
            retry_after_failed_heartbeat(work, *deadline, control_tx, cancel_tx, stop_slot).await
        }
        Err(_) => {
            warn!(work_id = %work.id, "heartbeat request timed out before lease expiry; stopping work");
            signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
            LeaseStep::Stop
        }
    }
}

async fn apply_heartbeat(
    work: &WorkItem,
    heartbeat: &WorkHeartbeat,
    started: tokio::time::Instant,
    deadline: &mut tokio::time::Instant,
    control_tx: &mpsc::Sender<ControlMessage>,
    cancel_tx: &watch::Sender<bool>,
    stop_slot: &StopSlot,
) -> LeaseStep {
    if matches!(heartbeat.state.as_str(), "stopping" | "stopped") {
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::ServerStopping).await;
        return LeaseStep::Stop;
    }
    if !heartbeat.lease_extended || heartbeat.ttl_seconds <= 0 {
        warn!(
            work_id = %work.id,
            state = %heartbeat.state,
            "heartbeat lease was not extended; stopping work"
        );
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
        return LeaseStep::Stop;
    }
    let elapsed = started.elapsed();
    let new_ttl = Duration::from_secs(heartbeat.ttl_seconds as u64);
    if elapsed >= new_ttl {
        warn!(work_id = %work.id, "heartbeat response arrived after the lease window; stopping work");
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
        return LeaseStep::Stop;
    }
    *deadline = started + new_ttl;
    LeaseStep::Continue
}

async fn retry_after_failed_heartbeat(
    work: &WorkItem,
    deadline: tokio::time::Instant,
    control_tx: &mpsc::Sender<ControlMessage>,
    cancel_tx: &watch::Sender<bool>,
    stop_slot: &StopSlot,
) -> LeaseStep {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        warn!(work_id = %work.id, "heartbeat lease expired after failure; stopping work");
        signal_stop(control_tx, cancel_tx, stop_slot, StopReason::LeaseLost).await;
        return LeaseStep::Stop;
    }
    let retry = HEARTBEAT_RETRY_MIN_INTERVAL.min(remaining / 2);
    tokio::time::sleep(retry).await;
    LeaseStep::Continue
}

#[derive(PartialEq, Eq)]
enum LeaseStep {
    Continue,
    Stop,
}

pub(crate) fn next_heartbeat_delay(
    configured_interval: Duration,
    remaining_lease: Duration,
) -> Duration {
    configured_interval.min(remaining_lease / 2)
}
