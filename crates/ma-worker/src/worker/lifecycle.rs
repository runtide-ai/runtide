// SPDX-License-Identifier: Apache-2.0

//! Worker run loop, session lifecycle, heartbeat, hydration, and cleanup.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use secrecy::ExposeSecret;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::resources::{HydratedResources, hydrate_resources};
use crate::sandbox::{Sandbox, ToolExecution};

use super::skills::{extract_skill_zip, reserve_skill_directory, sanitize_safe_segment};
use super::sse::{SessionEnd, StreamDisposition, ToolDrive};
use super::tools::{SessionToolState, normalize_tool_output, tool_result_event_id};
use super::{Worker, await_or_stop, sleep_or_stop, spawn_shutdown_bridge, wait_for_true};

const WORKER_STREAM_POLL_MS: u64 = 250;
const FINAL_MEMORY_SYNC_TIMEOUT: Duration = Duration::from_secs(2);
const HEARTBEAT_RETRY_MIN_INTERVAL: Duration = Duration::from_millis(250);

impl Worker {
    #[allow(clippy::cognitive_complexity)]
    pub(super) async fn run_loop(
        &self,
        client: &WorkerClient,
        worker_id: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), WorkerError> {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let poll = client.poll_work(
                &self.config.environment_id,
                self.config.environment_key.expose_secret(),
                worker_id,
                self.config.poll_block_ms,
                self.config.reclaim_older_than_ms,
            );
            let mut shutdown_wait = shutdown.clone();
            let polled = tokio::select! {
                () = wait_for_true(&mut shutdown_wait) => break,
                result = poll => result,
            };
            match polled {
                Ok(Some(work)) => {
                    if let Err(error) = self.run_work(client, &work, &shutdown, worker_id).await {
                        warn!(work_id = %work.id, worker_id, error = %error, "worker work failed");
                        if error.is_session_fatal() || matches!(error, WorkerError::Transport(_)) {
                            sleep_or_stop(&shutdown, Duration::from_millis(500)).await;
                        }
                    }
                }
                Ok(None) => {
                    if self.config.poll_block_ms == 0 {
                        sleep_or_stop(&shutdown, Duration::from_millis(50)).await;
                    }
                }
                Err(error) => {
                    if matches!(error, WorkerError::Api { status, .. } if matches!(status, 401 | 403 | 404))
                    {
                        return Err(error);
                    }
                    warn!(worker_id, error = %error, "work poll failed; retrying");
                    sleep_or_stop(&shutdown, Duration::from_millis(500)).await;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::cognitive_complexity)]
    pub(super) async fn run_work(
        &self,
        client: &WorkerClient,
        work: &WorkItem,
        shutdown: &watch::Receiver<bool>,
        worker_id: &str,
    ) -> Result<(), WorkerError> {
        let work_hash = hex::encode(Sha256::digest(work.id.as_bytes()));
        let claim_id = uuid::Uuid::now_v7().simple();
        let work_root = self
            .config
            .work_root
            .join(format!("work-{work_hash}-{claim_id}"));
        let claim_generation = self.next_claim_generation();
        let sandbox = self
            .create_claimed_sandbox(
                work_root.clone(),
                &work.id,
                &work.session_id,
                claim_generation,
            )
            .await?;
        info!(work_id = %work.id, session_id = %work.session_id, workdir = %sandbox.workdir().display(), "claimed work");
        let mut ack_shutdown = shutdown.clone();
        let ack = tokio::select! {
            () = wait_for_true(&mut ack_shutdown) => {
                let _ = self.cleanup(client, work, sandbox.as_ref(), false).await;
                return Ok(());
            }
            result = client.ack_work(
                &self.config.environment_id,
                self.config.environment_key.expose_secret(),
                worker_id,
                &work.id,
            ) => result,
        };
        if let Err(error) = ack {
            let _ = sandbox.cleanup().await;
            return Err(error);
        }
        let first_started = tokio::time::Instant::now();
        let mut heartbeat_shutdown = shutdown.clone();
        let first = tokio::select! {
            () = wait_for_true(&mut heartbeat_shutdown) => {
                let _ = self.cleanup(client, work, sandbox.as_ref(), false).await;
                return Ok(());
            }
            result = client.heartbeat_work(
                &self.config.environment_id,
                &work.id,
                work.session_token.expose_secret(),
                self.config.heartbeat_ttl_seconds,
            ) => result,
        };
        let first = match first {
            Ok(heartbeat) => heartbeat,
            Err(error) => {
                let _ = sandbox.cleanup().await;
                return Err(error);
            }
        };
        if matches!(first.state.as_str(), "stopping" | "stopped") {
            let _ = self.cleanup(client, work, sandbox.as_ref(), true).await;
            return Ok(());
        }
        if !first.lease_extended || first.ttl_seconds <= 0 {
            warn!(work_id = %work.id, "initial heartbeat did not extend the lease; stopping work");
            let _ = self.cleanup(client, work, sandbox.as_ref(), true).await;
            return Ok(());
        }
        let initial_deadline = first_started + Duration::from_secs(first.ttl_seconds as u64);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let last_state: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(Some(first.state)));
        let heartbeat_task = self.spawn_heartbeat(
            client.clone(),
            work.clone(),
            stop_tx.clone(),
            last_state.clone(),
            initial_deadline,
        );
        let bridge_task = spawn_shutdown_bridge(shutdown.clone(), stop_tx.clone());
        let result = self
            .run_claimed_session(client, work, sandbox.as_ref(), &mut stop_rx, &stop_tx)
            .await;
        let _ = stop_tx.send(true);
        heartbeat_task.abort();
        let _ = heartbeat_task.await;
        bridge_task.abort();
        let _ = bridge_task.await;
        let final_state = last_state.lock().ok().and_then(|guard| guard.clone());
        let external_shutdown = *shutdown.borrow();
        let force_stop = final_state.as_deref() == Some("stopping")
            || matches!(&result, Ok(SessionEnd::Terminated | SessionEnd::Fatal))
            || (result.is_err() && !external_shutdown);
        if let Err(error) = self
            .cleanup(client, work, sandbox.as_ref(), force_stop)
            .await
        {
            warn!(work_id = %work.id, error = %error, "worker cleanup failed");
        }
        result.map(|_| ())
    }

    pub(super) async fn run_claimed_session(
        &self,
        client: &WorkerClient,
        work: &WorkItem,
        sandbox: &dyn Sandbox,
        stop_rx: &mut watch::Receiver<bool>,
        stop_tx: &watch::Sender<bool>,
    ) -> Result<SessionEnd, WorkerError> {
        let session = match await_or_stop(
            stop_rx,
            client.get_session(&work.session_id, work.session_token.expose_secret()),
        )
        .await
        {
            Some(result) => result?,
            None => return Ok(SessionEnd::Stopped),
        };
        if *stop_rx.borrow() {
            return Ok(SessionEnd::Stopped);
        }
        let mut hydrated = self
            .hydrate(
                client,
                &session,
                work.session_token.expose_secret(),
                sandbox,
                stop_rx,
            )
            .await?;
        if *stop_rx.borrow() {
            final_sync_memory(client, work, sandbox, &mut hydrated).await?;
            return Ok(SessionEnd::Stopped);
        }
        let result: Result<SessionEnd, WorkerError> = async {
            let tip_seq = match await_or_stop(
                stop_rx,
                client.latest_event_seq(&work.session_id, work.session_token.expose_secret()),
            )
            .await
            {
                Some(result) => result?,
                None => return Ok(SessionEnd::Stopped),
            };
            let mut replay_done = tip_seq == 0;
            let mut state = SessionToolState::default();
            let mut cursor = 0i64;
            let mut backoff = Duration::from_millis(250);
            loop {
                if *stop_rx.borrow() {
                    return Ok(SessionEnd::Stopped);
                }
                let connect_timeout =
                    Duration::from_secs(self.config.stream_connect_timeout_seconds);
                let mut stop_wait = stop_rx.clone();
                let open_result = tokio::select! {
                    () = wait_for_true(&mut stop_wait) => return Ok(SessionEnd::Stopped),
                    result = tokio::time::timeout(
                        connect_timeout,
                        client.open_event_stream(&work.session_id, work.session_token.expose_secret(), cursor),
                    ) => result,
                };
                let response = match open_result {
                    Ok(Ok(response)) => response,
                    Ok(Err(error)) if error.is_session_fatal() => {
                        warn!(work_id = %work.id, error = %error, "session event stream rejected; stopping work");
                        let _ = stop_tx.send(true);
                        return Ok(SessionEnd::Fatal);
                    }
                    Ok(Err(error)) => {
                        debug!(work_id = %work.id, error = %error, "session event stream connect failed; retrying");
                        let mut stop_wait = stop_rx.clone();
                        tokio::select! {
                            () = wait_for_true(&mut stop_wait) => return Ok(SessionEnd::Stopped),
                            () = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(Duration::from_secs(2));
                        continue;
                    }
                    Err(_) => {
                        debug!(work_id = %work.id, "session event stream connect timed out; retrying");
                        let mut stop_wait = stop_rx.clone();
                        tokio::select! {
                            () = wait_for_true(&mut stop_wait) => return Ok(SessionEnd::Stopped),
                            () = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(Duration::from_secs(2));
                        continue;
                    }
                };
                backoff = Duration::from_millis(250);
                match self
                    .consume_stream(
                        client,
                        work,
                        sandbox,
                        response,
                        &mut state,
                        &mut cursor,
                        tip_seq,
                        &mut replay_done,
                        &mut hydrated,
                        stop_rx,
                        stop_tx,
                    )
                    .await?
                {
                    StreamDisposition::Stopped => return Ok(SessionEnd::Stopped),
                    StreamDisposition::Terminated => {
                        let _ = stop_tx.send(true);
                        return Ok(SessionEnd::Terminated);
                    }
                    StreamDisposition::Fatal => {
                        let _ = stop_tx.send(true);
                        return Ok(SessionEnd::Fatal);
                    }
                    StreamDisposition::Disconnected => {
                        let mut stop_wait = stop_rx.clone();
                        tokio::select! {
                            () = wait_for_true(&mut stop_wait) => return Ok(SessionEnd::Stopped),
                            () = tokio::time::sleep(Duration::from_millis(WORKER_STREAM_POLL_MS)) => {}
                        }
                    }
                }
            }
        }
        .await;
        if matches!(&result, Ok(SessionEnd::Stopped | SessionEnd::Terminated)) {
            final_sync_memory(client, work, sandbox, &mut hydrated).await?;
        } else if matches!(&result, Ok(SessionEnd::Fatal))
            && let Err(error) = final_sync_memory(client, work, sandbox, &mut hydrated).await
        {
            tracing::warn!(work_id = %work.id, error = %error, "final memory sync failed after fatal session end");
        }
        result
    }

    pub(super) async fn post_result_with_retry(
        &self,
        client: &WorkerClient,
        work: &WorkItem,
        tool_use_id: &str,
        execution: &ToolExecution,
        stop_rx: &mut watch::Receiver<bool>,
        stop_tx: &watch::Sender<bool>,
    ) -> Result<ToolDrive, WorkerError> {
        let event_id = tool_result_event_id(tool_use_id);
        let content = normalize_tool_output(&execution.content, self.config.max_output_bytes);
        let mut backoff = Duration::from_millis(250);
        loop {
            if *stop_rx.borrow() {
                return Ok(ToolDrive::Continue);
            }
            let posted = await_or_stop(
                stop_rx,
                client.post_tool_result(
                    &work.session_id,
                    work.session_token.expose_secret(),
                    tool_use_id,
                    &event_id,
                    &content,
                    execution.is_error,
                ),
            )
            .await;
            let Some(posted) = posted else {
                return Ok(ToolDrive::Continue);
            };
            match posted {
                Ok(()) => return Ok(ToolDrive::Continue),
                Err(error) if error.is_permanent_tool_result_rejection() => {
                    warn!(work_id = %work.id, tool_use_id, error = %error, "tool result permanently rejected; stopping work");
                    let _ = stop_tx.send(true);
                    return Ok(ToolDrive::Fatal);
                }
                Err(error) => {
                    warn!(work_id = %work.id, tool_use_id, error = %error, "tool result post failed; retrying");
                    let mut stop_wait = stop_rx.clone();
                    tokio::select! {
                        () = wait_for_true(&mut stop_wait) => return Ok(ToolDrive::Continue),
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    pub(super) fn spawn_heartbeat(
        &self,
        client: WorkerClient,
        work: WorkItem,
        stop_tx: watch::Sender<bool>,
        last_state: Arc<Mutex<Option<String>>>,
        initial_deadline: tokio::time::Instant,
    ) -> tokio::task::JoinHandle<()> {
        let environment_id = self.config.environment_id.clone();
        let desired_ttl = self.config.heartbeat_ttl_seconds;
        let configured_interval = Duration::from_secs(self.config.heartbeat_interval_seconds);
        let stop_rx = stop_tx.subscribe();
        tokio::spawn(async move {
            let mut deadline = initial_deadline;
            loop {
                let now = tokio::time::Instant::now();
                let remaining = deadline.saturating_duration_since(now);
                if remaining.is_zero() {
                    warn!(work_id = %work.id, "heartbeat lease expired; stopping work");
                    let _ = stop_tx.send(true);
                    break;
                }
                let delay = next_heartbeat_delay(configured_interval, remaining);
                let mut stop_wait = stop_rx.clone();
                tokio::select! {
                    () = wait_for_true(&mut stop_wait) => break,
                    () = tokio::time::sleep(delay) => {}
                }
                if *stop_rx.borrow() {
                    break;
                }
                let now = tokio::time::Instant::now();
                let remaining = deadline.saturating_duration_since(now);
                if remaining.is_zero() {
                    warn!(work_id = %work.id, "heartbeat lease expired before renewal; stopping work");
                    let _ = stop_tx.send(true);
                    break;
                }
                let started = tokio::time::Instant::now();
                let mut stop_wait = stop_rx.clone();
                let outcome = tokio::select! {
                    () = wait_for_true(&mut stop_wait) => break,
                    result = tokio::time::timeout(
                        remaining,
                        client.heartbeat_work(
                            &environment_id,
                            &work.id,
                            work.session_token.expose_secret(),
                            desired_ttl,
                        ),
                    ) => result,
                };
                match outcome {
                    Ok(Ok(heartbeat)) => {
                        if let Ok(mut state) = last_state.lock() {
                            *state = Some(heartbeat.state.clone());
                        }
                        if matches!(heartbeat.state.as_str(), "stopping" | "stopped") {
                            let _ = stop_tx.send(true);
                            break;
                        }
                        if !heartbeat.lease_extended || heartbeat.ttl_seconds <= 0 {
                            warn!(work_id = %work.id, state = %heartbeat.state, "heartbeat lease was not extended; stopping work");
                            let _ = stop_tx.send(true);
                            break;
                        }
                        let elapsed = started.elapsed();
                        let new_ttl = Duration::from_secs(heartbeat.ttl_seconds as u64);
                        if elapsed >= new_ttl {
                            warn!(work_id = %work.id, "heartbeat response arrived after the lease window; stopping work");
                            let _ = stop_tx.send(true);
                            break;
                        }
                        deadline = started + new_ttl;
                    }
                    Ok(Err(error)) if error.is_session_fatal() => {
                        warn!(work_id = %work.id, error = %error, "heartbeat rejected; stopping work");
                        let _ = stop_tx.send(true);
                        break;
                    }
                    Ok(Err(error)) => {
                        warn!(work_id = %work.id, error = %error, "heartbeat failed; retrying within lease");
                        let now = tokio::time::Instant::now();
                        let remaining = deadline.saturating_duration_since(now);
                        if remaining.is_zero() {
                            warn!(work_id = %work.id, "heartbeat lease expired after failure; stopping work");
                            let _ = stop_tx.send(true);
                            break;
                        }
                        let retry = HEARTBEAT_RETRY_MIN_INTERVAL.min(remaining / 2);
                        let mut stop_wait = stop_rx.clone();
                        tokio::select! {
                            () = wait_for_true(&mut stop_wait) => break,
                            () = tokio::time::sleep(retry) => {}
                        }
                    }
                    Err(_) => {
                        warn!(work_id = %work.id, "heartbeat request timed out before lease expiry; stopping work");
                        let _ = stop_tx.send(true);
                        break;
                    }
                }
            }
        })
    }

    async fn hydrate(
        &self,
        client: &WorkerClient,
        session: &Value,
        token: &str,
        sandbox: &dyn Sandbox,
        stop_rx: &mut watch::Receiver<bool>,
    ) -> Result<HydratedResources, WorkerError> {
        let hydrated = hydrate_resources(
            client,
            session,
            token,
            sandbox,
            self.config.deployment_profile,
            stop_rx,
        )
        .await?;
        if *stop_rx.borrow() {
            return Ok(hydrated);
        }
        if let Some(skills) = session.pointer("/agent/skills").and_then(Value::as_array) {
            let mut skill_directories: HashSet<String> = HashSet::new();
            for skill in skills {
                if *stop_rx.borrow() {
                    return Ok(hydrated);
                }
                if skill.get("type").and_then(Value::as_str) == Some("anthropic") {
                    continue;
                }
                let Some(skill_id) = skill.get("skill_id").and_then(Value::as_str) else {
                    continue;
                };
                let version = match skill.get("version") {
                    Some(Value::String(version)) => version.clone(),
                    Some(Value::Number(number)) => number.to_string(),
                    None | Some(Value::Null) => "latest".to_owned(),
                    Some(_) => {
                        return Err(WorkerError::InvalidResponse(
                            "skill version must be a string".to_owned(),
                        ));
                    }
                };
                let metadata = match await_or_stop(
                    stop_rx,
                    client.get_skill_version(skill_id, &version, token),
                )
                .await
                {
                    Some(result) => result?,
                    None => return Ok(hydrated),
                };
                let raw_directory = metadata
                    .get("directory")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .unwrap_or("skill")
                    .to_owned();
                let directory = sanitize_safe_segment(&raw_directory);
                reserve_skill_directory(&mut skill_directories, &directory)?;
                let bytes = match await_or_stop(
                    stop_rx,
                    client.download_skill_content(skill_id, &version, token),
                )
                .await
                {
                    Some(result) => result?,
                    None => return Ok(hydrated),
                };
                extract_skill_zip(bytes, &raw_directory, &directory, sandbox).await?;
            }
        }
        Ok(hydrated)
    }
}

async fn final_sync_memory(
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

pub(super) fn next_heartbeat_delay(
    configured_interval: Duration,
    remaining_lease: Duration,
) -> Duration {
    configured_interval.min(remaining_lease / 2)
}
