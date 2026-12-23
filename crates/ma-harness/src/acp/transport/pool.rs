// SPDX-License-Identifier: Apache-2.0

//! Multiplexed persistent stdio ACP process pool keyed by isolation scope.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::io::response_result;
use super::pool_lifecycle::{Reservation, shutdown_entry};
use super::pool_process::{ProcessEntry, lock, setup_exchange, spawn_process_entry};
use super::pool_state::{Acquire, PoolInner, PoolKey, try_acquire};
use super::pool_stream::{PromptSpec, pending_stream};
use super::{
    AcpOpenRequest, AcpStepStream, AcpTransport, AcpTransportError, StdioAcpConfig,
    StdioAcpTransport,
};
use crate::acp::protocol::JsonRpcFrame;
use crate::acp::standard::{
    build_initialize_request, build_new_session_request, build_set_model_request,
    parse_initialize_response, parse_new_session,
};

/// Persistent, multiplexed standard Zed ACP v1 stdio transport.
pub struct PooledStdioAcpTransport {
    config: StdioAcpConfig,
    one_shot: Option<Arc<StdioAcpTransport>>,
    inner: Option<Arc<PoolInner>>,
}

impl fmt::Debug for PooledStdioAcpTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PooledStdioAcpTransport")
            .field("config", &self.config)
            .field("ephemeral", &self.one_shot.is_some())
            .finish()
    }
}

impl PooledStdioAcpTransport {
    /// Creates a pooled (or explicitly ephemeral) stdio transport for one configured driver.
    pub fn new(
        driver_id: impl Into<String>,
        driver_version: i32,
        config: StdioAcpConfig,
    ) -> Result<Self, AcpTransportError> {
        config.validate()?;
        if !config.pooling_enabled() {
            let one_shot = Arc::new(StdioAcpTransport::new(config.clone())?);
            return Ok(Self {
                config,
                one_shot: Some(one_shot),
                inner: None,
            });
        }
        let inner = Arc::new(PoolInner::new(
            driver_id.into(),
            driver_version,
            config.clone(),
        ));
        Ok(Self {
            config,
            one_shot: None,
            inner: Some(inner),
        })
    }

    /// Explicitly shuts down every persistent process and clears all session bindings.
    pub async fn close_pool(&self) -> Result<(), AcpTransportError> {
        if let Some(inner) = &self.inner {
            inner.shutdown().await;
        }
        Ok(())
    }
}

#[async_trait]
impl AcpTransport for PooledStdioAcpTransport {
    async fn open(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        if let Some(one_shot) = &self.one_shot {
            return one_shot.open(request, timeout).await;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut stream = self.open_session(request, timeout).await?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Err(error) = stream.start_prompt(remaining).await {
            let _ = stream.close().await;
            return Err(error);
        }
        Ok(stream)
    }

    async fn open_session(
        &self,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
        if let Some(one_shot) = &self.one_shot {
            return one_shot.open_session(request, timeout).await;
        }
        let Some(inner) = &self.inner else {
            return Err(AcpTransportError::terminal(
                "ACP transport is not initialized",
            ));
        };
        open_pool_session(Arc::clone(inner), request, timeout).await
    }

    async fn shutdown(&self) -> Result<(), AcpTransportError> {
        self.close_pool().await
    }
}

struct Acquired {
    entry: Arc<ProcessEntry>,
    reservation: Reservation,
    existing_session: Option<String>,
    model: Option<String>,
}

async fn open_pool_session(
    inner: Arc<PoolInner>,
    request: AcpOpenRequest,
    timeout: Duration,
) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
    inner.ensure_reaper();
    let key = inner.pool_key(&request.workspace_id);
    let deadline = tokio::time::Instant::now() + timeout;
    let epoch = inner.shutdown_epoch();
    let acquired = acquire_slot(&inner, &key, &request, deadline, epoch).await?;
    if let Some(acp_session_id) = acquired.existing_session.clone() {
        let prompt = request
            .incremental_prompt
            .clone()
            .unwrap_or_else(|| request.replay_prompt.clone());
        let spec = PromptSpec {
            acp_session_id,
            key,
            session_id: request.session_id,
            model: acquired.model.clone(),
            prompt,
        };
        return Ok(pending_stream(
            &inner,
            &acquired.entry,
            spec,
            acquired.reservation,
        ));
    }
    setup_new_session(&inner, acquired, key, request, deadline).await
}

async fn acquire_slot(
    inner: &Arc<PoolInner>,
    key: &PoolKey,
    request: &AcpOpenRequest,
    deadline: tokio::time::Instant,
    epoch: u64,
) -> Result<Acquired, AcpTransportError> {
    let can_reuse = request.incremental_prompt.is_some();
    loop {
        if inner.is_shutting_down() || inner.shutdown_epoch() != epoch {
            return Err(AcpTransportError::terminal("ACP stdio pool was shut down"));
        }
        let notified = inner.notify.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        let action = {
            let mut state = lock(&inner.state);
            try_acquire(
                &mut state,
                key,
                &request.session_id,
                request.model.as_deref(),
                can_reuse,
                &inner.config,
                tokio::time::Instant::now(),
            )
        };
        match action {
            Acquire::Reuse {
                entry,
                acp_session_id,
                model,
            } => {
                return Ok(Acquired {
                    reservation: Reservation::new(Arc::clone(inner), entry.id),
                    entry,
                    existing_session: Some(acp_session_id),
                    model,
                });
            }
            Acquire::New { entry } => {
                return Ok(Acquired {
                    reservation: Reservation::new(Arc::clone(inner), entry.id),
                    entry,
                    existing_session: None,
                    model: None,
                });
            }
            Acquire::Evicted => continue,
            Acquire::Wait => {
                if tokio::time::Instant::now() >= deadline
                    || tokio::time::timeout_at(deadline, notified.as_mut())
                        .await
                        .is_err()
                {
                    return Err(AcpTransportError::retryable(
                        "ACP stdio pool capacity exhausted waiting for an available slot",
                    ));
                }
            }
            Acquire::Spawn => {
                if let Some(acquired) =
                    spawn_or_acquire(inner, key, request, deadline, can_reuse, epoch).await?
                {
                    return Ok(acquired);
                }
            }
        }
    }
}

async fn spawn_or_acquire(
    inner: &Arc<PoolInner>,
    key: &PoolKey,
    request: &AcpOpenRequest,
    deadline: tokio::time::Instant,
    can_reuse: bool,
    epoch: u64,
) -> Result<Option<Acquired>, AcpTransportError> {
    let key_lock = inner.key_spawn_lock(key);
    let spawn_guard = match tokio::time::timeout_at(deadline, key_lock.lock()).await {
        Ok(guard) => guard,
        Err(_) => {
            return Err(AcpTransportError::retryable(
                "ACP stdio pool capacity exhausted waiting to spawn a process",
            ));
        }
    };
    if inner.is_shutting_down() || inner.shutdown_epoch() != epoch {
        return Err(AcpTransportError::terminal("ACP stdio pool was shut down"));
    }
    let action = {
        let mut state = lock(&inner.state);
        try_acquire(
            &mut state,
            key,
            &request.session_id,
            request.model.as_deref(),
            can_reuse,
            &inner.config,
            tokio::time::Instant::now(),
        )
    };
    match action {
        Acquire::Spawn => {
            let process_id = {
                let mut state = lock(&inner.state);
                state.next_process_id += 1;
                state.next_process_id
            };
            let entry = spawn_process_entry(inner, process_id, key.clone(), &inner.config)?;
            {
                let mut state = lock(&inner.state);
                if inner.is_shutting_down() || inner.shutdown_epoch() != epoch {
                    drop(state);
                    drop(spawn_guard);
                    shutdown_entry(
                        &entry,
                        AcpTransportError::terminal("ACP stdio pool was shut down"),
                    )
                    .await;
                    return Err(AcpTransportError::terminal("ACP stdio pool was shut down"));
                }
                let mut runtime = lock(&entry.runtime);
                runtime.used_slots = 1;
                runtime.reservations = 1;
                runtime.last_activity = tokio::time::Instant::now();
                drop(runtime);
                state.processes.insert(process_id, Arc::clone(&entry));
            }
            let reservation = Reservation::new(Arc::clone(inner), process_id);
            match initialize_process(&entry, deadline).await {
                Ok(()) => {
                    drop(spawn_guard);
                    inner.notify.notify_waiters();
                    Ok(Some(Acquired {
                        entry,
                        reservation,
                        existing_session: None,
                        model: None,
                    }))
                }
                Err(error) => {
                    inner.fail_process(process_id, error.clone()).await;
                    Err(error)
                }
            }
        }
        Acquire::Reuse {
            entry,
            acp_session_id,
            model,
        } => {
            drop(spawn_guard);
            Ok(Some(Acquired {
                reservation: Reservation::new(Arc::clone(inner), entry.id),
                entry,
                existing_session: Some(acp_session_id),
                model,
            }))
        }
        Acquire::New { entry } => {
            drop(spawn_guard);
            Ok(Some(Acquired {
                reservation: Reservation::new(Arc::clone(inner), entry.id),
                entry,
                existing_session: None,
                model: None,
            }))
        }
        Acquire::Evicted | Acquire::Wait => Ok(None),
    }
}

fn remaining(deadline: tokio::time::Instant) -> Result<Duration, AcpTransportError> {
    let now = tokio::time::Instant::now();
    if now >= deadline {
        return Err(AcpTransportError::retryable("ACP stdio setup timed out"));
    }
    Ok(deadline.saturating_duration_since(now))
}

async fn initialize_process(
    entry: &Arc<ProcessEntry>,
    deadline: tokio::time::Instant,
) -> Result<(), AcpTransportError> {
    let request_id = entry.next_id();
    let frame =
        build_initialize_request(request_id.clone()).map_err(AcpTransportError::from_protocol)?;
    let response = setup_exchange(entry, frame, request_id.clone(), remaining(deadline)?).await?;
    let result = response_result(&response, &request_id, "initialize")?;
    let initialized =
        parse_initialize_response(&result).map_err(AcpTransportError::from_protocol)?;
    let mut runtime = lock(&entry.runtime);
    let load_session = initialized.agent_capabilities.load_session;
    runtime.capabilities = Some(initialized.agent_capabilities);
    runtime.ready = true;
    runtime.last_activity = tokio::time::Instant::now();
    drop(runtime);
    tracing::debug!(
        process_id = entry.id,
        load_session,
        "ACP pooled process initialized"
    );
    Ok(())
}

async fn setup_new_session(
    inner: &Arc<PoolInner>,
    acquired: Acquired,
    key: PoolKey,
    request: AcpOpenRequest,
    deadline: tokio::time::Instant,
) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
    let Acquired {
        entry, reservation, ..
    } = acquired;
    let session_request_id = entry.next_id();
    let frame = build_new_session_request(session_request_id.clone(), &inner.config.cwd)
        .map_err(AcpTransportError::from_protocol)?;
    let response = match setup_exchange(
        &entry,
        frame,
        session_request_id.clone(),
        remaining(deadline)?,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => {
            inner.fail_process(entry.id, error.clone()).await;
            return Err(error);
        }
    };
    let session_result = response_result(&response, &session_request_id, "session/new")?;
    let session = parse_new_session(&session_result).map_err(AcpTransportError::from_protocol)?;
    let session_id = session.session_id;
    if let Some(model) = request.model.as_deref() {
        let options = session.config_options.as_deref().unwrap_or(&[]);
        let model_id = entry.next_id();
        if let Some(model_frame) =
            build_set_model_request(model_id.clone(), &session_id, options, model)
                .map_err(AcpTransportError::from_protocol)?
        {
            let response =
                match setup_exchange(&entry, model_frame, model_id.clone(), remaining(deadline)?)
                    .await
                {
                    Ok(response) => response,
                    Err(error) => {
                        inner.fail_process(entry.id, error.clone()).await;
                        return Err(error);
                    }
                };
            match response {
                JsonRpcFrame::Response { id, .. } if id == model_id => {}
                JsonRpcFrame::Error { id, error } if id == model_id => {
                    tracing::debug!(
                        code = error.code,
                        message = %error.message,
                        model,
                        "ACP model configuration not applied; continuing with agent default"
                    );
                }
                _ => {
                    return Err(AcpTransportError::terminal(
                        "ACP session/set_config_option response id mismatch",
                    ));
                }
            }
        } else {
            tracing::debug!(
                model,
                "ACP agent did not advertise requested model via session/set_config_option"
            );
        }
    }
    let spec = PromptSpec {
        acp_session_id: session_id.0.to_string(),
        key,
        session_id: request.session_id,
        model: request.model,
        prompt: request.replay_prompt,
    };
    Ok(pending_stream(inner, &entry, spec, reservation))
}
