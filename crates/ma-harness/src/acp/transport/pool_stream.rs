// SPDX-License-Identifier: Apache-2.0

//! Pending/active pooled ACP prompt streams and session binding finalization.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use agent_client_protocol_schema::v1::{ContentBlock, SessionId};
use async_trait::async_trait;
use tokio::sync::mpsc;

use super::pool_lifecycle::Reservation;
use super::pool_process::{PendingResponse, ProcessEntry, SessionInbound, lock};
use super::pool_state::{PoolInner, PoolKey, SessionCompletion};
use super::{AcpStepEvent, AcpStepStream, AcpTransportError};
use crate::acp::protocol::RequestId;
use crate::acp::standard::{build_cancel_notification, build_prompt_request};
use crate::model::FinishDetails;

pub(super) struct PromptSpec {
    pub(super) acp_session_id: String,
    pub(super) key: PoolKey,
    pub(super) session_id: String,
    pub(super) model: Option<String>,
    pub(super) prompt: Arc<Vec<ContentBlock>>,
}

struct PendingPrompt {
    entry: Arc<ProcessEntry>,
    spec: PromptSpec,
    reservation: Reservation,
}

pub(super) fn pending_stream(
    inner: &Arc<PoolInner>,
    entry: &Arc<ProcessEntry>,
    spec: PromptSpec,
    reservation: Reservation,
) -> Box<dyn AcpStepStream> {
    Box::new(PooledAcpStream {
        inner: Arc::clone(inner),
        process_id: entry.id,
        pending: Some(PendingPrompt {
            entry: Arc::clone(entry),
            spec,
            reservation,
        }),
        active: None,
    })
}

fn finish_allows_reuse(finish: &FinishDetails) -> bool {
    match &finish.reason {
        crate::model::FinishReason::Stop | crate::model::FinishReason::Length => true,
        crate::model::FinishReason::Other(raw) => !matches!(raw.as_str(), "cancelled" | "unknown"),
        _ => false,
    }
}

struct ActivePrompt {
    acp_session_id: String,
    prompt_id: RequestId,
    key: PoolKey,
    session_id: String,
    model: Option<String>,
    rx: mpsc::UnboundedReceiver<SessionInbound>,
    finished: Option<FinishDetails>,
    reusable: bool,
    cancelled: bool,
    cancel_sent: bool,
}

struct PooledAcpStream {
    inner: Arc<PoolInner>,
    process_id: u64,
    pending: Option<PendingPrompt>,
    active: Option<ActivePrompt>,
}

impl PooledAcpStream {
    fn finish_session(&mut self, allow_reuse: bool) {
        self.pending = None;
        let Some(active) = self.active.take() else {
            return;
        };
        let reusable =
            allow_reuse && active.reusable && active.finished.is_some() && !active.cancelled;
        let need_cancel = active.finished.is_none() && !active.cancel_sent;
        let cancel_frame = need_cancel
            .then(|| build_cancel_notification(&SessionId::new(active.acp_session_id.clone())).ok())
            .flatten();
        let entry = self.inner.finalize_session(SessionCompletion {
            process_id: self.process_id,
            acp_session_id: &active.acp_session_id,
            prompt_id: &active.prompt_id,
            key: &active.key,
            runde_session_id: &active.session_id,
            model: active.model.as_deref(),
            reusable,
        });
        if let (Some(entry), Some(frame)) = (entry, cancel_frame) {
            let _ = entry.write_tx.send(frame);
        }
    }
}

impl Drop for PooledAcpStream {
    fn drop(&mut self) {
        self.finish_session(false);
    }
}

#[async_trait]
impl AcpStepStream for PooledAcpStream {
    async fn next_event(&mut self) -> Result<Option<AcpStepEvent>, AcpTransportError> {
        if self.active.is_none() {
            return if self.pending.is_some() {
                Err(AcpTransportError::terminal("ACP prompt has not started"))
            } else {
                Ok(None)
            };
        }
        let inbound = match self.active.as_mut() {
            Some(active) => active.rx.recv().await,
            None => return Ok(None),
        };
        match inbound {
            Some(SessionInbound::Event(event @ AcpStepEvent::Update(_))) => Ok(Some(event)),
            Some(SessionInbound::Event(AcpStepEvent::Finished(result))) => {
                let Some(active) = self.active.as_mut() else {
                    return Ok(None);
                };
                active.reusable = !active.cancelled && finish_allows_reuse(&result.finish);
                active.finished = Some(result.finish.clone());
                Ok(Some(AcpStepEvent::Finished(result)))
            }
            Some(SessionInbound::Error(error)) => {
                self.finish_session(false);
                Err(error)
            }
            None => {
                self.finish_session(false);
                Err(AcpTransportError::terminal(
                    "ACP subprocess closed before prompt response",
                ))
            }
        }
    }

    async fn start_prompt(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<(), AcpTransportError> {
        let _ = timeout;
        if self.active.is_some() {
            return Err(AcpTransportError::terminal(
                "ACP pooled prompt was already started",
            ));
        }
        let Some(PendingPrompt {
            entry,
            spec,
            mut reservation,
        }) = self.pending.take()
        else {
            return Err(AcpTransportError::terminal(
                "ACP pooled prompt stream is not pending",
            ));
        };
        if !entry.alive.load(Ordering::SeqCst) {
            return Err(AcpTransportError::retryable(
                "ACP subprocess is not running",
            ));
        }
        let PromptSpec {
            acp_session_id,
            key,
            session_id,
            model,
            prompt,
        } = spec;
        let (tx, rx) = mpsc::unbounded_channel();
        let prompt_id = entry.next_id();
        let acp_session = SessionId::new(acp_session_id.clone());
        let frame = build_prompt_request(prompt_id.clone(), &acp_session, prompt.as_slice())
            .map_err(AcpTransportError::from_protocol)?;
        {
            let mut runtime = lock(&entry.runtime);
            if !entry.alive.load(Ordering::SeqCst) {
                return Err(AcpTransportError::retryable(
                    "ACP subprocess is not running",
                ));
            }
            runtime.active.insert(acp_session_id.clone(), tx);
            runtime.pending.insert(
                prompt_id.clone(),
                PendingResponse::Prompt {
                    session_id: acp_session_id.clone(),
                },
            );
            runtime.reservations = runtime.reservations.saturating_sub(1);
            runtime.last_activity = tokio::time::Instant::now();
        }
        reservation.disarm();
        drop(reservation);
        if entry.write_tx.send(frame).is_err() {
            let error = AcpTransportError::retryable(
                "failed to write ACP subprocess stdin: channel closed",
            );
            self.inner.fail_process(entry.id, error.clone()).await;
            return Err(error);
        }
        self.active = Some(ActivePrompt {
            acp_session_id,
            prompt_id,
            key,
            session_id,
            model,
            rx,
            finished: None,
            reusable: false,
            cancelled: false,
            cancel_sent: false,
        });
        Ok(())
    }

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        let Some(active) = self.active.as_mut() else {
            return Ok(());
        };
        active.cancelled = true;
        active.reusable = false;
        if active.cancel_sent {
            return Ok(());
        }
        active.cancel_sent = true;
        let entry = {
            let state = lock(&self.inner.state);
            state.processes.get(&self.process_id).cloned()
        };
        let Some(entry) = entry else {
            return Ok(());
        };
        let frame = build_cancel_notification(&SessionId::new(active.acp_session_id.clone()))
            .map_err(AcpTransportError::from_protocol)?;
        if entry.write_tx.send(frame).is_err() {
            tracing::debug!(
                session_id = %active.acp_session_id,
                "failed to queue ACP session/cancel"
            );
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), AcpTransportError> {
        self.finish_session(true);
        Ok(())
    }
}
