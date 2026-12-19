// SPDX-License-Identifier: Apache-2.0

//! Active pooled ACP prompt streams and session binding finalization.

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
    pub(super) prompt: Vec<ContentBlock>,
}

pub(super) async fn start_prompt(
    inner: &Arc<PoolInner>,
    entry: &Arc<ProcessEntry>,
    spec: PromptSpec,
    mut reservation: Reservation,
) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
    let (tx, rx) = mpsc::unbounded_channel();
    {
        let mut runtime = lock(&entry.runtime);
        if !entry.alive.load(Ordering::SeqCst) {
            return Err(AcpTransportError::retryable(
                "ACP subprocess is not running",
            ));
        }
        runtime.active.insert(spec.acp_session_id.clone(), tx);
        runtime.reservations = runtime.reservations.saturating_sub(1);
        runtime.last_activity = tokio::time::Instant::now();
    }
    reservation.disarm();
    let session_id = SessionId::new(spec.acp_session_id.clone());
    let prompt_id = entry.next_id();
    let frame = match build_prompt_request(prompt_id.clone(), &session_id, spec.prompt) {
        Ok(frame) => frame,
        Err(error) => {
            inner.drop_active_slot(entry.id, &spec.acp_session_id, &prompt_id);
            return Err(AcpTransportError::from_protocol(error));
        }
    };
    {
        let mut runtime = lock(&entry.runtime);
        runtime.pending.insert(
            prompt_id.clone(),
            PendingResponse::Prompt {
                session_id: spec.acp_session_id.clone(),
            },
        );
    }
    if entry.write_tx.send(frame).is_err() {
        let error =
            AcpTransportError::retryable("failed to write ACP subprocess stdin: channel closed");
        inner.fail_process(entry.id, error.clone()).await;
        return Err(error);
    }
    Ok(Box::new(PooledAcpStream {
        inner: Arc::clone(inner),
        process_id: entry.id,
        acp_session_id: spec.acp_session_id,
        prompt_id,
        key: spec.key,
        session_id: spec.session_id,
        model: spec.model,
        rx,
        finished: None,
        reusable: false,
        cancelled: false,
        cancel_sent: false,
        closed: false,
    }))
}

fn finish_allows_reuse(finish: &FinishDetails) -> bool {
    match &finish.reason {
        crate::model::FinishReason::Stop | crate::model::FinishReason::Length => true,
        crate::model::FinishReason::Other(raw) => !matches!(raw.as_str(), "cancelled" | "unknown"),
        _ => false,
    }
}

struct PooledAcpStream {
    inner: Arc<PoolInner>,
    process_id: u64,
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
    closed: bool,
}

impl PooledAcpStream {
    fn finish_session(&mut self, allow_reuse: bool) {
        if self.closed {
            return;
        }
        self.closed = true;
        let reusable = allow_reuse && self.reusable && self.finished.is_some() && !self.cancelled;
        let need_cancel = self.finished.is_none() && !self.cancel_sent;
        let cancel_frame = need_cancel
            .then(|| build_cancel_notification(&SessionId::new(self.acp_session_id.clone())).ok())
            .flatten();
        let entry = self.inner.finalize_session(SessionCompletion {
            process_id: self.process_id,
            acp_session_id: &self.acp_session_id,
            prompt_id: &self.prompt_id,
            key: &self.key,
            runde_session_id: &self.session_id,
            model: self.model.as_deref(),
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
        if self.closed {
            return Ok(None);
        }
        match self.rx.recv().await {
            Some(SessionInbound::Event(event @ AcpStepEvent::Update(_))) => Ok(Some(event)),
            Some(SessionInbound::Event(AcpStepEvent::Finished(result))) => {
                self.reusable = !self.cancelled && finish_allows_reuse(&result.finish);
                self.finished = Some(result.finish.clone());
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

    async fn cancel(&mut self) -> Result<(), AcpTransportError> {
        if self.closed {
            return Ok(());
        }
        self.cancelled = true;
        self.reusable = false;
        if self.cancel_sent {
            return Ok(());
        }
        self.cancel_sent = true;
        let entry = {
            let state = lock(&self.inner.state);
            state.processes.get(&self.process_id).cloned()
        };
        let Some(entry) = entry else {
            return Ok(());
        };
        let frame = build_cancel_notification(&SessionId::new(self.acp_session_id.clone()))
            .map_err(AcpTransportError::from_protocol)?;
        if entry.write_tx.send(frame).is_err() {
            tracing::debug!(
                session_id = %self.acp_session_id,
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
