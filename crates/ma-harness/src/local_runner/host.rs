// SPDX-License-Identifier: Apache-2.0

//! In-memory [`HarnessHost`] for embedded local runs and examples.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ma_api::ids::{IdPrefix, new_id};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::context::AttemptState;
use crate::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptRetry, DriverAttemptStart,
    DriverCompaction, DriverError, HarnessHost,
};
use crate::events;
use crate::model::ModelUsage;
use crate::provider::{ModelProviderRoute, ProviderFailure};
use crate::{EventDraft, StoredEvent};

/// Preview frame published on the in-memory broadcast channel.
#[derive(Debug, Clone, PartialEq)]
pub struct PreviewFrame {
    /// Preview event kind (`event_start` or `event_delta`).
    pub event: String,
    /// Preview payload.
    pub data: Value,
}

/// Cooperative cancellation token shared with an [`super::InMemoryHost`].
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
}

impl CancelToken {
    /// Creates a fresh, uncancelled token.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests interruption of the current local run.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    /// Returns whether cancellation has been requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Clears a previous cancellation request.
    pub fn reset(&self) {
        self.cancelled.store(false, Ordering::SeqCst);
    }
}

/// Kind of usage entry recorded in the in-memory ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageKind {
    /// Normal conversation model attempt.
    Model,
    /// Context compaction model call.
    Compaction,
}

/// One terminal attempt recorded in the in-memory usage ledger.
#[derive(Debug, Clone)]
pub struct RecordedUsage {
    /// Attempt id.
    pub attempt_id: String,
    /// Provider id.
    pub provider_id: String,
    /// Wire model id.
    pub wire_model: String,
    /// Reported token usage.
    pub usage: ModelUsage,
    /// Whether the call was a conversation attempt or compaction call.
    pub kind: UsageKind,
}

struct Inner {
    events: Vec<StoredEvent>,
    attempts: HashMap<String, AttemptState>,
    status: String,
}

/// In-memory [`HarnessHost`] with an append-only event log, preview channel, and cancel token.
pub struct InMemoryHost {
    route: Arc<dyn ModelProviderRoute>,
    inner: Mutex<Inner>,
    preview_tx: broadcast::Sender<PreviewFrame>,
    cancel: CancelToken,
    usage_ledger: Mutex<Vec<RecordedUsage>>,
}

impl std::fmt::Debug for InMemoryHost {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InMemoryHost")
            .field("route", &self.route.provider_id())
            .field("cancel", &self.cancel.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl InMemoryHost {
    /// Creates an empty in-memory host for one provider route.
    #[must_use]
    pub fn new(route: Arc<dyn ModelProviderRoute>) -> Self {
        Self::with_events(Vec::new(), route)
    }

    /// Restores a host from a previously persisted event log (durable replay).
    #[must_use]
    pub fn with_events(events: Vec<StoredEvent>, route: Arc<dyn ModelProviderRoute>) -> Self {
        let (preview_tx, _) = broadcast::channel(64);
        Self {
            route,
            inner: Mutex::new(Inner {
                events,
                attempts: HashMap::new(),
                status: "idle".to_owned(),
            }),
            preview_tx,
            cancel: CancelToken::new(),
            usage_ledger: Mutex::new(Vec::new()),
        }
    }

    /// Returns a snapshot of the append-only event log.
    #[must_use]
    pub fn events(&self) -> Vec<StoredEvent> {
        self.inner
            .lock()
            .map(|inner| inner.events.clone())
            .unwrap_or_default()
    }

    /// Returns a snapshot of replayable model attempt states keyed by start event id.
    #[must_use]
    pub fn attempts(&self) -> HashMap<String, AttemptState> {
        self.inner
            .lock()
            .map(|inner| inner.attempts.clone())
            .unwrap_or_default()
    }

    /// Subscribes to best-effort preview frames.
    #[must_use]
    pub fn subscribe_previews(&self) -> broadcast::Receiver<PreviewFrame> {
        self.preview_tx.subscribe()
    }

    /// Returns the shared cancellation token.
    #[must_use]
    pub fn cancel_token(&self) -> CancelToken {
        self.cancel.clone()
    }

    /// Returns recorded usage entries in commit order.
    #[must_use]
    pub fn usage_ledger(&self) -> Vec<RecordedUsage> {
        self.usage_ledger
            .lock()
            .map(|ledger| ledger.clone())
            .unwrap_or_default()
    }

    /// Appends a draft event to the in-memory log, assigning the next sequence number.
    pub fn append_draft(&self, draft: EventDraft) -> StoredEvent {
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        push_draft(&mut inner, draft)
    }

    fn append_draft_locked(inner: &mut Inner, draft: EventDraft) -> StoredEvent {
        push_draft(inner, draft)
    }

    /// Records a completed conversation attempt and its usage.
    pub(crate) fn complete_attempt(
        &self,
        attempt: &DriverAttemptRef,
        output: &crate::provider::ModelOutput,
    ) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.attempts.insert(
                attempt.start_id.clone(),
                AttemptState {
                    provider_id: attempt.provider_id.clone(),
                    wire_model: attempt.wire_model.clone(),
                    message: Some(output.provider_message.clone()),
                },
            );
        }
        self.record_usage(
            attempt.attempt_id.clone(),
            attempt.provider_id.clone(),
            attempt.wire_model.clone(),
            output.usage.clone().unwrap_or_default(),
            UsageKind::Model,
        );
    }

    fn record_usage(
        &self,
        attempt_id: String,
        provider_id: String,
        wire_model: String,
        usage: ModelUsage,
        kind: UsageKind,
    ) {
        let mut ledger = match self.usage_ledger.lock() {
            Ok(ledger) => ledger,
            Err(poisoned) => poisoned.into_inner(),
        };
        ledger.push(RecordedUsage {
            attempt_id,
            provider_id,
            wire_model,
            usage,
            kind,
        });
    }
}

fn push_draft(inner: &mut Inner, draft: EventDraft) -> StoredEvent {
    let seq = inner
        .events
        .last()
        .map_or(1, |event| event.seq.saturating_add(1));
    let stored = StoredEvent {
        seq,
        id: draft.id,
        thread_id: draft.thread_id,
        event_type: draft.event_type,
        data: draft.payload,
    };
    inner.events.push(stored.clone());
    stored
}

#[async_trait]
impl HarnessHost for InMemoryHost {
    fn resolve_model(
        &self,
        _model: &Value,
    ) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(Arc::clone(&self.route))
    }

    async fn check_interrupt(&self) -> Result<bool, DriverError> {
        Ok(self.cancel.is_cancelled())
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        Ok(true)
    }

    fn lease_renew_interval(&self) -> Duration {
        Duration::from_secs(5)
    }

    async fn emit_preview(&self, event: &str, data: Value) {
        let _ = self.preview_tx.send(PreviewFrame {
            event: event.to_owned(),
            data,
        });
    }

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        let ts = events::now_timestamp();
        let attempt_id = new_id(IdPrefix::ModelAttempt);
        let start_draft = events::model_request_start(&ts);
        let start_id = start_draft.id.clone();
        let manifest = json!({
            "provider_id": start.provider_id,
            "wire_model": start.wire_model,
            "message_count": start.message_count,
            "tool_count": start.tool_count,
        });
        {
            let mut inner = match self.inner.lock() {
                Ok(inner) => inner,
                Err(poisoned) => poisoned.into_inner(),
            };
            if inner.status != "running" {
                let running = events::status_running(&ts);
                Self::append_draft_locked(&mut inner, running);
            }
            Self::append_draft_locked(&mut inner, start_draft);
            inner.attempts.insert(
                start_id.clone(),
                AttemptState {
                    provider_id: start.provider_id.clone(),
                    wire_model: start.wire_model.clone(),
                    message: None,
                },
            );
            inner.status = "running".to_owned();
        }
        Ok(AttemptStartOutcome::Started(DriverAttemptRef {
            start_id,
            attempt_id,
            provider_id: start.provider_id,
            wire_model: start.wire_model,
            manifest,
        }))
    }

    async fn record_attempt_retry(&self, retry: DriverAttemptRetry) -> Result<(), DriverError> {
        let ts = events::now_timestamp();
        let usage = json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        });
        let drafts = [
            events::model_request_end(&retry.attempt.start_id, true, &usage, &ts),
            events::session_error(
                &retry.failure.error_type,
                &retry.failure.message,
                if retry.failure.retryable || retry.failure.context_overflow {
                    "retrying"
                } else {
                    "terminal"
                },
                &ts,
            ),
            events::status_rescheduled(&ts),
        ];
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        for draft in drafts {
            Self::append_draft_locked(&mut inner, draft);
        }
        if let Some(attempt) = inner.attempts.get_mut(&retry.attempt.start_id) {
            attempt.message = None;
        }
        inner.status = "rescheduling".to_owned();
        Ok(())
    }

    async fn commit_compaction(&self, compaction: DriverCompaction) -> Result<(), DriverError> {
        let ts = events::now_timestamp();
        let draft = events::thread_context_compacted(
            &compaction.summary,
            compaction.boundary_seq,
            compaction.boundary_event_id.as_deref(),
            compaction.tokens_before,
            compaction.trigger.as_str(),
            &ts,
        );
        self.append_draft(draft);
        self.record_usage(
            new_id(IdPrefix::ModelAttempt),
            compaction.provider_id,
            compaction.wire_model,
            compaction.usage,
            UsageKind::Compaction,
        );
        Ok(())
    }
}
