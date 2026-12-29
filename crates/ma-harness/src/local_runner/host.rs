// SPDX-License-Identifier: Apache-2.0

//! In-memory [`HarnessHost`] for embedded local runs and examples.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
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
use crate::step_commit::model_usage_json;
use crate::thinking::ThinkingContentPolicy;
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

pub(crate) struct Inner {
    events: Arc<Vec<StoredEvent>>,
    attempts: Arc<HashMap<String, AttemptState>>,
    status: String,
}

/// In-memory [`HarnessHost`] with an append-only event log, preview channel, and cancel token.
pub struct InMemoryHost {
    route: Arc<dyn ModelProviderRoute>,
    pub(crate) inner: Mutex<Inner>,
    preview_tx: broadcast::Sender<PreviewFrame>,
    cancel: CancelToken,
    thinking_content: ThinkingContentPolicy,
    pub(crate) usage_ledger: Mutex<Vec<RecordedUsage>>,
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
        let status = derived_status(&events);
        Self {
            route,
            inner: Mutex::new(Inner {
                events: Arc::new(events),
                attempts: Arc::new(HashMap::new()),
                status,
            }),
            preview_tx,
            cancel: CancelToken::new(),
            thinking_content: ThinkingContentPolicy::default(),
            usage_ledger: Mutex::new(Vec::new()),
        }
    }

    /// Configures the optional thinking-content extension policy for this host.
    #[must_use]
    pub fn with_thinking_content_policy(mut self, policy: ThinkingContentPolicy) -> Self {
        self.thinking_content = policy;
        self
    }

    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_usage(&self) -> MutexGuard<'_, Vec<RecordedUsage>> {
        self.usage_ledger
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Returns a shared snapshot of the append-only event log.
    #[must_use]
    pub fn events(&self) -> Arc<Vec<StoredEvent>> {
        Arc::clone(&self.lock_inner().events)
    }

    /// Returns a shared snapshot of replayable model attempt states keyed by start event id.
    #[must_use]
    pub fn attempts(&self) -> Arc<HashMap<String, AttemptState>> {
        Arc::clone(&self.lock_inner().attempts)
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
        self.lock_usage().clone()
    }

    /// Appends a draft event to the in-memory log, assigning the next sequence number.
    pub fn append_draft(&self, draft: EventDraft) -> StoredEvent {
        push_draft(&mut self.lock_inner(), draft)
    }

    /// Returns whether the session ended in a terminal failure.
    #[must_use]
    pub(crate) fn is_terminated(&self) -> bool {
        self.lock_inner().status == "terminated"
    }

    /// Closes an already-open run with `session.status_idle`, leaving fresh hosts untouched.
    pub(crate) fn close_open_run_if_needed(&self, timestamp: &str) {
        let mut inner = self.lock_inner();
        if matches!(inner.status.as_str(), "running" | "rescheduling") {
            push_draft(
                &mut inner,
                events::status_idle(events::stop_reason("end_turn"), timestamp),
            );
        }
    }

    /// Closes a failed run: attempt end when started, `session.error`, and terminal status.
    pub(crate) fn close_failed_run(
        &self,
        attempt: Option<&DriverAttemptRef>,
        usage: Option<&ModelUsage>,
        failure: &ProviderFailure,
        exhausted: bool,
        timestamp: &str,
    ) {
        if let Some(attempt) = attempt {
            self.close_attempt(attempt, usage, timestamp);
        }
        let retry_status = if exhausted { "exhausted" } else { "terminal" };
        let mut inner = self.lock_inner();
        let error = events::session_error(
            &failure.error_type,
            &failure.message,
            retry_status,
            timestamp,
        );
        push_draft(&mut inner, error);
        let status = if exhausted {
            events::status_idle(events::stop_reason("retries_exhausted"), timestamp)
        } else {
            events::status_terminated(timestamp)
        };
        push_draft(&mut inner, status);
    }

    /// Records a completed conversation attempt and its usage.
    pub(crate) fn complete_attempt(
        &self,
        attempt: &DriverAttemptRef,
        output: &crate::provider::ModelOutput,
    ) {
        {
            let mut inner = self.lock_inner();
            Arc::make_mut(&mut inner.attempts).insert(
                attempt.start_id.clone(),
                AttemptState {
                    provider_id: attempt.provider_id.clone(),
                    wire_model: attempt.wire_model.clone(),
                    message: Some(output.provider_message.clone()),
                    manifest: Some(crate::manifest::AttemptManifest::from_value(
                        &attempt.manifest,
                    )),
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

    /// Closes an interrupted or failed conversation attempt with its reported usage.
    pub(crate) fn close_attempt(
        &self,
        attempt: &DriverAttemptRef,
        usage: Option<&ModelUsage>,
        timestamp: &str,
    ) {
        let end =
            events::model_request_end(&attempt.start_id, true, &model_usage_json(usage), timestamp);
        self.append_draft(end);
        self.record_terminal_usage(attempt, usage);
    }

    fn record_terminal_usage(&self, attempt: &DriverAttemptRef, usage: Option<&ModelUsage>) {
        if let Some(usage) = usage {
            self.record_usage(
                attempt.attempt_id.clone(),
                attempt.provider_id.clone(),
                attempt.wire_model.clone(),
                usage.clone(),
                UsageKind::Model,
            );
        }
    }

    fn record_usage(
        &self,
        attempt_id: String,
        provider_id: String,
        wire_model: String,
        usage: ModelUsage,
        kind: UsageKind,
    ) {
        self.lock_usage().push(RecordedUsage {
            attempt_id,
            provider_id,
            wire_model,
            usage,
            kind,
        });
    }
}

fn derived_status(events: &[StoredEvent]) -> String {
    events
        .iter()
        .rev()
        .find_map(|event| match event.event_type.as_str() {
            "session.status_running" => Some("running"),
            "session.status_rescheduled" => Some("rescheduling"),
            "session.status_idle" => Some("idle"),
            "session.status_terminated" => Some("terminated"),
            _ => None,
        })
        .unwrap_or("idle")
        .to_owned()
}

fn push_draft(inner: &mut Inner, draft: EventDraft) -> StoredEvent {
    match draft.event_type.as_str() {
        "session.status_running" => inner.status = "running".to_owned(),
        "session.status_rescheduled" => inner.status = "rescheduling".to_owned(),
        "session.status_idle" => inner.status = "idle".to_owned(),
        "session.status_terminated" => inner.status = "terminated".to_owned(),
        _ => {}
    }
    let events = Arc::make_mut(&mut inner.events);
    let seq = events.last().map_or(1, |event| event.seq.saturating_add(1));
    let stored = StoredEvent {
        seq,
        id: draft.id,
        thread_id: draft.thread_id,
        event_type: draft.event_type,
        data: draft.payload,
    };
    events.push(stored.clone());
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

    fn thinking_content_policy(&self) -> ThinkingContentPolicy {
        self.thinking_content
    }

    async fn emit_preview(&self, event: &str, data: Value) {
        if !self.thinking_content.enabled
            && crate::thinking::is_thinking_content_preview(event, &data)
        {
            return;
        }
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
            "system_sha256": crate::manifest::system_sha256(&start.system_prompt),
            "message_count": start.message_count,
            "tool_count": start.tool_count,
            "tools_sha256": start.tools_sha256,
        });
        {
            let mut inner = self.lock_inner();
            if inner.status != "running" {
                let running = events::status_running(&ts);
                push_draft(&mut inner, running);
            }
            push_draft(&mut inner, start_draft);
            Arc::make_mut(&mut inner.attempts).insert(
                start_id.clone(),
                AttemptState {
                    provider_id: start.provider_id.clone(),
                    wire_model: start.wire_model.clone(),
                    message: None,
                    manifest: Some(crate::manifest::AttemptManifest::from_value(&manifest)),
                },
            );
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
        let usage = model_usage_json(retry.usage.as_ref());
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
        let mut inner = self.lock_inner();
        for draft in drafts {
            push_draft(&mut inner, draft);
        }
        if let Some(attempt) = Arc::make_mut(&mut inner.attempts).get_mut(&retry.attempt.start_id) {
            attempt.message = None;
        }
        drop(inner);
        self.record_terminal_usage(&retry.attempt, retry.usage.as_ref());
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
