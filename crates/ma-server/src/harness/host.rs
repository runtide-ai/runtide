// SPDX-License-Identifier: Apache-2.0

//! Control-plane [`HarnessHost`] implementation mediating driver access to store and routes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptRetry, DriverAttemptStart,
    DriverCompaction, DriverError, DriverStepFailure, HarnessHost,
};
use ma_harness::events;
use ma_harness::provider::{ModelProviderRoute, ProviderFailure};
use ma_harness::thinking::ThinkingContentPolicy;
use ma_store::blob::BlobStore;
use ma_store::files::FileRow;
use ma_store::harness::{
    CancelChildrenMode, HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate,
    HarnessSessionUpdate, INTERRUPT_PENDING_CONFLICT,
};
use ma_store::{SessionPreview, StoreError};
use serde_json::{Value, json};

use super::interrupt_hub::InterruptSubscription;
use super::subagent::ThreadContext;
use super::support::{add_usage, model_usage, new_event, request_manifest};
use super::{HarnessError, HarnessRuntime};

pub(super) struct ServerHarnessHost<'a> {
    runtime: &'a HarnessRuntime,
    lease: &'a HarnessLease,
    ctx: &'a ThreadContext,
    interrupt: &'a InterruptSubscription,
    thinking_content: ThinkingContentPolicy,
    thread_status: Mutex<String>,
    session_usage: Mutex<Value>,
    mcp_compacted: AtomicBool,
}

pub(super) async fn resolve_media_row(
    blob: &dyn BlobStore,
    file_id: &str,
    row: FileRow,
) -> Option<ma_harness::media::ResolvedMediaFile> {
    if !row.downloadable {
        return None;
    }
    let expected_size = usize::try_from(row.size_bytes).unwrap_or(usize::MAX);
    if expected_size > ma_harness::media::MAX_MEDIA_DOCUMENT_BYTES {
        return None;
    }
    let bytes = match blob.get(&row.blob_key).await {
        Ok(bytes) => bytes,
        Err(_) => {
            tracing::debug!(file_id = %file_id, "media file content unavailable");
            return None;
        }
    };
    if bytes.len() != expected_size
        || crate::handlers::verify_blob(&bytes, row.size_bytes, &row.sha256).is_err()
    {
        return None;
    }
    let size_bytes = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    Some(ma_harness::media::ResolvedMediaFile {
        media_type: row.mime_type,
        data: STANDARD.encode(&bytes),
        size_bytes,
    })
}

impl<'a> ServerHarnessHost<'a> {
    pub(super) fn new(
        runtime: &'a HarnessRuntime,
        lease: &'a HarnessLease,
        ctx: &'a ThreadContext,
        interrupt: &'a InterruptSubscription,
        thinking_content: ThinkingContentPolicy,
    ) -> Self {
        Self {
            runtime,
            lease,
            ctx,
            interrupt,
            thinking_content,
            thread_status: Mutex::new(ctx.effective_status().to_owned()),
            session_usage: Mutex::new(ctx.session.usage.clone()),
            mcp_compacted: AtomicBool::new(false),
        }
    }

    pub(super) fn mcp_compacted(&self) -> bool {
        self.mcp_compacted.load(Ordering::Acquire)
    }

    pub(super) fn current_usage(&self) -> Value {
        match self.session_usage.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    fn set_usage(&self, usage: Value) {
        let mut guard = match self.session_usage.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = usage;
    }

    fn current_status(&self) -> String {
        match self.thread_status.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    fn set_status(&self, status: &str) {
        let mut guard = match self.thread_status.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.clear();
        guard.push_str(status);
    }
}

#[async_trait]
impl HarnessHost for ServerHarnessHost<'_> {
    fn resolve_model(&self, model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        self.runtime.resolver.resolve(model)
    }

    async fn check_interrupt(&self) -> Result<bool, DriverError> {
        let query_db = self.interrupt.needs_db_check();
        crate::metrics::global().record_interrupt_check(query_db);
        if !query_db {
            return Ok(false);
        }
        match self
            .runtime
            .store
            .has_unhandled_interrupt_for_thread(
                &self.lease.workspace_id,
                &self.lease.session_id,
                &self.lease.thread_id,
                self.lease.turn_start_seq,
            )
            .await
        {
            Ok(true) => {
                self.interrupt.mark_dirty();
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(error) => {
                self.interrupt.mark_dirty();
                Err(DriverError::Host(error.to_string()))
            }
        }
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        self.runtime
            .store
            .renew_harness_lease(self.lease, self.runtime.lease_ttl_seconds)
            .await
            .map_err(|error| DriverError::Host(error.to_string()))
    }

    fn lease_renew_interval(&self) -> Duration {
        self.runtime.lease_renew_interval()
    }

    fn thinking_content_policy(&self) -> ThinkingContentPolicy {
        self.thinking_content
    }

    async fn resolve_media_file(
        &self,
        file_id: &str,
    ) -> Result<Option<ma_harness::media::ResolvedMediaFile>, DriverError> {
        let Some(blob) = &self.runtime.blob else {
            return Ok(None);
        };
        let row = match self
            .runtime
            .store
            .get_file(&self.lease.workspace_id, file_id)
            .await
        {
            Ok(row) => row,
            Err(StoreError::NotFound) => return Ok(None),
            Err(error) => return Err(DriverError::Host(error.to_string())),
        };
        Ok(resolve_media_row(blob.as_ref(), file_id, row).await)
    }

    async fn emit_preview(&self, event: &str, data: Value) {
        if !self.thinking_content.enabled
            && ma_harness::thinking::is_thinking_content_preview(event, &data)
        {
            return;
        }
        let store = self
            .runtime
            .preview_store
            .as_ref()
            .unwrap_or(&self.runtime.store);
        store
            .publish_session_preview_in_workspace(
                &self.lease.workspace_id,
                SessionPreview {
                    session_id: self.lease.session_id.clone(),
                    thread_id: Some(self.lease.thread_id.clone()),
                    event: event.to_owned(),
                    data,
                },
            )
            .await;
    }

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        let ts = events::now_timestamp();
        let status_needed = self.current_status() != "running";
        let start_draft = events::model_request_start(&ts);
        let start_id = start_draft.id.clone();
        let attempt_id = new_id(IdPrefix::ModelAttempt);
        let manifest = request_manifest(
            &start.provider_id,
            &start.wire_model,
            &start.system_prompt,
            start.message_count,
            start.tool_count,
            &start.tools_sha256,
        );
        let mut start_events = Vec::new();
        if status_needed {
            start_events.push(self.ctx.status_event("running", None, &ts));
        }
        start_events.push(new_event(start_draft));
        let mut start_commit = HarnessCommit {
            events: start_events,
            run: HarnessRunUpdate {
                state: Some("running".to_owned()),
                ..Default::default()
            },
            attempts: vec![HarnessAttemptWrite {
                id: attempt_id.clone(),
                start_event_id: start_id.clone(),
                provider_id: start.provider_id.clone(),
                wire_model: start.wire_model.clone(),
                request_manifest: manifest.clone(),
                state: "started".to_owned(),
                provider_state: json!({}),
                usage: model_usage(None),
                error: None,
            }],
            ..Default::default()
        };
        if status_needed {
            self.ctx
                .apply_status_to_commit(&mut start_commit, "running", Some(Value::Null), false);
        }
        match self.runtime.commit(self.lease, start_commit).await {
            Ok(_) => {
                self.set_status("running");
                Ok(AttemptStartOutcome::Started(DriverAttemptRef {
                    start_id,
                    attempt_id,
                    provider_id: start.provider_id,
                    wire_model: start.wire_model,
                    manifest,
                }))
            }
            Err(StoreError::Conflict(message)) if message == INTERRUPT_PENDING_CONFLICT => {
                Ok(AttemptStartOutcome::Interrupted)
            }
            Err(error) => Err(DriverError::Host(error.to_string())),
        }
    }

    async fn record_attempt_retry(&self, retry: DriverAttemptRetry) -> Result<(), DriverError> {
        let ts_err = events::now_timestamp();
        let usage = model_usage(retry.usage.as_ref());
        let usage_delta = retry.usage.as_ref().map(|_| usage.clone());
        let end = events::model_request_end(&retry.attempt.start_id, true, &usage, &ts_err);
        let retry_status = if retry.failure.retryable || retry.failure.context_overflow {
            "retrying"
        } else {
            "terminal"
        };
        let error_event = events::session_error(
            &retry.failure.error_type,
            &retry.failure.message,
            retry_status,
            &ts_err,
        );
        let attempt_write = HarnessAttemptWrite {
            id: retry.attempt.attempt_id,
            start_event_id: retry.attempt.start_id,
            provider_id: retry.attempt.provider_id,
            wire_model: retry.attempt.wire_model,
            request_manifest: retry.attempt.manifest,
            state: "failed".to_owned(),
            provider_state: json!({}),
            usage,
            error: Some(json!({
                "type": retry.failure.error_type,
                "message": retry.failure.message,
                "retryable": retry.failure.retryable,
            })),
        };
        let evs = vec![
            new_event(end),
            new_event(error_event),
            self.ctx.status_event("rescheduling", None, &ts_err),
        ];
        let mut commit = HarnessCommit {
            events: evs,
            usage_delta,
            attempts: vec![attempt_write],
            ..Default::default()
        };
        self.ctx
            .apply_status_to_commit(&mut commit, "rescheduling", None, false);
        self.runtime
            .commit(self.lease, commit)
            .await
            .map_err(|error| DriverError::Host(error.to_string()))?;
        self.set_status("rescheduling");
        if let Some(usage) = retry.usage.as_ref() {
            let next = add_usage(&self.current_usage(), Some(usage));
            self.set_usage(next);
        }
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
        let checkpoint_event_id = draft.id.clone();
        let next_session_usage = add_usage(&self.current_usage(), Some(&compaction.usage));
        let usage = model_usage(Some(&compaction.usage));
        let mut manifest = request_manifest(
            &compaction.provider_id,
            &compaction.wire_model,
            "",
            0,
            0,
            &ma_harness::manifest::tools_sha256(&[]),
        );
        if let Some(object) = manifest.as_object_mut() {
            object.insert("kind".to_owned(), json!("context_compaction"));
            object.insert("trigger".to_owned(), json!(compaction.trigger.as_str()));
            object.insert("tokens_before".to_owned(), json!(compaction.tokens_before));
        }
        let usage_delta = usage.clone();
        let attempt = HarnessAttemptWrite {
            id: new_id(IdPrefix::ModelAttempt),
            start_event_id: checkpoint_event_id,
            provider_id: compaction.provider_id,
            wire_model: compaction.wire_model,
            request_manifest: manifest,
            state: "completed".to_owned(),
            provider_state: json!({}),
            usage,
            error: None,
        };
        self.runtime
            .commit(
                self.lease,
                HarnessCommit {
                    events: vec![new_event(draft)],
                    usage_delta: Some(usage_delta),
                    attempts: vec![attempt],
                    clear_mcp_active_tools: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| DriverError::Host(error.to_string()))?;
        self.mcp_compacted.store(true, Ordering::Release);
        self.set_usage(next_session_usage);
        Ok(())
    }
}

impl HarnessRuntime {
    pub(super) async fn commit_driver_failure(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        failed: DriverStepFailure,
    ) -> Result<(), HarnessError> {
        let Some(attempt) = failed.attempt else {
            return self.fail_terminal(lease, ctx, &failed.failure).await;
        };
        let ts_err = events::now_timestamp();
        // Terminal failure has no host-local usage mirror: `usage_delta` is the authoritative
        // session update and the run settles without another step reading a cached snapshot.
        let usage = model_usage(failed.usage.as_ref());
        let usage_delta = failed.usage.as_ref().map(|_| usage.clone());
        let end = events::model_request_end(&attempt.start_id, true, &usage, &ts_err);
        let retry_status = if failed.exhausted {
            "exhausted"
        } else {
            "terminal"
        };
        let error_event = events::session_error(
            &failed.failure.error_type,
            &failed.failure.message,
            retry_status,
            &ts_err,
        );
        let attempt_write = HarnessAttemptWrite {
            id: attempt.attempt_id,
            start_event_id: attempt.start_id,
            provider_id: attempt.provider_id,
            wire_model: attempt.wire_model,
            request_manifest: attempt.manifest,
            state: "failed".to_owned(),
            provider_state: json!({}),
            usage,
            error: Some(json!({
                "type": failed.failure.error_type,
                "message": failed.failure.message,
                "retryable": failed.failure.retryable,
            })),
        };
        let (next_status, stop_reason) = if ctx.is_child || failed.exhausted {
            ("idle", Some(events::stop_reason("retries_exhausted")))
        } else {
            ("terminated", Some(Value::Null))
        };
        let terminal_event = ctx.status_event(next_status, stop_reason.clone(), &ts_err);
        let mut commit = HarnessCommit {
            events: vec![new_event(end), new_event(error_event), terminal_event],
            usage_delta,
            run: HarnessRunUpdate {
                state: Some("failed".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            attempts: vec![attempt_write],
            wake_parent_run: ctx.is_child,
            cancel_children: if !ctx.is_child && ctx.is_multiagent {
                CancelChildrenMode::AllActive
            } else {
                CancelChildrenMode::None
            },
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
        if !ctx.is_child && next_status == "terminated" && ctx.is_multiagent {
            commit.session = Some(HarnessSessionUpdate {
                status: Some("terminated".to_owned()),
                stop_reason: Some(Value::Null),
                usage: None,
            });
        }
        self.commit(lease, commit).await?;
        Ok(())
    }
}
