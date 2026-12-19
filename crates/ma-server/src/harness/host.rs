// SPDX-License-Identifier: Apache-2.0

//! Control-plane [`HarnessHost`] implementation mediating driver access to store and routes.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptRetry, DriverAttemptStart,
    DriverCompaction, DriverError, DriverStepFailure, HarnessHost,
};
use ma_harness::events;
use ma_harness::provider::{ModelProviderRoute, ProviderFailure};
use ma_store::harness::{
    HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessSessionUpdate,
    INTERRUPT_PENDING_CONFLICT,
};
use ma_store::{SessionPreview, StoreError};
use serde_json::{Value, json};

use super::interrupt_hub::InterruptSubscription;
use super::support::{add_usage, model_usage, new_event, request_manifest};
use super::{HarnessError, HarnessRuntime};

pub(super) struct ServerHarnessHost<'a> {
    runtime: &'a HarnessRuntime,
    lease: &'a HarnessLease,
    interrupt: &'a InterruptSubscription,
    session_status: Mutex<String>,
    session_usage: Mutex<Value>,
}

impl<'a> ServerHarnessHost<'a> {
    pub(super) fn new(
        runtime: &'a HarnessRuntime,
        lease: &'a HarnessLease,
        interrupt: &'a InterruptSubscription,
        initial_status: String,
        initial_usage: Value,
    ) -> Self {
        Self {
            runtime,
            lease,
            interrupt,
            session_status: Mutex::new(initial_status),
            session_usage: Mutex::new(initial_usage),
        }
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
        match self.session_status.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    fn set_status(&self, status: &str) {
        let mut guard = match self.session_status.lock() {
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
            .has_unhandled_interrupt(
                &self.lease.workspace_id,
                &self.lease.session_id,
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

    async fn emit_preview(&self, event: &str, data: Value) {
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
        );
        let mut start_events = Vec::new();
        if status_needed {
            start_events.push(new_event(events::status_running(&ts)));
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
            start_commit.session = Some(HarnessSessionUpdate {
                status: Some("running".to_owned()),
                stop_reason: Some(Value::Null),
                usage: None,
            });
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
        let usage = model_usage(None);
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
            new_event(events::status_rescheduled(&ts_err)),
        ];
        self.runtime
            .commit(
                self.lease,
                HarnessCommit {
                    events: evs,
                    session: Some(HarnessSessionUpdate {
                        status: Some("rescheduling".to_owned()),
                        stop_reason: None,
                        usage: None,
                    }),
                    attempts: vec![attempt_write],
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| DriverError::Host(error.to_string()))?;
        self.set_status("rescheduling");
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
        let mut manifest =
            request_manifest(&compaction.provider_id, &compaction.wire_model, "", 0, 0);
        if let Some(object) = manifest.as_object_mut() {
            object.insert("kind".to_owned(), json!("context_compaction"));
            object.insert("trigger".to_owned(), json!(compaction.trigger.as_str()));
            object.insert("tokens_before".to_owned(), json!(compaction.tokens_before));
        }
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
                    session: Some(HarnessSessionUpdate {
                        status: None,
                        stop_reason: None,
                        usage: Some(next_session_usage.clone()),
                    }),
                    attempts: vec![attempt],
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| DriverError::Host(error.to_string()))?;
        self.set_usage(next_session_usage);
        Ok(())
    }
}

impl HarnessRuntime {
    pub(super) async fn commit_driver_failure(
        &self,
        lease: &HarnessLease,
        failed: DriverStepFailure,
    ) -> Result<(), HarnessError> {
        let Some(attempt) = failed.attempt else {
            return self.fail_terminal(lease, &failed.failure).await;
        };
        let ts_err = events::now_timestamp();
        let usage = model_usage(None);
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
        let (terminal_event, session_status, stop_reason) = if failed.exhausted {
            let reason = events::stop_reason("retries_exhausted");
            (
                events::status_idle(reason.clone(), &ts_err),
                "idle",
                Some(reason),
            )
        } else {
            (
                events::status_terminated(&ts_err),
                "terminated",
                Some(Value::Null),
            )
        };
        self.commit(
            lease,
            HarnessCommit {
                events: vec![
                    new_event(end),
                    new_event(error_event),
                    new_event(terminal_event),
                ],
                session: Some(HarnessSessionUpdate {
                    status: Some(session_status.to_owned()),
                    stop_reason,
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("failed".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                attempts: vec![attempt_write],
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }
}
