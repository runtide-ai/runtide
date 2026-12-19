// SPDX-License-Identifier: Apache-2.0

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::provider::ProviderFailure;
use ma_store::StoreError;
use ma_store::harness::{
    HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessSessionUpdate,
    HarnessToolCallRow, HarnessToolCallWrite,
};
use ma_store::sessions::{NewSessionEvent, SessionRow};
use serde_json::{Value, json};

use super::support::{
    completed_call, find_canonical_result, find_tool_confirmation, find_user_result, model_usage,
    new_event, park_state, requires_action_reason, tool_result_event, work_generation_matches,
};
use super::{
    ConfirmedMcpCall, DEFAULT_DENY_MESSAGE, ENVIRONMENT_UNAVAILABLE, HarnessError, HarnessRuntime,
    INTERRUPTED_RESULT, UNKNOWN_TOOL_RESULT,
};

pub(super) enum RecoveryAction {
    Continue,
    Done,
    NoChanges,
}

impl HarnessRuntime {
    #[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
    pub(super) async fn settle_open_calls(
        &self,
        lease: &HarnessLease,
        session: &SessionRow,
        open_calls: &[HarnessToolCallRow],
        event_rows: &[StoredEvent],
        idle_requires_action: bool,
    ) -> Result<RecoveryAction, HarnessError> {
        // Recovery and settlement of open tool calls.
        let mut evs: Vec<NewSessionEvent> = Vec::new();
        let mut call_writes: Vec<HarnessToolCallWrite> = Vec::new();
        let mut blocking_remaining: Vec<String> = Vec::new();
        let mut confirmed_mcp: Vec<ConfirmedMcpCall> = Vec::new();
        let ts = events::now_timestamp();
        for call in open_calls {
            if let Some(result_id) = find_canonical_result(event_rows, &call.tool_use_id) {
                call_writes.push(completed_call(
                    &call.tool_use_id,
                    &call.family,
                    &call.name,
                    result_id,
                ));
                continue;
            }
            if call.state != "pending_confirmation"
                && let Some(result) = find_user_result(event_rows, call)
            {
                let text = events::content_text(result.data.get("content"));
                let is_error = result
                    .data
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let draft = tool_result_event(call, &text, is_error, &ts);
                let id = draft.id.clone();
                evs.push(new_event(draft));
                call_writes.push(completed_call(
                    &call.tool_use_id,
                    &call.family,
                    &call.name,
                    id,
                ));
                continue;
            }
            match call.state.as_str() {
                "pending_confirmation" => {
                    if let Some(confirm) = find_tool_confirmation(event_rows, &call.tool_use_id) {
                        let result = confirm
                            .data
                            .get("result")
                            .and_then(Value::as_str)
                            .unwrap_or("deny");
                        if result == "allow" {
                            if call.family == "mcp" {
                                let event_row =
                                    event_rows.iter().find(|event| event.id == call.tool_use_id);
                                match self.revalidate_confirmed_mcp(session, call, event_row) {
                                    Ok(confirmed) => {
                                        call_writes.push(HarnessToolCallWrite {
                                            tool_use_id: call.tool_use_id.clone(),
                                            family: call.family.clone(),
                                            name: call.name.clone(),
                                            state: "dispatched".to_owned(),
                                            work_id: None,
                                            claim_generation: None,
                                            result_event_id: None,
                                            mcp_snapshot_sha256: None,
                                        });
                                        confirmed_mcp.push(confirmed);
                                    }
                                    Err(reason) => {
                                        let draft = tool_result_event(
                                            call,
                                            &format!("MCP tool call refused: {reason}"),
                                            true,
                                            &ts,
                                        );
                                        let id = draft.id.clone();
                                        evs.push(new_event(draft));
                                        call_writes.push(completed_call(
                                            &call.tool_use_id,
                                            &call.family,
                                            &call.name,
                                            id,
                                        ));
                                    }
                                }
                            } else {
                                let work = self
                                    .store
                                    .ensure_harness_work(
                                        &lease.workspace_id,
                                        &lease.session_id,
                                        &session.environment_id,
                                    )
                                    .await?;
                                if let Some(work) = work {
                                    call_writes.push(HarnessToolCallWrite {
                                        tool_use_id: call.tool_use_id.clone(),
                                        family: call.family.clone(),
                                        name: call.name.clone(),
                                        state: "dispatched".to_owned(),
                                        work_id: Some(work.id),
                                        claim_generation: Some(work.claim_generation),
                                        result_event_id: None,
                                        mcp_snapshot_sha256: None,
                                    });
                                } else {
                                    let draft =
                                        tool_result_event(call, ENVIRONMENT_UNAVAILABLE, true, &ts);
                                    let id = draft.id.clone();
                                    evs.push(new_event(draft));
                                    call_writes.push(completed_call(
                                        &call.tool_use_id,
                                        &call.family,
                                        &call.name,
                                        id,
                                    ));
                                }
                            }
                        } else {
                            let message = confirm
                                .data
                                .get("deny_message")
                                .and_then(Value::as_str)
                                .filter(|value| !value.is_empty())
                                .unwrap_or(DEFAULT_DENY_MESSAGE);
                            let draft = tool_result_event(call, message, true, &ts);
                            let id = draft.id.clone();
                            evs.push(new_event(draft));
                            call_writes.push(completed_call(
                                &call.tool_use_id,
                                &call.family,
                                &call.name,
                                id,
                            ));
                        }
                    } else {
                        blocking_remaining.push(call.tool_use_id.clone());
                    }
                }
                "waiting_custom_result" => {
                    // A matching user.tool_result was already handled before the match.
                    blocking_remaining.push(call.tool_use_id.clone());
                }
                "dispatched" => {
                    let Some(work_id) = &call.work_id else {
                        let draft = tool_result_event(call, UNKNOWN_TOOL_RESULT, true, &ts);
                        let id = draft.id.clone();
                        evs.push(new_event(draft));
                        call_writes.push(completed_call(
                            &call.tool_use_id,
                            &call.family,
                            &call.name,
                            id,
                        ));
                        continue;
                    };
                    let now = time::OffsetDateTime::now_utc();
                    match self
                        .store
                        .get_environment_work(&lease.workspace_id, &session.environment_id, work_id)
                        .await
                    {
                        Ok(work) => {
                            let expired = matches!(work.state.as_str(), "starting" | "active")
                                && !ma_store::work::heartbeat_lease_live(
                                    work.latest_heartbeat_at,
                                    work.acknowledged_at,
                                    work.claimed_at,
                                    work.heartbeat_ttl_seconds,
                                    now,
                                );
                            let generation_matches = work_generation_matches(
                                call.claim_generation,
                                work.claim_generation,
                            );
                            if matches!(work.state.as_str(), "stopped" | "stopping")
                                || !generation_matches
                                || expired
                            {
                                if expired && generation_matches {
                                    let _ = self
                                        .store
                                        .stop_environment_work(
                                            &lease.workspace_id,
                                            &session.environment_id,
                                            work_id,
                                            true,
                                            None,
                                        )
                                        .await;
                                }
                                let draft = tool_result_event(call, UNKNOWN_TOOL_RESULT, true, &ts);
                                let id = draft.id.clone();
                                evs.push(new_event(draft));
                                call_writes.push(completed_call(
                                    &call.tool_use_id,
                                    &call.family,
                                    &call.name,
                                    id,
                                ));
                            }
                        }
                        Err(StoreError::NotFound) => {
                            let draft = tool_result_event(call, UNKNOWN_TOOL_RESULT, true, &ts);
                            let id = draft.id.clone();
                            evs.push(new_event(draft));
                            call_writes.push(completed_call(
                                &call.tool_use_id,
                                &call.family,
                                &call.name,
                                id,
                            ));
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                _ => {}
            }
        }

        if !confirmed_mcp.is_empty() {
            // Durably dispatch the confirmed MCP calls before invoking the
            // remote server so a crash can never re-execute them.
            self.commit(
                lease,
                HarnessCommit {
                    events: evs,
                    run: HarnessRunUpdate {
                        state: Some("running".to_owned()),
                        release_lease: false,
                        ..Default::default()
                    },
                    tool_calls: call_writes,
                    ..Default::default()
                },
            )
            .await?;
            for confirmed in confirmed_mcp {
                let outcome = Box::pin(self.execute_mcp_call_fenced(
                    lease,
                    session,
                    &confirmed.server_name,
                    &confirmed.tool_name,
                    confirmed.input,
                ))
                .await?;
                let Some((content, is_error)) = outcome else {
                    self.cancel_after_interrupt(lease, session).await?;
                    return Ok(RecoveryAction::Done);
                };
                let result = events::agent_mcp_tool_result(
                    &confirmed.tool_use_id,
                    &content,
                    is_error,
                    &events::now_timestamp(),
                );
                let result_id = result.id.clone();
                self.commit(
                    lease,
                    HarnessCommit {
                        events: vec![new_event(result)],
                        tool_calls: vec![completed_call(
                            &confirmed.tool_use_id,
                            "mcp",
                            &confirmed.composed_name,
                            result_id,
                        )],
                        ..Default::default()
                    },
                )
                .await?;
            }
            if !blocking_remaining.is_empty() {
                let ids = blocking_remaining.clone();
                let waiting_confirmation = blocking_remaining.iter().any(|id| {
                    open_calls
                        .iter()
                        .any(|call| &call.tool_use_id == id && call.state == "pending_confirmation")
                });
                let state = if waiting_confirmation {
                    "waiting_confirmation"
                } else {
                    "waiting_custom_tool"
                };
                self.commit(
                    lease,
                    HarnessCommit {
                        events: vec![new_event(events::status_idle(
                            requires_action_reason(&ids),
                            &ts,
                        ))],
                        session: Some(HarnessSessionUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(requires_action_reason(&ids)),
                            usage: None,
                        }),
                        run: HarnessRunUpdate {
                            state: Some(state.to_owned()),
                            release_lease: true,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await?;
                return Ok(RecoveryAction::Done);
            }
            if idle_requires_action {
                self.commit(
                    lease,
                    HarnessCommit {
                        events: vec![new_event(events::status_running(&ts))],
                        session: Some(HarnessSessionUpdate {
                            status: Some("running".to_owned()),
                            stop_reason: Some(Value::Null),
                            usage: None,
                        }),
                        run: HarnessRunUpdate {
                            state: Some("running".to_owned()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await?;
            }
            return Ok(RecoveryAction::Continue);
        }

        if !evs.is_empty() || !call_writes.is_empty() {
            let mut session_update = None;
            let mut run_update = HarnessRunUpdate::default();
            let mut release = false;
            if !blocking_remaining.is_empty() {
                let ids = blocking_remaining.clone();
                evs.push(new_event(events::status_idle(
                    requires_action_reason(&ids),
                    &ts,
                )));
                session_update = Some(HarnessSessionUpdate {
                    status: Some("idle".to_owned()),
                    stop_reason: Some(requires_action_reason(&ids)),
                    usage: None,
                });
                run_update.state = Some(park_state(open_calls, &call_writes).to_owned());
                run_update.release_lease = true;
                release = true;
            } else if idle_requires_action {
                evs.push(new_event(events::status_running(&ts)));
                session_update = Some(HarnessSessionUpdate {
                    status: Some("running".to_owned()),
                    stop_reason: Some(Value::Null),
                    usage: None,
                });
                run_update.state = Some("running".to_owned());
            }
            self.commit(
                lease,
                HarnessCommit {
                    events: evs,
                    session: session_update,
                    run: run_update,
                    tool_calls: call_writes,
                    ..Default::default()
                },
            )
            .await?;
            if release {
                return Ok(RecoveryAction::Done);
            }
            return Ok(RecoveryAction::Continue);
        }
        Ok(RecoveryAction::NoChanges)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn abort_interrupted_stream(
        &self,
        lease: &HarnessLease,
        open_calls: &[HarnessToolCallRow],
        start_id: &str,
        attempt_id: &str,
        provider_id: &str,
        wire_model: &str,
        manifest: &Value,
    ) -> Result<(), HarnessError> {
        let ts_end = events::now_timestamp();
        let end = events::model_request_end(start_id, true, &model_usage(None), &ts_end);
        let mut end_events = vec![new_event(end)];
        let attempt = HarnessAttemptWrite {
            id: attempt_id.to_owned(),
            start_event_id: start_id.to_owned(),
            provider_id: provider_id.to_owned(),
            wire_model: wire_model.to_owned(),
            request_manifest: manifest.clone(),
            state: "aborted".to_owned(),
            provider_state: json!({}),
            usage: model_usage(None),
            error: Some(json!({
                "type": "model_request_failed_error",
                "message": "interrupted while streaming",
            })),
        };
        let mut call_writes = Vec::new();
        for call in open_calls {
            let draft = tool_result_event(call, INTERRUPTED_RESULT, true, &ts_end);
            let id = draft.id.clone();
            end_events.push(new_event(draft));
            call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                id,
            ));
        }
        end_events.push(new_event(events::status_idle(
            events::stop_reason("end_turn"),
            &ts_end,
        )));
        self.commit(
            lease,
            HarnessCommit {
                events: end_events,
                session: Some(HarnessSessionUpdate {
                    status: Some("idle".to_owned()),
                    stop_reason: Some(events::stop_reason("end_turn")),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("cancelled".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                attempts: vec![attempt],
                tool_calls: call_writes,
            },
        )
        .await?;
        Ok(())
    }

    pub(super) async fn park(&self, lease: &HarnessLease, state: &str) -> Result<(), HarnessError> {
        self.commit(
            lease,
            HarnessCommit {
                run: HarnessRunUpdate {
                    state: Some(state.to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    pub(super) async fn fail_terminal(
        &self,
        lease: &HarnessLease,
        failure: &ProviderFailure,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let mut evs = vec![new_event(events::session_error(
            &failure.error_type,
            &failure.message,
            "terminal",
            &ts,
        ))];
        evs.push(new_event(events::status_terminated(&ts)));
        self.commit(
            lease,
            HarnessCommit {
                events: evs,
                session: Some(HarnessSessionUpdate {
                    status: Some("terminated".to_owned()),
                    stop_reason: Some(Value::Null),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("failed".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }
}
