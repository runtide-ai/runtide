// SPDX-License-Identifier: Apache-2.0

//! Built-in `native@1` server-loop [`HarnessDriver`] implementation.

mod step;
mod stream;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use crate::driver::{
    AttemptStartOutcome, DriverAttemptRetry, DriverAttemptStart, DriverError, DriverStepFailure,
    DriverStepInput, DriverStepOutcome, DriverStepOutput, HarnessCapabilities, HarnessDescriptor,
    HarnessDriver, HarnessHost, HarnessLane,
};
use crate::loop_guard::LoopGuardConfig;
use crate::provider::ProviderFailure;
use crate::registry::{NATIVE_HARNESS_ID, NATIVE_HARNESS_VERSION};
use crate::retry::retry_delay;

use self::step::{
    OverflowRecovery, StepSetup, failed_before_attempt, prepare_step, recover_context_overflow,
};
use self::stream::{NativeStreamOutcome, stream_model_output};

const RETRY_SLEEP_STEP: Duration = Duration::from_millis(100);

/// Built-in deterministic server-loop harness driver (`native@1`).
#[derive(Debug, Default)]
pub struct NativeHarnessDriver {
    loop_guard: LoopGuardConfig,
}

impl NativeHarnessDriver {
    /// Creates a driver with explicit loop guard thresholds.
    #[must_use]
    pub fn new(loop_guard: LoopGuardConfig) -> Self {
        Self { loop_guard }
    }
}

#[async_trait]
impl HarnessDriver for NativeHarnessDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: NATIVE_HARNESS_ID.to_owned(),
            version: NATIVE_HARNESS_VERSION,
            lane: HarnessLane::ServerLoop,
            description: "Built-in deterministic server-loop harness driver".to_owned(),
            capabilities: HarnessCapabilities::native_v1(),
        }
    }

    fn id(&self) -> &str {
        NATIVE_HARNESS_ID
    }

    fn version(&self) -> i32 {
        NATIVE_HARNESS_VERSION
    }

    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        let model_id = input
            .agent_snapshot
            .get("model")
            .cloned()
            .unwrap_or(Value::Null);
        let route = match host.resolve_model(&model_id) {
            Ok(route) => route,
            Err(failure) => return Ok(failed_before_attempt(failure)),
        };
        let context_window = host
            .context_window_override(route.provider_id(), route.wire_model())
            .or_else(|| crate::budget::known_context_window(route.wire_model()));
        let StepSetup {
            mut prepared,
            mut compaction_used,
        } = match prepare_step(host, input, route.as_ref(), context_window, self.loop_guard).await?
        {
            Ok(setup) => setup,
            Err(outcome) => return Ok(outcome),
        };

        let mut attempt_index = 1u32;
        let mut active_status = input.session_status.clone();
        loop {
            if matches!(active_status.as_str(), "running" | "rescheduling")
                && host.check_interrupt().await?
            {
                return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
            }
            let attempt = match host
                .begin_attempt(DriverAttemptStart {
                    provider_id: route.provider_id().to_owned(),
                    wire_model: route.wire_model().to_owned(),
                    system_prompt: prepared.system_prompt.clone(),
                    message_count: prepared.message_count,
                    tool_count: prepared.tool_count,
                })
                .await?
            {
                AttemptStartOutcome::Started(attempt) => attempt,
                AttemptStartOutcome::Interrupted => {
                    return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
                }
            };

            let stream_result = match tokio::time::timeout(
                input.step_timeout,
                stream_model_output(host, route.as_ref(), Arc::clone(&prepared.request)),
            )
            .await
            {
                Ok(result) => result?,
                Err(_) => Err(ProviderFailure {
                    message: "model request timed out".to_owned(),
                    retryable: true,
                    retry_after: None,
                    error_type: "model_request_failed_error".to_owned(),
                    context_overflow: false,
                }),
            };

            if matches!(stream_result, Ok(NativeStreamOutcome::Interrupted)) {
                return Ok(DriverStepOutcome::InterruptedAttempt(Box::new(attempt)));
            }
            if !input.idle_requires_action && host.check_interrupt().await? {
                return Ok(DriverStepOutcome::InterruptedAttempt(Box::new(attempt)));
            }

            match stream_result {
                Ok(NativeStreamOutcome::Output(assembled)) => {
                    return Ok(DriverStepOutcome::Completed(Box::new(DriverStepOutput {
                        attempt,
                        output: assembled.output,
                        thinking_event_id: assembled.thinking_event_id,
                        message_event_id: assembled.message_event_id,
                        invalid_tool_inputs: assembled.invalid_tool_inputs,
                    })));
                }
                Ok(NativeStreamOutcome::Interrupted) => {
                    return Ok(DriverStepOutcome::InterruptedAttempt(Box::new(attempt)));
                }
                Err(failure) => {
                    if failure.context_overflow && !compaction_used {
                        match recover_context_overflow(
                            host,
                            input,
                            route.as_ref(),
                            self.loop_guard,
                            &attempt,
                            &failure,
                            prepared.prompt_tokens,
                        )
                        .await?
                        {
                            OverflowRecovery::Applied(next) => {
                                compaction_used = true;
                                prepared = next;
                                active_status = "rescheduling".to_owned();
                                continue;
                            }
                            OverflowRecovery::Interrupted => {
                                return Ok(DriverStepOutcome::InterruptedAttempt(Box::new(
                                    attempt,
                                )));
                            }
                            OverflowRecovery::Failed(compaction_failure) => {
                                return Ok(DriverStepOutcome::Failed(Box::new(
                                    DriverStepFailure {
                                        attempt: Some(attempt),
                                        failure: compaction_failure,
                                        exhausted: false,
                                    },
                                )));
                            }
                            OverflowRecovery::Outcome(outcome) => return Ok(outcome),
                            OverflowRecovery::NotApplicable => {}
                        }
                    }
                    let retryable = failure.retryable && !failure.context_overflow;
                    let exhausted = retryable && attempt_index >= input.max_attempts.max(1);
                    if retryable && !exhausted {
                        let delay = retry_delay(attempt_index, failure.retry_after);
                        host.record_attempt_retry(DriverAttemptRetry { attempt, failure })
                            .await?;
                        active_status = "rescheduling".to_owned();
                        if wait_for_retry(host, delay).await? {
                            return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
                        }
                        attempt_index += 1;
                        continue;
                    }
                    return Ok(DriverStepOutcome::Failed(Box::new(DriverStepFailure {
                        attempt: Some(attempt),
                        failure,
                        exhausted,
                    })));
                }
            }
        }
    }
}

async fn wait_for_retry(host: &dyn HarnessHost, delay: Duration) -> Result<bool, DriverError> {
    let deadline = tokio::time::Instant::now() + delay;
    let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
    lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_renew.tick().await;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(false);
        }
        tokio::select! {
            _ = tokio::time::sleep(remaining.min(RETRY_SLEEP_STEP)) => {}
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Err(DriverError::LeaseLost {
                        stage: "while waiting to retry model",
                    });
                }
                continue;
            }
        }
        if host.check_interrupt().await? {
            return Ok(true);
        }
    }
}
