// SPDX-License-Identifier: Apache-2.0

//! Built-in `native@1` server-loop [`HarnessDriver`] implementation.

mod step;
mod stream;
mod stream_accumulator;

pub(crate) use self::stream_accumulator::collect_response;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use crate::driver::{
    AttemptStartOutcome, DriverAttemptInterrupt, DriverAttemptRef, DriverAttemptRetry,
    DriverAttemptStart, DriverError, DriverStepFailure, DriverStepInput, DriverStepOutcome,
    DriverStepOutput, HarnessCapabilities, HarnessDescriptor, HarnessDriver, HarnessHost,
    HarnessLane,
};
use crate::loop_guard::LoopGuardConfig;
use crate::model::ModelUsage;
use crate::provider::ProviderFailure;
use crate::registry::{NATIVE_HARNESS_ID, NATIVE_HARNESS_VERSION};
use crate::retry::retry_delay;

use self::step::{
    OverflowRecovery, StepSetup, failed_before_attempt, prepare_step, recover_context_overflow,
};
use self::stream::{NativeStreamOutcome, stream_model_output};

const RETRY_SLEEP_STEP: Duration = Duration::from_millis(100);
/// Minimum remaining step budget required to wait out a retry delay and start another attempt.
const MIN_RETRY_ATTEMPT_BUDGET: Duration = Duration::from_millis(1);

/// Returns the wall-clock deadline for one native step: the per-attempt budget for every allowed
/// attempt plus one compaction budget. The control plane's outer watchdog adds retry slack on top,
/// so keeping retries inside this deadline prevents outer termination.
fn step_deadline(input: &DriverStepInput) -> tokio::time::Instant {
    let attempts = input.max_attempts.max(1);
    let budget = input
        .step_timeout
        .saturating_mul(attempts)
        .saturating_add(input.step_timeout);
    let now = tokio::time::Instant::now();
    now.checked_add(budget).unwrap_or(now)
}

/// Records and waits out a retry delay; returns `None` when the next attempt should start, or a
/// terminal/interrupted outcome when the remaining step budget cannot cover the wait.
async fn schedule_retry(
    host: &dyn HarnessHost,
    deadline: tokio::time::Instant,
    attempt_index: u32,
    attempt: DriverAttemptRef,
    failure: ProviderFailure,
    usage: Option<ModelUsage>,
) -> Result<Option<DriverStepOutcome>, DriverError> {
    let delay = retry_delay(attempt_index, failure.retry_after);
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if delay.saturating_add(MIN_RETRY_ATTEMPT_BUDGET) > remaining {
        return Ok(Some(DriverStepOutcome::Failed(Box::new(
            DriverStepFailure {
                attempt: Some(attempt),
                failure,
                exhausted: true,
                usage,
            },
        ))));
    }
    let delay = delay.min(remaining.saturating_sub(MIN_RETRY_ATTEMPT_BUDGET));
    host.record_attempt_retry(DriverAttemptRetry {
        attempt,
        failure,
        usage,
    })
    .await?;
    if wait_for_retry(host, delay).await? {
        return Ok(Some(DriverStepOutcome::InterruptedBeforeAttempt));
    }
    Ok(None)
}

fn interrupted_attempt(attempt: DriverAttemptRef, usage: Option<ModelUsage>) -> DriverStepOutcome {
    DriverStepOutcome::InterruptedAttempt(Box::new(DriverAttemptInterrupt { attempt, usage }))
}

fn failed_attempt(
    attempt: DriverAttemptRef,
    failure: ProviderFailure,
    exhausted: bool,
    usage: Option<ModelUsage>,
) -> DriverStepOutcome {
    DriverStepOutcome::Failed(Box::new(DriverStepFailure {
        attempt: Some(attempt),
        failure,
        exhausted,
        usage,
    }))
}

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
        let deadline = step_deadline(input);
        let max_attempts = input.max_attempts.max(1);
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
        let resolved_files = resolve_media_files(host, input).await?;
        let StepSetup {
            mut prepared,
            mut compaction_used,
        } = match prepare_step(
            host,
            input,
            route.as_ref(),
            context_window,
            self.loop_guard,
            &resolved_files,
        )
        .await?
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
                    system_prompt: prepared.request.system.clone(),
                    message_count: prepared.message_count,
                    tool_count: prepared.tool_count,
                    tools_sha256: prepared.tools_sha256.clone(),
                })
                .await?
            {
                AttemptStartOutcome::Started(attempt) => attempt,
                AttemptStartOutcome::Interrupted => {
                    return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
                }
            };

            let thinking_policy = host.thinking_content_policy();
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let attempt_timeout = input.step_timeout.min(remaining);
            let stream_outcome = stream_model_output(
                host,
                route.as_ref(),
                Arc::clone(&prepared.request),
                thinking_policy,
                attempt_timeout,
            )
            .await?;
            let (failure, usage) = match stream_outcome {
                NativeStreamOutcome::Output(assembled) => {
                    if host.check_interrupt().await? {
                        return Ok(interrupted_attempt(attempt, assembled.output.usage.clone()));
                    }
                    return Ok(DriverStepOutcome::Completed(Box::new(DriverStepOutput {
                        attempt,
                        output: assembled.output,
                        thinking_event_id: assembled.thinking_event_id,
                        thinking_blocks: assembled.thinking_blocks,
                        message_event_id: assembled.message_event_id,
                        invalid_tool_inputs: assembled.invalid_tool_inputs,
                    })));
                }
                NativeStreamOutcome::Interrupted { usage } => {
                    return Ok(interrupted_attempt(attempt, usage));
                }
                NativeStreamOutcome::LeaseLost { stage, usage } => {
                    return Err(DriverError::LeaseLost { stage, usage });
                }
                NativeStreamOutcome::Failed { failure, usage } => {
                    if host.check_interrupt().await? {
                        return Ok(interrupted_attempt(attempt, usage));
                    }
                    (failure, usage)
                }
            };
            if failure.context_overflow && !compaction_used {
                match recover_context_overflow(
                    host,
                    input,
                    route.as_ref(),
                    self.loop_guard,
                    &attempt,
                    &failure,
                    usage.as_ref(),
                    prepared.prompt_tokens,
                    &resolved_files,
                )
                .await?
                {
                    OverflowRecovery::Applied(next) => {
                        compaction_used = true;
                        prepared = next;
                        active_status = "rescheduling".to_owned();
                        attempt_index = attempt_index.saturating_add(1);
                        continue;
                    }
                    OverflowRecovery::Interrupted => {
                        return Ok(interrupted_attempt(attempt, usage));
                    }
                    OverflowRecovery::Failed(compaction_failure) => {
                        return Ok(failed_attempt(attempt, compaction_failure, false, usage));
                    }
                    OverflowRecovery::Outcome(outcome) => return Ok(outcome),
                    OverflowRecovery::NotApplicable => {}
                }
            }
            let retryable = failure.retryable && !failure.context_overflow;
            let attempts_exhausted = retryable && attempt_index >= max_attempts;
            if retryable && !attempts_exhausted {
                if let Some(outcome) =
                    schedule_retry(host, deadline, attempt_index, attempt, failure, usage).await?
                {
                    return Ok(outcome);
                }
                active_status = "rescheduling".to_owned();
                attempt_index = attempt_index.saturating_add(1);
                continue;
            }
            return Ok(failed_attempt(attempt, failure, attempts_exhausted, usage));
        }
    }
}

async fn resolve_media_files(
    host: &dyn HarnessHost,
    input: &DriverStepInput,
) -> Result<HashMap<String, crate::media::ResolvedMediaFile>, DriverError> {
    let file_ids = crate::content::collect_file_ids(&input.events, &input.thread_id);
    let mut resolved = HashMap::with_capacity(file_ids.len());
    for file_id in file_ids {
        if let Some(file) = host.resolve_media_file(&file_id).await? {
            resolved.insert(file_id, file);
        }
    }
    Ok(resolved)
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
                        usage: None,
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
