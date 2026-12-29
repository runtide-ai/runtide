// SPDX-License-Identifier: Apache-2.0

//! One judge model attempt, interrupt/lease-aware stream collection, and retry waiting.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ma_harness::model::{
    AssistantMessage, FinishReason, Message, ModelEventStream, ModelStreamEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest};
use ma_store::harness::HarnessLease;

use super::super::super::{HarnessError, HarnessRuntime};
use super::{JudgeUsage, interrupted};

const JUDGE_RETRY_BASE_DELAY: Duration = Duration::from_millis(50);
const JUDGE_RETRY_MAX_DELAY: Duration = Duration::from_millis(400);
const JUDGE_INTERRUPT_POLL: Duration = Duration::from_millis(250);
const JUDGE_MAX_TOKENS: u64 = 4096;

pub(super) enum AttemptOutcome {
    Success { text: String, usage: JudgeUsage },
    Failure { message: String, usage: JudgeUsage },
    Interrupted { usage: JudgeUsage },
}

pub(super) enum WaitOutcome {
    Continue,
    Interrupted,
}

pub(super) async fn run_attempt(
    runtime: &HarnessRuntime,
    lease: &HarnessLease,
    route: &dyn ModelProviderRoute,
    system: &str,
    user: &str,
    model_timeout: Duration,
) -> Result<AttemptOutcome, HarnessError> {
    let request = ModelRequest {
        system: system.to_owned(),
        messages: vec![Message::user(user.to_owned())],
        tools: Vec::new(),
        max_tokens: Some(JUDGE_MAX_TOKENS),
        session_id: Some(lease.session_id.clone()),
        cache: Default::default(),
    };
    let timeout = tokio::time::sleep(model_timeout);
    tokio::pin!(timeout);
    let mut interrupt_tick = tokio::time::interval(JUDGE_INTERRUPT_POLL);
    interrupt_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interrupt_tick.tick().await;
    let mut lease_tick = tokio::time::interval(runtime.lease_renew_interval());
    lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_tick.tick().await;
    let establish = route.stream(Arc::new(request));
    tokio::pin!(establish);
    let mut stream: ModelEventStream = loop {
        tokio::select! {
            biased;
            () = &mut timeout => {
                return Ok(AttemptOutcome::Failure {
                    message: "judge request timed out".to_owned(),
                    usage: JudgeUsage::default(),
                });
            }
            _ = interrupt_tick.tick() => {
                if interrupted(runtime, lease).await? {
                    return Ok(AttemptOutcome::Interrupted {
                        usage: JudgeUsage::default(),
                    });
                }
            }
            _ = lease_tick.tick() => {
                if !runtime
                    .store
                    .renew_harness_lease(lease, runtime.lease_ttl_seconds)
                    .await?
                {
                    return Err(HarnessError::LeaseLost {
                        stage: "while establishing outcome judge stream",
                    });
                }
            }
            result = &mut establish => match result {
                Ok(stream) => break stream,
                Err(failure) => {
                    return Ok(AttemptOutcome::Failure {
                        message: format!("{}: {}", failure.error_type, failure.message),
                        usage: JudgeUsage::default(),
                    });
                }
            },
        }
    };
    let mut blocks: HashMap<String, String> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut usage = JudgeUsage::default();
    let finish_message: Option<AssistantMessage>;
    'stream: loop {
        tokio::select! {
            biased;
            () = &mut timeout => {
                return Ok(AttemptOutcome::Failure {
                    message: "judge request timed out".to_owned(),
                    usage,
                });
            }
            _ = interrupt_tick.tick() => {
                if interrupted(runtime, lease).await? {
                    return Ok(AttemptOutcome::Interrupted { usage });
                }
            }
            _ = lease_tick.tick() => {
                if !runtime
                    .store
                    .renew_harness_lease(lease, runtime.lease_ttl_seconds)
                    .await?
                {
                    return Err(HarnessError::LeaseLost { stage: "while waiting for outcome judge" });
                }
            }
            item = stream.next() => {
                match item {
                    None => {
                        return Ok(AttemptOutcome::Failure {
                            message: "judge model stream ended without finish".to_owned(),
                            usage,
                        });
                    }
                    Some(Err(failure)) => {
                        return Ok(AttemptOutcome::Failure {
                            message: format!("{}: {}", failure.error_type, failure.message),
                            usage,
                        });
                    }
                    Some(Ok(event)) => {
                        match apply_judge_event(event, &mut blocks, &mut order, &mut usage) {
                            Ok(JudgeEventOutcome::Finished(message)) => {
                                finish_message = message;
                                break 'stream;
                            }
                            Ok(JudgeEventOutcome::Continue) => {}
                            Err(outcome) => return Ok(outcome),
                        }
                    }
                }
            }
        }
    }
    let mut text = order
        .iter()
        .filter_map(|id| blocks.get(id))
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join("");
    if text.is_empty()
        && let Some(message) = finish_message
    {
        text = message.text();
    }
    Ok(AttemptOutcome::Success { text, usage })
}

enum JudgeEventOutcome {
    Continue,
    Finished(Option<AssistantMessage>),
}

fn apply_judge_event(
    event: ModelStreamEvent,
    blocks: &mut HashMap<String, String>,
    order: &mut Vec<String>,
    usage: &mut JudgeUsage,
) -> Result<JudgeEventOutcome, AttemptOutcome> {
    match event {
        ModelStreamEvent::TextStart(ev) => {
            let _ = ensure_block(blocks, order, &ev.id);
        }
        ModelStreamEvent::TextDelta(ev) => {
            ensure_block(blocks, order, &ev.id).push_str(&ev.text);
        }
        ModelStreamEvent::TextEnd(ev) => {
            let block = ensure_block(blocks, order, &ev.id);
            if let Some(text) = ev.text {
                *block = text;
            }
        }
        ModelStreamEvent::StepFinish(ev) => {
            if let Some(step_usage) = ev.usage {
                *usage = JudgeUsage::from_model_usage(&step_usage);
            }
        }
        ModelStreamEvent::Finish(ev) => {
            if let Some(final_usage) = ev.usage {
                *usage = JudgeUsage::from_model_usage(&final_usage);
            }
            match ev.finish.reason {
                FinishReason::Length => {
                    return Err(AttemptOutcome::Failure {
                        message: "judge response ended incomplete (output length limit)".to_owned(),
                        usage: *usage,
                    });
                }
                FinishReason::ContentFilter => {
                    return Err(AttemptOutcome::Failure {
                        message: "judge response ended by content filter".to_owned(),
                        usage: *usage,
                    });
                }
                FinishReason::Error => {
                    return Err(AttemptOutcome::Failure {
                        message: "judge response ended with a model error".to_owned(),
                        usage: *usage,
                    });
                }
                _ => {}
            }
            return Ok(JudgeEventOutcome::Finished(ev.message));
        }
        _ => {}
    }
    Ok(JudgeEventOutcome::Continue)
}

fn ensure_block<'a>(
    blocks: &'a mut HashMap<String, String>,
    order: &mut Vec<String>,
    id: &str,
) -> &'a mut String {
    if !blocks.contains_key(id) {
        order.push(id.to_owned());
    }
    blocks.entry(id.to_owned()).or_default()
}

pub(super) fn retry_backoff(attempt_index: u32) -> Duration {
    let multiplier = 1u32.checked_shl(attempt_index.min(3)).unwrap_or(1);
    JUDGE_RETRY_BASE_DELAY
        .saturating_mul(multiplier)
        .min(JUDGE_RETRY_MAX_DELAY)
}

pub(super) async fn wait_for_retry(
    runtime: &HarnessRuntime,
    lease: &HarnessLease,
    delay: Duration,
) -> Result<WaitOutcome, HarnessError> {
    let deadline = tokio::time::Instant::now() + delay;
    let mut lease_tick = tokio::time::interval(runtime.lease_renew_interval());
    lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_tick.tick().await;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(WaitOutcome::Continue);
        }
        tokio::select! {
            _ = tokio::time::sleep(remaining.min(Duration::from_millis(50))) => {}
            _ = lease_tick.tick() => {
                if !runtime
                    .store
                    .renew_harness_lease(lease, runtime.lease_ttl_seconds)
                    .await?
                {
                    return Err(HarnessError::LeaseLost {
                        stage: "while waiting to retry outcome judge",
                    });
                }
                continue;
            }
        }
        if interrupted(runtime, lease).await? {
            return Ok(WaitOutcome::Interrupted);
        }
    }
}
