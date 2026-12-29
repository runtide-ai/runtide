// SPDX-License-Identifier: Apache-2.0

//! Lease-aware dream model attempts and retry loop over the provider-neutral stream.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ma_harness::model::{
    AssistantMessage, FinishReason, Message, ModelEventStream, ModelStreamEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver};
use ma_store::StoreError;
use ma_store::dream_execution::DreamLease;
use serde_json::Value;
use time::OffsetDateTime;

use super::{DreamExecutorSettings, DreamUsageTotals};

const MAX_TOKENS: u64 = 4096;
const RETRY_BASE_DELAY: Duration = Duration::from_millis(50);
const RETRY_MAX_DELAY: Duration = Duration::from_millis(400);
const LEASE_CHECK_POLL: Duration = Duration::from_millis(250);

pub(super) struct ModelRun {
    pub(super) provider_id: String,
    pub(super) wire_model: String,
    pub(super) usage: DreamUsageTotals,
    pub(super) outcome: ModelRunOutcome,
}

pub(super) enum ModelRunOutcome {
    Success(String),
    Failure(String),
    Incomplete(String),
}

enum AttemptOutcome {
    Success {
        text: String,
        usage: DreamUsageTotals,
    },
    Failure(String),
    Incomplete {
        message: String,
        usage: DreamUsageTotals,
    },
}

fn renew_interval(settings: &DreamExecutorSettings) -> Duration {
    let ttl_ms = u64::try_from(settings.lease_ttl_seconds)
        .unwrap_or(0)
        .saturating_mul(1000);
    Duration::from_millis((ttl_ms / 4).max(100))
}

fn retry_backoff(attempt_index: u32) -> Duration {
    let multiplier = 1u32.checked_shl(attempt_index.min(3)).unwrap_or(1);
    RETRY_BASE_DELAY
        .saturating_mul(multiplier)
        .min(RETRY_MAX_DELAY)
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

async fn run_attempt(
    store: &ma_store::Store,
    settings: &DreamExecutorSettings,
    lease: &DreamLease,
    route: &dyn ModelProviderRoute,
    system: &str,
    user: &str,
) -> Result<AttemptOutcome, StoreError> {
    let request = ModelRequest {
        system: system.to_owned(),
        messages: vec![Message::user(user.to_owned())],
        tools: Vec::new(),
        max_tokens: Some(MAX_TOKENS),
        session_id: None,
        cache: Default::default(),
    };
    let timeout = tokio::time::sleep(settings.model_timeout);
    tokio::pin!(timeout);
    let mut lease_tick = tokio::time::interval(renew_interval(settings));
    lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_tick.tick().await;
    let mut check_tick = tokio::time::interval(LEASE_CHECK_POLL);
    check_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    check_tick.tick().await;
    let stream_future = route.stream(Arc::new(request));
    tokio::pin!(stream_future);
    let mut stream: ModelEventStream = loop {
        tokio::select! {
            biased;
            () = &mut timeout => {
                return Ok(AttemptOutcome::Failure("model request timed out".to_owned()));
            }
            _ = check_tick.tick() => {
                if !store.dream_lease_active(lease).await? {
                    return Err(StoreError::DreamLeaseLost);
                }
            }
            _ = lease_tick.tick() => {
                if !store
                    .renew_dream_lease(lease, settings.lease_ttl_seconds, OffsetDateTime::now_utc())
                    .await?
                {
                    return Err(StoreError::DreamLeaseLost);
                }
            }
            result = &mut stream_future => {
                match result {
                    Ok(stream) => break stream,
                    Err(failure) => {
                        return Ok(AttemptOutcome::Failure(format!(
                            "{}: {}",
                            failure.error_type, failure.message
                        )));
                    }
                }
            }
        }
    };
    let mut blocks: HashMap<String, String> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut usage = DreamUsageTotals::default();
    let finish_message: Option<AssistantMessage>;
    loop {
        tokio::select! {
            biased;
            () = &mut timeout => {
                return Ok(AttemptOutcome::Failure("model request timed out".to_owned()));
            }
            _ = check_tick.tick() => {
                if !store.dream_lease_active(lease).await? {
                    return Err(StoreError::DreamLeaseLost);
                }
            }
            _ = lease_tick.tick() => {
                if !store
                    .renew_dream_lease(lease, settings.lease_ttl_seconds, OffsetDateTime::now_utc())
                    .await?
                {
                    return Err(StoreError::DreamLeaseLost);
                }
            }
            item = stream.next() => match item {
                None => {
                    return Ok(AttemptOutcome::Failure(
                        "dream model stream ended without finish".to_owned(),
                    ));
                }
                Some(Err(failure)) => {
                    return Ok(AttemptOutcome::Failure(format!(
                        "{}: {}",
                        failure.error_type, failure.message
                    )));
                }
                Some(Ok(event)) => match event {
                    ModelStreamEvent::TextStart(ev) => {
                        let _ = ensure_block(&mut blocks, &mut order, &ev.id);
                    }
                    ModelStreamEvent::TextDelta(ev) => {
                        ensure_block(&mut blocks, &mut order, &ev.id).push_str(&ev.text);
                    }
                    ModelStreamEvent::TextEnd(ev) => {
                        let block = ensure_block(&mut blocks, &mut order, &ev.id);
                        if let Some(text) = ev.text {
                            *block = text;
                        }
                    }
                    ModelStreamEvent::StepFinish(ev) => {
                        if let Some(step_usage) = ev.usage {
                            usage = DreamUsageTotals::from_model_usage(&step_usage);
                        }
                    }
                    ModelStreamEvent::Finish(ev) => {
                        if let Some(final_usage) = ev.usage {
                            usage = DreamUsageTotals::from_model_usage(&final_usage);
                        }
                        let incomplete = match ev.finish.reason {
                            FinishReason::Length => {
                                Some("dream output hit the model output length limit")
                            }
                            FinishReason::ContentFilter => {
                                Some("dream output ended by content filter")
                            }
                            FinishReason::Error => Some("dream output ended with a model error"),
                            _ => None,
                        };
                        if let Some(message) = incomplete {
                            return Ok(AttemptOutcome::Incomplete {
                                message: message.to_owned(),
                                usage,
                            });
                        }
                        finish_message = ev.message;
                        break;
                    }
                    _ => {}
                },
            }
        }
    }
    let text = collect_text(&blocks, &order, finish_message);
    Ok(AttemptOutcome::Success { text, usage })
}

fn collect_text(
    blocks: &HashMap<String, String>,
    order: &[String],
    finish_message: Option<AssistantMessage>,
) -> String {
    let text = order
        .iter()
        .filter_map(|id| blocks.get(id))
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join("");
    if text.is_empty()
        && let Some(message) = finish_message
    {
        return message.text();
    }
    text
}

async fn wait_for_retry(
    store: &ma_store::Store,
    settings: &DreamExecutorSettings,
    lease: &DreamLease,
    delay: Duration,
) -> Result<(), StoreError> {
    let deadline = tokio::time::Instant::now() + delay;
    let mut lease_tick = tokio::time::interval(renew_interval(settings));
    lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_tick.tick().await;
    loop {
        if !store.dream_lease_active(lease).await? {
            return Err(StoreError::DreamLeaseLost);
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }
        tokio::select! {
            _ = tokio::time::sleep(remaining.min(Duration::from_millis(50))) => {}
            _ = lease_tick.tick() => {
                if !store
                    .renew_dream_lease(lease, settings.lease_ttl_seconds, OffsetDateTime::now_utc())
                    .await?
                {
                    return Err(StoreError::DreamLeaseLost);
                }
            }
        }
    }
}

/// Resolves the dream model, runs bounded retries, and returns accumulated usage.
pub(super) async fn run_model(
    store: &ma_store::Store,
    resolver: &dyn ModelRouteResolver,
    settings: &DreamExecutorSettings,
    lease: &DreamLease,
    model: &Value,
    system: &str,
    user: &str,
) -> Result<ModelRun, StoreError> {
    let route = match resolver.resolve(model) {
        Ok(route) => route,
        Err(failure) => {
            return Ok(ModelRun {
                provider_id: String::new(),
                wire_model: String::new(),
                usage: DreamUsageTotals::default(),
                outcome: ModelRunOutcome::Failure(format!(
                    "{}: {}",
                    failure.error_type, failure.message
                )),
            });
        }
    };
    let provider_id = route.provider_id().to_owned();
    let wire_model = route.wire_model().to_owned();
    let max_attempts = settings.max_model_attempts.max(1);
    let mut usage = DreamUsageTotals::default();
    let mut last_error = String::new();
    for attempt_index in 0..max_attempts {
        if !store
            .renew_dream_lease(lease, settings.lease_ttl_seconds, OffsetDateTime::now_utc())
            .await?
        {
            return Err(StoreError::DreamLeaseLost);
        }
        match run_attempt(store, settings, lease, route.as_ref(), system, user).await? {
            AttemptOutcome::Success {
                text,
                usage: attempt_usage,
            } => {
                usage.add(attempt_usage);
                return Ok(ModelRun {
                    provider_id,
                    wire_model,
                    usage,
                    outcome: ModelRunOutcome::Success(text),
                });
            }
            AttemptOutcome::Incomplete {
                message,
                usage: attempt_usage,
            } => {
                usage.add(attempt_usage);
                return Ok(ModelRun {
                    provider_id,
                    wire_model,
                    usage,
                    outcome: ModelRunOutcome::Incomplete(message),
                });
            }
            AttemptOutcome::Failure(message) => last_error = message,
        }
        if attempt_index + 1 >= max_attempts {
            break;
        }
        wait_for_retry(store, settings, lease, retry_backoff(attempt_index)).await?;
    }
    Ok(ModelRun {
        provider_id,
        wire_model,
        usage,
        outcome: ModelRunOutcome::Failure(last_error),
    })
}
