// SPDX-License-Identifier: Apache-2.0

//! Streaming model response assembly and preview frame emission for `native@1`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::driver::{DriverError, HarnessHost};
use crate::model::{AssistantMessage, ModelEventStream, ModelUsage};
use crate::provider::{
    ModelOutput, ModelProviderRoute, ModelRequest, ProviderFailure, extract_model_output,
};
use crate::thinking::{
    ThinkingContentBlock, ThinkingContentPolicy, extract_completed_thinking_blocks,
};

use super::stream_accumulator::{StreamAccumulator, missing_finish_failure};

const INTERRUPT_POLL_INTERVAL: Duration = Duration::from_millis(250);

pub(super) struct AssembledStream {
    pub(super) output: ModelOutput,
    pub(super) thinking_event_id: Option<String>,
    pub(super) thinking_blocks: Vec<ThinkingContentBlock>,
    pub(super) message_event_id: Option<String>,
    pub(super) invalid_tool_inputs: HashMap<String, String>,
}

pub(super) enum NativeStreamOutcome {
    Output(Box<AssembledStream>),
    Interrupted {
        usage: Option<ModelUsage>,
    },
    Failed {
        failure: ProviderFailure,
        usage: Option<ModelUsage>,
    },
    LeaseLost {
        stage: &'static str,
        usage: Option<ModelUsage>,
    },
}

pub(super) fn model_timeout_failure() -> ProviderFailure {
    ProviderFailure {
        message: "model request timed out".to_owned(),
        retryable: true,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

pub(super) async fn stream_model_output(
    host: &dyn HarnessHost,
    route: &dyn ModelProviderRoute,
    request: Arc<ModelRequest>,
    policy: ThinkingContentPolicy,
    timeout: Duration,
) -> Result<NativeStreamOutcome, DriverError> {
    let timeout = tokio::time::sleep(timeout);
    tokio::pin!(timeout);
    let mut interrupt_check = tokio::time::interval(INTERRUPT_POLL_INTERVAL);
    interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interrupt_check.tick().await;
    let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
    lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_renew.tick().await;

    let connect = route.stream(request);
    tokio::pin!(connect);
    let connect_result = loop {
        tokio::select! {
            biased;
            result = &mut connect => break result,
            () = &mut timeout => {
                return Ok(NativeStreamOutcome::Failed {
                    failure: model_timeout_failure(),
                    usage: None,
                });
            }
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(NativeStreamOutcome::Interrupted { usage: None });
                }
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Ok(NativeStreamOutcome::LeaseLost {
                        stage: "while connecting to provider",
                        usage: None,
                    });
                }
            }
        }
    };
    let mut stream: ModelEventStream = match connect_result {
        Ok(stream) => stream,
        Err(failure) => {
            return Ok(NativeStreamOutcome::Failed {
                failure,
                usage: None,
            });
        }
    };

    let mut acc = StreamAccumulator::new(policy);
    loop {
        let next = tokio::select! {
            biased;
            item = stream.next() => item,
            () = &mut timeout => {
                return Ok(NativeStreamOutcome::Failed {
                    failure: model_timeout_failure(),
                    usage: acc.usage,
                });
            }
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(NativeStreamOutcome::Interrupted { usage: acc.usage });
                }
                continue;
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Ok(NativeStreamOutcome::LeaseLost {
                        stage: "while streaming",
                        usage: acc.usage,
                    });
                }
                continue;
            }
        };
        let Some(item) = next else {
            break;
        };
        let event = match item {
            Ok(event) => event,
            Err(failure) => {
                return Ok(NativeStreamOutcome::Failed {
                    failure,
                    usage: acc.usage,
                });
            }
        };
        acc.apply(host, event).await;
    }

    let Some(finish) = acc.finish.take() else {
        return Ok(NativeStreamOutcome::Failed {
            failure: missing_finish_failure(),
            usage: acc.usage,
        });
    };

    let message = AssistantMessage::new(acc.content);
    let thinking_blocks = extract_completed_thinking_blocks(
        &message.content,
        &acc.reasoning_event_ids,
        &acc.reasoning_completed,
        acc.policy,
    );
    Ok(NativeStreamOutcome::Output(Box::new(AssembledStream {
        output: extract_model_output(message, acc.usage, finish),
        thinking_event_id: acc.thinking_event_id,
        thinking_blocks,
        message_event_id: acc.message_event_id,
        invalid_tool_inputs: acc.invalid_tool_inputs,
    })))
}
