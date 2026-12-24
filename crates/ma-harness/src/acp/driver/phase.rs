// SPDX-License-Identifier: Apache-2.0

//! Setup and prompt phase execution for the ACP bridge driver.

use std::time::Duration;

use super::{AcpBridgeDriver, INTERRUPT_POLL_INTERVAL, MAX_ACP_TURN_TIMEOUT_SECONDS};
use crate::acp::driver_support::{
    cleanup_stream, prompt_outcome_unknown_failure, terminal_failure, timeout_failure,
    transport_failure,
};
use crate::acp::mapper::{AcpAssembledOutput, AcpStreamMapper};
use crate::acp::transport::{AcpOpenRequest, AcpStepEvent, AcpStepStream, AcpTransportError};
use crate::driver::{DriverError, HarnessHost};
use crate::provider::ProviderFailure;
use crate::thinking::ThinkingContentPolicy;

enum OpenSignal {
    Result(Result<Box<dyn AcpStepStream>, AcpTransportError>),
    Lease,
    Interrupt,
    Timeout,
}

enum StreamSignal {
    Event(Result<Option<AcpStepEvent>, AcpTransportError>),
    Lease,
    Interrupt,
    Timeout,
}

enum StartPromptOutcome {
    Started,
    Failed(AcpTransportError),
    Interrupted,
    LeaseLost,
    TimedOut,
}

pub(super) enum AttemptOutcome {
    Completed(Box<AcpAssembledOutput>),
    Interrupted,
    Failed(ProviderFailure),
}

enum OpenOutcome {
    Opened(Box<dyn AcpStepStream>),
    Interrupted,
    Failed(ProviderFailure),
}

fn prompt_timed_out_failure() -> ProviderFailure {
    prompt_outcome_unknown_failure("ACP prompt timed out")
}

impl AcpBridgeDriver {
    pub(super) async fn run_attempt(
        &self,
        host: &dyn HarnessHost,
        request: AcpOpenRequest,
        thinking_policy: ThinkingContentPolicy,
    ) -> Result<AttemptOutcome, DriverError> {
        let turn_timeout = self
            .config
            .turn_timeout
            .min(Duration::from_secs(MAX_ACP_TURN_TIMEOUT_SECONDS));
        match self.open_stream(host, request, turn_timeout).await? {
            OpenOutcome::Interrupted => Ok(AttemptOutcome::Interrupted),
            OpenOutcome::Failed(failure) => Ok(AttemptOutcome::Failed(failure)),
            OpenOutcome::Opened(stream) => {
                self.prompt_turn(host, stream, turn_timeout, thinking_policy)
                    .await
            }
        }
    }

    async fn open_stream(
        &self,
        host: &dyn HarnessHost,
        request: AcpOpenRequest,
        timeout: Duration,
    ) -> Result<OpenOutcome, DriverError> {
        let deadline_at = tokio::time::Instant::now() + timeout;
        let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
        lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        lease_renew.tick().await;
        let mut interrupt_check = tokio::time::interval(INTERRUPT_POLL_INTERVAL);
        interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interrupt_check.tick().await;
        let deadline = tokio::time::sleep_until(deadline_at);
        tokio::pin!(deadline);
        let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
        let open = self.transport.open_session(request, remaining);
        tokio::pin!(open);
        loop {
            let signal = tokio::select! {
                result = &mut open => OpenSignal::Result(result),
                _ = lease_renew.tick() => OpenSignal::Lease,
                _ = interrupt_check.tick() => OpenSignal::Interrupt,
                _ = &mut deadline => OpenSignal::Timeout,
            };
            match signal {
                OpenSignal::Result(result) => {
                    return Ok(match result {
                        Ok(stream) => OpenOutcome::Opened(stream),
                        Err(error) => OpenOutcome::Failed(transport_failure(error)),
                    });
                }
                OpenSignal::Lease => {
                    if !host.renew_lease().await? {
                        return Err(DriverError::LeaseLost {
                            stage: "while opening ACP transport",
                            usage: None,
                        });
                    }
                }
                OpenSignal::Interrupt => {
                    if host.check_interrupt().await? {
                        return Ok(OpenOutcome::Interrupted);
                    }
                }
                OpenSignal::Timeout => {
                    return Ok(OpenOutcome::Failed(timeout_failure()));
                }
            }
        }
    }

    async fn prompt_turn(
        &self,
        host: &dyn HarnessHost,
        mut stream: Box<dyn AcpStepStream>,
        timeout: Duration,
        thinking_policy: ThinkingContentPolicy,
    ) -> Result<AttemptOutcome, DriverError> {
        let deadline_at = tokio::time::Instant::now() + timeout;
        match await_start_prompt(host, &mut *stream, deadline_at).await? {
            StartPromptOutcome::Started => {
                self.consume_stream(host, deadline_at, stream, thinking_policy)
                    .await
            }
            StartPromptOutcome::LeaseLost => {
                cleanup_stream(&mut *stream, "lease_lost").await;
                Err(DriverError::LeaseLost {
                    stage: "while starting ACP prompt",
                    usage: None,
                })
            }
            StartPromptOutcome::Interrupted => {
                cleanup_stream(&mut *stream, "interrupted").await;
                Ok(AttemptOutcome::Interrupted)
            }
            StartPromptOutcome::TimedOut => {
                cleanup_stream(&mut *stream, "timeout").await;
                Ok(AttemptOutcome::Failed(prompt_timed_out_failure()))
            }
            StartPromptOutcome::Failed(error) => {
                cleanup_stream(&mut *stream, "prompt_start_error").await;
                if error.retryable {
                    Ok(AttemptOutcome::Failed(transport_failure(error)))
                } else {
                    Ok(AttemptOutcome::Failed(prompt_outcome_unknown_failure(
                        error.message,
                    )))
                }
            }
        }
    }

    async fn consume_stream(
        &self,
        host: &dyn HarnessHost,
        deadline_at: tokio::time::Instant,
        mut stream: Box<dyn AcpStepStream>,
        thinking_policy: ThinkingContentPolicy,
    ) -> Result<AttemptOutcome, DriverError> {
        let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
        lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        lease_renew.tick().await;
        let mut interrupt_check = tokio::time::interval(INTERRUPT_POLL_INTERVAL);
        interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interrupt_check.tick().await;
        let deadline = tokio::time::sleep_until(deadline_at);
        tokio::pin!(deadline);
        let mut mapper = AcpStreamMapper::new().with_thinking_policy(thinking_policy);
        let result = loop {
            let signal = tokio::select! {
                event = stream.next_event() => StreamSignal::Event(event),
                _ = lease_renew.tick() => StreamSignal::Lease,
                _ = interrupt_check.tick() => StreamSignal::Interrupt,
                _ = &mut deadline => StreamSignal::Timeout,
            };
            match signal {
                StreamSignal::Lease => {
                    if !host.renew_lease().await? {
                        cleanup_stream(&mut *stream, "lease_lost").await;
                        return Err(DriverError::LeaseLost {
                            stage: "while streaming ACP transport",
                            usage: None,
                        });
                    }
                }
                StreamSignal::Interrupt => {
                    if host.check_interrupt().await? {
                        cleanup_stream(&mut *stream, "interrupted").await;
                        return Ok(AttemptOutcome::Interrupted);
                    }
                }
                StreamSignal::Timeout => {
                    cleanup_stream(&mut *stream, "timeout").await;
                    break Err(prompt_timed_out_failure());
                }
                StreamSignal::Event(Ok(Some(AcpStepEvent::Update(update)))) => {
                    let previews = match mapper.apply_standard_update(*update) {
                        Ok(previews) => previews,
                        Err(error) => {
                            cleanup_stream(&mut *stream, "protocol_error").await;
                            break Err(prompt_outcome_unknown_failure(error.to_string()));
                        }
                    };
                    for preview in previews {
                        host.emit_preview(&preview.event, preview.data).await;
                    }
                }
                StreamSignal::Event(Ok(Some(AcpStepEvent::Finished(result)))) => {
                    mapper.apply_prompt_result(result);
                    let _ = stream.close().await;
                    break Ok(());
                }
                StreamSignal::Event(Ok(None)) => {
                    cleanup_stream(&mut *stream, "stream_ended").await;
                    break Err(prompt_outcome_unknown_failure(
                        "ACP stream ended without prompt response",
                    ));
                }
                StreamSignal::Event(Err(error)) => {
                    cleanup_stream(&mut *stream, "transport_error").await;
                    break Err(prompt_outcome_unknown_failure(error.message));
                }
            }
        };
        match result {
            Ok(()) => match mapper.finish() {
                Ok(assembled) => Ok(AttemptOutcome::Completed(Box::new(assembled))),
                Err(error) => Ok(AttemptOutcome::Failed(terminal_failure(error.to_string()))),
            },
            Err(failure) => Ok(AttemptOutcome::Failed(failure)),
        }
    }
}

async fn await_start_prompt(
    host: &dyn HarnessHost,
    stream: &mut dyn AcpStepStream,
    deadline_at: tokio::time::Instant,
) -> Result<StartPromptOutcome, DriverError> {
    let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
    lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_renew.tick().await;
    let mut interrupt_check = tokio::time::interval(INTERRUPT_POLL_INTERVAL);
    interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interrupt_check.tick().await;
    let deadline = tokio::time::sleep_until(deadline_at);
    tokio::pin!(deadline);
    let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
    let start = stream.start_prompt(remaining);
    tokio::pin!(start);
    loop {
        tokio::select! {
            result = &mut start => {
                return Ok(match result {
                    Ok(()) => StartPromptOutcome::Started,
                    Err(error) => StartPromptOutcome::Failed(error),
                });
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Ok(StartPromptOutcome::LeaseLost);
                }
            }
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(StartPromptOutcome::Interrupted);
                }
            }
            _ = &mut deadline => return Ok(StartPromptOutcome::TimedOut),
        }
    }
}
