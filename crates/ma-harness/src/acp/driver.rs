// SPDX-License-Identifier: Apache-2.0

//! Executable Lane A ACP bridge driver implementing [`HarnessDriver`].

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

mod phase;

use super::driver_support::{terminal_failure, validate_config};
use crate::acp::standard::{render_acp_incremental_prompt, render_acp_prompt};
use crate::acp::transport::{
    AcpOpenRequest, AcpTransport, AcpTransportConfig, AcpTransportError, HttpAcpTransport,
    PooledStdioAcpTransport,
};
use crate::driver::{
    AttemptStartOutcome, DriverAttemptInterrupt, DriverAttemptRetry, DriverAttemptStart,
    DriverError, DriverStepFailure, DriverStepInput, DriverStepOutcome, DriverStepOutput,
    HarnessCapabilities, HarnessDescriptor, HarnessDriver, HarnessHost, HarnessLane,
};
use crate::retry::retry_delay;

use self::phase::AttemptOutcome;

const INTERRUPT_POLL_INTERVAL: Duration = Duration::from_millis(250);
const RETRY_SLEEP_STEP: Duration = Duration::from_millis(100);
/// Default hard deadline for each ACP setup and prompt phase.
pub const DEFAULT_ACP_TURN_TIMEOUT_SECONDS: u64 = 300;
/// Maximum accepted ACP turn timeout in seconds (ten years) to keep deadlines in range.
pub const MAX_ACP_TURN_TIMEOUT_SECONDS: u64 = 10 * 365 * 24 * 60 * 60;

/// Configuration for one ACP bridge driver.
#[derive(Clone, Debug)]
pub struct AcpBridgeConfig {
    /// Harness implementation id.
    pub id: String,
    /// Harness protocol version.
    pub version: i32,
    /// Operator-facing description.
    pub description: String,
    /// Transport configuration.
    pub transport: AcpTransportConfig,
    /// Capabilities advertised and enforced by the control plane.
    pub capabilities: HarnessCapabilities,
    /// Independent hard deadline for ACP setup and prompt turn phases.
    pub turn_timeout: Duration,
    wire_model: String,
}

impl AcpBridgeConfig {
    /// Creates an ACP bridge configuration with a deterministic wire model identity.
    #[must_use]
    pub fn new(
        id: impl Into<String>,
        version: i32,
        description: impl Into<String>,
        transport: AcpTransportConfig,
        capabilities: HarnessCapabilities,
    ) -> Self {
        let id = id.into();
        let wire_model = format!("{id}@{version}");
        Self {
            id,
            version,
            description: description.into(),
            transport,
            capabilities,
            turn_timeout: Duration::from_secs(DEFAULT_ACP_TURN_TIMEOUT_SECONDS),
            wire_model,
        }
    }

    /// Overrides the independent ACP setup and prompt turn timeout.
    #[must_use]
    pub fn with_turn_timeout(mut self, turn_timeout: Duration) -> Self {
        self.turn_timeout = turn_timeout.min(Duration::from_secs(MAX_ACP_TURN_TIMEOUT_SECONDS));
        self
    }

    /// Returns the deterministic wire model identity used in attempt replay metadata.
    #[must_use]
    pub fn wire_model(&self) -> &str {
        &self.wire_model
    }

    /// Returns a conservative default capability set for external ACP harnesses.
    #[must_use]
    pub fn default_capabilities() -> HarnessCapabilities {
        HarnessCapabilities {
            server_loop: true,
            worker_tool_dispatch: false,
            steering: false,
            interrupt: true,
            custom_tools: false,
            tool_confirmation: false,
            mcp_tools: false,
            mcp_tool_exposure: false,
            subagents: false,
            compaction: false,
        }
    }
}

/// Executable Lane A ACP bridge driver.
pub struct AcpBridgeDriver {
    config: AcpBridgeConfig,
    transport: Arc<dyn AcpTransport>,
}

impl fmt::Debug for AcpBridgeDriver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AcpBridgeDriver")
            .field("id", &self.config.id)
            .field("version", &self.config.version)
            .field("transport", &self.config.transport)
            .finish_non_exhaustive()
    }
}

impl AcpBridgeDriver {
    /// Builds a driver and its configured transport.
    pub fn new(config: AcpBridgeConfig) -> Result<Self, AcpTransportError> {
        validate_config(&config)?;
        let transport: Arc<dyn AcpTransport> = match &config.transport {
            AcpTransportConfig::Stdio(stdio) => Arc::new(PooledStdioAcpTransport::new(
                config.id.clone(),
                config.version,
                stdio.clone(),
            )?),
            AcpTransportConfig::Http(http) => Arc::new(HttpAcpTransport::new(http.clone())?),
        };
        Ok(Self { config, transport })
    }

    /// Builds a driver with a caller-supplied transport implementation.
    #[must_use]
    pub fn with_transport(config: AcpBridgeConfig, transport: Arc<dyn AcpTransport>) -> Self {
        Self { config, transport }
    }

    /// Returns the driver configuration.
    #[must_use]
    pub fn config(&self) -> &AcpBridgeConfig {
        &self.config
    }

    /// Shuts down persistent ACP transport resources (for example a stdio process pool).
    pub async fn shutdown(&self) -> Result<(), AcpTransportError> {
        self.transport.shutdown().await
    }

    async fn wait_for_retry(
        &self,
        host: &dyn HarnessHost,
        delay: Duration,
    ) -> Result<bool, DriverError> {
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
                            stage: "while waiting to retry ACP transport",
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
}

#[async_trait]
impl HarnessDriver for AcpBridgeDriver {
    fn descriptor(&self) -> HarnessDescriptor {
        HarnessDescriptor {
            id: self.config.id.clone(),
            version: self.config.version,
            lane: HarnessLane::ServerLoop,
            description: self.config.description.clone(),
            capabilities: self.config.capabilities.clone(),
        }
    }

    fn id(&self) -> &str {
        &self.config.id
    }

    fn version(&self) -> i32 {
        self.config.version
    }

    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError> {
        let replay_prompt = match render_acp_prompt(input) {
            Ok(prompt) => prompt,
            Err(error) => {
                return Ok(DriverStepOutcome::Failed(Box::new(DriverStepFailure {
                    attempt: None,
                    failure: terminal_failure(error.to_string()),
                    exhausted: false,
                    usage: None,
                })));
            }
        };
        let incremental_prompt = render_acp_incremental_prompt(input);
        let request = AcpOpenRequest {
            workspace_id: input.workspace_id.clone(),
            session_id: input.session_id.clone(),
            model: snapshot_model(&input.agent_snapshot),
            replay_prompt: replay_prompt.clone(),
            incremental_prompt,
        };
        let message_count = replay_prompt.len();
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
                    provider_id: self.config.id.clone(),
                    wire_model: self.config.wire_model.clone(),
                    system_prompt: String::new(),
                    message_count,
                    tool_count: 0,
                    tools_sha256: crate::manifest::tools_sha256(&[]),
                })
                .await?
            {
                AttemptStartOutcome::Started(attempt) => attempt,
                AttemptStartOutcome::Interrupted => {
                    return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
                }
            };
            let thinking_policy = host.thinking_content_policy();
            let outcome = self
                .run_attempt(host, request.clone(), thinking_policy)
                .await?;
            match outcome {
                AttemptOutcome::Completed(assembled) => {
                    let assembled = *assembled;
                    tracing::debug!(
                        observed_tool_calls = assembled.tool_calls.len(),
                        context_used_tokens =
                            assembled.context_usage.map(|usage| usage.used_tokens),
                        context_window_tokens =
                            assembled.context_usage.map(|usage| usage.window_tokens),
                        "ACP step completed"
                    );
                    return Ok(DriverStepOutcome::Completed(Box::new(DriverStepOutput {
                        attempt,
                        output: assembled.output,
                        thinking_event_id: assembled.thinking_event_id,
                        thinking_blocks: assembled.thinking_blocks,
                        message_event_id: assembled.message_event_id,
                        invalid_tool_inputs: assembled.invalid_tool_inputs,
                    })));
                }
                AttemptOutcome::Interrupted => {
                    return Ok(DriverStepOutcome::InterruptedAttempt(Box::new(
                        DriverAttemptInterrupt {
                            attempt,
                            usage: None,
                        },
                    )));
                }
                AttemptOutcome::Failed(failure) => {
                    let retryable = failure.retryable;
                    let exhausted = retryable && attempt_index >= input.max_attempts.max(1);
                    if retryable && !exhausted {
                        let delay = retry_delay(attempt_index, failure.retry_after);
                        host.record_attempt_retry(DriverAttemptRetry {
                            attempt: attempt.clone(),
                            failure,
                            usage: None,
                        })
                        .await?;
                        active_status = "rescheduling".to_owned();
                        if self.wait_for_retry(host, delay).await? {
                            return Ok(DriverStepOutcome::InterruptedBeforeAttempt);
                        }
                        attempt_index += 1;
                        continue;
                    }
                    return Ok(DriverStepOutcome::Failed(Box::new(DriverStepFailure {
                        attempt: Some(attempt),
                        failure,
                        exhausted,
                        usage: None,
                    })));
                }
            }
        }
    }

    async fn shutdown(&self) {
        if let Err(error) = self.transport.shutdown().await {
            tracing::warn!(
                harness_id = %self.config.id,
                harness_version = self.config.version,
                %error,
                "ACP harness transport shutdown failed"
            );
        }
    }
}

fn snapshot_model(snapshot: &serde_json::Value) -> Option<String> {
    let model = snapshot.get("model")?;
    let id = match model {
        serde_json::Value::String(id) => id.as_str(),
        serde_json::Value::Object(_) => model.get("id").and_then(serde_json::Value::as_str)?,
        _ => return None,
    };
    (!id.trim().is_empty()).then(|| id.to_owned())
}
