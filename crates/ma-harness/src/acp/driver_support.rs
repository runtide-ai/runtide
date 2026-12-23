// SPDX-License-Identifier: Apache-2.0

//! Helper functions for the ACP bridge driver.

use std::time::Duration;

use crate::acp::driver::AcpBridgeConfig;
use crate::acp::transport::{
    AcpStepStream, AcpTransportConfig, AcpTransportError, HttpAcpConfig, StdioAcpConfig,
};
use crate::provider::ProviderFailure;
use crate::registry::{NATIVE_HARNESS_ID, NATIVE_HARNESS_VERSION};

pub(super) fn validate_config(config: &AcpBridgeConfig) -> Result<(), AcpTransportError> {
    if config.id.trim().is_empty()
        || config.id.trim() != config.id
        || config.id.len() > 64
        || (config.id == NATIVE_HARNESS_ID && config.version == NATIVE_HARNESS_VERSION)
        || config.version <= 0
    {
        return Err(AcpTransportError::terminal(
            "ACP harness configuration has an invalid id or version",
        ));
    }
    if !config.capabilities.server_loop {
        return Err(AcpTransportError::terminal(
            "ACP harness capabilities must enable server_loop",
        ));
    }
    if let AcpTransportConfig::Http(HttpAcpConfig { url, .. }) = &config.transport
        && url.trim().is_empty()
    {
        return Err(AcpTransportError::terminal(
            "ACP HTTP transport URL must not be empty",
        ));
    }
    if let AcpTransportConfig::Stdio(StdioAcpConfig { command, .. }) = &config.transport
        && command.trim().is_empty()
    {
        return Err(AcpTransportError::terminal(
            "ACP stdio transport command must not be empty",
        ));
    }
    Ok(())
}

const CLEANUP_CANCEL_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) async fn cleanup_stream(stream: &mut dyn AcpStepStream, reason: &str) {
    match tokio::time::timeout(CLEANUP_CANCEL_TIMEOUT, stream.cancel()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::debug!(reason, %error, "ACP stream cancel failed; closing stream");
        }
        Err(_) => {
            tracing::debug!(reason, "ACP stream cancel timed out; closing stream");
        }
    }
    let _ = stream.close().await;
}

pub(super) fn timeout_failure() -> ProviderFailure {
    ProviderFailure {
        message: "ACP setup timed out".to_owned(),
        retryable: true,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

pub(super) fn prompt_outcome_unknown_failure(message: impl Into<String>) -> ProviderFailure {
    let message = message.into();
    let message = if message.contains("ACP prompt outcome unknown") {
        message
    } else {
        format!("ACP prompt outcome unknown: {message}")
    };
    ProviderFailure {
        message,
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

pub(super) fn transport_failure(error: AcpTransportError) -> ProviderFailure {
    ProviderFailure {
        message: error.message,
        retryable: error.retryable,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

pub(super) fn terminal_failure(message: impl Into<String>) -> ProviderFailure {
    ProviderFailure {
        message: message.into(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}
