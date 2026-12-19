// SPDX-License-Identifier: Apache-2.0

//! Initialize and session/new response parsing that retains capabilities and config options.

use agent_client_protocol_schema::v1::{
    AgentCapabilities, InitializeResponse, NewSessionResponse, SessionId,
};
use serde_json::Value;

use crate::acp::protocol::AcpProtocolError;

fn protocol_error(message: impl Into<String>) -> AcpProtocolError {
    AcpProtocolError::Malformed(message.into())
}

/// Returns the Agent capabilities retained from a parsed `initialize` response.
#[must_use]
pub fn initialize_capabilities(response: &InitializeResponse) -> &AgentCapabilities {
    &response.agent_capabilities
}

/// Parses a standard `session/new` response, validating the non-empty `sessionId` and retaining
/// optional `modes` / `configOptions` for standard model selection.
pub fn parse_new_session(result: &Value) -> Result<NewSessionResponse, AcpProtocolError> {
    let response: NewSessionResponse = serde_json::from_value(result.clone())
        .map_err(|error| protocol_error(format!("invalid ACP session/new result: {error}")))?;
    if response.session_id.0.trim().is_empty() {
        return Err(protocol_error(
            "ACP session/new returned an empty sessionId",
        ));
    }
    Ok(response)
}

/// Parses a standard `session/new` response and extracts the non-empty `sessionId`.
pub fn parse_new_session_response(result: &Value) -> Result<SessionId, AcpProtocolError> {
    Ok(parse_new_session(result)?.session_id)
}
