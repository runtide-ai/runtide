// SPDX-License-Identifier: Apache-2.0

//! Failure classification and resolved authorization types for the MCP runtime.

use ma_harness::mcp::McpError;
use ma_store::vaults::ResolvedMcpCredential;
use time::OffsetDateTime;

/// MCP failure attributed to one configured server.
#[derive(Debug, Clone)]
pub(crate) struct McpRuntimeFailure {
    pub server_name: String,
    pub error_type: String,
    pub message: String,
    pub transient: bool,
    pub(crate) outcome_unknown: bool,
}

impl McpRuntimeFailure {
    pub(super) fn from_mcp(server_name: &str, error: McpError) -> Self {
        let outcome_unknown = error.is_outcome_unknown();
        Self {
            server_name: server_name.to_owned(),
            error_type: error.error_type().to_owned(),
            message: error.message,
            transient: false,
            outcome_unknown,
        }
    }

    pub(super) fn from_discovery_mcp(server_name: &str, error: McpError) -> Self {
        let message = if error.message.starts_with("exceeded ") {
            format!("mcp server \"{server_name}\" {}", error.message)
        } else {
            format!("mcp server \"{server_name}\": {}", error.message)
        };
        Self {
            server_name: server_name.to_owned(),
            error_type: error.error_type().to_owned(),
            message,
            transient: error.is_discovery_transient(),
            outcome_unknown: false,
        }
    }

    pub(super) fn connection(server_name: &str, message: impl Into<String>) -> Self {
        Self {
            server_name: server_name.to_owned(),
            error_type: "mcp_connection_failed_error".to_owned(),
            message: message.into(),
            transient: false,
            outcome_unknown: false,
        }
    }

    pub(super) fn transient_connection(server_name: &str, message: impl Into<String>) -> Self {
        Self {
            transient: true,
            ..Self::connection(server_name, message)
        }
    }

    pub(super) fn authentication(server_name: &str, message: impl Into<String>) -> Self {
        Self {
            server_name: server_name.to_owned(),
            error_type: "mcp_authentication_failed_error".to_owned(),
            message: message.into(),
            transient: false,
            outcome_unknown: false,
        }
    }
}

/// Resolved authorization material for one MCP connection attempt.
pub(super) struct McpAuth {
    pub(super) token: Option<String>,
    pub(super) expires_at: Option<OffsetDateTime>,
    pub(super) refreshable: bool,
    pub(super) refreshed: bool,
    pub(super) vault_id: Option<String>,
    pub(super) credential_id: Option<String>,
}

impl McpAuth {
    pub(super) fn anonymous() -> Self {
        Self {
            token: None,
            expires_at: None,
            refreshable: false,
            refreshed: false,
            vault_id: None,
            credential_id: None,
        }
    }

    pub(super) fn from_credential(credential: ResolvedMcpCredential) -> Self {
        let refreshable = credential.auth_type == "mcp_oauth" && credential.refreshable;
        Self {
            token: Some(credential.bearer_token),
            expires_at: credential.expires_at,
            refreshable,
            refreshed: false,
            vault_id: Some(credential.vault_id),
            credential_id: Some(credential.credential_id),
        }
    }
}
