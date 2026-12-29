// SPDX-License-Identifier: Apache-2.0

//! Effective per-workspace MCP discovery, exposure, and call-time policies.

use std::time::Duration;

use ma_harness::mcp::McpDiscoveryLimits;

use crate::config::McpExposureConfig;
use crate::runtime_settings::RuntimeSettingsOverrides;

use super::super::mcp_cache::DiscoveryCacheKey;
use super::super::subagent::EffectiveSession;
use super::McpRuntime;
use super::support::McpAuth;

impl McpRuntime {
    /// Applies explicit workspace discovery overrides to the deployment limits.
    #[must_use]
    pub fn effective_discovery_limits(
        &self,
        overrides: RuntimeSettingsOverrides,
    ) -> McpDiscoveryLimits {
        let mut limits = self.discovery_limits;
        if let Some(value) = overrides.mcp_discovery_timeout_seconds {
            limits.timeout = Duration::from_secs(value.max(1));
        }
        if let Some(value) = overrides.mcp_max_list_pages {
            limits.max_list_pages = value;
        }
        if let Some(value) = overrides.mcp_max_tools {
            limits.max_tools = value;
        }
        if let Some(value) = overrides.mcp_max_cursor_bytes {
            limits.max_cursor_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_tool_name_bytes {
            limits.max_tool_name_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_tool_schema_bytes {
            limits.max_tool_schema_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_catalog_bytes {
            limits.max_catalog_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_page_response_bytes {
            limits.max_page_response_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_description_chars {
            limits.max_description_chars = value;
        }
        limits
    }

    /// Applies explicit workspace exposure overrides while preserving the
    /// deployment's per-server `server_policies`.
    #[must_use]
    pub fn effective_exposure_config(
        &self,
        overrides: RuntimeSettingsOverrides,
    ) -> McpExposureConfig {
        let mut config = self.exposure_config.clone();
        if let Some(value) = overrides.mcp_load_mode {
            config.load_mode = value;
        }
        if let Some(value) = overrides.mcp_max_eager_tools {
            config.max_eager_tools = value;
        }
        if let Some(value) = overrides.mcp_max_eager_catalog_bytes {
            config.max_eager_catalog_bytes = value;
        }
        config
    }

    /// Returns the effective outbound MCP tool-call timeout.
    pub(crate) fn effective_call_timeout(&self, overrides: RuntimeSettingsOverrides) -> Duration {
        overrides
            .harness_model_timeout_seconds
            .map_or(self.timeout, |seconds| Duration::from_secs(seconds.max(1)))
    }

    pub(super) fn cache_key(
        session: &EffectiveSession<'_>,
        auth: &McpAuth,
        canonical_url: &str,
        limits: &McpDiscoveryLimits,
    ) -> DiscoveryCacheKey {
        DiscoveryCacheKey::new(
            session.workspace_id(),
            canonical_url,
            auth.vault_id.as_deref(),
            auth.credential_id.as_deref(),
            auth.token.as_deref(),
        )
        .with_discovery_limits(limits)
    }
}
