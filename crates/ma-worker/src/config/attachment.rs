// SPDX-License-Identifier: Apache-2.0

//! Live attachment cap resolution and provider-cap validation.

use super::*;

impl WorkerConfig {
    /// Returns the finite persistent-sandbox capacity exposed by the selected provider.
    ///
    /// Container and Kubernetes session sandboxes share the configured `SessionLifecyclePolicy`
    /// container cap; the local development provider has no finite persistent-sandbox cap.
    #[must_use]
    pub fn provider_session_cap(&self) -> Option<usize> {
        match self.sandbox_provider {
            SandboxProvider::Container | SandboxProvider::Kubernetes => {
                Some(self.sandbox_container_session_max_containers)
            }
            SandboxProvider::Local => None,
        }
    }

    /// Resolves the effective live-attachment cap and reports whether an unset default was
    /// clamped to a finite provider cap.
    pub fn resolve_max_attachments(&self) -> Result<(usize, Option<usize>), ConfigError> {
        let concurrency = self.concurrency.max(1);
        let provider_cap = self.provider_session_cap();
        if let Some(explicit) = self.max_attachments {
            if explicit < self.concurrency {
                return Err(ConfigError::Invalid(format!(
                    "invalid {ENV_MAX_ATTACHMENTS} value {explicit}: must be at least {ENV_CONCURRENCY} ({})",
                    self.concurrency
                )));
            }
            if let Some(cap) = provider_cap
                && explicit > cap
            {
                return Err(ConfigError::Invalid(format!(
                    "invalid {ENV_MAX_ATTACHMENTS} value {explicit}: exceeds the provider session container cap ({cap})"
                )));
            }
            return Ok((explicit, None));
        }
        let default = 8usize.max(concurrency);
        match provider_cap {
            Some(cap) if default > cap => {
                if cap < concurrency {
                    return Err(ConfigError::Invalid(format!(
                        "session container cap ({cap}) is below {ENV_CONCURRENCY} ({concurrency}); raise the provider cap or lower concurrency"
                    )));
                }
                Ok((cap, Some(default)))
            }
            _ => Ok((default, None)),
        }
    }

    /// Returns the effective live-attachment cap after provider-cap clamping.
    pub fn effective_max_attachments(&self) -> Result<usize, ConfigError> {
        self.resolve_max_attachments().map(|(limit, _)| limit)
    }
}
