// SPDX-License-Identifier: Apache-2.0

//! Typed configuration for multiagent coordinator thread quotas (ADR 0045).

use ma_store::harness::MultiagentQuota;

use super::env::{optional, parse_positive};
use super::{
    ConfigError, DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS,
    DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION, ENV_MULTIAGENT_MAX_CONCURRENT_THREADS,
    ENV_MULTIAGENT_MAX_THREADS_PER_SESSION, MAX_MULTIAGENT_MAX_CONCURRENT_THREADS,
    MAX_MULTIAGENT_MAX_THREADS_PER_SESSION,
};

/// Operational bounds for multiagent coordinator sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiagentConfig {
    /// Maximum unsettled active child delegations per session (1..=25).
    pub max_concurrent_threads: u32,
    /// Maximum total child threads created per session (1..=1000).
    pub max_threads_per_session: u32,
}

impl Default for MultiagentConfig {
    fn default() -> Self {
        Self {
            max_concurrent_threads: DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS,
            max_threads_per_session: DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION,
        }
    }
}

impl MultiagentConfig {
    /// Converts this typed configuration into the store's [`MultiagentQuota`].
    #[must_use]
    pub const fn quota(self) -> MultiagentQuota {
        MultiagentQuota {
            max_concurrent_threads: self.max_concurrent_threads as i64,
            max_threads_per_session: self.max_threads_per_session as i64,
        }
    }
}

pub(super) fn parse<F>(lookup: &F) -> Result<MultiagentConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let max_concurrent_threads = parse_positive::<u32>(
        ENV_MULTIAGENT_MAX_CONCURRENT_THREADS,
        optional(lookup, ENV_MULTIAGENT_MAX_CONCURRENT_THREADS),
        DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS,
    )?;
    if max_concurrent_threads > MAX_MULTIAGENT_MAX_CONCURRENT_THREADS {
        return Err(ConfigError::Invalid {
            name: ENV_MULTIAGENT_MAX_CONCURRENT_THREADS,
            reason: format!(
                "must be at most {MAX_MULTIAGENT_MAX_CONCURRENT_THREADS} concurrent threads"
            ),
        });
    }
    let max_threads_per_session = parse_positive::<u32>(
        ENV_MULTIAGENT_MAX_THREADS_PER_SESSION,
        optional(lookup, ENV_MULTIAGENT_MAX_THREADS_PER_SESSION),
        DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION,
    )?;
    if max_threads_per_session > MAX_MULTIAGENT_MAX_THREADS_PER_SESSION {
        return Err(ConfigError::Invalid {
            name: ENV_MULTIAGENT_MAX_THREADS_PER_SESSION,
            reason: format!(
                "must be at most {MAX_MULTIAGENT_MAX_THREADS_PER_SESSION} threads per session"
            ),
        });
    }
    Ok(MultiagentConfig {
        max_concurrent_threads,
        max_threads_per_session,
    })
}
