// SPDX-License-Identifier: Apache-2.0

//! Safety bounds shared by deployment configuration and workspace runtime
//! settings overrides.

use std::fmt;
use std::str::FromStr;

use super::ConfigError;
use super::env::parse_positive;

pub(crate) const MIN_THINKING_CONTENT_MAX_BYTES: usize =
    ma_harness::ThinkingContentPolicy::MIN_MAX_BYTES;
pub(crate) const MAX_THINKING_CONTENT_MAX_BYTES: usize =
    ma_harness::ThinkingContentPolicy::MAX_MAX_BYTES;
pub(crate) const MAX_HARNESS_MAX_MODEL_ATTEMPTS: u32 = 10;
pub(crate) const MAX_HARNESS_MODEL_TIMEOUT_SECONDS: u64 = 3_600;
pub(crate) const MAX_WEB_TIMEOUT_SECONDS: u64 = 300;
pub(crate) const MAX_WEB_FETCH_MAX_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_WEB_FETCH_MAX_REDIRECTS: usize = 10;
pub(crate) const MAX_MULTIAGENT_MAX_CONCURRENT_THREADS: u32 = 25;
pub(crate) const MAX_MULTIAGENT_MAX_THREADS_PER_SESSION: u32 = 1000;
pub(crate) const MAX_MCP_DISCOVERY_TIMEOUT_SECONDS: u64 = 300;
pub(crate) const MAX_MCP_MAX_LIST_PAGES: usize = 1_024;
pub(crate) const MAX_MCP_MAX_TOOLS: usize = 65_536;
pub(crate) const MAX_MCP_MAX_CURSOR_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_MCP_MAX_TOOL_NAME_BYTES: usize = 4_096;
pub(crate) const MAX_MCP_MAX_TOOL_SCHEMA_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_MCP_MAX_CATALOG_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const MAX_MCP_MAX_PAGE_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_MCP_MAX_DESCRIPTION_CHARS: usize = 65_536;
pub(crate) const MAX_MCP_MAX_EAGER_TOOLS: usize = 1_024;
pub(crate) const MAX_MCP_MAX_EAGER_CATALOG_BYTES: usize = 16 * 1024 * 1024;

pub(super) fn parse_bounded_positive<T>(
    name: &'static str,
    value: Option<String>,
    default: T,
    max: T,
) -> Result<T, ConfigError>
where
    T: FromStr + Ord + Default + fmt::Display,
    T::Err: fmt::Display,
{
    let parsed = parse_positive(name, value, default)?;
    if parsed > max {
        return Err(ConfigError::Invalid {
            name,
            reason: format!("must be at most {max}"),
        });
    }
    Ok(parsed)
}
