// SPDX-License-Identifier: Apache-2.0

//! Provider adapter and routing over the pinned `opencode-ai` SDK.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use std::time::Duration;

mod config;
mod convert;
pub mod models;
mod profile;
mod request;
mod router;
mod transport;

pub use config::ProviderConfig;
pub use models::{
    DEFAULT_MODEL_LIST_LIMIT, MAX_MODEL_CURSOR_BYTES, MAX_MODEL_LIST_LIMIT, ModelListQuery,
    ModelsClient, ModelsError,
};
pub use profile::{
    CatalogConfig, ModelProviderProfile, ProviderProtocol, resolve_catalog_key, urls_share_origin,
    validate_model_id, validate_provider_id,
};
pub use router::{ProviderRouter, ResolvedRoute};
pub use transport::validate_provider_base_url;

/// Connect timeout for outbound provider HTTP clients.
pub(crate) const PROVIDER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Idle read timeout for outbound provider HTTP clients.
///
/// This guards stalled connections and streams; it is not a total attempt budget. The harness owns
/// per-attempt deadlines through `harness_model_timeout_seconds`.
pub(crate) const PROVIDER_READ_TIMEOUT: Duration = Duration::from_secs(300);

/// Default provider id.
pub const DEFAULT_PROVIDER: &str = "anthropic";
/// Default Anthropic API base URL.
pub const DEFAULT_ANTHROPIC_BASE_URL: &str = "https://api.anthropic.com";
/// Default OpenAI-compatible API base URL.
pub const DEFAULT_OPENAI_COMPATIBLE_BASE_URL: &str = "https://api.openai.com/v1";

#[cfg(test)]
#[path = "models/tests.rs"]
mod model_tests;
#[cfg(test)]
mod tests;
