// SPDX-License-Identifier: Apache-2.0

//! Typed workspace runtime settings: deployment defaults, explicit overrides,
//! validation, and effective merged values.
//!
//! Deployment defaults come from [`crate::config::Config`] (loaded once at
//! process startup). Workspaces may override any of the 21 keys below through
//! the Runtide extension API; only explicitly overridden keys are persisted,
//! and each harness step / tool call resolves and merges the effective values
//! for its workspace.

mod model;
mod overrides;

use serde_json::{Map, Value};

pub use self::model::RuntimeSettings;
pub use self::overrides::{RuntimeSettingsOverrides, effective_thinking_policy};

/// Validation failure for runtime settings values or patches.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct RuntimeSettingsError(String);

impl RuntimeSettingsError {
    pub(super) fn invalid(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub(super) fn insert(map: &mut Map<String, Value>, key: &str, value: Value) {
    map.insert(key.to_owned(), value);
}
