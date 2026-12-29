// SPDX-License-Identifier: Apache-2.0

//! Typed configuration for opt-in Runtide extension surfaces.

use super::ConfigError;
use super::check::rows::{SettingRow, push_plain};
use super::env::{optional, parse_bool};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};

pub(super) const ENV_TUNNELS_ENABLED: &str = "MA_TUNNELS_ENABLED";

/// Extension feature switches. Self-owned or preview extension surfaces default off.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExtensionsConfig {
    /// Enables the control-plane-only `/v1/tunnels` and certificate routes.
    pub tunnels_enabled: bool,
}

impl ExtensionsConfig {
    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let tunnels_enabled = match optional(lookup, ENV_TUNNELS_ENABLED) {
            Some(value) => parse_bool(ENV_TUNNELS_ENABLED, &value)?,
            None => false,
        };
        Ok(Self { tunnels_enabled })
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(
            rows,
            loaded,
            "tunnels_enabled",
            self.tunnels_enabled.to_string(),
        );
    }
}

pub(crate) const SETTINGS: &[SettingSpec] = &[plain(
    "tunnels_enabled",
    ENV_TUNNELS_ENABLED,
    "Enable the control-plane-only tunnels and certificate extension routes; default false. No tunnel data-plane runtime exists yet.",
)];
