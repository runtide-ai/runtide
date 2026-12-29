// SPDX-License-Identifier: Apache-2.0

//! Documented configuration-file keys and environment variable mappings
//! aggregated across vertical subsystem modules.

use super::{
    database, extensions, harness, http, http_transport, mcp, multiagent, observability, providers,
    storage, web, worker_launch_meta,
};

/// One supported configuration-file key and its environment mapping.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SettingSpec {
    pub(crate) key: &'static str,
    pub(crate) env: &'static str,
    pub(crate) aliases: &'static [&'static str],
    pub(crate) secret: bool,
    pub(crate) description: &'static str,
}

pub(crate) const fn plain(
    key: &'static str,
    env: &'static str,
    description: &'static str,
) -> SettingSpec {
    SettingSpec {
        key,
        env,
        aliases: &[],
        secret: false,
        description,
    }
}

/// Returns every documented configuration-file setting across all subsystems.
pub(crate) fn settings() -> impl Iterator<Item = &'static SettingSpec> {
    database::SETTINGS
        .iter()
        .chain(http::SETTINGS)
        .chain(http_transport::SETTINGS)
        .chain(storage::SETTINGS)
        .chain(providers::SETTINGS)
        .chain(harness::SETTINGS)
        .chain(mcp::SETTINGS)
        .chain(mcp::EXPOSURE_SETTINGS)
        .chain(web::SETTINGS)
        .chain(multiagent::SETTINGS)
        .chain(observability::SETTINGS)
        .chain(worker_launch_meta::SETTINGS)
        .chain(extensions::SETTINGS)
}

/// Returns the setting specification for a documented configuration-file key.
pub(crate) fn spec_for_key(key: &str) -> Option<&'static SettingSpec> {
    settings().find(|spec| spec.key == key)
}

/// Returns the setting specification for a canonical environment variable or alias.
pub(crate) fn spec_for_env(name: &str) -> Option<&'static SettingSpec> {
    settings().find(|spec| spec.env == name || spec.aliases.contains(&name))
}
