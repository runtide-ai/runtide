// SPDX-License-Identifier: Apache-2.0

//! Effective-setting row construction for `ma-server config check`.

use secrecy::SecretString;

use super::super::schema::spec_for_key;
use super::super::{Config, LoadedConfig, ValueSource};

pub(crate) const REDACTED: &str = "<redacted>";
pub(crate) const UNSET: &str = "<unset>";

#[derive(Debug)]
pub(crate) struct SettingRow {
    pub(crate) key: &'static str,
    pub(crate) env: &'static str,
    pub(crate) value: String,
    pub(crate) source: ValueSource,
    pub(crate) description: &'static str,
}

fn push_row(rows: &mut Vec<SettingRow>, loaded: &LoadedConfig, key: &'static str, value: String) {
    if let Some(spec) = spec_for_key(key) {
        let value = if spec.secret && value != REDACTED && value != UNSET {
            REDACTED.to_owned()
        } else {
            value
        };
        rows.push(SettingRow {
            key: spec.key,
            env: spec.env,
            value,
            source: loaded.source(spec.key),
            description: spec.description,
        });
    }
}

pub(crate) fn push_plain(
    rows: &mut Vec<SettingRow>,
    loaded: &LoadedConfig,
    key: &'static str,
    value: impl Into<String>,
) {
    push_row(rows, loaded, key, value.into());
}

pub(crate) fn push_optional(
    rows: &mut Vec<SettingRow>,
    loaded: &LoadedConfig,
    key: &'static str,
    value: Option<String>,
) {
    push_row(rows, loaded, key, value.unwrap_or_else(|| UNSET.to_owned()));
}

pub(crate) fn push_secret(
    rows: &mut Vec<SettingRow>,
    loaded: &LoadedConfig,
    key: &'static str,
    present: bool,
) {
    let value = if present { REDACTED } else { UNSET };
    push_row(rows, loaded, key, value.to_owned());
}

pub(crate) fn optional_secret(value: &Option<SecretString>) -> bool {
    value.is_some()
}

pub(super) fn build_rows(config: &Config, loaded: &LoadedConfig) -> Vec<SettingRow> {
    let mut rows = Vec::new();
    config.database.push_rows(&mut rows, loaded);
    config.http.push_rows(&mut rows, loaded);
    config.storage.push_rows(&mut rows, loaded);
    config.providers.push_rows(&mut rows, loaded);
    config.harness.push_rows(&mut rows, loaded);
    config.mcp.push_rows(&mut rows, loaded);
    config.web.push_rows(&mut rows, loaded);
    config.multiagent.push_rows(&mut rows, loaded);
    config.observability.push_rows(&mut rows, loaded);
    config.worker_launch.push_rows(&mut rows, loaded);
    config.extensions.push_rows(&mut rows, loaded);
    rows
}
