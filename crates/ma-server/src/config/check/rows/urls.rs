// SPDX-License-Identifier: Apache-2.0

//! Public URL setting rows for `ma-server config check`.

use super::{SettingRow, push_plain};
use crate::config::{Config, LoadedConfig};

pub(super) fn push_url_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(
        rows,
        loaded,
        "server_base_url",
        config.server_base_url.clone(),
    );
    push_plain(
        rows,
        loaded,
        "enrollment_base_url",
        config.enrollment_base_url.clone(),
    );
}
