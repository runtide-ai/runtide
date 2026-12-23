// SPDX-License-Identifier: Apache-2.0

//! Model provider configuration-file keys and environment mappings.

use super::{SettingSpec, plain};
use crate::config::{
    ENV_ANTHROPIC_API_KEY, ENV_ANTHROPIC_BASE_URL, ENV_MA_ANTHROPIC_API_KEY,
    ENV_MA_ANTHROPIC_BASE_URL, ENV_MODEL_PROVIDER, ENV_MODEL_PROVIDERS_JSON,
};

pub(super) const SETTINGS: &[SettingSpec] = &[
    SettingSpec {
        key: "model_provider",
        env: ENV_MODEL_PROVIDER,
        aliases: &[],
        secret: false,
        description: "Default model provider id for bare model ids.",
    },
    plain(
        "model_providers_json",
        ENV_MODEL_PROVIDERS_JSON,
        "Provider profiles JSON, including optional catalog discovery blocks decoupled from the inference protocol.",
    ),
    SettingSpec {
        key: "anthropic_api_key",
        env: ENV_MA_ANTHROPIC_API_KEY,
        aliases: &[ENV_ANTHROPIC_API_KEY],
        secret: true,
        description: "Server-side Anthropic API key; falls back to ANTHROPIC_API_KEY.",
    },
    SettingSpec {
        key: "anthropic_base_url",
        env: ENV_MA_ANTHROPIC_BASE_URL,
        aliases: &[ENV_ANTHROPIC_BASE_URL],
        secret: false,
        description: "Anthropic Messages base URL; falls back to ANTHROPIC_BASE_URL.",
    },
];
