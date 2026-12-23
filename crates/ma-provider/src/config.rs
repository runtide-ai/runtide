// SPDX-License-Identifier: Apache-2.0

//! Server-side provider configuration shared by model inference and catalog clients.

use secrecy::SecretString;

use crate::profile::{ModelProviderProfile, ProviderProtocol};
use crate::{DEFAULT_ANTHROPIC_BASE_URL, DEFAULT_PROVIDER};

/// Server-side provider configuration for the harness runtime and Models API.
#[derive(Clone)]
pub struct ProviderConfig {
    /// Provider id used for bare model names.
    pub default_provider: String,
    /// Legacy Anthropic API key (server-side only).
    pub anthropic_api_key: Option<SecretString>,
    /// Legacy Anthropic Messages base URL override.
    pub anthropic_base_url: Option<String>,
    /// Whether prompt-cache breakpoints are sent to the provider (default enabled).
    pub prompt_cache: bool,
    /// Configured multi-provider profiles.
    pub providers: Vec<ModelProviderProfile>,
    require_anthropic_key: bool,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            default_provider: String::new(),
            anthropic_api_key: None,
            anthropic_base_url: None,
            prompt_cache: true,
            providers: Vec::new(),
            require_anthropic_key: true,
        }
    }
}

impl std::fmt::Debug for ProviderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderConfig")
            .field("default_provider", &self.default_provider)
            .field("anthropic_api_key", &"<redacted>")
            .field("anthropic_base_url", &self.anthropic_base_url)
            .field("prompt_cache", &self.prompt_cache)
            .field("providers", &self.providers)
            .finish()
    }
}

impl ProviderConfig {
    /// Creates a legacy single-provider config with an Anthropic profile.
    #[must_use]
    pub fn new(
        default_provider: Option<String>,
        anthropic_api_key: Option<String>,
        anthropic_base_url: Option<String>,
    ) -> Self {
        let default_provider = default_provider
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_PROVIDER.to_owned());
        let api_key = anthropic_api_key
            .filter(|value| !value.trim().is_empty())
            .map(SecretString::from);
        let base_url = anthropic_base_url.filter(|value| !value.trim().is_empty());
        let profile = ModelProviderProfile {
            id: DEFAULT_PROVIDER.to_owned(),
            protocol: ProviderProtocol::Anthropic,
            base_url: base_url
                .clone()
                .unwrap_or_else(|| DEFAULT_ANTHROPIC_BASE_URL.to_owned()),
            api_key: api_key.clone(),
            list_models: true,
            models: Vec::new(),
            catalog: None,
        };
        Self {
            default_provider,
            anthropic_api_key: api_key,
            anthropic_base_url: base_url,
            prompt_cache: true,
            providers: vec![profile],
            require_anthropic_key: true,
        }
    }

    /// Creates a config from explicitly configured provider profiles.
    #[must_use]
    pub fn from_profiles(default_provider: String, providers: Vec<ModelProviderProfile>) -> Self {
        let default_profile = providers
            .iter()
            .find(|profile| profile.id == default_provider);
        let (anthropic_api_key, anthropic_base_url) = match default_profile {
            Some(profile) if profile.protocol == ProviderProtocol::Anthropic => {
                (profile.api_key.clone(), Some(profile.base_url.clone()))
            }
            _ => (None, None),
        };
        Self {
            default_provider,
            anthropic_api_key,
            anthropic_base_url,
            prompt_cache: true,
            providers,
            require_anthropic_key: false,
        }
    }

    /// Replaces the configured provider profiles and synchronizes legacy Anthropic fields.
    #[must_use]
    pub fn with_providers(mut self, providers: Vec<ModelProviderProfile>) -> Self {
        if let Some(profile) = providers
            .iter()
            .find(|profile| profile.id == self.default_provider)
            && profile.protocol == ProviderProtocol::Anthropic
        {
            self.anthropic_api_key = profile.api_key.clone();
            self.anthropic_base_url = Some(profile.base_url.clone());
        }
        self.providers = providers;
        self
    }

    /// Enables or disables prompt-cache breakpoints for compatible gateways.
    #[must_use]
    pub fn with_prompt_cache(mut self, enabled: bool) -> Self {
        self.prompt_cache = enabled;
        self
    }

    pub(crate) fn profile(&self, id: &str) -> Option<&ModelProviderProfile> {
        self.providers.iter().find(|profile| profile.id == id)
    }

    pub(crate) fn default_profile(&self) -> Option<&ModelProviderProfile> {
        self.profile(&self.default_provider)
    }

    pub(crate) fn require_anthropic_key(&self) -> bool {
        self.require_anthropic_key
    }

    pub(crate) fn configured_ids(&self) -> Vec<&str> {
        self.providers
            .iter()
            .map(|profile| profile.id.as_str())
            .collect()
    }
}
