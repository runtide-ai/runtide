// SPDX-License-Identifier: Apache-2.0

//! Typed model provider profiles shared by server configuration and adapters.

use std::fmt;

use secrecy::SecretString;
use serde::Deserialize;
use url::Url;

use crate::transport::validate_provider_base_url;

/// Returns whether two URLs share scheme, host, and effective port.
#[must_use]
pub fn urls_share_origin(left: &str, right: &str) -> bool {
    match (Url::parse(left), Url::parse(right)) {
        (Ok(left), Ok(right)) => left.origin() == right.origin(),
        _ => false,
    }
}

/// Resolves an omitted catalog key, inheriting the profile key only on the same origin.
pub fn resolve_catalog_key(
    catalog_base_url: &str,
    profile_base_url: &str,
    catalog_key: Option<SecretString>,
    profile_key: Option<&SecretString>,
) -> Result<Option<SecretString>, String> {
    if let Some(key) = catalog_key {
        return Ok(Some(key));
    }
    let Some(profile_key) = profile_key else {
        return Ok(None);
    };
    if !urls_share_origin(catalog_base_url, profile_base_url) {
        return Err(
            "catalog origin differs; set catalog.api_key or catalog.api_key_env explicitly"
                .to_owned(),
        );
    }
    Ok(Some(profile_key.clone()))
}

/// Wire protocol spoken by a configured model provider profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum ProviderProtocol {
    /// Anthropic Models API and Messages protocol.
    #[serde(rename = "anthropic")]
    Anthropic,
    /// OpenAI-compatible `/models` catalog protocol.
    #[serde(rename = "openai-compatible", alias = "openai")]
    OpenAiCompatible,
}

impl ProviderProtocol {
    /// Returns the configuration spelling of this protocol.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Anthropic => "anthropic",
            Self::OpenAiCompatible => "openai-compatible",
        }
    }

    /// Returns the default base URL for this protocol when none is configured.
    #[must_use]
    pub const fn default_base_url(self) -> &'static str {
        match self {
            Self::Anthropic => crate::DEFAULT_ANTHROPIC_BASE_URL,
            Self::OpenAiCompatible => crate::DEFAULT_OPENAI_COMPATIBLE_BASE_URL,
        }
    }
}

/// Catalog discovery settings decoupled from the profile's inference protocol.
#[derive(Clone)]
pub struct CatalogConfig {
    /// Wire protocol used to query the model catalog endpoint.
    pub protocol: ProviderProtocol,
    /// Validated catalog base URL.
    pub base_url: String,
    /// Optional catalog API key (server-side only); inherits the profile key only on the same origin.
    pub api_key: Option<SecretString>,
    /// Whether the catalog's native model listing endpoint is queried.
    pub list_models: bool,
    /// Optional explicit models endpoint path (`/`-prefixed, openai-compatible only).
    pub path: Option<String>,
}

impl fmt::Debug for CatalogConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogConfig")
            .field("protocol", &self.protocol)
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("list_models", &self.list_models)
            .field("path", &self.path)
            .finish()
    }
}

impl CatalogConfig {
    /// Validates the catalog base URL and optional explicit path.
    pub fn validate(&self) -> Result<(), String> {
        validate_provider_base_url(&self.base_url)?;
        if let Some(path) = &self.path {
            if self.protocol != ProviderProtocol::OpenAiCompatible {
                return Err(
                    "catalog path is only supported for openai-compatible catalogs".to_owned(),
                );
            }
            validate_catalog_path(path)?;
        }
        Ok(())
    }
}

/// Validates an explicit catalog endpoint path.
pub(crate) fn validate_catalog_path(path: &str) -> Result<(), String> {
    if path.is_empty() || path.trim() != path {
        return Err(
            "catalog path must be a non-empty path without surrounding whitespace".to_owned(),
        );
    }
    if !path.starts_with('/') || path.len() == 1 {
        return Err("catalog path must start with '/' and name an endpoint".to_owned());
    }
    if path.contains('?') || path.contains('#') {
        return Err("catalog path must not contain a query string or fragment".to_owned());
    }
    if path
        .chars()
        .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err("catalog path must not contain whitespace or control characters".to_owned());
    }
    if path[1..].split('/').any(str::is_empty) {
        return Err("catalog path must not contain empty path segments".to_owned());
    }
    if path
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err("catalog path must not contain '.' or '..' segments".to_owned());
    }
    Ok(())
}

/// One configured model provider endpoint.
#[derive(Clone)]
pub struct ModelProviderProfile {
    /// Unique provider profile id used by routing and the `provider` query parameter.
    pub id: String,
    /// Wire protocol used for inference and default catalog discovery.
    pub protocol: ProviderProtocol,
    /// Validated provider base URL used for inference and default catalog discovery.
    pub base_url: String,
    /// Optional provider API key (server-side only) used for inference and default discovery.
    pub api_key: Option<SecretString>,
    /// Whether the provider's native model listing endpoint is queried without a catalog override.
    pub list_models: bool,
    /// Operator-declared explicit model ids used as a fallback or static catalog.
    pub models: Vec<String>,
    /// Optional catalog discovery override decoupled from the inference protocol.
    pub catalog: Option<CatalogConfig>,
}

impl fmt::Debug for ModelProviderProfile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ModelProviderProfile")
            .field("id", &self.id)
            .field("protocol", &self.protocol)
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("list_models", &self.list_models)
            .field("models", &self.models)
            .field("catalog", &self.catalog)
            .finish()
    }
}

impl ModelProviderProfile {
    /// Returns the protocol used for catalog discovery (catalog override or profile).
    #[must_use]
    pub fn catalog_protocol(&self) -> ProviderProtocol {
        self.catalog
            .as_ref()
            .map_or(self.protocol, |catalog| catalog.protocol)
    }

    /// Returns the base URL used for catalog discovery (catalog override or profile).
    #[must_use]
    pub fn catalog_base_url(&self) -> &str {
        self.catalog
            .as_ref()
            .map_or(self.base_url.as_str(), |catalog| catalog.base_url.as_str())
    }

    /// Returns the API key used for catalog discovery, inheriting the profile key only when the
    /// catalog and profile URLs share an origin.
    #[must_use]
    pub fn catalog_api_key(&self) -> Option<&SecretString> {
        match &self.catalog {
            Some(catalog) => {
                if let Some(key) = catalog.api_key.as_ref() {
                    Some(key)
                } else if urls_share_origin(&catalog.base_url, &self.base_url) {
                    self.api_key.as_ref()
                } else {
                    None
                }
            }
            None => self.api_key.as_ref(),
        }
    }

    /// Returns whether catalog discovery queries the provider's native listing endpoint.
    #[must_use]
    pub fn catalog_list_models(&self) -> bool {
        self.catalog
            .as_ref()
            .map_or(self.list_models, |catalog| catalog.list_models)
    }

    /// Returns an explicit catalog endpoint path override, if configured.
    #[must_use]
    pub fn catalog_path(&self) -> Option<&str> {
        self.catalog
            .as_ref()
            .and_then(|catalog| catalog.path.as_deref())
    }

    /// Validates the profile fields without resolving environment references.
    pub fn validate(&self) -> Result<(), String> {
        validate_provider_id(&self.id)?;
        validate_provider_base_url(&self.base_url)?;
        if let Some(catalog) = &self.catalog {
            catalog.validate()?;
            if catalog.api_key.is_none()
                && self.api_key.is_some()
                && !urls_share_origin(&catalog.base_url, &self.base_url)
            {
                return Err(
                    "catalog base_url is on a different origin than the profile base_url; set catalog.api_key or catalog.api_key_env explicitly instead of inheriting the inference API key"
                        .to_owned(),
                );
            }
        }
        for model in &self.models {
            validate_model_id(model)?;
        }
        if !self.catalog_list_models() && self.models.is_empty() {
            return Err("list_models=false requires at least one explicit model".to_owned());
        }
        Ok(())
    }
}

/// Validates a provider profile id (`[A-Za-z0-9._-]+`, non-empty, no `/`, not all dots).
pub fn validate_provider_id(id: &str) -> Result<(), String> {
    if id.is_empty() {
        return Err("provider id must not be empty".to_owned());
    }
    if id.chars().all(|character| character == '.') {
        return Err("provider id must not consist only of '.' characters".to_owned());
    }
    if !id
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-'))
    {
        return Err(
            "provider id must contain only ASCII letters, digits, '.', '_', or '-'".to_owned(),
        );
    }
    Ok(())
}

/// Validates a provider-local public model id as one path segment.
pub fn validate_model_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.trim() != id {
        return Err("model id must be a non-empty id without surrounding whitespace".to_owned());
    }
    if id.contains('/') {
        return Err("model id must not contain '/'".to_owned());
    }
    if id.chars().any(char::is_control) {
        return Err("model id must not contain control characters".to_owned());
    }
    Ok(())
}
