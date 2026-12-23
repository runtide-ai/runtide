// SPDX-License-Identifier: Apache-2.0

//! Typed parsing for `MA_MODEL_PROVIDERS_JSON` and legacy provider fallbacks.

use std::collections::HashSet;

use ma_provider::{CatalogConfig, ModelProviderProfile, ProviderConfig, ProviderProtocol};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;

use super::{
    Config, ConfigError, DEFAULT_MODEL_PROVIDER, ENV_MODEL_PROVIDER, ENV_MODEL_PROVIDERS_JSON,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawProvider {
    id: String,
    protocol: ProviderProtocol,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    list_models: Option<bool>,
    #[serde(default)]
    models: Option<Vec<String>>,
    #[serde(default)]
    catalog: Option<RawCatalog>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCatalog {
    protocol: ProviderProtocol,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    list_models: Option<bool>,
    #[serde(default, alias = "models_path")]
    path: Option<String>,
}

/// Parses provider profiles, returning the effective profiles and whether JSON was explicit.
pub(super) fn parse<F>(
    raw: Option<String>,
    lookup: &F,
    deployment_profile: &str,
    default_provider: &str,
    legacy_api_key: Option<&str>,
    legacy_base_url: &str,
) -> Result<(Vec<ModelProviderProfile>, bool), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(raw) = raw else {
        let profiles = vec![ModelProviderProfile {
            id: DEFAULT_MODEL_PROVIDER.to_owned(),
            protocol: ProviderProtocol::Anthropic,
            base_url: legacy_base_url.to_owned(),
            api_key: legacy_api_key.map(SecretString::from),
            list_models: true,
            models: Vec::new(),
            catalog: None,
        }];
        ensure_default_provider(&profiles, default_provider, false)?;
        return Ok((profiles, false));
    };
    let entries: Vec<RawProvider> =
        serde_json::from_str(&raw).map_err(|error| ConfigError::Invalid {
            name: ENV_MODEL_PROVIDERS_JSON,
            reason: format!(
                "invalid JSON ({:?} at line {}, column {})",
                error.classify(),
                error.line(),
                error.column()
            ),
        })?;
    let mut seen_ids = HashSet::new();
    let mut profiles = Vec::with_capacity(entries.len());
    for entry in entries {
        ma_provider::validate_provider_id(&entry.id)
            .map_err(|reason| invalid(format!("provider id {:?}: {reason}", entry.id)))?;
        if !seen_ids.insert(entry.id.clone()) {
            return Err(invalid(format!("duplicate provider id {:?}", entry.id)));
        }
        profiles.push(resolve_profile(entry, lookup, deployment_profile)?);
    }
    ensure_default_provider(&profiles, default_provider, true)?;
    Ok((profiles, true))
}

fn ensure_default_provider(
    profiles: &[ModelProviderProfile],
    default_provider: &str,
    explicit: bool,
) -> Result<(), ConfigError> {
    if profiles
        .iter()
        .any(|profile| profile.id == default_provider)
    {
        return Ok(());
    }
    let (name, reason) = if explicit {
        (
            ENV_MODEL_PROVIDERS_JSON,
            format!(
                "default model provider {default_provider:?} is not defined in {ENV_MODEL_PROVIDERS_JSON}"
            ),
        )
    } else {
        (
            ENV_MODEL_PROVIDER,
            format!(
                "default model provider {default_provider:?} is not defined; legacy configuration defines only {DEFAULT_MODEL_PROVIDER:?}; configure {ENV_MODEL_PROVIDERS_JSON}"
            ),
        )
    };
    Err(ConfigError::Invalid { name, reason })
}

fn resolve_profile<F>(
    entry: RawProvider,
    lookup: &F,
    deployment_profile: &str,
) -> Result<ModelProviderProfile, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let RawProvider {
        id,
        protocol,
        base_url,
        api_key,
        api_key_env,
        list_models,
        models,
        catalog,
    } = entry;
    let base_url = resolve_url_value(
        base_url.as_deref(),
        protocol.default_base_url(),
        &id,
        "base_url",
        deployment_profile,
    )?;
    let api_key = resolve_key_fields(
        api_key.as_deref(),
        api_key_env.as_deref(),
        &format!("provider {id:?}"),
        lookup,
    )?;
    let explicit_models = resolve_models(models.unwrap_or_default(), &id)?;
    let list_models = list_models.unwrap_or(true);
    let catalog = match catalog {
        Some(raw) => Some(resolve_catalog(
            raw,
            &id,
            &base_url,
            &api_key,
            list_models,
            lookup,
            deployment_profile,
        )?),
        None => None,
    };
    let effective_list_models = catalog
        .as_ref()
        .map_or(list_models, |catalog| catalog.list_models);
    if !effective_list_models && explicit_models.is_empty() {
        return Err(invalid(format!(
            "provider {id:?} list_models=false requires at least one explicit model"
        )));
    }
    Ok(ModelProviderProfile {
        id,
        protocol,
        base_url,
        api_key,
        list_models,
        models: explicit_models,
        catalog,
    })
}

fn resolve_models(models: Vec<String>, id: &str) -> Result<Vec<String>, ConfigError> {
    let mut deduped = Vec::with_capacity(models.len());
    let mut seen = HashSet::new();
    for model in models {
        ma_provider::validate_model_id(&model)
            .map_err(|reason| invalid(format!("provider {id:?} models: {reason}")))?;
        if seen.insert(model.clone()) {
            deduped.push(model);
        }
    }
    Ok(deduped)
}

fn resolve_catalog<F>(
    raw: RawCatalog,
    id: &str,
    profile_base_url: &str,
    profile_api_key: &Option<SecretString>,
    profile_list_models: bool,
    lookup: &F,
    deployment_profile: &str,
) -> Result<CatalogConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let RawCatalog {
        protocol,
        base_url,
        api_key,
        api_key_env,
        list_models,
        path,
    } = raw;
    let base_url = resolve_url_value(
        base_url.as_deref(),
        profile_base_url,
        id,
        "catalog base_url",
        deployment_profile,
    )?;
    let catalog_key = resolve_key_fields(
        api_key.as_deref(),
        api_key_env.as_deref(),
        &format!("provider {id:?} catalog"),
        lookup,
    )?;
    let api_key = catalog_key.or_else(|| profile_api_key.clone());
    let list_models = list_models.unwrap_or(profile_list_models);
    let catalog = CatalogConfig {
        protocol,
        base_url,
        api_key,
        list_models,
        path,
    };
    catalog
        .validate()
        .map_err(|reason| invalid(format!("provider {id:?} catalog: {reason}")))?;
    Ok(catalog)
}

fn resolve_url_value(
    raw: Option<&str>,
    default: &str,
    id: &str,
    field: &str,
    deployment_profile: &str,
) -> Result<String, ConfigError> {
    let Some(raw) = raw else {
        return Ok(default.to_owned());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(invalid(format!(
            "provider {id:?} {field} must not be empty"
        )));
    }
    let validated = ma_provider::validate_provider_base_url(trimmed)
        .map_err(|reason| invalid(format!("provider {id:?}: {reason}")))?;
    if deployment_profile == "production" {
        let parsed = url::Url::parse(&validated)
            .map_err(|_| invalid(format!("provider {id:?} {field} is not a valid URL")))?;
        if parsed.scheme() != "https" {
            return Err(invalid(format!(
                "provider {id:?} {field} must use https in the production deployment profile"
            )));
        }
    }
    Ok(validated)
}

fn resolve_key_fields<F>(
    api_key: Option<&str>,
    api_key_env: Option<&str>,
    owner: &str,
    lookup: &F,
) -> Result<Option<SecretString>, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match (api_key, api_key_env) {
        (Some(_), Some(_)) => Err(invalid(format!(
            "{owner} must set only one of api_key or api_key_env"
        ))),
        (Some(key), None) => {
            let trimmed = key.trim();
            if trimmed.is_empty() {
                return Err(invalid(format!("{owner} api_key must not be empty")));
            }
            Ok(Some(SecretString::from(trimmed.to_owned())))
        }
        (None, Some(name)) => {
            let name = name.trim();
            if name.is_empty() {
                return Err(invalid(format!("{owner} api_key_env must not be empty")));
            }
            let value = lookup(name)
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    invalid(format!("{owner} api_key_env {name} is not set or empty"))
                })?;
            Ok(Some(SecretString::from(value)))
        }
        (None, None) => Ok(None),
    }
}

fn invalid(reason: impl Into<String>) -> ConfigError {
    ConfigError::Invalid {
        name: ENV_MODEL_PROVIDERS_JSON,
        reason: reason.into(),
    }
}

impl Config {
    /// Builds the shared provider configuration for inference routing and Models API clients.
    #[must_use]
    pub fn provider_config(&self) -> ProviderConfig {
        if self.model_providers_explicit {
            ProviderConfig::from_profiles(self.model_provider.clone(), self.model_providers.clone())
        } else {
            ProviderConfig::new(
                Some(self.model_provider.clone()),
                self.anthropic_api_key
                    .as_ref()
                    .map(|key| key.expose_secret().to_owned()),
                Some(self.anthropic_base_url.clone()),
            )
            .with_providers(self.model_providers.clone())
        }
    }
}
