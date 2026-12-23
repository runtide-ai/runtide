// SPDX-License-Identifier: Apache-2.0

//! Provider catalog discovery, explicit fallback, and last-good cache coordination.

use std::time::Instant;

use reqwest::header::{HeaderMap, HeaderValue, IF_NONE_MATCH};
use serde_json::Value;
use url::Url;

use super::cache::StoredCatalog;
use super::normalize::{
    NormalizedModel, explicit_catalog, find_model, list_page, parse_openai_catalog,
};
use super::upstream::{
    invalid_response, map_status, openai_catalog_urls, openai_headers, unsupported_listing_status,
};
use super::{ModelListQuery, ModelsClient, ModelsError};
use crate::profile::ModelProviderProfile;

enum CatalogFetchOutcome {
    NotModified,
    Catalog { value: Value, etag: Option<String> },
    Unsupported,
}

/// Which Models API route triggered an OpenAI-compatible catalog discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CatalogRoute {
    List,
    Get,
}

impl ModelsClient {
    /// Serves the explicit operator-declared fallback catalog for a list request.
    pub(super) fn explicit_list(
        &self,
        profile: &ModelProviderProfile,
        query: &ModelListQuery,
    ) -> Result<Value, ModelsError> {
        let catalog = explicit_catalog(&profile.models)?;
        list_page(&catalog, query)
    }

    /// Resolves one model from the explicit operator-declared fallback catalog.
    pub(super) fn explicit_get(
        &self,
        profile: &ModelProviderProfile,
        model_id: &str,
        beta: bool,
    ) -> Result<Value, ModelsError> {
        let catalog = explicit_catalog(&profile.models)?;
        find_model(&catalog, model_id, beta)
            .ok_or_else(|| ModelsError::NotFound("model not found".to_owned()))
    }

    /// Loads an OpenAI-compatible catalog through discovery, cache, and explicit fallback layers.
    pub(super) async fn load_openai_catalog(
        &self,
        profile: &ModelProviderProfile,
        base: &str,
        unsupported_listing_message: &str,
        route: CatalogRoute,
    ) -> Result<Vec<NormalizedModel>, ModelsError> {
        if let Some(cached) = self.cached_catalog(&profile.id) {
            return Ok(cached);
        }
        if self.catalog_unsupported(&profile.id) {
            return unsupported_catalog(profile, unsupported_listing_message);
        }
        let last_good = self.last_good_catalog(&profile.id);
        let base_headers = openai_headers(profile.catalog_api_key())?;
        let candidates = openai_catalog_urls(base, profile.catalog_path())?;
        for url in candidates {
            let headers = conditional_headers(&base_headers, last_good.as_ref());
            match self.fetch_candidate(url, headers).await? {
                CatalogFetchOutcome::NotModified => {
                    let Some(stored) = last_good.as_ref() else {
                        return Err(invalid_response());
                    };
                    self.touch_catalog(&profile.id);
                    return Ok(stored.models.clone());
                }
                CatalogFetchOutcome::Catalog { value, etag } => {
                    let catalog = parse_openai_catalog(&value)?;
                    if catalog.is_empty() {
                        return Ok(empty_catalog_fallback(last_good.as_ref(), catalog));
                    }
                    self.store_catalog(&profile.id, catalog.clone(), etag);
                    return Ok(catalog);
                }
                CatalogFetchOutcome::Unsupported => {}
            }
        }
        // Only list discovery marks the provider unsupported; a retrieve-triggered probe
        // must not change later list/get behavior.
        if route == CatalogRoute::List {
            self.mark_catalog_unsupported(&profile.id);
        }
        unsupported_catalog(profile, unsupported_listing_message)
    }

    /// Serves explicit models for an unsupported native list endpoint, or the route NotFound.
    pub(super) fn unsupported_catalog_list(
        &self,
        profile: &ModelProviderProfile,
        query: &ModelListQuery,
        unsupported_listing_message: &str,
    ) -> Result<Value, ModelsError> {
        if profile.models.is_empty() {
            return Err(ModelsError::NotFound(
                unsupported_listing_message.to_owned(),
            ));
        }
        self.explicit_list(profile, query)
    }

    /// Resolves an explicit model for an unsupported native retrieve endpoint, or NotFound.
    pub(super) fn unsupported_catalog_get(
        &self,
        profile: &ModelProviderProfile,
        model_id: &str,
        beta: bool,
    ) -> Result<Value, ModelsError> {
        if profile.models.is_empty() {
            return Err(ModelsError::NotFound("model not found".to_owned()));
        }
        self.explicit_get(profile, model_id, beta)
    }

    async fn fetch_candidate(
        &self,
        url: Url,
        headers: HeaderMap,
    ) -> Result<CatalogFetchOutcome, ModelsError> {
        let response = self.send_detailed(url, headers).await?;
        let status = response.status;
        if status == reqwest::StatusCode::NOT_MODIFIED {
            return Ok(CatalogFetchOutcome::NotModified);
        }
        if unsupported_listing_status(status.as_u16()) {
            return Ok(CatalogFetchOutcome::Unsupported);
        }
        if !status.is_success() {
            return Err(map_status(status));
        }
        let value = response.body.ok_or_else(invalid_response)?;
        Ok(CatalogFetchOutcome::Catalog {
            value,
            etag: response.etag,
        })
    }

    pub(super) fn cached_catalog(&self, provider_id: &str) -> Option<Vec<NormalizedModel>> {
        let guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.get(provider_id, Instant::now())
    }

    pub(super) fn last_good_catalog(&self, provider_id: &str) -> Option<StoredCatalog> {
        let guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.last_good(provider_id)
    }

    pub(super) fn store_catalog(
        &self,
        provider_id: &str,
        catalog: Vec<NormalizedModel>,
        etag: Option<String>,
    ) {
        let mut guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.insert(provider_id, catalog, etag, Instant::now());
    }

    pub(super) fn touch_catalog(&self, provider_id: &str) {
        let mut guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.touch(provider_id, Instant::now());
    }

    pub(super) fn catalog_unsupported(&self, provider_id: &str) -> bool {
        let guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.is_unsupported(provider_id, Instant::now())
    }

    pub(super) fn mark_catalog_unsupported(&self, provider_id: &str) {
        let mut guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.mark_unsupported(provider_id, Instant::now());
    }

    pub(super) fn clear_catalog_unsupported(&self, provider_id: &str) {
        let mut guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.clear_unsupported(provider_id);
    }
}

fn unsupported_catalog(
    profile: &ModelProviderProfile,
    unsupported_listing_message: &str,
) -> Result<Vec<NormalizedModel>, ModelsError> {
    if profile.models.is_empty() {
        return Err(ModelsError::NotFound(
            unsupported_listing_message.to_owned(),
        ));
    }
    explicit_catalog(&profile.models)
}

fn conditional_headers(base: &HeaderMap, last_good: Option<&StoredCatalog>) -> HeaderMap {
    let mut headers = base.clone();
    if let Some(etag) = last_good.and_then(|stored| stored.etag.as_deref())
        && let Ok(value) = HeaderValue::from_str(etag)
    {
        headers.insert(IF_NONE_MATCH, value);
    }
    headers
}

fn empty_catalog_fallback(
    last_good: Option<&StoredCatalog>,
    empty: Vec<NormalizedModel>,
) -> Vec<NormalizedModel> {
    match last_good {
        Some(stored) => stored.models.clone(),
        None => empty,
    }
}
