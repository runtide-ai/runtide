// SPDX-License-Identifier: Apache-2.0

//! Provider catalog discovery, explicit fallback, and last-good cache coordination.

use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, HeaderValue, IF_NONE_MATCH};
use serde_json::Value;
use url::Url;

use super::cache::StoredCatalog;
use super::normalize::{
    NormalizedModel, explicit_catalog, find_model, list_page, parse_openai_catalog, sorted_deduped,
};
use super::upstream::{
    invalid_response, map_status, openai_catalog_urls, openai_headers, unsupported_listing_status,
};
use super::{ModelListQuery, ModelsClient, ModelsError};
use crate::profile::ModelProviderProfile;

/// Maximum catalog pages fetched from one OpenAI-compatible endpoint.
const MAX_CATALOG_PAGES: usize = 10;
/// Maximum normalized models collected across catalog pages.
const MAX_CATALOG_MODELS: usize = 10_000;
/// Overall deadline for following pagination across one catalog endpoint.
const CATALOG_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);

enum CatalogFetchOutcome {
    NotModified { etag: Option<String> },
    Catalog { value: Value, etag: Option<String> },
    Unsupported,
}

enum CatalogPage {
    After(String),
    Url(Url),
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
            let endpoint = url.as_str().to_owned();
            let headers = conditional_headers(&base_headers, last_good.as_ref(), &url);
            match self.fetch_candidate(url.clone(), headers).await? {
                CatalogFetchOutcome::NotModified { etag } => {
                    let Some(stored) = last_good.as_ref() else {
                        return Err(invalid_response());
                    };
                    self.touch_catalog(&profile.id, etag, Some(endpoint));
                    return Ok(stored.models.clone());
                }
                CatalogFetchOutcome::Catalog { value, etag } => {
                    let deadline = Instant::now() + CATALOG_DISCOVERY_TIMEOUT;
                    let (catalog, partial) = self
                        .collect_openai_catalog(value, url, &base_headers, deadline)
                        .await?;
                    if catalog.is_empty() {
                        return Ok(empty_catalog_fallback(last_good.as_ref(), catalog));
                    }
                    let etag = if partial { None } else { etag };
                    self.store_catalog(&profile.id, catalog.clone(), etag, Some(endpoint), partial);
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

    async fn collect_openai_catalog(
        &self,
        first_value: Value,
        first_url: Url,
        base_headers: &HeaderMap,
        deadline: Instant,
    ) -> Result<(Vec<NormalizedModel>, bool), ModelsError> {
        let mut models = parse_openai_catalog(&first_value)?;
        let mut pages = 1usize;
        let mut partial = false;
        let mut seen_urls = vec![first_url.as_str().to_owned()];
        let mut current_url = first_url;
        let mut current_value = first_value;
        loop {
            let Some(next) = next_catalog_page(&current_value, &current_url) else {
                if has_more(&current_value) {
                    partial = true;
                }
                break;
            };
            if pages >= MAX_CATALOG_PAGES || models.len() >= MAX_CATALOG_MODELS {
                partial = true;
                break;
            }
            let next_url = match next {
                CatalogPage::After(cursor) => with_after_cursor(&current_url, &cursor),
                CatalogPage::Url(url) => url,
            };
            if seen_urls.iter().any(|seen| seen == next_url.as_str()) {
                partial = has_more(&current_value);
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                partial = true;
                break;
            }
            seen_urls.push(next_url.as_str().to_owned());
            let response = self
                .send_detailed_with_timeout(next_url.clone(), base_headers.clone(), remaining)
                .await?;
            if !response.status.is_success() {
                return Err(map_status(response.status, response.retry_after));
            }
            let value = response.body.ok_or_else(invalid_response)?;
            models.extend(parse_openai_catalog(&value)?);
            pages += 1;
            current_url = next_url;
            current_value = value;
        }
        Ok((sorted_deduped(models), partial))
    }

    async fn fetch_candidate(
        &self,
        url: Url,
        headers: HeaderMap,
    ) -> Result<CatalogFetchOutcome, ModelsError> {
        let response = self.send_detailed(url, headers).await?;
        let status = response.status;
        if status == reqwest::StatusCode::NOT_MODIFIED {
            return Ok(CatalogFetchOutcome::NotModified {
                etag: response.etag,
            });
        }
        if unsupported_listing_status(status.as_u16()) {
            return Ok(CatalogFetchOutcome::Unsupported);
        }
        if !status.is_success() {
            return Err(map_status(status, response.retry_after));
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
        endpoint: Option<String>,
        partial: bool,
    ) {
        let mut guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if partial {
            guard.insert_with_partial(provider_id, catalog, etag, endpoint, Instant::now(), true);
        } else {
            guard.insert(provider_id, catalog, etag, endpoint, Instant::now());
        }
    }

    pub(super) fn touch_catalog(
        &self,
        provider_id: &str,
        etag: Option<String>,
        endpoint: Option<String>,
    ) {
        let mut guard = match self.cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.touch(provider_id, etag, endpoint, Instant::now());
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

fn conditional_headers(
    base: &HeaderMap,
    last_good: Option<&StoredCatalog>,
    url: &Url,
) -> HeaderMap {
    let mut headers = base.clone();
    if let Some(stored) = last_good
        && !stored.partial
        && let Some(etag) = stored.etag.as_deref()
        && stored
            .etag_endpoint
            .as_deref()
            .is_none_or(|endpoint| endpoint == url.as_str())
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

fn has_more(value: &Value) -> bool {
    value
        .as_object()
        .and_then(|object| object.get("has_more"))
        .and_then(Value::as_bool)
        == Some(true)
}

fn next_catalog_page(value: &Value, current_url: &Url) -> Option<CatalogPage> {
    let object = value.as_object()?;
    if object.get("has_more").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    for key in ["nextLink", "next_link", "next"] {
        if let Some(link) = object.get(key).and_then(Value::as_str)
            && let Some(url) = resolve_next_link(current_url, link)
        {
            return Some(CatalogPage::Url(url));
        }
    }
    let cursor = ["last_id", "next_token", "next_cursor", "after"]
        .iter()
        .find_map(|key| {
            object
                .get(*key)
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
        })?;
    Some(CatalogPage::After(cursor.to_owned()))
}

fn resolve_next_link(current_url: &Url, link: &str) -> Option<Url> {
    let link = link.trim();
    if link.is_empty() {
        return None;
    }
    let mut url = current_url.join(link).ok()?;
    if url.origin() != current_url.origin()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    url.set_fragment(None);
    Some(url)
}

fn with_after_cursor(base: &Url, cursor: &str) -> Url {
    let mut url = base.clone();
    let kept = base
        .query_pairs()
        .filter(|(key, _)| key != "after")
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    {
        let mut pairs = url.query_pairs_mut();
        pairs.clear();
        for (key, value) in kept {
            pairs.append_pair(&key, &value);
        }
        pairs.append_pair("after", cursor);
    }
    url
}
