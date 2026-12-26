// SPDX-License-Identifier: Apache-2.0
//! Web tools configuration tests.

use secrecy::ExposeSecret;

use super::super::*;
use super::env_consts::*;
use super::{lookup, production_config_pairs};

#[test]
fn web_config_defaults_and_overrides_parse() {
    let config = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("config");
    assert_eq!(config.web.timeout_seconds, DEFAULT_WEB_TIMEOUT_SECONDS);
    assert_eq!(config.web.fetch_max_bytes, DEFAULT_WEB_FETCH_MAX_BYTES);
    assert_eq!(
        config.web.fetch_max_redirects,
        DEFAULT_WEB_FETCH_MAX_REDIRECTS
    );
    assert!(config.web.allowed_hosts.is_empty());
    assert!(config.web.search_endpoint.is_none());
    assert!(config.web.search_api_key.is_none());

    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_WEB_ALLOWED_HOSTS, "search.internal, docs.internal"),
        (ENV_WEB_TIMEOUT_SECONDS, "12"),
        (ENV_WEB_FETCH_MAX_BYTES, "2048"),
        (ENV_WEB_FETCH_MAX_REDIRECTS, "5"),
        (ENV_WEB_SEARCH_ENDPOINT, "https://search.internal/v1/search"),
        (ENV_WEB_SEARCH_API_KEY, "search-api-secret"),
    ]))
    .expect("config");
    assert_eq!(
        config.web.allowed_hosts,
        vec!["search.internal".to_owned(), "docs.internal".to_owned()]
    );
    assert_eq!(config.web.timeout_seconds, 12);
    assert_eq!(config.web.fetch_max_bytes, 2048);
    assert_eq!(config.web.fetch_max_redirects, 5);
    assert_eq!(
        config.web.search_endpoint.as_deref(),
        Some("https://search.internal/v1/search")
    );
    assert_eq!(
        config
            .web
            .search_api_key
            .as_ref()
            .map(|key| key.expose_secret()),
        Some("search-api-secret")
    );
    let debug = format!("{config:?}");
    assert!(!debug.contains("search-api-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
}

#[test]
fn web_config_rejects_invalid_limits_and_urls() {
    for (name, value) in [
        (ENV_WEB_TIMEOUT_SECONDS, "0"),
        (ENV_WEB_TIMEOUT_SECONDS, "301"),
        (ENV_WEB_TIMEOUT_SECONDS, "soon"),
        (ENV_WEB_FETCH_MAX_BYTES, "0"),
        (ENV_WEB_FETCH_MAX_BYTES, "16777217"),
        (ENV_WEB_FETCH_MAX_BYTES, "-1"),
        (ENV_WEB_FETCH_MAX_REDIRECTS, "11"),
        (ENV_WEB_FETCH_MAX_REDIRECTS, "many"),
        (ENV_WEB_SEARCH_ENDPOINT, "ftp://search.internal/search"),
        (ENV_WEB_SEARCH_ENDPOINT, "not a url"),
        (
            ENV_WEB_SEARCH_ENDPOINT,
            "https://user:secret@search.internal/search?token=x",
        ),
    ] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (name, value),
        ]))
        .expect_err("invalid web setting must fail");
        assert!(
            matches!(error, ConfigError::Invalid { name: actual, .. } if actual == name),
            "{name}={value}: {error:?}"
        );
    }
}

#[test]
fn production_requires_https_for_web_search_endpoint() {
    let pairs = production_config_pairs(&[
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
        (ENV_WEB_SEARCH_ENDPOINT, "http://search.internal/search"),
    ]);
    let config = Config::from_source(lookup(&pairs)).expect("parse production config");
    let error = config
        .validate_runtime()
        .expect_err("http search endpoint must fail in production");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_WEB_SEARCH_ENDPOINT),
        "{error:?}"
    );

    let mut pairs = production_config_pairs(&[
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
        (ENV_WEB_SEARCH_ENDPOINT, "https://search.internal/search"),
    ]);
    pairs.push((ENV_WEB_SEARCH_API_KEY, "search-api-secret"));
    let config = Config::from_source(lookup(&pairs)).expect("parse secure production config");
    config.validate_runtime().expect("https search endpoint");
}
