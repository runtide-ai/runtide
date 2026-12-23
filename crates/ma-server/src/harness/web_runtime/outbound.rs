// SPDX-License-Identifier: Apache-2.0

//! Outbound URL resolution, DNS pinning, and bounded body reads for web tools.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use ma_domain::net::is_global_ip;
use ma_tls::ensure_crypto_provider;
use url::Url;

use super::{WebRuntime, WebToolError, WebToolErrorCode};

#[derive(Debug)]
pub(super) struct ResolvedTarget {
    pub(super) url: Url,
    pub(super) addrs: Vec<SocketAddr>,
    pub(super) override_host: Option<String>,
}

impl WebRuntime {
    pub(super) async fn resolve_target(
        &self,
        url: &Url,
        timeout: Duration,
    ) -> Result<ResolvedTarget, WebToolError> {
        if !matches!(url.scheme(), "http" | "https") {
            return Err(WebToolError::new(
                WebToolErrorCode::UrlNotAllowed,
                "url must use http or https",
            ));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(WebToolError::new(
                WebToolErrorCode::UrlNotAllowed,
                "url must not contain embedded credentials",
            ));
        }
        let raw_host = url
            .host_str()
            .ok_or_else(|| WebToolError::new(WebToolErrorCode::UrlNotAllowed, "url has no host"))?;
        let host = normalized_host(raw_host);
        let port = url
            .port_or_known_default()
            .ok_or_else(|| WebToolError::new(WebToolErrorCode::UrlNotAllowed, "url has no port"))?;
        let addrs = if let Ok(ip) = host.parse::<IpAddr>() {
            vec![SocketAddr::new(ip, port)]
        } else {
            let resolved =
                tokio::time::timeout(timeout, tokio::net::lookup_host((host.as_str(), port)))
                    .await
                    .map_err(|_| {
                        WebToolError::new(
                            WebToolErrorCode::UrlNotAccessible,
                            "host resolution timed out",
                        )
                    })?
                    .map_err(|_| {
                        WebToolError::new(
                            WebToolErrorCode::UrlNotAccessible,
                            "host could not be resolved",
                        )
                    })?;
            let addrs: Vec<SocketAddr> = resolved.collect();
            if addrs.is_empty() {
                return Err(WebToolError::new(
                    WebToolErrorCode::UrlNotAccessible,
                    "host resolved to no addresses",
                ));
            }
            addrs
        };
        if self.production
            && !host_allowlisted(&host, &self.config.allowed_hosts)
            && addrs.iter().any(|addr| !is_global_ip(addr.ip()))
        {
            return Err(WebToolError::new(
                WebToolErrorCode::UrlNotAllowed,
                "target host resolves to a non-global address",
            ));
        }
        let override_host = if host.parse::<IpAddr>().is_ok() {
            None
        } else {
            Some(raw_host.to_ascii_lowercase())
        };
        Ok(ResolvedTarget {
            url: url.clone(),
            addrs,
            override_host,
        })
    }

    pub(super) fn build_client(
        &self,
        target: &ResolvedTarget,
        timeout: Duration,
    ) -> Result<reqwest::Client, WebToolError> {
        ensure_crypto_provider();
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0)
            .timeout(timeout)
            .connect_timeout(timeout);
        if let Some(host) = &target.override_host {
            builder = builder.resolve_to_addrs(host, &target.addrs);
        }
        builder.build().map_err(|_| {
            WebToolError::new(
                WebToolErrorCode::Unavailable,
                "could not configure HTTP client",
            )
        })
    }
}

pub(super) async fn read_body(
    response: &mut reqwest::Response,
    limit: usize,
) -> Result<(Vec<u8>, bool), reqwest::Error> {
    let mut body = Vec::new();
    let mut truncated = false;
    while let Some(chunk) = response.chunk().await? {
        if chunk.is_empty() {
            continue;
        }
        let remaining = limit.saturating_sub(body.len());
        if chunk.len() > remaining {
            body.extend_from_slice(&chunk[..remaining]);
            truncated = true;
            break;
        }
        body.extend_from_slice(&chunk);
    }
    Ok((body, truncated))
}

pub(super) fn fetch_request_error(error: reqwest::Error) -> WebToolError {
    let message = if error.is_timeout() {
        "request timed out".to_owned()
    } else {
        format!("request failed: {}", error.without_url())
    };
    WebToolError::new(WebToolErrorCode::UrlNotAccessible, message)
}

pub(super) fn search_request_error(error: reqwest::Error) -> WebToolError {
    let message = if error.is_timeout() {
        "request timed out".to_owned()
    } else {
        format!("request failed: {}", error.without_url())
    };
    WebToolError::new(WebToolErrorCode::Unavailable, message)
}

fn normalized_host(host: &str) -> String {
    let host = host.trim().to_ascii_lowercase();
    let host = host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(&host);
    host.trim_end_matches('.').to_owned()
}

fn host_allowlisted(host: &str, allowed_hosts: &[String]) -> bool {
    let host = normalized_host(host);
    allowed_hosts
        .iter()
        .any(|allowed| normalized_host(allowed.trim()) == host)
}

pub(super) fn is_supported_content_type(value: &str) -> bool {
    let mime = value
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    mime.starts_with("text/")
        || matches!(
            mime.as_str(),
            "application/json"
                | "application/xml"
                | "application/xhtml+xml"
                | "application/ld+json"
                | "application/rss+xml"
                | "application/atom+xml"
                | "application/javascript"
                | "application/ecmascript"
                | "image/svg+xml"
        )
}
