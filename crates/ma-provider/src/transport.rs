// SPDX-License-Identifier: Apache-2.0

//! Shared outbound provider HTTP client and base URL validation.

use std::sync::Arc;
use std::time::Duration;

use opencode_ai::Client;
use url::{Host, Url};

use crate::{PROVIDER_CONNECT_TIMEOUT, PROVIDER_READ_TIMEOUT};

pub(crate) fn tls_client_config() -> Result<rustls::ClientConfig, String> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls_platform_verifier::Verifier::new(provider.clone())
        .map_err(|error| format!("provider TLS verifier setup failed: {error}"))?;
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("provider TLS configuration failed: {error}"))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier));
    let mut config = builder.with_no_client_auth();
    // reqwest's `tls_backend_preconfigured` passes the rustls config through verbatim without
    // populating ALPN, so advertise `h2` explicitly before `http/1.1` for stream multiplexing.
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

/// Builds the shared outbound provider HTTP client.
///
/// The client is constructed once per router/models client, reuses pooled keep-alive
/// connections, and negotiates HTTP/2 (ALPN h2) for TLS endpoints so concurrent streams
/// multiplex over one connection instead of exhausting ephemeral ports with HTTP/1.1.
/// There is no client-level total timeout so long model streams are bounded by the harness
/// attempt deadline (and the Models API's per-request timeout); the read timeout only guards
/// stalled connections.
pub(crate) fn build_http_client() -> Result<reqwest::Client, String> {
    build_http_client_with_timeouts(PROVIDER_CONNECT_TIMEOUT, PROVIDER_READ_TIMEOUT)
}

pub(crate) fn build_http_client_with_timeouts(
    connect_timeout: Duration,
    read_timeout: Duration,
) -> Result<reqwest::Client, String> {
    let tls = tls_client_config()?;
    reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(connect_timeout)
        .read_timeout(read_timeout)
        .pool_max_idle_per_host(64)
        .http2_adaptive_window(true)
        .http2_keep_alive_interval(Duration::from_secs(30))
        .http2_keep_alive_while_idle(true)
        .build()
        .map_err(|error| format!("provider HTTP client build failed: {error}"))
}

/// Builds the SDK client over the shared HTTP client.
pub(crate) fn build_provider_client() -> Result<Client, String> {
    let http = build_http_client()?;
    let transport =
        opencode_ai::ReqwestTransport::new(http.clone()).with_manual_redirect_client(http);
    Client::builder()
        .transport(Arc::new(transport))
        .build()
        .map_err(|error| error.message().to_owned())
}

/// Validates a provider base URL against outbound URL policy.
///
/// Credentials, query strings, and fragments are rejected; `https` is required except for
/// loopback `http` development endpoints.
pub fn validate_provider_base_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("provider base URL must not be empty".to_owned());
    }
    let parsed =
        Url::parse(trimmed).map_err(|_| "provider base URL is not a valid URL".to_owned())?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("provider base URL must not contain credentials".to_owned());
    }
    if parsed.query().is_some() {
        return Err("provider base URL must not contain a query string".to_owned());
    }
    if parsed.fragment().is_some() {
        return Err("provider base URL must not contain a fragment".to_owned());
    }
    let loopback = matches!(
        parsed.host(),
        Some(Host::Domain(domain)) if domain.eq_ignore_ascii_case("localhost")
    ) || matches!(
        parsed.host(),
        Some(Host::Ipv4(ip)) if ip.is_loopback()
    ) || matches!(
        parsed.host(),
        Some(Host::Ipv6(ip)) if ip.is_loopback()
    );
    match parsed.scheme() {
        "https" => {
            if parsed.host().is_none() {
                return Err("provider base URL must include a host".to_owned());
            }
            Ok(trimmed.to_owned())
        }
        "http" if loopback => Ok(trimmed.to_owned()),
        "http" => Err("provider base URL must use https".to_owned()),
        _ => Err("provider base URL must use http or https".to_owned()),
    }
}

pub(crate) fn messages_base_url(raw: &str) -> String {
    let trimmed = raw.trim_end_matches('/');
    if trimmed.ends_with("/v1") {
        trimmed.to_owned()
    } else {
        format!("{trimmed}/v1")
    }
}
