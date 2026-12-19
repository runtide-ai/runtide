// SPDX-License-Identifier: Apache-2.0

//! Pinned upstream HTTP(S) transport for the host-side egress proxy.
//!
//! Production transport uses rustls platform trust verification and never follows redirects. The
//! proxy resolves DNS itself and supplies only pinned, globally routable addresses.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{HOST, HeaderMap, HeaderName, HeaderValue};

/// One pinned upstream HTTP exchange requested by the proxy.
#[derive(Debug)]
pub struct UpstreamRequest {
    /// Policy-checked destination hostname.
    pub host: String,
    /// Policy-checked destination port.
    pub port: u16,
    /// Whether the upstream connection uses TLS.
    pub https: bool,
    /// HTTP method.
    pub method: String,
    /// Origin-form request path and query.
    pub path: String,
    /// Sanitized request headers (including any host-side injected credential).
    pub headers: Vec<(String, String)>,
    /// Bounded request body.
    pub body: Vec<u8>,
    /// Resolved, policy-checked addresses the transport must connect to without re-resolving.
    pub pinned: Vec<IpAddr>,
    /// Connect timeout bound.
    pub connect_timeout: Duration,
    /// Total exchange timeout bound.
    pub request_timeout: Duration,
    /// Maximum response body bytes.
    pub max_response_bytes: usize,
}

/// Upstream response returned to the proxy.
#[derive(Debug, Clone)]
pub struct UpstreamResponse {
    /// Upstream HTTP status code.
    pub status: u16,
    /// Upstream response headers.
    pub headers: Vec<(String, String)>,
    /// Bounded upstream response body.
    pub body: Vec<u8>,
}

/// Upstream transport error category. Details never flow to the sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamError {
    /// The request could not be constructed.
    Request,
    /// Connecting or completing the upstream exchange failed.
    Connect,
    /// The exchange timed out.
    Timeout,
    /// The response exceeded the configured bound.
    TooLarge,
}

/// Performs one pinned upstream HTTP(S) request. Test doubles may substitute a local transport.
#[async_trait]
pub trait EgressUpstream: Send + Sync + fmt::Debug {
    /// Performs one request against `request.pinned` and returns the bounded response.
    async fn send(&self, request: UpstreamRequest) -> Result<UpstreamResponse, UpstreamError>;
}

/// Production upstream transport using rustls platform trust and pinned DNS addresses.
#[derive(Debug, Default, Clone, Copy)]
pub struct ReqwestUpstream;

#[async_trait]
impl EgressUpstream for ReqwestUpstream {
    async fn send(&self, request: UpstreamRequest) -> Result<UpstreamResponse, UpstreamError> {
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(request.connect_timeout)
            .timeout(request.request_timeout)
            .pool_max_idle_per_host(0);
        let addresses: Vec<SocketAddr> = request
            .pinned
            .iter()
            .map(|ip| SocketAddr::new(*ip, request.port))
            .collect();
        if addresses.is_empty() {
            return Err(UpstreamError::Request);
        }
        builder = builder.resolve_to_addrs(&request.host, &addresses);
        let client = builder.build().map_err(|_| UpstreamError::Request)?;
        let scheme = if request.https { "https" } else { "http" };
        let url = format!(
            "{scheme}://{}:{}{}",
            request.host, request.port, request.path
        );
        let method = reqwest::Method::from_bytes(request.method.as_bytes())
            .map_err(|_| UpstreamError::Request)?;
        let mut headers = HeaderMap::new();
        for (name, value) in &request.headers {
            if name.eq_ignore_ascii_case("host") {
                continue;
            }
            let header_name =
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| UpstreamError::Request)?;
            let header_value = HeaderValue::from_str(value).map_err(|_| UpstreamError::Request)?;
            headers.append(header_name, header_value);
        }
        if !headers.contains_key(HOST) {
            let host_header =
                if request.port == 443 && request.https || request.port == 80 && !request.https {
                    request.host.clone()
                } else {
                    format!("{}:{}", request.host, request.port)
                };
            headers.insert(
                HOST,
                HeaderValue::from_str(&host_header).map_err(|_| UpstreamError::Request)?,
            );
        }
        let response = client
            .request(method, url)
            .headers(headers)
            .body(request.body)
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    UpstreamError::Timeout
                } else {
                    UpstreamError::Connect
                }
            })?;
        let status = response.status().as_u16();
        let mut response_headers = Vec::new();
        for (name, value) in response.headers() {
            if let Ok(text) = value.to_str() {
                response_headers.push((name.as_str().to_owned(), text.to_owned()));
            }
        }
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
            let chunk = chunk.map_err(|_| UpstreamError::Connect)?;
            if body.len().saturating_add(chunk.len()) > request.max_response_bytes {
                return Err(UpstreamError::TooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(UpstreamResponse {
            status,
            headers: response_headers,
            body,
        })
    }
}
