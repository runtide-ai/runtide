// SPDX-License-Identifier: Apache-2.0

//! HTTP/1.1 proxy request parsing, destination checks, header sanitization, and response framing.

use std::collections::BTreeSet;

use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::io::status_reason;
use super::path::{is_safe_authorization_path, raw_http_path_is_safe};
use url::{Host, Url};

use crate::sandbox::egress::{EgressAllowEntry, EgressPolicyError};

const MAX_HEADER_COUNT: usize = 128;
const MAX_HEADER_VALUE_BYTES: usize = 8192;
const MAX_METHOD_BYTES: usize = 32;
const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
];
const ALWAYS_STRIPPED_REQUEST: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "x-session-id",
    "x-forwarded-user",
];
const FRAMING_HEADERS: &[&str] = &["host", "content-length", "transfer-encoding", "expect"];

#[derive(Debug)]
pub(super) struct RequestHead {
    pub method: String,
    pub target: String,
    pub headers: Vec<(String, String)>,
}

/// Generic HTTP denial mapped to a status and metadata-only denial reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HttpFailure {
    pub status: u16,
    pub reason: &'static str,
}

impl HttpFailure {
    pub(super) const fn bad_request(reason: &'static str) -> Self {
        Self {
            status: 400,
            reason,
        }
    }

    pub(super) const fn forbidden(reason: &'static str) -> Self {
        Self {
            status: 403,
            reason,
        }
    }

    pub(super) const fn too_large(reason: &'static str) -> Self {
        Self {
            status: 413,
            reason,
        }
    }

    pub(super) const fn header_too_large(reason: &'static str) -> Self {
        Self {
            status: 431,
            reason,
        }
    }

    pub(super) const fn bad_gateway(reason: &'static str) -> Self {
        Self {
            status: 502,
            reason,
        }
    }

    pub(super) const fn gateway_timeout(reason: &'static str) -> Self {
        Self {
            status: 504,
            reason,
        }
    }

    pub(super) const fn service_unavailable(reason: &'static str) -> Self {
        Self {
            status: 503,
            reason,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BodyFraming {
    pub content_length: Option<u64>,
    pub chunked: bool,
    pub expect_continue: bool,
}

pub(super) fn parse_head(lines: &[Vec<u8>]) -> Result<RequestHead, HttpFailure> {
    let Some(request_line) = lines.first() else {
        return Err(HttpFailure::bad_request("malformed_request"));
    };
    let request_line = std::str::from_utf8(request_line)
        .map_err(|_| HttpFailure::bad_request("malformed_request"))?;
    if request_line
        .bytes()
        .any(|byte| !(0x20..0x7f).contains(&byte))
    {
        return Err(HttpFailure::bad_request("malformed_request"));
    }
    let mut parts = request_line.split(' ');
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    let version = parts.next().unwrap_or_default();
    if parts.next().is_some() || method.is_empty() || target.is_empty() || version.is_empty() {
        return Err(HttpFailure::bad_request("malformed_request"));
    }
    if method.len() > MAX_METHOD_BYTES || !is_token(method) {
        return Err(HttpFailure::bad_request("invalid_method"));
    }
    if !matches!(version, "HTTP/1.1" | "HTTP/1.0") {
        return Err(HttpFailure::bad_request("invalid_http_version"));
    }
    let mut headers = Vec::new();
    for line in lines.iter().skip(1) {
        if headers.len() >= MAX_HEADER_COUNT {
            return Err(HttpFailure::header_too_large("too_many_headers"));
        }
        let line =
            std::str::from_utf8(line).map_err(|_| HttpFailure::bad_request("invalid_header"))?;
        if line.starts_with([' ', '\t']) {
            return Err(HttpFailure::bad_request("obsolete_header_folding"));
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(HttpFailure::bad_request("invalid_header"));
        };
        if name.is_empty() || name.len() > 64 || !is_token(name) {
            return Err(HttpFailure::bad_request("invalid_header"));
        }
        let value = value.trim_matches([' ', '\t']);
        if value.len() > MAX_HEADER_VALUE_BYTES
            || value
                .bytes()
                .any(|byte| (byte < 0x20 && byte != b'\t') || byte == 0x7f)
        {
            return Err(HttpFailure::bad_request("invalid_header"));
        }
        headers.push((name.to_ascii_lowercase(), value.to_owned()));
    }
    Ok(RequestHead {
        method: method.to_owned(),
        target: target.to_owned(),
        headers,
    })
}

fn is_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

pub(super) fn parse_connect_authority(target: &str) -> Result<(String, u16), HttpFailure> {
    if target.contains(['/', '?', '#', '@', '[', ']']) {
        return Err(HttpFailure::forbidden("invalid_destination_host"));
    }
    let Some((host, port_text)) = target.rsplit_once(':') else {
        return Err(HttpFailure::forbidden("invalid_destination_port"));
    };
    if host.contains(':') {
        return Err(HttpFailure::forbidden("invalid_destination_host"));
    }
    let port = port_text
        .parse::<u16>()
        .map_err(|_| HttpFailure::forbidden("invalid_destination_port"))?;
    normalized_destination(host, port)
}

fn normalized_destination(host: &str, port: u16) -> Result<(String, u16), HttpFailure> {
    match EgressAllowEntry::new(host, port) {
        Ok(entry) => Ok((entry.host().to_owned(), entry.port())),
        Err(EgressPolicyError::InvalidPort) => {
            Err(HttpFailure::forbidden("invalid_destination_port"))
        }
        Err(_) => Err(HttpFailure::forbidden("invalid_destination_host")),
    }
}

pub(super) fn parse_plain_http_target(target: &str) -> Result<(String, u16, String), HttpFailure> {
    if !target
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
    {
        return Err(HttpFailure::forbidden("plaintext_http_disabled"));
    }
    if !raw_http_path_is_safe(target) {
        return Err(HttpFailure::bad_request("ambiguous_path"));
    }
    let parsed = Url::parse(target).map_err(|_| HttpFailure::bad_request("invalid_target"))?;
    if parsed.scheme() != "http"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(HttpFailure::bad_request("invalid_target"));
    }
    let Some(Host::Domain(domain)) = parsed.host() else {
        return Err(HttpFailure::forbidden("invalid_destination_host"));
    };
    let port = parsed.port().unwrap_or(80);
    let (host, port) = normalized_destination(domain, port)?;
    let mut path = parsed.path().to_owned();
    if path.is_empty() {
        path.push('/');
    }
    if !is_safe_authorization_path(&path) {
        return Err(HttpFailure::bad_request("ambiguous_path"));
    }
    if let Some(query) = parsed.query() {
        path.push('?');
        path.push_str(query);
    }
    if path.bytes().any(|byte| !(0x21..0x7f).contains(&byte)) {
        return Err(HttpFailure::bad_request("invalid_target"));
    }
    Ok((host, port, path))
}

/// Validates an origin-form request target inside a TLS tunnel.
pub(super) fn validate_origin_target(target: &str) -> Result<String, HttpFailure> {
    if !target.starts_with('/')
        || target.contains('#')
        || target.bytes().any(|byte| byte <= 0x20 || byte >= 0x7f)
    {
        return Err(HttpFailure::bad_request("invalid_target"));
    }
    let path_only = target.split_once('?').map_or(target, |(path, _)| path);
    if !is_safe_authorization_path(path_only) {
        return Err(HttpFailure::bad_request("ambiguous_path"));
    }
    Ok(target.to_owned())
}

fn header_values<'a>(headers: &'a [(String, String)], name: &str) -> Vec<&'a str> {
    headers
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
        .collect()
}

/// Validates that exactly one `Host` header matches the policy-checked destination.
pub(super) fn validate_host_header(
    headers: &[(String, String)],
    destination_host: &str,
    destination_port: u16,
    default_port: u16,
) -> Result<(), HttpFailure> {
    let hosts = header_values(headers, "host");
    if hosts.len() != 1 {
        return Err(HttpFailure::bad_request("missing_or_duplicate_host"));
    }
    let host = hosts[0];
    if host.contains(['@', '[', ']']) {
        return Err(HttpFailure::forbidden("host_mismatch"));
    }
    let (raw_host, port) = match host.rsplit_once(':') {
        Some((host, port_text)) => {
            if host.contains(':') {
                return Err(HttpFailure::forbidden("host_mismatch"));
            }
            let port = port_text
                .parse::<u16>()
                .map_err(|_| HttpFailure::bad_request("invalid_host_header"))?;
            (host, port)
        }
        None => (host, default_port),
    };
    let (normalized, port) = normalized_destination(raw_host, port)?;
    if normalized != destination_host || port != destination_port {
        return Err(HttpFailure::forbidden("host_mismatch"));
    }
    Ok(())
}

/// Parses bounded request framing headers and rejects smuggling combinations.
pub(super) fn parse_body_framing(
    headers: &[(String, String)],
    max_request_bytes: usize,
) -> Result<BodyFraming, HttpFailure> {
    let length_values = header_values(headers, "content-length");
    if length_values.len() > 1 {
        return Err(HttpFailure::bad_request("duplicate_content_length"));
    }
    let content_length = match length_values.first() {
        Some(value) if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) => {
            let parsed = value
                .parse::<u64>()
                .map_err(|_| HttpFailure::bad_request("invalid_content_length"))?;
            if parsed > max_request_bytes as u64 {
                return Err(HttpFailure::too_large("request_too_large"));
            }
            Some(parsed)
        }
        Some(_) => return Err(HttpFailure::bad_request("invalid_content_length")),
        None => None,
    };
    let encodings = header_values(headers, "transfer-encoding");
    let chunked = match encodings.as_slice() {
        [] => false,
        [only] if only.trim().eq_ignore_ascii_case("chunked") => true,
        _ => return Err(HttpFailure::bad_request("unsupported_transfer_encoding")),
    };
    if chunked && content_length.is_some() {
        return Err(HttpFailure::bad_request("conflicting_body_framing"));
    }
    let expectations = header_values(headers, "expect");
    let expect_continue = match expectations.as_slice() {
        [] => false,
        [only] if only.trim().eq_ignore_ascii_case("100-continue") => true,
        _ => return Err(HttpFailure::bad_request("unsupported_expectation")),
    };
    Ok(BodyFraming {
        content_length,
        chunked,
        expect_continue,
    })
}

/// Returns hop-by-hop and connection-nominated header names.
fn connection_nominated(headers: &[(String, String)]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for value in header_values(headers, "connection") {
        for token in value.split(',') {
            let token = token.trim().to_ascii_lowercase();
            if !token.is_empty() {
                names.insert(token);
            }
        }
    }
    names
}

/// Strips client credentials, hop-by-hop framing, and the configured injection header.
pub(super) fn sanitize_request_headers(
    headers: &[(String, String)],
    injection_header: Option<&str>,
) -> Vec<(String, String)> {
    let nominated = connection_nominated(headers);
    let mut forwarded = Vec::new();
    for (name, value) in headers {
        let lowered = name.to_ascii_lowercase();
        if FRAMING_HEADERS.contains(&lowered.as_str())
            || HOP_BY_HOP.contains(&lowered.as_str())
            || ALWAYS_STRIPPED_REQUEST.contains(&lowered.as_str())
            || nominated.contains(&lowered)
            || lowered.starts_with("proxy-")
            || injection_header.is_some_and(|header| lowered == header)
        {
            continue;
        }
        forwarded.push((lowered, value.clone()));
    }
    forwarded
}

/// Appends the host-side resolved injection header (replacement semantics).
pub(super) fn apply_injected_header(
    headers: &mut Vec<(String, String)>,
    header_name: &str,
    header_value: &str,
) -> Result<(), HttpFailure> {
    let name = header_name.to_ascii_lowercase();
    headers.retain(|(existing, _)| existing != &name);
    if !is_token(&name)
        || header_value.is_empty()
        || header_value
            .bytes()
            .any(|byte| (byte < 0x20 && byte != b'\t') || byte == 0x7f)
    {
        return Err(HttpFailure::forbidden("invalid_injected_credential"));
    }
    headers.push((name, header_value.to_owned()));
    Ok(())
}

/// Filters hop-by-hop response headers before returning them to the sandbox.
pub(super) fn sanitize_response_headers(headers: &[(String, String)]) -> Vec<(String, String)> {
    let nominated = connection_nominated(headers);
    let mut forwarded = Vec::new();
    for (name, value) in headers {
        let lowered = name.to_ascii_lowercase();
        if lowered == "content-length"
            || lowered == "transfer-encoding"
            || lowered == "alt-svc"
            || lowered.starts_with("proxy-")
            || HOP_BY_HOP.contains(&lowered.as_str())
            || nominated.contains(&lowered)
        {
            continue;
        }
        forwarded.push((lowered, value.clone()));
    }
    forwarded
}

/// Writes a minimal HTTP/1.1 response and closes the connection.
pub(super) async fn write_response<W: AsyncWrite + Unpin>(
    write: &mut W,
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
) -> std::io::Result<()> {
    let mut head = format!("HTTP/1.1 {status} {}\r\n", status_reason(status));
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("connection")
            || name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("transfer-encoding")
        {
            continue;
        }
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    write.write_all(head.as_bytes()).await?;
    if !body.is_empty() {
        write.write_all(body).await?;
    }
    write.flush().await?;
    let _ = write.shutdown().await;
    Ok(())
}

/// Writes a generic denial response that never echoes request data or credentials.
pub(super) async fn write_failure<W: AsyncWrite + Unpin>(
    write: &mut W,
    failure: HttpFailure,
) -> std::io::Result<()> {
    let body = format!("egress request denied ({})\n", failure.reason);
    write_response(write, failure.status, &[], body.as_bytes()).await
}

/// Writes `100 Continue` for clients waiting on request body transmission.
pub(super) async fn write_continue<W: AsyncWrite + Unpin>(write: &mut W) -> std::io::Result<()> {
    write.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
    write.flush().await
}
