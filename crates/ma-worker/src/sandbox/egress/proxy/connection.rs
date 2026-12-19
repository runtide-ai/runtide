// SPDX-License-Identifier: Apache-2.0

//! Per-connection proxy protocol handling: `CONNECT` TLS interception and explicit HTTP proxying.

use std::sync::Arc;
use std::time::Instant;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::net::TcpStream;

use super::ProxyShared;
use super::exchange::{
    ExchangeContext, authorize_destination, log_denied, log_event, process_request,
};
use super::http::{
    BodyFraming, HttpFailure, RequestHead, parse_body_framing, parse_connect_authority, parse_head,
    parse_plain_http_target, sanitize_response_headers, validate_host_header,
    validate_origin_target, write_continue, write_failure, write_response,
};
use super::io::{self, BodyError, HeadError, PrefixedStream};

/// Metadata-only log record for one proxied exchange.
#[derive(Debug, Clone)]
pub(crate) struct ProxyLogEvent {
    pub(crate) host: Option<String>,
    pub(crate) port: Option<u16>,
    pub(crate) method: Option<String>,
    pub(crate) status: u16,
    pub(crate) request_bytes: usize,
    pub(crate) response_bytes: usize,
    pub(crate) latency_ms: u64,
    pub(crate) denial_reason: Option<&'static str>,
}

pub(super) async fn handle_connection(shared: Arc<ProxyShared>, stream: TcpStream) {
    let started = Instant::now();
    let max_header_bytes = shared.config.max_header_bytes;
    let (lines, stream) = match io::read_head_prefixed(stream, max_header_bytes).await {
        Ok((Some(lines), stream)) => (lines, stream),
        Ok((None, _)) => return,
        Err(HeadError::TooLarge) => {
            log_denied(&shared, None, None, None, 0, started, "header_too_large");
            return;
        }
        Err(_) => {
            log_denied(&shared, None, None, None, 0, started, "malformed_request");
            return;
        }
    };
    let mut stream = stream;
    let head = match parse_head(&lines) {
        Ok(head) => head,
        Err(failure) => {
            let _ = write_failure(&mut stream, failure).await;
            log_denied(
                &shared,
                None,
                None,
                None,
                failure.status,
                started,
                failure.reason,
            );
            return;
        }
    };
    if head.method == "CONNECT" {
        handle_connect(shared, head, stream, started).await;
    } else {
        handle_plain(shared, head, stream, started).await;
    }
}

async fn reject<W: AsyncWrite + Unpin>(
    shared: &ProxyShared,
    writer: &mut W,
    target: (Option<&str>, Option<u16>, Option<&str>),
    started: Instant,
    failure: HttpFailure,
) {
    let _ = write_failure(writer, failure).await;
    log_denied(
        shared,
        target.0,
        target.1,
        target.2,
        failure.status,
        started,
        failure.reason,
    );
}

async fn establish_connect_tls(
    shared: &ProxyShared,
    host: &str,
    port: u16,
    mut stream: PrefixedStream<TcpStream>,
    started: Instant,
) -> Option<tokio_rustls::server::TlsStream<PrefixedStream<TcpStream>>> {
    let acceptor = {
        let cache = lock_or_recover(&shared.cert_cache);
        match cache.as_ref() {
            Some(cache) => cache.tls_acceptor(host),
            None => Err(crate::sandbox::egress::ca::EgressTlsError::KeyOperation),
        }
    };
    let acceptor = match acceptor {
        Ok(acceptor) => acceptor,
        Err(error) => {
            tracing::warn!(error = %error, "egress TLS acceptor setup failed");
            let failure = HttpFailure::service_unavailable("tls_unavailable");
            reject(
                shared,
                &mut stream,
                (Some(host), Some(port), Some("CONNECT")),
                started,
                failure,
            )
            .await;
            return None;
        }
    };
    if stream
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
        .is_err()
        || stream.flush().await.is_err()
    {
        log_denied(
            shared,
            Some(host),
            Some(port),
            Some("CONNECT"),
            0,
            started,
            "client_write_failed",
        );
        return None;
    }
    match tokio::time::timeout(shared.config.request_timeout, acceptor.accept(stream)).await {
        Ok(Ok(tls)) => Some(tls),
        Ok(Err(_)) => {
            log_denied(
                shared,
                Some(host),
                Some(port),
                Some("CONNECT"),
                0,
                started,
                "tls_handshake_failed",
            );
            None
        }
        Err(_) => {
            log_denied(
                shared,
                Some(host),
                Some(port),
                Some("CONNECT"),
                0,
                started,
                "tls_handshake_timeout",
            );
            None
        }
    }
}

async fn handle_connect(
    shared: Arc<ProxyShared>,
    head: RequestHead,
    mut stream: PrefixedStream<TcpStream>,
    started: Instant,
) {
    let (host, port) = match parse_connect_authority(&head.target) {
        Ok(destination) => destination,
        Err(failure) => {
            reject(
                &shared,
                &mut stream,
                (None, None, Some("CONNECT")),
                started,
                failure,
            )
            .await;
            return;
        }
    };
    let resolved = match authorize_destination(&shared, &host, port).await {
        Ok(resolved) => resolved,
        Err(failure) => {
            reject(
                &shared,
                &mut stream,
                (Some(&host), Some(port), Some("CONNECT")),
                started,
                failure,
            )
            .await;
            return;
        }
    };
    let Some(tls) = establish_connect_tls(&shared, &host, port, stream, started).await else {
        return;
    };
    let (read_half, mut write_half) = tokio::io::split(tls);
    let mut reader = BufReader::new(read_half);
    let lines = match io::read_head_lines(&mut reader, shared.config.max_header_bytes).await {
        Ok(Some(lines)) => lines,
        Ok(None) => return,
        Err(error) => {
            let failure = head_error_failure(&error);
            reject(
                &shared,
                &mut write_half,
                (Some(&host), Some(port), None),
                started,
                failure,
            )
            .await;
            return;
        }
    };
    let head = match parse_head(&lines) {
        Ok(head) => head,
        Err(failure) => {
            reject(
                &shared,
                &mut write_half,
                (Some(&host), Some(port), None),
                started,
                failure,
            )
            .await;
            return;
        }
    };
    let outcome = validate_inner_request(&head, &host, port, 443, shared.config.max_request_bytes);
    let (path, framing) = match outcome {
        Ok(validated) => validated,
        Err(failure) => {
            let target = (Some(host.as_str()), Some(port), Some(head.method.as_str()));
            reject(&shared, &mut write_half, target, started, failure).await;
            return;
        }
    };
    let context = ExchangeContext {
        host,
        port,
        https: true,
        resolved,
        method: head.method.clone(),
        path,
    };
    serve_request(
        &shared,
        &context,
        &head.headers,
        framing,
        &mut reader,
        &mut write_half,
        started,
    )
    .await;
}

async fn handle_plain(
    shared: Arc<ProxyShared>,
    head: RequestHead,
    mut stream: PrefixedStream<TcpStream>,
    started: Instant,
) {
    let method = head.method.as_str();
    if !shared.config.allow_plaintext_http {
        let failure = HttpFailure::forbidden("plaintext_http_disabled");
        reject(
            &shared,
            &mut stream,
            (None, None, Some(method)),
            started,
            failure,
        )
        .await;
        return;
    }
    let (host, port, path) = match parse_plain_http_target(&head.target) {
        Ok(parsed) => parsed,
        Err(failure) => {
            reject(
                &shared,
                &mut stream,
                (None, None, Some(method)),
                started,
                failure,
            )
            .await;
            return;
        }
    };
    let validated = validate_host_header(&head.headers, &host, port, 80)
        .and_then(|()| parse_body_framing(&head.headers, shared.config.max_request_bytes));
    let framing = match validated {
        Ok(framing) => framing,
        Err(failure) => {
            let target = (Some(host.as_str()), Some(port), Some(method));
            reject(&shared, &mut stream, target, started, failure).await;
            return;
        }
    };
    let resolved = match authorize_destination(&shared, &host, port).await {
        Ok(resolved) => resolved,
        Err(failure) => {
            let target = (Some(host.as_str()), Some(port), Some(method));
            reject(&shared, &mut stream, target, started, failure).await;
            return;
        }
    };
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let context = ExchangeContext {
        host,
        port,
        https: false,
        resolved,
        method: head.method.clone(),
        path,
    };
    serve_request(
        &shared,
        &context,
        &head.headers,
        framing,
        &mut reader,
        &mut write_half,
        started,
    )
    .await;
}

fn validate_inner_request(
    head: &RequestHead,
    host: &str,
    port: u16,
    default_port: u16,
    max_request_bytes: usize,
) -> Result<(String, BodyFraming), HttpFailure> {
    if head.method == "CONNECT" {
        return Err(HttpFailure::bad_request("nested_connect"));
    }
    let path = validate_origin_target(&head.target)?;
    validate_host_header(&head.headers, host, port, default_port)?;
    let framing = parse_body_framing(&head.headers, max_request_bytes)?;
    Ok((path, framing))
}

async fn serve_request<S: AsyncRead + AsyncWrite + Unpin>(
    shared: &Arc<ProxyShared>,
    context: &ExchangeContext,
    headers: &[(String, String)],
    framing: BodyFraming,
    reader: &mut BufReader<ReadHalf<S>>,
    write: &mut WriteHalf<S>,
    started: Instant,
) {
    let host = Some(context.host.as_str());
    let port = Some(context.port);
    let method = Some(context.method.as_str());
    if framing.expect_continue && write_continue(write).await.is_err() {
        log_denied(
            shared,
            host,
            port,
            method,
            0,
            started,
            "client_write_failed",
        );
        return;
    }
    let body = match io::read_body(
        reader,
        framing.content_length,
        framing.chunked,
        shared.config.max_request_bytes,
        shared.config.max_header_bytes,
    )
    .await
    {
        Ok(body) => body,
        Err(error) => {
            let failure = match error {
                BodyError::TooLarge => HttpFailure::too_large("request_too_large"),
                BodyError::Malformed => HttpFailure::bad_request("malformed_body"),
                BodyError::Io => HttpFailure::bad_request("truncated_body"),
            };
            let _ = write_failure(write, failure).await;
            log_denied(
                shared,
                host,
                port,
                method,
                failure.status,
                started,
                failure.reason,
            );
            return;
        }
    };
    let response = match process_request(shared, context, headers, &body).await {
        Ok(response) => response,
        Err(failure) => {
            let _ = write_failure(write, failure).await;
            log_event(
                shared,
                host,
                port,
                method,
                failure.status,
                body.len(),
                0,
                started,
                Some(failure.reason),
            );
            return;
        }
    };
    let response_headers = sanitize_response_headers(&response.headers);
    let response_bytes = response.body.len();
    let status = response.status;
    if write_response(write, status, &response_headers, &response.body)
        .await
        .is_ok()
    {
        log_event(
            shared,
            host,
            port,
            method,
            status,
            body.len(),
            response_bytes,
            started,
            None,
        );
    } else {
        log_event(
            shared,
            host,
            port,
            method,
            0,
            body.len(),
            response_bytes,
            started,
            Some("client_write_failed"),
        );
    }
}

fn head_error_failure(error: &HeadError) -> HttpFailure {
    match error {
        HeadError::TooLarge => HttpFailure::header_too_large("header_too_large"),
        _ => HttpFailure::bad_request("malformed_request"),
    }
}

fn lock_or_recover<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
