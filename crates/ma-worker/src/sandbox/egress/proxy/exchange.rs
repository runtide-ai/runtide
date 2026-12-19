// SPDX-License-Identifier: Apache-2.0

//! Destination authorization, credential injection, upstream exchange, and metadata logging.

use std::net::IpAddr;
use std::time::Instant;

use super::super::upstream::{UpstreamError, UpstreamRequest, UpstreamResponse};
use super::super::{
    EgressDecision, EgressDenyReason, EgressDestination, EgressGatewayState, inject_credential,
};
use super::http::{HttpFailure, apply_injected_header, sanitize_request_headers};
use super::{ProxyLogEvent, ProxyShared};
use tracing::info;

pub(super) struct ExchangeContext {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) https: bool,
    pub(super) resolved: Vec<IpAddr>,
    pub(super) method: String,
    pub(super) path: String,
}

pub(super) async fn authorize_destination(
    shared: &ProxyShared,
    host: &str,
    port: u16,
) -> Result<Vec<IpAddr>, HttpFailure> {
    // Check gateway, hostname, port, and allowlist before performing any DNS query.
    let probe_address = [IpAddr::V4(std::net::Ipv4Addr::new(93, 184, 216, 34))];
    if let EgressDecision::Deny(reason) = evaluate_policy(shared, host, port, &probe_address) {
        return Err(HttpFailure::forbidden(deny_reason_label(reason)));
    }
    let resolved = shared
        .resolver
        .resolve(host, port, shared.config.dns_timeout)
        .await
        .map_err(|error| match error {
            crate::sandbox::egress::resolver::EgressResolveError::TimedOut => {
                HttpFailure::forbidden("dns_timeout")
            }
            crate::sandbox::egress::resolver::EgressResolveError::Failed => {
                HttpFailure::forbidden("dns_failed")
            }
        })?;
    match evaluate_policy(shared, host, port, &resolved) {
        EgressDecision::Allow { .. } => Ok(resolved),
        EgressDecision::Deny(reason) => Err(HttpFailure::forbidden(deny_reason_label(reason))),
    }
}

pub(super) async fn process_request(
    shared: &ProxyShared,
    context: &ExchangeContext,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<UpstreamResponse, HttpFailure> {
    let binding = match evaluate_policy(shared, &context.host, context.port, &context.resolved) {
        EgressDecision::Allow { credential } => credential,
        EgressDecision::Deny(reason) => {
            return Err(HttpFailure::forbidden(deny_reason_label(reason)));
        }
    };
    let injected = match binding.as_ref() {
        Some(binding) => Some(
            inject_credential(shared.credentials.as_ref(), binding)
                .map_err(|_| HttpFailure::forbidden("credential_unavailable"))?,
        ),
        None => None,
    };
    let injection_header = injected
        .as_ref()
        .map(|credential| credential.header_name().to_owned());
    let mut forward_headers = sanitize_request_headers(headers, injection_header.as_deref());
    if let Some(credential) = injected.as_ref() {
        apply_injected_header(
            &mut forward_headers,
            credential.header_name(),
            credential.expose_header_value(),
        )?;
    }
    let request = UpstreamRequest {
        host: context.host.clone(),
        port: context.port,
        https: context.https,
        method: context.method.clone(),
        path: context.path.clone(),
        headers: forward_headers,
        body: body.to_vec(),
        pinned: context.resolved.clone(),
        connect_timeout: shared.config.connect_timeout,
        request_timeout: shared.config.request_timeout,
        max_response_bytes: shared.config.max_response_bytes,
    };
    let outcome =
        tokio::time::timeout(shared.config.request_timeout, shared.upstream.send(request)).await;
    match outcome {
        Err(_) => Err(HttpFailure::gateway_timeout("upstream_timeout")),
        Ok(Err(UpstreamError::Timeout)) => Err(HttpFailure::gateway_timeout("upstream_timeout")),
        Ok(Err(UpstreamError::TooLarge)) => Err(HttpFailure::bad_gateway("response_too_large")),
        Ok(Err(_)) => Err(HttpFailure::bad_gateway("upstream_failed")),
        Ok(Ok(response)) => Ok(response),
    }
}

pub(super) fn log_denied(
    shared: &ProxyShared,
    host: Option<&str>,
    port: Option<u16>,
    method: Option<&str>,
    status: u16,
    started: Instant,
    denial_reason: &'static str,
) {
    log_event(
        shared,
        host,
        port,
        method,
        status,
        0,
        0,
        started,
        Some(denial_reason),
    );
}

#[allow(clippy::too_many_arguments)]
pub(super) fn log_event(
    shared: &ProxyShared,
    host: Option<&str>,
    port: Option<u16>,
    method: Option<&str>,
    status: u16,
    request_bytes: usize,
    response_bytes: usize,
    started: Instant,
    denial_reason: Option<&'static str>,
) {
    let latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    log_exchange(
        shared,
        &ProxyLogEvent {
            host: host.map(str::to_owned),
            port,
            method: method.map(str::to_owned),
            status,
            request_bytes,
            response_bytes,
            latency_ms,
            denial_reason,
        },
    );
}

fn evaluate_policy(
    shared: &ProxyShared,
    host: &str,
    port: u16,
    resolved: &[IpAddr],
) -> EgressDecision {
    let policy = shared
        .policy
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    policy.evaluate(
        &EgressDestination::new(host.to_owned(), port),
        EgressGatewayState::Available,
        resolved,
    )
}

fn deny_reason_label(reason: EgressDenyReason) -> &'static str {
    match reason {
        EgressDenyReason::ProxyUnavailable => "proxy_unavailable",
        EgressDenyReason::InvalidHost => "invalid_destination_host",
        EgressDenyReason::InvalidPort => "invalid_destination_port",
        EgressDenyReason::HostNotAllowlisted => "host_not_allowlisted",
        EgressDenyReason::UnresolvedHost => "unresolved_host",
        EgressDenyReason::NonGlobalAddress => "non_global_address",
    }
}

fn log_exchange(shared: &ProxyShared, event: &ProxyLogEvent) {
    let denial = event.denial_reason.unwrap_or("none");
    info!(
        worker_id = %shared.identity.worker_id,
        session_id = %shared.identity.session_id,
        work_id = %shared.identity.work_id,
        claim_generation = shared.identity.claim_generation,
        host = event.host.as_deref().unwrap_or("unknown"),
        port = event.port.unwrap_or(0),
        method = event.method.as_deref().unwrap_or("unknown"),
        status = event.status,
        request_bytes = event.request_bytes,
        response_bytes = event.response_bytes,
        latency_ms = event.latency_ms,
        denial_reason = denial,
        "egress exchange"
    );
}
