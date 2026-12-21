// SPDX-License-Identifier: Apache-2.0

//! Provider error classification and bounded retry policy.

use std::time::Duration;

use crate::provider::ProviderFailure;

/// Default maximum model attempts per step.
pub const DEFAULT_MAX_MODEL_ATTEMPTS: u32 = 3;
/// Base exponential backoff.
pub const BASE_RETRY_DELAY: Duration = Duration::from_millis(250);
/// Maximum automatic exponential backoff delay when no `Retry-After` header is supplied.
pub const MAX_RETRY_DELAY: Duration = Duration::from_secs(2);
/// Upper bound honored for an explicit server-supplied `Retry-After` delay.
pub const MAX_RETRY_AFTER_DELAY: Duration = Duration::from_secs(30);
/// Divisor for the maximum additive retry jitter: one quarter, or 25% of the base delay.
const RETRY_JITTER_DIVISOR: u32 = 4;

/// Provider-neutral error category mapped by adapter implementations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderErrorKind {
    /// Upstream rate limiting (`429`).
    RateLimit,
    /// Prompt/context window exceeded.
    ContextOverflow,
    /// Invalid or rejected upstream credentials.
    Authentication,
    /// Misconfigured provider route or settings.
    Configuration,
    /// Upstream billing or quota exhaustion.
    QuotaExceeded,
    /// Upstream provider/server failure.
    Provider,
    /// Invalid request rejected by provider.
    InvalidRequest,
    /// Malformed response or stream from provider.
    InvalidOutput,
    /// Unclassified provider error.
    Other,
}

/// Retry classification for a provider error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// Retry the same step after a delay.
    Retryable {
        /// Server-requested delay, if any.
        retry_after: Option<Duration>,
    },
    /// Context overflow: no retry without compaction.
    ContextOverflow,
    /// Terminal/non-retryable failure.
    Terminal,
}

/// Official error type string for `session.error`.
#[must_use]
pub const fn official_error_type(kind: ProviderErrorKind) -> &'static str {
    match kind {
        ProviderErrorKind::RateLimit => "model_rate_limited_error",
        ProviderErrorKind::QuotaExceeded => "billing_error",
        ProviderErrorKind::ContextOverflow
        | ProviderErrorKind::Authentication
        | ProviderErrorKind::Configuration
        | ProviderErrorKind::Provider
        | ProviderErrorKind::InvalidRequest
        | ProviderErrorKind::InvalidOutput
        | ProviderErrorKind::Other => "model_request_failed_error",
    }
}

/// Classifies a [`ProviderFailure`] into retryable, context overflow, or terminal.
#[must_use]
pub const fn classify_failure(failure: &ProviderFailure) -> ErrorClass {
    if failure.context_overflow {
        return ErrorClass::ContextOverflow;
    }
    if failure.retryable {
        ErrorClass::Retryable {
            retry_after: failure.retry_after,
        }
    } else {
        ErrorClass::Terminal
    }
}

fn base_retry_delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
    if let Some(delay) = retry_after {
        return delay.min(MAX_RETRY_AFTER_DELAY);
    }
    let exponent = attempt.saturating_sub(1).min(8);
    let multiplier = 1u32.checked_shl(exponent).unwrap_or(1);
    BASE_RETRY_DELAY
        .saturating_mul(multiplier)
        .min(MAX_RETRY_DELAY)
}

fn retry_jitter_entropy() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64);
    let mut value = nanos ^ u64::from(std::process::id()).wrapping_shl(32);
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ (value >> 33)
}

pub(crate) fn retry_delay_with_entropy(
    attempt: u32,
    retry_after: Option<Duration>,
    entropy: u64,
) -> Duration {
    let base = base_retry_delay(attempt, retry_after);
    let cap = if retry_after.is_some() {
        MAX_RETRY_AFTER_DELAY
    } else {
        MAX_RETRY_DELAY
    };
    let max_extra = cap.saturating_sub(base).min(base / RETRY_JITTER_DIVISOR);
    let extra = match u64::try_from(max_extra.as_nanos()) {
        Ok(0) | Err(_) => Duration::ZERO,
        Ok(bound) => Duration::from_nanos(entropy % bound.saturating_add(1)),
    };
    base.saturating_add(extra).min(cap)
}

/// Computes a bounded delay for the given retry attempt (`attempt` starts at 1).
///
/// Adds positive jitter of at most 25% of the base delay while keeping the policy cap:
/// [`MAX_RETRY_DELAY`] for exponential backoff and [`MAX_RETRY_AFTER_DELAY`] for an explicit
/// `Retry-After` hint.
#[must_use]
pub fn retry_delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
    retry_delay_with_entropy(attempt, retry_after, retry_jitter_entropy())
}
