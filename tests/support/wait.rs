// SPDX-License-Identifier: Apache-2.0

//! No-sleep synchronization helpers for integration tests.
//!
//! Tests await observable state by polling with [`wait_until`] (which yields to
//! the runtime between probes and is bounded by a deadline) or by parking on a
//! real signal (for example `timeout(window, rx.changed()).await.is_err()` when
//! proving a watch channel stays unchanged). They never block on a timer.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::future::Future;
use std::time::Duration;

use tokio::task::yield_now;
use tokio::time::{Instant, timeout};

/// Polls `condition` until it returns `true` or `limit` elapses.
///
/// Between probes the task yields to the runtime instead of sleeping; the
/// outer `timeout` bounds a probe that itself blocks. Returns whether the
/// condition was observed.
pub async fn wait_until<F, Fut>(limit: Duration, mut condition: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + limit;
    let poll = async {
        loop {
            if condition().await {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            yield_now().await;
        }
    };
    timeout(limit, poll).await.unwrap_or(false)
}

/// Like [`wait_until`] for a fallible probe. Probe errors short-circuit and are
/// returned immediately; an elapsed limit or a hung probe reports `Ok(false)`.
pub async fn wait_until_ok<E, F, Fut>(limit: Duration, mut probe: F) -> Result<bool, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, E>>,
{
    let deadline = Instant::now() + limit;
    let poll = async {
        loop {
            if probe().await? {
                return Ok(true);
            }
            if Instant::now() >= deadline {
                return Ok(false);
            }
            yield_now().await;
        }
    };
    match timeout(limit, poll).await {
        Ok(result) => result,
        Err(_elapsed) => Ok(false),
    }
}

/// Polls `probe` until it yields `Some(value)` or `limit` elapses.
pub async fn wait_for_value<T, F, Fut>(limit: Duration, mut probe: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = Instant::now() + limit;
    let poll = async {
        loop {
            if let Some(value) = probe().await {
                return Some(value);
            }
            if Instant::now() >= deadline {
                return None;
            }
            yield_now().await;
        }
    };
    timeout(limit, poll).await.ok().flatten()
}
