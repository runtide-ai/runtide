// SPDX-License-Identifier: Apache-2.0

//! Listener-level HTTP transport metrics: active and rejected connections.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

/// RAII guard for one active listener connection.
#[derive(Debug)]
pub struct ConnectionGuard<'a> {
    metrics: &'a TransportMetrics,
    active: bool,
}

impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.metrics
                .active_connections
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Process-wide listener connection gauges and rejection counter.
#[derive(Debug)]
pub(crate) struct TransportMetrics {
    active_connections: AtomicI64,
    rejected_connections: AtomicU64,
}

impl Default for TransportMetrics {
    fn default() -> Self {
        Self {
            active_connections: AtomicI64::new(0),
            rejected_connections: AtomicU64::new(0),
        }
    }
}

impl TransportMetrics {
    /// Tracks one accepted connection until the returned guard is dropped.
    pub(crate) fn track_connection(&self) -> ConnectionGuard<'_> {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
        ConnectionGuard {
            metrics: self,
            active: true,
        }
    }

    /// Records one accepted connection rejected by the connection cap.
    pub(crate) fn record_rejected(&self) {
        self.rejected_connections.fetch_add(1, Ordering::Relaxed);
    }

    /// Renders the transport metrics in Prometheus text format.
    pub(crate) fn render(&self, output: &mut String) {
        let active = self.active_connections.load(Ordering::Relaxed);
        let rejected = self.rejected_connections.load(Ordering::Relaxed);
        output.push_str(
            "# HELP runtide_http_connections_active Current accepted HTTP listener connections.\n\
             # TYPE runtide_http_connections_active gauge\n",
        );
        let _ = writeln!(output, "runtide_http_connections_active {active}");
        output.push_str(
            "# HELP runtide_http_connections_rejected_total Total HTTP listener connections rejected by the connection cap.\n\
             # TYPE runtide_http_connections_rejected_total counter\n",
        );
        let _ = writeln!(output, "runtide_http_connections_rejected_total {rejected}");
    }
}
