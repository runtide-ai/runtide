// SPDX-License-Identifier: Apache-2.0

//! Bounded API HTTP listener: connection cap, request-head timeout, and
//! graceful connection drain.
//!
//! `axum::serve` exposes no transport configuration, so this module drives the
//! same `hyper-util` auto connection builder with explicit HTTP/1 header read
//! timeout (which also bounds idle keep-alive connections), a semaphore-backed
//! connection cap, and a `503` rejection response for surplus connections.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tower::Service;
use tower::ServiceExt;

use crate::metrics::global;

const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);
const REJECTION_WRITE_TIMEOUT: Duration = Duration::from_secs(1);
const REJECTION_RESPONSE: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\n\
Retry-After: 1\r\n\
Connection: close\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
Content-Length: 20\r\n\
\r\n\
too many connections";

/// Transport bounds applied to the API listener.
#[derive(Debug, Clone, Copy)]
pub(super) struct HttpTransportSettings {
    /// Maximum concurrent accepted connections; surplus sockets get `503`.
    pub max_connections: usize,
    /// Deadline for reading a request head and for idle keep-alive waits.
    pub header_read_timeout: Duration,
}

/// Spawns the bounded HTTP server task.
pub(super) fn spawn_http_server(
    listener: TcpListener,
    router: Router,
    server_shutdown: watch::Receiver<bool>,
    settings: HttpTransportSettings,
) -> tokio::task::JoinHandle<std::io::Result<()>> {
    tokio::spawn(async move { serve_listener(listener, router, server_shutdown, settings).await })
}

async fn serve_listener(
    listener: TcpListener,
    router: Router,
    mut server_shutdown: watch::Receiver<bool>,
    settings: HttpTransportSettings,
) -> std::io::Result<()> {
    let metrics = global();
    let connections = Arc::new(Semaphore::new(settings.max_connections));
    if *server_shutdown.borrow() {
        return Ok(());
    }
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            changed = server_shutdown.changed() => {
                if changed.is_err() || *server_shutdown.borrow() {
                    break;
                }
                continue;
            }
        };
        let (stream, remote_addr) = match accepted {
            Ok(pair) => pair,
            Err(error) => {
                tracing::warn!(%error, "http listener accept failed; retrying");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            metrics.record_connection_rejected();
            tokio::spawn(reject_connection(stream));
            continue;
        };
        let connection_guard = metrics.track_connection();
        let router = router.clone();
        let shutdown = server_shutdown.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _connection_guard = connection_guard;
            if let Err(error) =
                serve_connection(stream, remote_addr, router, shutdown, settings).await
            {
                tracing::debug!(%error, "http connection closed with error");
            }
        });
    }
    Ok(())
}

async fn reject_connection(mut stream: TcpStream) {
    let _ = tokio::time::timeout(
        REJECTION_WRITE_TIMEOUT,
        stream.write_all(REJECTION_RESPONSE),
    )
    .await;
    let _ = tokio::time::timeout(REJECTION_WRITE_TIMEOUT, stream.shutdown()).await;
}

async fn serve_connection(
    stream: TcpStream,
    remote_addr: SocketAddr,
    router: Router,
    mut shutdown: watch::Receiver<bool>,
    settings: HttpTransportSettings,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    let service = make_service
        .call(remote_addr)
        .await
        .unwrap_or_else(|never| match never {});
    let service = service
        .map_request(|request: axum::http::Request<hyper::body::Incoming>| request.map(Body::new));
    let hyper_service = TowerToHyperService::new(service);

    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(settings.header_read_timeout)
        .keep_alive(true);

    let mut connection = std::pin::pin!(
        builder.serve_connection_with_upgrades(TokioIo::new(stream), hyper_service,)
    );
    let mut shutting_down = *shutdown.borrow();
    if shutting_down {
        connection.as_mut().graceful_shutdown();
    }
    loop {
        tokio::select! {
            result = connection.as_mut() => return result,
            changed = shutdown.changed(), if !shutting_down => {
                if changed.is_err() || *shutdown.borrow() {
                    shutting_down = true;
                    connection.as_mut().graceful_shutdown();
                }
            }
        }
    }
}

mod tests;
