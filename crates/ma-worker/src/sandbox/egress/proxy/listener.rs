// SPDX-License-Identifier: Apache-2.0

//! Per-session egress proxy listener accept loop with transient-error backoff.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::watch;
use tracing::{info, warn};

use super::connection;
use super::{ACCEPT_BACKOFF_INITIAL, ACCEPT_BACKOFF_MAX, ProxyShared, accept_error_is_fatal};

pub(super) async fn run_listener(
    shared: Arc<ProxyShared>,
    listener: tokio::net::TcpListener,
    mut shutdown: watch::Receiver<bool>,
) {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(shared.config.max_connections));
    let mut tasks = tokio::task::JoinSet::new();
    let mut accept_backoff = ACCEPT_BACKOFF_INITIAL;
    'listener: loop {
        tokio::select! {
            () = wait_shutdown(&mut shutdown) => break 'listener,
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                log_joined_connection(&shared, joined);
            }
            accepted = listener.accept() => {
                let (stream, _peer) = match accepted {
                    Ok(accepted) => {
                        accept_backoff = ACCEPT_BACKOFF_INITIAL;
                        accepted
                    }
                    Err(error) => {
                        if handle_accept_error(&shared, &mut shutdown, &mut accept_backoff, error).await {
                            continue 'listener;
                        }
                        break 'listener;
                    }
                };
                spawn_connection(&mut tasks, &semaphore, &shared, stream);
            }
        }
    }
    shared.listener_alive.store(false, Ordering::SeqCst);
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    drop(listener);
}

fn log_joined_connection(shared: &ProxyShared, joined: Result<(), tokio::task::JoinError>) {
    if joined.is_err() {
        warn!(work_id = %shared.identity.work_id, "egress proxy connection task failed");
    }
}

async fn handle_accept_error(
    shared: &ProxyShared,
    shutdown: &mut watch::Receiver<bool>,
    accept_backoff: &mut std::time::Duration,
    error: std::io::Error,
) -> bool {
    if accept_error_is_fatal(&error) {
        warn!(
            work_id = %shared.identity.work_id,
            error = %error,
            "egress proxy listener descriptor is unusable; stopping listener"
        );
        return false;
    }
    warn!(
        work_id = %shared.identity.work_id,
        error = %error,
        retry_ms = accept_backoff.as_millis(),
        "egress proxy listener accept failed; retrying"
    );
    tokio::select! {
        () = wait_shutdown(shutdown) => return false,
        () = tokio::time::sleep(*accept_backoff) => {}
    }
    *accept_backoff = (*accept_backoff * 2).min(ACCEPT_BACKOFF_MAX);
    true
}

fn spawn_connection(
    tasks: &mut tokio::task::JoinSet<()>,
    semaphore: &Arc<tokio::sync::Semaphore>,
    shared: &Arc<ProxyShared>,
    stream: tokio::net::TcpStream,
) {
    let Ok(permit) = Arc::clone(semaphore).try_acquire_owned() else {
        warn!(work_id = %shared.identity.work_id, denial_reason = "connection_limit", "egress request denied");
        return;
    };
    let shared = Arc::clone(shared);
    let timeout = shared.config.request_timeout;
    tasks.spawn(async move {
        let _permit = permit;
        if tokio::time::timeout(timeout, connection::handle_connection(shared, stream))
            .await
            .is_err()
        {
            info!(
                denial_reason = "request_timeout",
                "egress request timed out"
            );
        }
    });
}

async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
