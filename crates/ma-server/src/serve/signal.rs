// SPDX-License-Identifier: Apache-2.0

//! Process shutdown signals for graceful server drain.

/// Resolves on SIGINT (ctrl-c) or, on Unix, SIGTERM.
pub(super) async fn shutdown_signal() {
    let ctrl_c = async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {}
            Err(error) => {
                tracing::warn!(%error, "failed to register ctrl-c shutdown handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                if signal.recv().await.is_none() {
                    tracing::warn!("SIGTERM stream closed unexpectedly");
                    std::future::pending::<()>().await;
                }
            }
            Err(error) => {
                tracing::warn!(%error, "failed to register SIGTERM shutdown handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
