// SPDX-License-Identifier: Apache-2.0

//! CLI entrypoint for the reference environment worker.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use std::time::Duration;

use anyhow::Context;
use ma_worker::Worker;
use ma_worker::config::{LogFormat, log_format_from_env};
use tokio::sync::watch;

#[path = "main/logging.rs"]
mod logging;
use logging::init_tracing;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if let Some(result) = ma_worker::run_egress_proxy_child_if_requested().await {
        result.map_err(anyhow::Error::msg)?;
        return Ok(());
    }
    let log_format = log_format_from_env().context("invalid logging configuration")?;
    init_tracing(log_format).map_err(|message| anyhow::anyhow!("{message}"))?;
    let Some(config) = ma_worker::cli::parse_process_args()? else {
        return Ok(());
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker = Worker::new(config.clone()).context("invalid worker configuration")?;
    let metrics = worker.metrics();
    let _probe =
        ma_worker::probe::start_probe_with_metrics(&config, shutdown_rx.clone(), metrics).await?;
    let mut worker_task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    tokio::select! {
        result = &mut worker_task => {
            result.context("worker task join failed")?.map_err(|error| anyhow::anyhow!(error))?;
        }
        result = shutdown_signal() => {
            result.context("listen for shutdown signal")?;
            let _ = shutdown_tx.send(true);
            match tokio::time::timeout(Duration::from_secs(10), &mut worker_task).await {
                Ok(result) => {
                    result.context("worker task join failed")?.map_err(|error| anyhow::anyhow!(error))?;
                }
                Err(_) => {
                    tracing::warn!(
                        "worker shutdown exceeded grace period; waiting for sandbox cleanup to finish"
                    );
                    worker_task
                        .await
                        .context("worker task join failed")?
                        .map_err(|error| anyhow::anyhow!(error))?;
                }
            }
        }
    }
    Ok(())
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

#[cfg(test)]
#[path = "main/tests.rs"]
mod tests;
