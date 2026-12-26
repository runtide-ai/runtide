// SPDX-License-Identifier: Apache-2.0

//! CLI entrypoint for `ma-worker-launcher`.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use ma_worker_launcher::client::LauncherClient;
use ma_worker_launcher::config::{self, LauncherConfig};
use ma_worker_launcher::credential::load_credential_file;
use ma_worker_launcher::metrics::LauncherMetrics;
use ma_worker_launcher::probe::{ProbeState, start_probe};
use ma_worker_launcher::provider::build_providers;
use ma_worker_launcher::reconcile::ReconcileEngine;
use ma_worker_launcher::work_root::remove_all_credentials;
use time::OffsetDateTime;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

/// Command-line definition for `ma-worker-launcher`.
#[derive(Debug, Parser)]
#[command(
    name = "ma-worker-launcher",
    about = "ma-worker-launcher — auto-launch reconciler for Runtide environment workers"
)]
struct Cli {
    /// Configuration file path (overrides MA_LAUNCHER_CONFIG_FILE and the default file).
    #[arg(long, value_name = "path")]
    config: Option<PathBuf>,
}

fn parse_cli() -> anyhow::Result<Option<Cli>> {
    match Cli::try_parse_from(std::env::args_os()) {
        Ok(cli) => Ok(Some(cli)),
        Err(error) if !error.use_stderr() => {
            error
                .print()
                .map_err(|print_error| anyhow::anyhow!("print help: {print_error}"))?;
            Ok(None)
        }
        Err(error) => Err(anyhow::Error::new(error)),
    }
}

fn init_tracing() -> anyhow::Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_target(false)
        .compact()
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize tracing: {error}"))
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(cli) = parse_cli()? else {
        return Ok(());
    };
    init_tracing()?;
    let config = load_launcher_config(cli.config.as_deref()).await?;
    let credential = load_credential_file(&config.credential_file)
        .await
        .context("load launcher credential")?;
    let client = LauncherClient::new(&config.api_url, credential)
        .context("create internal launcher API client")?;
    let providers = build_providers(&config);
    let metrics = Arc::new(LauncherMetrics::new());
    let scheduling = Arc::new(AtomicBool::new(true));
    let probe = start_probe(
        config.probe_addr,
        ProbeState::new(Arc::clone(&metrics), Arc::clone(&scheduling)),
    )
    .await
    .context("start launcher probe listener")?;
    let grace_seconds = config.shutdown_grace_seconds;
    let work_root = config.work_root.clone();
    let mut engine = ReconcileEngine::new(config, Arc::new(client), providers, metrics);
    let startup = engine
        .startup(OffsetDateTime::now_utc())
        .await
        .context("initialize launcher work root")?;
    tracing::info!(
        adopted = startup.adopted,
        stopped = startup.stopped,
        removed_unknown = startup.removed_unknown,
        "ma-worker-launcher started"
    );
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        if let Err(error) = shutdown_signal().await {
            tracing::warn!(%error, "launcher shutdown signal failed");
        }
        let _ = shutdown_tx.send(true);
    });
    while !*shutdown_rx.borrow() {
        let wait = engine.reconcile_once(OffsetDateTime::now_utc()).await;
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }
    scheduling.store(false, Ordering::Relaxed);
    signal_task.abort();
    let grace = Duration::from_secs(grace_seconds.max(1));
    match tokio::time::timeout(grace, engine.shutdown()).await {
        Ok(summary) => {
            tracing::info!(
                released = summary.released,
                stopped = summary.stopped,
                credentials_removed = summary.credentials_removed,
                "ma-worker-launcher shutdown complete"
            );
        }
        Err(_) => {
            tracing::warn!(
                "launcher shutdown exceeded grace window; removing remaining credential files"
            );
            let removed = remove_all_credentials(&work_root).await;
            tracing::warn!(removed, "removed remaining launch credential files");
        }
    }
    drop(probe);
    Ok(())
}

async fn load_launcher_config(cli_config: Option<&Path>) -> anyhow::Result<LauncherConfig> {
    config::load_config(
        cli_config,
        &config::env_lookup,
        Path::new(config::DEFAULT_CONFIG_FILE),
    )
    .await
    .context("load launcher configuration")
}

#[cfg(test)]
#[path = "main/tests/mod.rs"]
mod tests;
