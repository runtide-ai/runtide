// SPDX-License-Identifier: Apache-2.0

//! Long-running server assembly, supervised background workers, and shutdown handling.

pub(crate) mod isolation;
mod signal;
pub(crate) mod tasks;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use ma_provider::ProviderRouter;
use ma_server::config::Config;
use ma_server::harness::registry_loader;
use ma_server::observability::{ObservabilitySettings, init as init_observability};
use ma_server::wiring::{
    StoreRole, build_app_state, build_harness_runtime, build_oidc_verifier, build_store_config,
};
use ma_server::{build_router_with_shutdown_and_oidc, observability};
use ma_store::Store;
use tokio::net::TcpListener;

use tasks::{BackgroundTasks, spawn_harness_support_workers, spawn_maintenance_workers};

pub(crate) async fn serve(
    config_path: Option<String>,
    allow_isolation_profile_relaxation: bool,
) -> anyhow::Result<()> {
    let config = load_and_init_observability(config_path.as_deref()).await?;
    let (store, background_store) = connect_stores(&config).await?;
    isolation::reconcile_startup(&store, &config, allow_isolation_profile_relaxation).await?;

    let registry = registry_loader::load(&config).map_err(anyhow::Error::msg)?;
    let resolver = Arc::new(ProviderRouter::new(config.provider_config()));
    let state = build_app_state(&config, store.clone(), Arc::clone(&registry))?;
    let oidc = build_oidc_verifier(&config)?;
    let runtime = build_harness_runtime(&config, &background_store, resolver.clone(), &state)?;

    let listener = TcpListener::bind(config.http.bind_addr)
        .await
        .with_context(|| format!("bind HTTP listener on {}", config.http.bind_addr))?;
    tracing::info!(addr = %config.http.bind_addr, "ma-server listening");
    log_concurrency_settings(&config);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut background_tasks = BackgroundTasks::new(shutdown_rx.clone());
    if let Some(interrupt_listener) = runtime
        .interrupt_notification_listener(shutdown_rx.clone())
        .await
    {
        background_tasks.spawn("interrupt_notifications", interrupt_listener);
    }
    background_tasks.spawn(
        "isolation_heartbeat",
        isolation::run_heartbeat(
            background_store.clone(),
            state.isolation_guard.clone(),
            shutdown_rx.clone(),
        ),
    );
    let retention_interval = Duration::from_secs(config.database.retention_interval_seconds.max(1));
    spawn_maintenance_workers(
        &mut background_tasks,
        &background_store,
        Arc::clone(&state.kms),
        retention_interval,
        &shutdown_rx,
    );
    background_tasks.spawn(
        "dream_executor",
        ma_server::dream_executor::run_worker(
            background_store.clone(),
            resolver,
            ma_server::dream_executor::DreamExecutorSettings::from_config(&config),
            state.isolation_guard.clone(),
            shutdown_rx.clone(),
        ),
    );

    let (workspace_tx, workspace_rx) = tokio::sync::mpsc::channel::<Option<String>>(256);
    let notifications_active = spawn_harness_support_workers(
        &mut background_tasks,
        &runtime,
        &background_store,
        &workspace_tx,
        &shutdown_rx,
    )
    .await;
    let mut dispatcher = ma_server::harness::dispatcher::spawn_dispatcher(
        runtime,
        usize::try_from(config.harness.concurrency).unwrap_or(usize::MAX),
        notifications_active,
        workspace_rx,
        shutdown_rx.clone(),
    );

    let router = build_router_with_shutdown_and_oidc(state, shutdown_rx.clone(), oidc);
    let server = spawn_http_server(listener, router, shutdown_rx);
    let result = await_server_or_signal(server, &shutdown_tx, &mut background_tasks).await;

    let _ = shutdown_tx.send(true);
    registry_loader::shutdown_harness(&mut dispatcher, &registry).await;
    background_tasks.shutdown_all().await;
    observability::shutdown(Duration::from_secs(5)).await;
    result
}

async fn load_and_init_observability(config_path: Option<&str>) -> anyhow::Result<Config> {
    let config = Config::load(config_path).await?;
    config
        .validate_runtime()
        .context("invalid configuration for deployment profile")?;
    init_observability(&ObservabilitySettings {
        metrics_token: config.observability.metrics_token.clone(),
        otel_endpoint: config.observability.otel_exporter_otlp_endpoint.clone(),
        service_name: config.observability.otel_service_name.clone(),
        sample_rate: config.observability.otel_sample_rate,
    })
    .map_err(|message| anyhow::anyhow!("{message}"))
    .context("configure observability")?;
    Ok(config)
}

async fn connect_stores(config: &Config) -> anyhow::Result<(Store, Store)> {
    let store = Store::connect_with_config(build_store_config(config, StoreRole::App))
        .await
        .context("connect to Postgres")?;
    if config.database.auto_migrate {
        store.migrate().await.context("run database migrations")?;
    }
    let background_store =
        Store::connect_with_config(build_store_config(config, StoreRole::Background))
            .await
            .context("connect background Postgres role")?;
    Ok((store, background_store))
}

fn spawn_http_server(
    listener: TcpListener,
    router: axum::Router,
    mut server_shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<std::io::Result<()>> {
    tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            while server_shutdown.changed().await.is_ok() {
                if *server_shutdown.borrow() {
                    return;
                }
            }
        })
        .await
    })
}

async fn await_server_or_signal(
    mut server: tokio::task::JoinHandle<std::io::Result<()>>,
    shutdown_tx: &tokio::sync::watch::Sender<bool>,
    background_tasks: &mut BackgroundTasks,
) -> anyhow::Result<()> {
    tokio::select! {
        result = &mut server => join_server(result),
        () = signal::shutdown_signal() => {
            let _ = shutdown_tx.send(true);
            finish_server_shutdown(server).await
        }
        exit = background_tasks.next_exit() => {
            let _ = shutdown_tx.send(true);
            let background_error = exit.into_error();
            match finish_server_shutdown(server).await {
                Ok(()) => Err(background_error),
                Err(error) => Err(background_error.context(format!(
                    "HTTP shutdown also failed after background task exit: {error}"
                ))),
            }
        }
    }
}

async fn finish_server_shutdown(
    mut server: tokio::task::JoinHandle<std::io::Result<()>>,
) -> anyhow::Result<()> {
    match tokio::time::timeout(Duration::from_secs(10), &mut server).await {
        Ok(result) => join_server(result),
        Err(_) => {
            tracing::warn!("graceful shutdown timed out after 10s; aborting open connections");
            server.abort();
            let _ = server.await;
            Ok(())
        }
    }
}

fn log_concurrency_settings(config: &Config) {
    tracing::info!(
        harness_concurrency = config.harness.concurrency,
        max_connections = config.database.max_connections,
        background_pool_max_connections = config.database.max_connections,
        lease_ttl_seconds = config.harness.lease_ttl_seconds,
        "harness concurrency configuration"
    );
    if config.harness.concurrency > config.database.max_connections {
        tracing::warn!(
            harness_concurrency = config.harness.concurrency,
            max_connections = config.database.max_connections,
            "harness concurrency exceeds the background Postgres pool size; raise MA_DATABASE_MAX_CONNECTIONS (both pools use it) and check ulimit -n"
        );
    }
}

fn join_server(
    result: Result<Result<(), std::io::Error>, tokio::task::JoinError>,
) -> anyhow::Result<()> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(anyhow::Error::new(error).context("serve HTTP")),
        Err(error) => Err(anyhow::anyhow!("server task failed: {error}")),
    }
}
