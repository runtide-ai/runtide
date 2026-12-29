// SPDX-License-Identifier: Apache-2.0

//! Startup assembly for the long-running HTTP server and its background workers.

use std::sync::Arc;
use std::time::Duration;

use ma_harness::registry::HarnessRegistry;
use ma_provider::ProviderRouter;
use ma_store::Store;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::build_router_with_shutdown_and_oidc;
use crate::config::Config;
use crate::harness::HarnessRuntime;
use crate::harness::dispatcher::spawn_dispatcher;
use crate::harness::registry_loader;
use crate::middleware::OidcVerifier;
use crate::state::AppState;
use crate::wiring::{build_app_state, build_harness_runtime, build_oidc_verifier};

use super::error::ServeRuntimeError;
use super::http_listener::{HttpTransportSettings, spawn_http_server};
use super::isolation;
use super::supervisor::RunningServer;
use super::tasks::BackgroundTasks;
use super::workers::{
    spawn_harness_support_workers, spawn_maintenance_workers, spawn_worker_launch_presence_sweep,
};

/// Prepared server components awaiting listener bind and background task start.
///
/// `prepare` performs isolation marker reconciliation, harness registry loading,
/// provider routing, application state, OIDC verifier, and harness runtime
/// assembly in the server's startup order. The caller binds the HTTP listener
/// next and hands it to [`Self::start`].
#[derive(Debug)]
pub struct ServerAssembly {
    config: Config,
    background_store: Store,
    registry: Arc<HarnessRegistry>,
    resolver: Arc<ProviderRouter>,
    state: AppState,
    oidc: Option<Arc<OidcVerifier>>,
    runtime: HarnessRuntime,
}

impl ServerAssembly {
    /// Reconciles the isolation marker and assembles all runtime dependencies
    /// before the HTTP listener is bound.
    pub async fn prepare(
        config: Config,
        store: Store,
        background_store: Store,
        allow_isolation_profile_relaxation: bool,
    ) -> Result<Self, ServeRuntimeError> {
        isolation::reconcile_startup(&store, &config, allow_isolation_profile_relaxation).await?;
        let registry = registry_loader::load(&config).map_err(ServeRuntimeError::Registry)?;
        let resolver = Arc::new(ProviderRouter::new(config.provider_config()));
        let state = build_app_state(&config, store, Arc::clone(&registry))?;
        let oidc = build_oidc_verifier(&config)?;
        let runtime = build_harness_runtime(&config, &background_store, resolver.clone(), &state)?;
        Ok(Self {
            config,
            background_store,
            registry,
            resolver,
            state,
            oidc,
            runtime,
        })
    }

    /// Spawns all background workers and the harness dispatcher, builds the
    /// router, starts the HTTP server task, and returns its supervisor.
    pub async fn start(self, listener: TcpListener) -> RunningServer {
        let Self {
            config,
            background_store,
            registry,
            resolver,
            state,
            oidc,
            runtime,
        } = self;
        tracing::info!(addr = %config.http.bind_addr, "ma-server listening");
        log_concurrency_settings(&config);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        state
            .store
            .start_notification_listener(shutdown_rx.clone())
            .await;
        background_store
            .start_notification_listener(shutdown_rx.clone())
            .await;
        state.session_fanout.install_shutdown(shutdown_rx.clone());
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
        let retention_interval =
            Duration::from_secs(config.database.retention_interval_seconds.max(1));
        spawn_maintenance_workers(
            &mut background_tasks,
            &background_store,
            Arc::clone(&state.kms),
            retention_interval,
            &shutdown_rx,
        );
        spawn_worker_launch_presence_sweep(
            &mut background_tasks,
            &background_store,
            &config.worker_launch,
        );
        background_tasks.spawn(
            "dream_executor",
            crate::dream_executor::run_worker(
                background_store.clone(),
                resolver,
                crate::dream_executor::DreamExecutorSettings::from_config(&config),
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
        let dispatcher = spawn_dispatcher(
            runtime,
            usize::try_from(config.harness.concurrency).unwrap_or(usize::MAX),
            usize::try_from(config.harness.claim_batch_size).unwrap_or(32),
            notifications_active,
            workspace_rx,
            shutdown_rx.clone(),
        );

        let router = build_router_with_shutdown_and_oidc(state, shutdown_rx.clone(), oidc);
        let transport = HttpTransportSettings {
            max_connections: usize::try_from(config.http.max_connections).unwrap_or(usize::MAX),
            header_read_timeout: Duration::from_secs(config.http.header_read_timeout_seconds),
        };
        let server = spawn_http_server(listener, router, shutdown_rx, transport);
        RunningServer::new(server, background_tasks, shutdown_tx, dispatcher, registry)
    }
}

fn log_concurrency_settings(config: &Config) {
    let background_max_connections = config.database.effective_background_max_connections();
    tracing::info!(
        harness_concurrency = config.harness.concurrency,
        harness_claim_batch_size = config.harness.claim_batch_size,
        max_connections = config.database.max_connections,
        background_pool_max_connections = background_max_connections,
        lease_ttl_seconds = config.harness.lease_ttl_seconds,
        "harness concurrency configuration"
    );
    tracing::info!(
        max_connections = config.http.max_connections,
        header_read_timeout_seconds = config.http.header_read_timeout_seconds,
        request_body_timeout_seconds = config.http.request_body_timeout_seconds,
        "http transport configuration"
    );
    if config.harness.concurrency > background_max_connections {
        tracing::warn!(
            harness_concurrency = config.harness.concurrency,
            background_pool_max_connections = background_max_connections,
            "harness concurrency exceeds the background Postgres pool size; raise MA_DATABASE_BACKGROUND_MAX_CONNECTIONS (or MA_DATABASE_MAX_CONNECTIONS) and check ulimit -n"
        );
    }
}
