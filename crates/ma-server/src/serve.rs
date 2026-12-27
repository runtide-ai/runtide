// SPDX-License-Identifier: Apache-2.0

//! CLI glue for the long-running server: configuration, observability, stores,
//! listener bind, and signal-driven runtime supervision.

mod signal;

use anyhow::Context;
use ma_server::config::Config;
use ma_server::observability::{ObservabilitySettings, init as init_observability};
use ma_server::serve_runtime::ServerAssembly;
use ma_server::wiring::{StoreRole, build_store_config};
use ma_store::Store;
use tokio::net::TcpListener;

pub(crate) async fn serve(
    config_path: Option<String>,
    allow_isolation_profile_relaxation: bool,
) -> anyhow::Result<()> {
    let config = load_and_init_observability(config_path.as_deref()).await?;
    let (store, background_store) = connect_stores(&config).await?;
    let bind_addr = config.http.bind_addr;
    let assembly = ServerAssembly::prepare(
        config,
        store,
        background_store,
        allow_isolation_profile_relaxation,
    )
    .await?;
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("bind HTTP listener on {bind_addr}"))?;
    let server = assembly.start(listener).await;
    server.run_until(signal::shutdown_signal()).await?;
    Ok(())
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
