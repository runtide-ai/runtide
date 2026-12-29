// SPDX-License-Identifier: Apache-2.0

//! Registry assembly from typed server configuration.

use std::sync::Arc;
use std::time::Duration;

use ma_harness::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpTransportConfig, HttpAcpConfig, StdioAcpConfig,
};
use ma_harness::registry::HarnessRegistry;

use crate::config::{AcpHarnessTransportConfig, Config};

/// Builds the server harness registry from the pinned native driver plus configured ACP drivers.
pub fn load(config: &Config) -> Result<Arc<HarnessRegistry>, String> {
    let mut registry = HarnessRegistry::new();
    let production = config.http.is_production();
    for harness in &config.harness.acp_harnesses {
        let transport = match &harness.transport {
            AcpHarnessTransportConfig::Stdio {
                command,
                args,
                env,
                cwd,
                permission_mode,
                max_processes,
                max_sessions_per_process,
                idle_ttl_seconds,
                ephemeral,
                shared_trusted_execution_domain,
            } => AcpTransportConfig::Stdio(StdioAcpConfig {
                command: command.clone(),
                args: args.clone(),
                env: env.clone(),
                cwd: cwd.clone(),
                permission_mode: *permission_mode,
                max_processes: *max_processes,
                max_sessions_per_process: *max_sessions_per_process,
                idle_ttl_seconds: *idle_ttl_seconds,
                ephemeral: *ephemeral,
                shared_trusted_execution_domain: *shared_trusted_execution_domain,
            }),
            AcpHarnessTransportConfig::Http {
                url,
                bearer_token,
                cwd,
                permission_mode,
            } => AcpTransportConfig::Http(HttpAcpConfig {
                url: url.clone(),
                bearer_token: bearer_token.clone(),
                production,
                allowed_hosts: Vec::new(),
                cwd: cwd.clone(),
                permission_mode: *permission_mode,
            }),
        };
        let bridge = AcpBridgeConfig::new(
            harness.id.clone(),
            harness.version,
            harness.description.clone(),
            transport,
            harness.capabilities.clone(),
        )
        .with_turn_timeout(Duration::from_secs(harness.turn_timeout_seconds));
        let driver = AcpBridgeDriver::new(bridge).map_err(|error| error.to_string())?;
        registry
            .register(Arc::new(driver))
            .map_err(|error| error.to_string())?;
    }
    Ok(Arc::new(registry))
}

/// Drains the harness dispatcher and shuts down all registered harness drivers (such as
/// persistent ACP pools) within bounded grace periods.
pub async fn shutdown_harness(
    dispatcher: &mut tokio::task::JoinHandle<()>,
    registry: &HarnessRegistry,
) {
    if tokio::time::timeout(Duration::from_secs(10), &mut *dispatcher)
        .await
        .is_err()
    {
        tracing::warn!("harness dispatcher shutdown timed out after 10s; aborting in-flight runs");
        dispatcher.abort();
        let _ = dispatcher.await;
    }
    shutdown_registry(registry).await;
}

/// Shuts down all registered harness drivers (such as persistent ACP pools) within a
/// bounded grace period.
pub async fn shutdown_registry(registry: &HarnessRegistry) {
    if tokio::time::timeout(Duration::from_secs(5), registry.shutdown_all())
        .await
        .is_err()
    {
        tracing::warn!("harness registry shutdown timed out after 5s");
    }
}
