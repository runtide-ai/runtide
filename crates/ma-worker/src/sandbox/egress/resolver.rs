// SPDX-License-Identifier: Apache-2.0

//! Proxy-side DNS resolution seam. The proxy resolves allowlisted hostnames itself and connects
//! only to the checked addresses returned here.

use std::net::IpAddr;
use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;

/// DNS resolution failure categories. Details are never returned to the sandbox.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EgressResolveError {
    /// Resolution did not complete within the configured timeout.
    #[error("egress DNS resolution timed out")]
    TimedOut,
    /// The resolver returned an error for the hostname.
    #[error("egress DNS resolution failed")]
    Failed,
}

/// Resolves destination hostnames to numeric addresses for the egress proxy.
#[async_trait]
pub trait EgressResolver: Send + Sync + std::fmt::Debug {
    /// Resolves `host` on `port`, bounded by `timeout`.
    async fn resolve(
        &self,
        host: &str,
        port: u16,
        timeout: Duration,
    ) -> Result<Vec<IpAddr>, EgressResolveError>;
}

/// Production resolver using the host system resolver through tokio.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemEgressResolver;

#[async_trait]
impl EgressResolver for SystemEgressResolver {
    async fn resolve(
        &self,
        host: &str,
        port: u16,
        timeout: Duration,
    ) -> Result<Vec<IpAddr>, EgressResolveError> {
        let resolved = tokio::time::timeout(timeout, tokio::net::lookup_host((host, port)))
            .await
            .map_err(|_| EgressResolveError::TimedOut)?
            .map_err(|_| EgressResolveError::Failed)?;
        let mut addresses: Vec<IpAddr> = Vec::new();
        for address in resolved {
            let ip = address.ip();
            if !addresses.contains(&ip) {
                addresses.push(ip);
            }
        }
        Ok(addresses)
    }
}
