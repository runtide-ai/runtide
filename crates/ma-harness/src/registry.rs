// SPDX-License-Identifier: Apache-2.0

//! Internal harness registry pinned by `harness_id` and `harness_version`.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::HarnessError;
pub use crate::driver::{HarnessDescriptor, HarnessDriver, HarnessLane};
pub use crate::native::NativeHarnessDriver;

/// Default harness implementation id.
pub const NATIVE_HARNESS_ID: &str = "native";
/// Default harness protocol version.
pub const NATIVE_HARNESS_VERSION: i32 = 1;

/// Registry of executable harness implementations available to the scheduler and Admin API.
pub struct HarnessRegistry {
    drivers: BTreeMap<(String, i32), Arc<dyn HarnessDriver>>,
}

impl std::fmt::Debug for HarnessRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessRegistry")
            .field("drivers", &self.drivers.keys().cloned().collect::<Vec<_>>())
            .finish()
    }
}

impl Default for HarnessRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl HarnessRegistry {
    /// Creates a registry containing the pinned `native@1` driver.
    #[must_use]
    pub fn new() -> Self {
        let mut drivers: BTreeMap<(String, i32), Arc<dyn HarnessDriver>> = BTreeMap::new();
        drivers.insert(
            (NATIVE_HARNESS_ID.to_owned(), NATIVE_HARNESS_VERSION),
            Arc::new(NativeHarnessDriver::default()),
        );
        Self { drivers }
    }

    /// Validates and registers a new executable driver.
    ///
    /// Rejects drivers whose [`HarnessDriver::descriptor`] disagrees with [`HarnessDriver::id`]
    /// or [`HarnessDriver::version`], whose identifier/version are malformed, or whose lane /
    /// capabilities do not satisfy the Lane A `server_loop` execution contract. Also rejects a
    /// `(id, version)` pair that is already registered, including the built-in `native@1`.
    pub fn register(&mut self, driver: Arc<dyn HarnessDriver>) -> Result<(), HarnessError> {
        let id = driver.id();
        let trimmed = id.trim();
        if trimmed.is_empty() || trimmed != id || id.len() > 64 {
            return Err(HarnessError::InvalidData(
                "harness driver id must be 1-64 characters without surrounding whitespace"
                    .to_owned(),
            ));
        }
        let version = driver.version();
        if version <= 0 {
            return Err(HarnessError::InvalidData(
                "harness driver version must be positive".to_owned(),
            ));
        }
        let descriptor = driver.descriptor();
        if descriptor.id != id || descriptor.version != version {
            return Err(HarnessError::InvalidData(format!(
                "harness descriptor {}@{} does not match driver identity {id}@{version}",
                descriptor.id, descriptor.version
            )));
        }
        if descriptor.lane != HarnessLane::ServerLoop || !descriptor.capabilities.server_loop {
            return Err(HarnessError::InvalidData(format!(
                "harness {id}@{version} must declare lane=server_loop and capabilities.server_loop=true"
            )));
        }
        let key = (id.to_owned(), version);
        if self.drivers.contains_key(&key) {
            return Err(HarnessError::InvalidData(format!(
                "harness {id}@{version} is already registered"
            )));
        }
        self.drivers.insert(key, driver);
        Ok(())
    }

    /// Resolves a pinned implementation; unknown pairs fail loudly.
    pub fn resolve(&self, id: &str, version: i32) -> Result<Arc<dyn HarnessDriver>, HarnessError> {
        self.drivers
            .get(&(id.to_owned(), version))
            .cloned()
            .ok_or_else(|| HarnessError::InvalidData(format!("unsupported harness {id}@{version}")))
    }

    /// Returns descriptors for all registered harness drivers in deterministic order.
    #[must_use]
    pub fn list_descriptors(&self) -> Vec<HarnessDescriptor> {
        self.drivers
            .values()
            .map(|driver| driver.descriptor())
            .collect()
    }

    /// Returns whether a pair is registered.
    #[must_use]
    pub fn contains(&self, id: &str, version: i32) -> bool {
        self.drivers.contains_key(&(id.to_owned(), version))
    }

    /// Gracefully shuts down all registered harness drivers on server exit.
    pub async fn shutdown_all(&self) {
        for driver in self.drivers.values() {
            driver.shutdown().await;
        }
    }
}

#[cfg(test)]
#[path = "driver/tests.rs"]
mod tests;
