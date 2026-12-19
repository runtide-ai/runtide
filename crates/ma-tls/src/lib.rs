// SPDX-License-Identifier: Apache-2.0

//! Shared rustls crypto-provider initialization.
//!
//! Runtide builds rustls with the `ring` provider but without enabling the
//! crate's process-wide default feature. Every library/binary entry point that
//! constructs a `reqwest` or `rustls` client calls this once so provider
//! installation is consistent across crates and tests.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

#[allow(deprecated)]
/// Installs rustls' ring crypto provider as the process-wide default.
///
/// Safe to call repeatedly and from concurrent callers; only the first call
/// performs initialization.
pub fn ensure_crypto_provider() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[cfg(test)]
mod tests;
