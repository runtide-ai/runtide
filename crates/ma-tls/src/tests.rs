// SPDX-License-Identifier: Apache-2.0

//! Contract tests for process-wide rustls crypto-provider installation.

use rustls::crypto::CryptoProvider;
use rustls::{CipherSuite, NamedGroup, SupportedCipherSuite};

use crate::ensure_crypto_provider;

fn installed_suites() -> Vec<CipherSuite> {
    let installed = CryptoProvider::get_default().expect("process-wide default provider");
    installed
        .cipher_suites
        .iter()
        .map(SupportedCipherSuite::suite)
        .collect()
}

fn installed_kx_groups() -> Vec<NamedGroup> {
    let installed = CryptoProvider::get_default().expect("process-wide default provider");
    installed
        .kx_groups
        .iter()
        .map(|group| group.name())
        .collect()
}

/// ring's offered algorithm set, the fingerprint of the provider this crate
/// installs. `default_provider()` is the constructor the crate itself calls.
#[allow(deprecated)]
fn ring_algorithms() -> (Vec<CipherSuite>, Vec<NamedGroup>) {
    let ring = rustls::crypto::ring::default_provider();
    (
        ring.cipher_suites
            .iter()
            .map(SupportedCipherSuite::suite)
            .collect(),
        ring.kx_groups.iter().map(|group| group.name()).collect(),
    )
}

#[test]
fn ensure_crypto_provider_installs_the_ring_provider_as_process_default() {
    ensure_crypto_provider();
    let (suites, kx_groups) = ring_algorithms();
    assert_eq!(
        installed_suites(),
        suites,
        "the installed process default must be the rustls ring provider"
    );
    assert_eq!(
        installed_kx_groups(),
        kx_groups,
        "the installed process default must expose the ring key exchange groups"
    );
}

#[test]
fn ensure_crypto_provider_is_repeatable_across_concurrent_callers() {
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(ensure_crypto_provider);
        }
    });
    let suites = installed_suites();
    ensure_crypto_provider();
    assert_eq!(
        installed_suites(),
        suites,
        "repeat calls must not replace or clear the installed provider"
    );
    assert!(
        CryptoProvider::get_default().is_some_and(|provider| !provider.cipher_suites.is_empty()),
        "the installed provider must offer cipher suites",
    );
}
