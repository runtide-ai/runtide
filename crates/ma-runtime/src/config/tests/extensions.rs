// SPDX-License-Identifier: Apache-2.0

//! Extension feature-switch configuration tests.

use super::*;

#[test]
fn tunnels_are_disabled_by_default_and_opt_in_via_env() {
    let default = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("default config");
    assert!(!default.extensions.tunnels_enabled);

    let enabled = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        ("MA_TUNNELS_ENABLED", "true"),
    ]))
    .expect("enabled config");
    assert!(enabled.extensions.tunnels_enabled);

    let invalid = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        ("MA_TUNNELS_ENABLED", "maybe"),
    ]))
    .expect_err("invalid boolean must fail");
    assert!(
        matches!(invalid, ConfigError::Invalid { name, .. } if name == "MA_TUNNELS_ENABLED"),
        "{invalid:?}"
    );
}
