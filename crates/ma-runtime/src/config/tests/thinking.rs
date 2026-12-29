// SPDX-License-Identifier: Apache-2.0
//! Thinking-content extension configuration tests (ADR 0059).

use std::path::PathBuf;

use super::super::file::ConfigFile;
use super::super::load::build_loaded_config;
use super::super::*;
use super::env_consts::*;
use super::lookup;

#[test]
fn thinking_content_defaults_to_disabled_with_default_limit() {
    let config = Config::from_source(lookup(&[(ENV_DATABASE_URL, "postgres://db/runtide")]))
        .expect("config");
    assert!(!config.harness.thinking_content_enabled);
    assert_eq!(
        config.harness.thinking_content_max_bytes,
        DEFAULT_THINKING_CONTENT_MAX_BYTES
    );
    assert_eq!(
        config.thinking_content_policy(),
        ma_harness::ThinkingContentPolicy::default()
    );
    assert!(!config.thinking_content_policy().enabled);
}

#[test]
fn thinking_content_parses_enabled_and_bounded_limits() {
    for enabled in ["true", "1"] {
        let config = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_THINKING_CONTENT_ENABLED, enabled),
            (ENV_THINKING_CONTENT_MAX_BYTES, "1024"),
        ]))
        .expect("config");
        assert!(config.harness.thinking_content_enabled, "{enabled}");
        assert_eq!(config.harness.thinking_content_max_bytes, 1024);
        assert_eq!(
            config.thinking_content_policy(),
            ma_harness::ThinkingContentPolicy {
                enabled: true,
                max_bytes: 1024,
            }
        );
    }
    for disabled in ["false", "0"] {
        let config = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_THINKING_CONTENT_ENABLED, disabled),
        ]))
        .expect("config");
        assert!(!config.harness.thinking_content_enabled, "{disabled}");
    }
    let max = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_THINKING_CONTENT_ENABLED, "true"),
        (ENV_THINKING_CONTENT_MAX_BYTES, "1048576"),
    ]))
    .expect("max limit config");
    assert_eq!(max.harness.thinking_content_max_bytes, 1_048_576);
    let minimal = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_THINKING_CONTENT_MAX_BYTES, "1024"),
    ]))
    .expect("min limit config");
    assert_eq!(minimal.harness.thinking_content_max_bytes, 1024);
}

#[test]
fn thinking_content_rejects_invalid_switch_and_out_of_range_limit() {
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_THINKING_CONTENT_ENABLED, "yes"),
    ]))
    .expect_err("invalid bool");
    assert!(matches!(
        error,
        ConfigError::Invalid {
            name: ENV_THINKING_CONTENT_ENABLED,
            ..
        }
    ));
    for value in ["0", "1023", "1048577", "-1", "many"] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_THINKING_CONTENT_MAX_BYTES, value),
        ]))
        .expect_err("invalid limit");
        assert!(
            matches!(
                error,
                ConfigError::Invalid {
                    name: ENV_THINKING_CONTENT_MAX_BYTES,
                    ..
                }
            ),
            "{value}: {error:?}"
        );
    }
    let mut config = Config::from_source(lookup(&[(ENV_DATABASE_URL, "postgres://db/runtide")]))
        .expect("config");
    config.harness.thinking_content_max_bytes = 512;
    let error = config.validate_runtime().expect_err("startup range check");
    assert!(matches!(
        error,
        ConfigError::Invalid {
            name: ENV_THINKING_CONTENT_MAX_BYTES,
            ..
        }
    ));
}

#[test]
fn thinking_content_config_file_keys_and_report_load() {
    let config_file = ConfigFile::parse(
        PathBuf::from("/etc/runtide/runtide.toml"),
        "database_url = \"postgres://db/runtide\"\nthinking_content_enabled = true\nthinking_content_max_bytes = 2048\n",
    )
    .expect("config file");
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, |_| None).expect("loaded config");
    assert!(loaded.config.harness.thinking_content_enabled);
    assert_eq!(loaded.config.harness.thinking_content_max_bytes, 2048);
    assert_eq!(loaded.source("thinking_content_enabled"), ValueSource::File);
    assert_eq!(
        loaded.source("thinking_content_max_bytes"),
        ValueSource::File
    );
    let report = render_config_report(&loaded, None, false);
    assert!(
        report.contains("thinking_content_enabled = true"),
        "{report}"
    );
    assert!(
        report.contains("thinking_content_max_bytes = 2048"),
        "{report}"
    );
}
