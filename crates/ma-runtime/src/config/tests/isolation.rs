// SPDX-License-Identifier: Apache-2.0
//! Deployment isolation profile configuration parsing, reports, and doctor output.

use std::path::PathBuf;

use ma_domain::authorization::IsolationProfile;

use super::super::file::ConfigFile;
use super::super::load::build_loaded_config;
use super::super::*;
use super::env_consts::*;
use super::lookup;
use crate::doctor::{CheckStatus, diagnose_loaded};

fn config_file(contents: &str) -> ConfigFile {
    ConfigFile::parse(PathBuf::from("runtide.toml"), contents).expect("config file")
}

#[test]
fn isolation_profile_defaults_to_workspace_shared_and_accepts_every_value() {
    let default = Config::from_source(lookup(&[(ENV_DATABASE_URL, "postgres://db/runtide")]))
        .expect("default config");
    assert_eq!(
        default.http.isolation_profile,
        IsolationProfile::WorkspaceShared
    );

    for (raw, expected) in [
        ("workspace_shared", IsolationProfile::WorkspaceShared),
        ("owner_scoped", IsolationProfile::OwnerScoped),
        ("owner_scoped_strict", IsolationProfile::OwnerScopedStrict),
    ] {
        let config = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_ISOLATION_PROFILE, raw),
        ]))
        .expect("isolation profile config");
        assert_eq!(config.http.isolation_profile, expected, "{raw}");
    }
}

#[test]
fn invalid_isolation_profile_fails_config_loading() {
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_ISOLATION_PROFILE, "owner_only"),
    ]))
    .expect_err("invalid isolation profile must fail");
    match error {
        ConfigError::Invalid { name, reason } => {
            assert_eq!(name, "MA_ISOLATION_PROFILE");
            assert!(
                reason.contains("workspace_shared")
                    && reason.contains("owner_scoped")
                    && reason.contains("owner_scoped_strict"),
                "{reason}"
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
    let file =
        config_file("database_url = \"postgres://db/runtide\"\nisolation_profile = \"unknown\"\n");
    let error = build_loaded_config(Some(file), ValueSource::File, |_| None)
        .expect_err("invalid file isolation profile must fail");
    assert!(
        error.to_string().contains("isolation_profile") || error.to_string().contains("unknown"),
        "{error}"
    );
}

#[test]
fn config_check_reports_effective_isolation_profile_and_source() {
    let file = config_file(
        "database_url = \"postgres://db/runtide\"\ndeployment_profile = \"development\"\nisolation_profile = \"owner_scoped\"\n",
    );
    let loaded =
        build_loaded_config(Some(file), ValueSource::File, |_| None).expect("loaded config");
    assert_eq!(
        loaded.config.http.isolation_profile,
        IsolationProfile::OwnerScoped
    );
    assert_eq!(loaded.source("isolation_profile"), ValueSource::File);
    let report = render_config_report(&loaded, None, false);
    assert!(
        report.contains("isolation_profile = owner_scoped  (source: file)"),
        "{report}"
    );

    let override_env = lookup(&[(ENV_ISOLATION_PROFILE, "owner_scoped_strict")]);
    let file = config_file(
        "database_url = \"postgres://db/runtide\"\ndeployment_profile = \"development\"\nisolation_profile = \"owner_scoped\"\n",
    );
    let loaded =
        build_loaded_config(Some(file), ValueSource::File, override_env).expect("env override");
    assert_eq!(
        loaded.config.http.isolation_profile,
        IsolationProfile::OwnerScopedStrict
    );
    assert_eq!(loaded.source("isolation_profile"), ValueSource::Env);
    let report = render_config_report(&loaded, None, false);
    assert!(
        report.contains("isolation_profile = owner_scoped_strict  (source: env)"),
        "{report}"
    );
}

#[tokio::test]
async fn doctor_reports_the_effective_isolation_profile() {
    let loaded = build_loaded_config(
        Some(config_file(
            "database_url = \"not-a-database-url-doctor-isolation\"\n\
             deployment_profile = \"development\"\n\
             kms_provider = \"local\"\n\
             kms_master_key = \"doctor-isolation-kms-secret\"\n\
             isolation_profile = \"owner_scoped\"\n",
        )),
        ValueSource::File,
        |_| None,
    )
    .expect("loaded config");
    let report = diagnose_loaded(Ok(loaded)).await;
    let config = report
        .checks
        .iter()
        .find(|check| check.name == "config")
        .expect("config check");
    assert_eq!(config.status, CheckStatus::Pass, "{}", config.message);
    assert!(
        config.message.contains("isolation profile: owner_scoped"),
        "{}",
        config.message
    );
    assert!(!config.message.contains("doctor-isolation-kms-secret"));
}
