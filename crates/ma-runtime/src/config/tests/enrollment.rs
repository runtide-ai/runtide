// SPDX-License-Identifier: Apache-2.0
//! Enrollment base URL configuration tests.

use std::path::PathBuf;

use super::super::file::ConfigFile;
use super::super::load::{ValueSource, build_loaded_config};
use super::super::*;
use super::env_consts::*;
use super::lookup;

const DB: (&str, &str) = (ENV_DATABASE_URL, "postgres://localhost/runtide");

fn file(contents: &str) -> ConfigFile {
    ConfigFile::parse(PathBuf::from("/etc/runtide/runtide.toml"), contents).expect("config file")
}

#[test]
fn enrollment_base_url_falls_back_to_server_base_url_sources() {
    let default = Config::from_source(lookup(&[DB])).expect("config");
    assert_eq!(default.http.enrollment_base_url, "http://127.0.0.1:8080");
    assert_eq!(default.http.enrollment_base_url_env, ENV_SERVER_BASE_URL);

    let dedicated = Config::from_source(lookup(&[
        DB,
        (ENV_SERVER_BASE_URL, "https://api.example.test/"),
    ]))
    .expect("config");
    assert_eq!(
        dedicated.http.enrollment_base_url,
        "https://api.example.test"
    );
    assert_eq!(dedicated.http.enrollment_base_url_env, ENV_SERVER_BASE_URL);

    let alias = Config::from_source(lookup(&[DB, (ENV_CLI_BASE_URL, "http://127.0.0.1:9090/")]))
        .expect("config");
    assert_eq!(alias.http.enrollment_base_url, "http://127.0.0.1:9090");
    assert_eq!(alias.http.enrollment_base_url_env, ENV_CLI_BASE_URL);
}

#[test]
fn enrollment_base_url_overrides_server_base_url() {
    let config = Config::from_source(lookup(&[
        DB,
        (ENV_SERVER_BASE_URL, "https://api.example.test/"),
        (ENV_ENROLLMENT_BASE_URL, "https://enroll.example.test/"),
    ]))
    .expect("config");
    assert_eq!(config.http.server_base_url, "https://api.example.test");
    assert_eq!(
        config.http.enrollment_base_url,
        "https://enroll.example.test"
    );
    assert_eq!(config.http.enrollment_base_url_env, ENV_ENROLLMENT_BASE_URL);
}

#[test]
fn invalid_enrollment_base_url_names_its_env() {
    for invalid in [
        "not a url",
        "ftp://enroll.example.test",
        "https://user:secret@enroll.example.test",
        "https://enroll.example.test?x=1",
        "https://enroll.example.test#fragment",
    ] {
        let error = Config::from_source(lookup(&[DB, (ENV_ENROLLMENT_BASE_URL, invalid)]))
            .expect_err("invalid enrollment base URL");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ENROLLMENT_BASE_URL),
            "{invalid}: {error:?}"
        );
    }
}

#[test]
fn production_requires_https_enrollment_base_url() {
    let mut base = vec![
        DB,
        (
            ENV_DATABASE_BACKGROUND_URL,
            "postgres://bg:secret@db/runtide",
        ),
        (ENV_SERVER_BASE_URL, "https://api.example.test"),
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
    ];
    base.push((ENV_ENROLLMENT_BASE_URL, "http://enroll.example.test"));
    let config = Config::from_source(lookup(&base)).expect("parse");
    let error = config
        .validate_runtime()
        .expect_err("http enrollment base must fail in production");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ENROLLMENT_BASE_URL),
        "{error:?}"
    );

    base.pop();
    base.push((ENV_ENROLLMENT_BASE_URL, "https://enroll.example.test"));
    let config = Config::from_source(lookup(&base)).expect("parse");
    config
        .validate_runtime()
        .expect("https enrollment base accepted in production");
}

#[test]
fn non_production_rejects_non_loopback_http_enrollment_base_url() {
    let config = Config::from_source(lookup(&[
        DB,
        (ENV_DEPLOYMENT_PROFILE, "development"),
        (ENV_ENROLLMENT_BASE_URL, "http://enroll.internal"),
    ]))
    .expect("parse");
    let error = config
        .validate_runtime()
        .expect_err("non-loopback http enrollment base must fail");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ENROLLMENT_BASE_URL),
        "{error:?}"
    );

    let loopback = Config::from_source(lookup(&[
        DB,
        (ENV_DEPLOYMENT_PROFILE, "development"),
        (ENV_ENROLLMENT_BASE_URL, "http://127.0.0.1:18080"),
    ]))
    .expect("parse");
    loopback
        .validate_runtime()
        .expect("loopback http enrollment base accepted in development");
}

#[test]
fn enrollment_base_url_reports_file_and_env_sources() {
    let loaded = build_loaded_config(
        Some(file(
            r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
server_base_url = "https://server.example.test"
enrollment_base_url = "https://file-enroll.example.test"
"#,
        )),
        ValueSource::File,
        lookup(&[]),
    )
    .expect("loaded config");
    assert_eq!(
        loaded.config.http.enrollment_base_url,
        "https://file-enroll.example.test"
    );
    assert_eq!(loaded.source("enrollment_base_url"), ValueSource::File);
    let report = render_config_report(&loaded, None, false);
    assert!(
        report.contains("enrollment_base_url = https://file-enroll.example.test  (source: file)"),
        "{report}"
    );

    let loaded = build_loaded_config(
        Some(file(
            r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
server_base_url = "https://server.example.test"
"#,
        )),
        ValueSource::File,
        lookup(&[(ENV_ENROLLMENT_BASE_URL, "https://env-enroll.example.test/")]),
    )
    .expect("loaded config");
    assert_eq!(
        loaded.config.http.enrollment_base_url,
        "https://env-enroll.example.test"
    );
    assert_eq!(loaded.source("enrollment_base_url"), ValueSource::Env);
    let report = render_config_report(&loaded, None, false);
    assert!(
        report.contains("enrollment_base_url = https://env-enroll.example.test  (source: env)"),
        "{report}"
    );

    let loaded = build_loaded_config(
        Some(file(
            r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
server_base_url = "https://server.example.test"
"#,
        )),
        ValueSource::File,
        lookup(&[]),
    )
    .expect("loaded config");
    assert_eq!(
        loaded.config.http.enrollment_base_url,
        "https://server.example.test"
    );
    assert_eq!(loaded.source("enrollment_base_url"), ValueSource::Default);
}
