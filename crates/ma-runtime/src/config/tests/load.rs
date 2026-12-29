// SPDX-License-Identifier: Apache-2.0
//! Configuration precedence, source tracking, and file resolution tests.

use std::path::{Path, PathBuf};

use secrecy::ExposeSecret;

use super::super::file::ConfigFile;
use super::super::load::{
    ENV_CONFIG_FILE, build_loaded_config, log_format_from_env_and_file_with, resolve_config_file,
};
use super::super::*;
use super::env_consts::*;
use super::lookup;
use super::production_config_pairs;

fn file(contents: &str) -> ConfigFile {
    ConfigFile::parse(PathBuf::from("/etc/runtide/runtide.toml"), contents).expect("config file")
}

#[test]
fn precedence_is_defaults_file_env_and_sources_are_tracked() {
    let config_file = file(
        r#"
database_url = "postgres://file:file-secret@db/runtide"
bind_addr = "127.0.0.1:9000"
deployment_profile = "development"
max_connections = 12
kms_master_key = "file-kms-secret"
"#,
    );
    let env = lookup(&[
        (ENV_BIND_ADDR, "127.0.0.1:9100"),
        (ENV_MAX_CONNECTIONS, "   "),
    ]);
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, env).expect("loaded config");
    assert_eq!(
        loaded.config.database.url.expose_secret(),
        "postgres://file:file-secret@db/runtide"
    );
    assert_eq!(
        loaded.config.http.bind_addr,
        "127.0.0.1:9100".parse().expect("bind addr")
    );
    assert_eq!(loaded.config.database.max_connections, 12);
    assert_eq!(loaded.source("database_url"), ValueSource::File);
    assert_eq!(loaded.source("bind_addr"), ValueSource::Env);
    assert_eq!(loaded.source("max_connections"), ValueSource::File);
    assert_eq!(loaded.source("lock_connections"), ValueSource::Default);
    assert_eq!(loaded.source("otel_sample_rate"), ValueSource::Default);
    assert_eq!(
        loaded.config_file.as_deref(),
        Some(Path::new("/etc/runtide/runtide.toml"))
    );
    assert_eq!(loaded.config_file_source, ValueSource::File);
    assert_eq!(loaded.config.database.max_connections, 12);
}

#[test]
fn environment_aliases_override_file_values() {
    let config_file = file(
        r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
server_base_url = "https://file.example.test"
anthropic_api_key = "file-anthropic-secret"
anthropic_base_url = "https://file-anthropic.example.test"
"#,
    );
    let env = lookup(&[
        (ENV_CLI_BASE_URL, "https://env.example.test/"),
        (ENV_ANTHROPIC_API_KEY, "env-anthropic-secret"),
        (ENV_ANTHROPIC_BASE_URL, "https://env-anthropic.example.test"),
    ]);
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, env).expect("loaded config");
    assert_eq!(
        loaded.config.http.server_base_url,
        "https://env.example.test"
    );
    assert_eq!(loaded.source("server_base_url"), ValueSource::Env);
    assert_eq!(
        loaded
            .config
            .providers
            .anthropic_api_key
            .as_ref()
            .map(|key| key.expose_secret()),
        Some("env-anthropic-secret")
    );
    assert_eq!(loaded.source("anthropic_api_key"), ValueSource::Env);
    assert_eq!(
        loaded.config.providers.anthropic_base_url,
        "https://env-anthropic.example.test"
    );
    assert_eq!(loaded.source("anthropic_base_url"), ValueSource::Env);
    assert_eq!(loaded.source("database_url"), ValueSource::File);
}

#[test]
fn blank_file_values_fall_back_to_defaults() {
    let config_file = file(
        r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
bind_addr = "   "
"#,
    );
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, |_| None).expect("loaded config");
    assert_eq!(
        loaded.config.http.bind_addr,
        "127.0.0.1:8080".parse().expect("addr")
    );
    assert_eq!(loaded.source("bind_addr"), ValueSource::Default);
}

#[test]
fn invalid_file_value_is_reported_with_file_and_key() {
    let config_file = file(
        r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
bind_addr = "not-an-address"
"#,
    );
    let error = build_loaded_config(Some(config_file), ValueSource::File, |_| None)
        .expect_err("invalid bind address");
    let ConfigError::ConfigFile { path, reason } = error else {
        panic!("expected ConfigFile error");
    };
    assert_eq!(path, "/etc/runtide/runtide.toml");
    assert!(reason.contains("bind_addr"), "{reason}");
}

#[test]
fn invalid_environment_value_takes_precedence_over_valid_file_value() {
    let config_file = file(
        r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
bind_addr = "127.0.0.1:9000"
"#,
    );
    let env = lookup(&[(ENV_BIND_ADDR, "not-an-address")]);
    let error = build_loaded_config(Some(config_file), ValueSource::File, env)
        .expect_err("invalid env value");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_BIND_ADDR),
        "{error:?}"
    );
}

#[test]
fn missing_database_url_is_still_required() {
    let config_file = file("deployment_profile = \"development\"\n");
    let error = build_loaded_config(Some(config_file), ValueSource::File, |_| None)
        .expect_err("missing database url");
    assert_eq!(error, ConfigError::Missing(ENV_DATABASE_URL));
}

#[test]
fn resolves_cli_over_env_over_default_config_file() {
    let env_with_file = lookup(&[(ENV_CONFIG_FILE, "/env/runtide.toml")]);
    let (path, source) =
        resolve_config_file(Some(Path::new("/cli/runtide.toml")), &env_with_file, true)
            .expect("resolve")
            .expect("some path");
    assert_eq!(path, PathBuf::from("/cli/runtide.toml"));
    assert_eq!(source, ValueSource::Cli);

    let (path, source) = resolve_config_file(None, &env_with_file, true)
        .expect("resolve")
        .expect("some path");
    assert_eq!(path, PathBuf::from("/env/runtide.toml"));
    assert_eq!(source, ValueSource::Env);

    let empty_env = lookup(&[]);
    let (path, source) = resolve_config_file(None, &empty_env, true)
        .expect("resolve")
        .expect("some path");
    assert_eq!(path, PathBuf::from("runtide.toml"));
    assert_eq!(source, ValueSource::Default);

    assert!(
        resolve_config_file(None, &empty_env, false)
            .expect("resolve")
            .is_none()
    );

    let error =
        resolve_config_file(Some(Path::new("")), &empty_env, true).expect_err("empty cli path");
    assert!(matches!(error, ConfigError::ConfigFile { .. }), "{error:?}");
}

#[tokio::test]
async fn load_detailed_reads_explicit_file_and_layers_environment() {
    let root = std::env::temp_dir().join(format!(
        "runtide-config-load-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir_all(&root)
        .await
        .expect("create temp dir");
    let path = root.join("runtide.toml");
    tokio::fs::write(
        &path,
        "database_url = \"postgres://file:secret@db/runtide\"\n\
         deployment_profile = \"development\"\n\
         bind_addr = \"127.0.0.1:9000\"\n",
    )
    .await
    .expect("write config");
    let env = lookup(&[
        (ENV_DATABASE_URL, "postgres://env:secret@db/runtide"),
        (ENV_MAX_CONNECTIONS, "17"),
    ]);
    let loaded = Config::load_detailed_with(Some(path.to_str().expect("utf8 path")), env)
        .await
        .expect("load config");
    assert_eq!(
        loaded.config.database.url.expose_secret(),
        "postgres://env:secret@db/runtide"
    );
    assert_eq!(loaded.source("database_url"), ValueSource::Env);
    assert_eq!(
        loaded.config.http.bind_addr,
        "127.0.0.1:9000".parse().expect("addr")
    );
    assert_eq!(loaded.source("bind_addr"), ValueSource::File);
    assert_eq!(loaded.config.database.max_connections, 17);
    assert_eq!(loaded.source("max_connections"), ValueSource::Env);
    assert_eq!(loaded.config_file_source, ValueSource::Cli);
    let _ = tokio::fs::remove_dir_all(&root).await;

    let error = Config::load_detailed_with(
        Some(
            root.join("missing.toml")
                .to_str()
                .expect("utf8 missing path"),
        ),
        |_| None,
    )
    .await
    .expect_err("missing explicit file");
    let ConfigError::ConfigFile { reason, .. } = error else {
        panic!("expected ConfigFile error");
    };
    assert!(reason.contains("file not found"), "{reason}");
}

#[cfg(unix)]
#[tokio::test]
async fn config_file_read_rejects_symlinks_and_warns_on_broad_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let root = std::env::temp_dir().join(format!(
        "runtide-config-perms-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir_all(&root)
        .await
        .expect("create temp dir");
    let path = root.join("runtide.toml");
    tokio::fs::write(&path, "bind_addr = \"127.0.0.1:9000\"\n")
        .await
        .expect("write config");
    tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
        .await
        .expect("set broad permissions");
    let read = ConfigFile::read(path.clone())
        .await
        .expect("read config with warning");
    assert!(read.warning().is_some(), "expected permissions warning");

    let env = lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_DEPLOYMENT_PROFILE, "production"),
    ]);
    let error = Config::load_detailed_with(Some(path.to_str().expect("utf8 path")), env)
        .await
        .expect_err("production rejects broad permissions");
    assert!(
        matches!(error, ConfigError::ConfigFile { ref reason, .. } if reason.contains("accessible by group or others")),
        "{error:?}"
    );

    tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .await
        .expect("set secure permissions");
    Config::load_detailed_with(
        Some(path.to_str().expect("utf8 path")),
        lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_DEPLOYMENT_PROFILE, "production"),
        ]),
    )
    .await
    .expect("production accepts 0600 config");

    let link = root.join("link.toml");
    std::os::unix::fs::symlink(&path, &link).expect("create symlink");
    let error = Config::load_detailed_with(Some(link.to_str().expect("utf8 path")), |_| None)
        .await
        .expect_err("symlink rejected");
    assert!(
        matches!(error, ConfigError::ConfigFile { ref reason, .. } if reason.contains("symlink")),
        "{error:?}"
    );
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[test]
fn server_base_url_alias_and_anthropic_loopback_errors_use_supplied_names() {
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (
            ENV_DATABASE_BACKGROUND_URL,
            "postgres://bg:secret@db/runtide",
        ),
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
        (ENV_CLI_BASE_URL, "http://app.internal"),
    ]))
    .expect("production config");
    let error = config
        .validate_runtime()
        .expect_err("http alias in production");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_CLI_BASE_URL),
        "{error:?}"
    );

    let development = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_DEPLOYMENT_PROFILE, "development"),
        (ENV_ANTHROPIC_BASE_URL, "http://mock-llm:18080"),
    ]))
    .expect("development config");
    let error = development
        .validate_runtime()
        .expect_err("non-loopback http Anthropic URL");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ANTHROPIC_BASE_URL),
        "{error:?}"
    );
}

#[test]
fn anthropic_base_url_alias_errors_name_the_alias() {
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_ANTHROPIC_BASE_URL, "ftp://gateway.example.test"),
    ]))
    .expect_err("invalid alias URL");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ANTHROPIC_BASE_URL),
        "{error:?}"
    );

    let config = Config::from_source(lookup(&production_config_pairs(&[
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
        (ENV_ANTHROPIC_BASE_URL, "http://gateway.example.test"),
    ])))
    .expect("production config");
    let error = config
        .validate_runtime()
        .expect_err("http alias in production");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ANTHROPIC_BASE_URL),
        "{error:?}"
    );
}

#[tokio::test]
async fn log_format_uses_env_then_file_then_default() {
    let root = std::env::temp_dir().join(format!(
        "runtide-config-log-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir_all(&root)
        .await
        .expect("create temp dir");
    let path = root.join("runtide.toml");
    tokio::fs::write(&path, "log_format = \"json\"\n")
        .await
        .expect("write config");
    let path = path.to_str().expect("utf8 path");
    let format = log_format_from_env_and_file_with(Some(path), lookup(&[]))
        .await
        .expect("file log format");
    assert_eq!(format, LogFormat::Json);
    let format = log_format_from_env_and_file_with(Some(path), lookup(&[(ENV_LOG_FORMAT, "text")]))
        .await
        .expect("env log format");
    assert_eq!(format, LogFormat::Text);
    let error = log_format_from_env_and_file_with(Some(path), lookup(&[(ENV_LOG_FORMAT, "yaml")]))
        .await
        .expect_err("invalid env log format");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_LOG_FORMAT),
        "{error:?}"
    );
    let _ = tokio::fs::remove_dir_all(&root).await;
}
