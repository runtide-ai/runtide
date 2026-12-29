// SPDX-License-Identifier: Apache-2.0
//! Effective-configuration report, redaction, source, and explain tests.

use std::path::PathBuf;

use super::super::file::ConfigFile;
use super::super::load::build_loaded_config;
use super::super::schema;
use super::super::*;
use super::env_consts::*;
use super::lookup;

fn file(contents: &str) -> ConfigFile {
    ConfigFile::parse(PathBuf::from("/etc/runtide/runtide.toml"), contents).expect("config file")
}

#[test]
fn report_redacts_acp_http_url_secrets() {
    let harness_json = r#"[{"id":"remote","version":1,"transport":{"type":"http","url":"https://user:pass@acp.example.test/rpc?token=secret","bearer_token_env":"ACP_BEARER"}}]"#;
    let config_file =
        file("database_url = \"postgres://db/runtide\"\ndeployment_profile = \"development\"\n");
    let pairs = [
        (ENV_ACP_HARNESSES_JSON, harness_json),
        ("ACP_BEARER", "acp-bearer-secret"),
    ];
    let env = lookup(&pairs);
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, env).expect("loaded config");
    let report = render_config_report(&loaded, None, false);
    assert!(!report.contains("user:pass"), "{report}");
    assert!(!report.contains("token=secret"), "{report}");
    assert!(!report.contains("acp-bearer-secret"), "{report}");
    assert!(report.contains("https://acp.example.test/rpc"), "{report}");
}

#[test]
fn report_redacts_acp_stdio_args() {
    let secret = "sk-ant-acp-arg-secret";
    let harness_json = format!(
        r#"[{{"id":"args-secret","version":1,"transport":{{"type":"stdio","command":"/bin/true","cwd":"/tmp","args":["--api-key={secret}"]}}}}]"#
    );
    let config_file =
        file("database_url = \"postgres://db/runtide\"\ndeployment_profile = \"development\"\n");
    let pairs = [(ENV_ACP_HARNESSES_JSON, harness_json.as_str())];
    let env = lookup(&pairs);
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, env).expect("loaded config");
    let report = render_config_report(&loaded, None, false);
    assert!(!report.contains(secret), "ACP args leaked in {report}");
    assert!(report.contains("args_count"), "{report}");
}

#[test]
fn report_redacts_secrets_and_prints_sources() {
    let config_file = file(
        r#"
database_url = "postgres://app:db-file-secret@db/runtide"
deployment_profile = "development"
kms_provider = "local"
kms_master_key = "kms-file-secret"
bind_addr = "127.0.0.1:9000"
"#,
    );
    let env = lookup(&[
        (
            ENV_DATABASE_BACKGROUND_URL,
            "postgres://bg:bg-env-secret@db/runtide",
        ),
        (
            ENV_DATABASE_MIGRATE_URL,
            "postgres://migrate:migrate-env-secret@db/runtide",
        ),
        (
            ENV_DATABASE_LISTEN_URL,
            "postgres://listen:listen-env-secret@db-direct/runtide",
        ),
        (ENV_BIND_ADDR, "127.0.0.1:9100"),
        (ENV_VAULT_TOKEN, "vault-env-secret"),
        (ENV_S3_ACCESS_KEY_ID, "AKIA-ENV-SECRET"),
        (ENV_S3_SECRET_ACCESS_KEY, "s3-env-secret-key"),
        (ENV_ANTHROPIC_API_KEY, "sk-ant-env-secret"),
        (ENV_METRICS_TOKEN, "metrics-env-secret"),
    ]);
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::Cli, env).expect("loaded config");
    let report = render_config_report(&loaded, None, false);
    for secret in [
        "db-file-secret",
        "bg-env-secret",
        "migrate-env-secret",
        "listen-env-secret",
        "kms-file-secret",
        "vault-env-secret",
        "AKIA-ENV-SECRET",
        "s3-env-secret-key",
        "sk-ant-env-secret",
        "metrics-env-secret",
    ] {
        assert!(
            !report.contains(secret),
            "secret {secret} leaked in {report}"
        );
    }
    assert!(
        report.contains("database_url = <redacted>  (source: file)"),
        "{report}"
    );
    assert!(
        report.contains("bind_addr = 127.0.0.1:9100  (source: env)"),
        "{report}"
    );
    assert!(
        report.contains("config_file = /etc/runtide/runtide.toml  (source: cli)"),
        "{report}"
    );
    assert!(
        report.contains("lock_connections = 4  (source: default)"),
        "{report}"
    );
    assert!(report.contains("validation = ok"), "{report}");
    assert!(!report.contains("explain:"), "{report}");

    let explained = render_config_report(&loaded, None, true);
    assert!(explained.contains("precedence:"), "{explained}");
    assert!(explained.contains("override: `bind_addr`"), "{explained}");
    assert!(
        explained.contains("local blob backend stores objects"),
        "{explained}"
    );
    assert!(!explained.contains("sk-ant-env-secret"), "{explained}");
}

#[test]
fn report_includes_validation_error_and_actionable_fix() {
    let config_file = file(
        r#"
database_url = "postgres://app:production-secret@db/runtide"
deployment_profile = "production"
kms_provider = "local"
blob_backend = "local"
"#,
    );
    let loaded = build_loaded_config(Some(config_file), ValueSource::File, |_| None)
        .expect("parse production config");
    let error = loaded
        .config
        .validate_runtime()
        .expect_err("production profile rejects local providers");
    let report = render_config_report(&loaded, Some(&error), true);
    assert!(report.contains("validation = failed:"), "{report}");
    assert!(report.contains("fix:"), "{report}");
    assert!(report.contains("MA_DATABASE_BACKGROUND_URL"), "{report}");
    assert!(!report.contains("production-secret"), "{report}");
}

#[test]
fn load_error_report_includes_explain_remediation() {
    let error = ConfigError::Missing(ENV_DATABASE_URL);
    let plain = render_config_error(&error, false);
    assert!(
        plain.contains("missing required environment variable MA_DATABASE_URL"),
        "{plain}"
    );
    assert!(!plain.contains("fix:"), "{plain}");
    let explained = render_config_error(&error, true);
    assert!(explained.contains("fix:"), "{explained}");
    assert!(explained.contains("`database_url`"), "{explained}");

    let file_error = ConfigError::ConfigFile {
        path: "/etc/runtide/runtide.toml".to_owned(),
        reason: "line 2: unknown configuration key `bogus`".to_owned(),
    };
    let message = config_error_remediation(&file_error);
    assert!(message.contains("/etc/runtide/runtide.toml"), "{message}");
    assert!(message.contains("--config"), "{message}");
}

#[test]
fn report_contains_every_documented_setting() {
    let config_file = file(
        r#"
database_url = "postgres://db/runtide"
deployment_profile = "development"
"#,
    );
    let loaded =
        build_loaded_config(Some(config_file), ValueSource::File, |_| None).expect("loaded config");
    let report = render_config_report(&loaded, None, false);
    for spec in schema::settings() {
        assert!(
            report.contains(&format!("{} = ", spec.key)),
            "missing setting {} in {report}",
            spec.key
        );
    }
}
