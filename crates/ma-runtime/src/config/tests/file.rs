// SPDX-License-Identifier: Apache-2.0
//! Configuration-file parser tests.

use std::path::PathBuf;

use super::super::file::ConfigFile;
use super::super::*;
use super::env_consts::*;

fn parse(contents: &str) -> Result<ConfigFile, ConfigError> {
    ConfigFile::parse(PathBuf::from("runtide.toml"), contents)
}

#[test]
fn parses_documented_keys_and_value_types() {
    let file = parse(
        r#"
# Top-level comments and blank lines are ignored.

database_url = "postgres://user:pass@localhost/runtide" # trailing comment
bind_addr = '0.0.0.0:9090'
auto_migrate = true
max_connections = 32
http_max_connections = 512
http_header_read_timeout_seconds = 15
http_request_body_timeout_seconds = 45
otel_sample_rate = 0.25
mcp_allowed_hosts = "a.example.test, b.example.test"
acp_harnesses_json = "[]"
kms_master_key = "escaped \"quote\" and newline\nvalue"
"#,
    )
    .expect("valid config file");
    assert_eq!(
        file.get(ENV_DATABASE_URL),
        Some("postgres://user:pass@localhost/runtide")
    );
    assert_eq!(file.get(ENV_BIND_ADDR), Some("0.0.0.0:9090"));
    assert_eq!(file.get(ENV_AUTO_MIGRATE), Some("true"));
    assert_eq!(file.get(ENV_MAX_CONNECTIONS), Some("32"));
    assert_eq!(file.get(ENV_HTTP_MAX_CONNECTIONS), Some("512"));
    assert_eq!(file.get(ENV_HTTP_HEADER_READ_TIMEOUT_SECONDS), Some("15"));
    assert_eq!(file.get(ENV_HTTP_REQUEST_BODY_TIMEOUT_SECONDS), Some("45"));
    assert_eq!(file.get(ENV_OTEL_SAMPLE_RATE), Some("0.25"));
    assert_eq!(
        file.get(ENV_MCP_ALLOWED_HOSTS),
        Some("a.example.test, b.example.test")
    );
    assert_eq!(file.get(ENV_ACP_HARNESSES_JSON), Some("[]"));
    assert_eq!(
        file.get(ENV_KMS_MASTER_KEY),
        Some("escaped \"quote\" and newline\nvalue")
    );
    assert_eq!(file.get(ENV_VAULT_TOKEN), None);
}

#[test]
fn accepts_unicode_escapes_and_negative_integers() {
    let file = parse(
        r#"
bind_addr = "127.0.0.1:8080"
harness_lease_ttl_seconds = -3
kms_master_key = "\u0041\U0001F600"
"#,
    )
    .expect("escaped config");
    assert_eq!(file.get(ENV_HARNESS_LEASE_TTL_SECONDS), Some("-3"));
    assert_eq!(file.get(ENV_KMS_MASTER_KEY), Some("A\u{1F600}"));
}

#[test]
fn rejects_unknown_keys_duplicate_keys_and_tables() {
    for (contents, expected) in [
        (
            "unknown_key = \"value\"\n",
            "unknown configuration key `unknown_key`",
        ),
        (
            "bind_addr = \"a\"\nbind_addr = \"b\"\n",
            "duplicate configuration key `bind_addr`",
        ),
        (
            "[server]\nbind_addr = \"a\"\n",
            "table headers are not supported",
        ),
        ("bind_addr\n", "expected `key = value`"),
        ("= \"value\"\n", "missing configuration key"),
        ("bind_addr =\n", "missing value after `=`"),
    ] {
        let error = parse(contents).expect_err("must reject");
        let ConfigError::ConfigFile { path, reason } = error else {
            panic!("expected ConfigFile error");
        };
        assert_eq!(path, "runtide.toml");
        assert!(reason.contains("line "), "{reason}");
        assert!(reason.contains(expected), "{reason}");
    }
}

#[test]
fn rejects_malformed_values_without_echoing_raw_values() {
    for contents in [
        "bind_addr = \"unterminated-secret-value\n",
        "bind_addr = \"ok\" trailing-secret\n",
        "bind_addr = bare-secret-token\n",
        "bind_addr = 'literal-unterminated\n",
        "bind_addr = 'ok' trailing-secret\n",
        "bind_addr = \"\\q\"\n",
        "bind_addr = \"\\u12\"\n",
        "bind_addr = true-ish\n",
    ] {
        let error = parse(contents).expect_err("must reject");
        let message = error.to_string();
        assert!(
            !message.contains("secret") && !message.contains("bare-secret"),
            "raw value leaked in {message}"
        );
        assert!(matches!(error, ConfigError::ConfigFile { .. }), "{message}");
    }
}

#[test]
fn rejects_float_special_values() {
    for value in ["nan", "inf", "1e999", "1.2.3"] {
        let error = parse(&format!("otel_sample_rate = {value}\n")).expect_err("must reject");
        assert!(matches!(error, ConfigError::ConfigFile { .. }), "{error:?}");
    }
}
