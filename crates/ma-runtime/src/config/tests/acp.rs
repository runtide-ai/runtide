// SPDX-License-Identifier: Apache-2.0
//! ACP harness configuration tests.

use ma_harness::acp::{AcpPermissionMode, MAX_ACP_TURN_TIMEOUT_SECONDS};
use ma_harness::driver::HarnessCapabilities;

use super::super::*;
use super::env_consts::*;
use super::{lookup, production_config_pairs};

#[test]
fn acp_harnesses_parse_standard_transports_defaults_and_redact() {
    let json = r#"[
        {
            "id": "codex",
            "version": 2,
            "description": "Codex ACP",
            "turn_timeout_seconds": 45,
            "transport": {
                "type": "stdio",
                "command": "/usr/local/bin/codex-acp",
                "args": ["--stdio"],
                "env": {"BASE": "1"},
                "env_allowlist": ["ACP_TEST_TOKEN"],
                "cwd": "/workspace",
                "permission_mode": "allow_once"
            }
        },
        {
            "id": "remote",
            "version": 1,
            "transport": {
                "type": "http",
                "url": "https://acp.example.test/rpc",
                "bearer_token_env": "ACP_BEARER"
            }
        }
    ]"#;
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_ACP_HARNESSES_JSON, json),
        ("ACP_TEST_TOKEN", "acp-token-secret"),
        ("ACP_BEARER", "acp-bearer-secret"),
    ]))
    .expect("ACP config");
    assert_eq!(config.harness.acp_harnesses.len(), 2);
    let first = &config.harness.acp_harnesses[0];
    assert_eq!(first.turn_timeout_seconds, 45);
    assert_eq!(config.harness.acp_harnesses[1].turn_timeout_seconds, 300);
    assert_eq!(
        first.capabilities,
        HarnessCapabilities {
            server_loop: true,
            worker_tool_dispatch: false,
            steering: false,
            interrupt: true,
            custom_tools: false,
            tool_confirmation: false,
            mcp_tools: false,
            mcp_tool_exposure: false,
            subagents: false,
            compaction: false,
        }
    );
    match &first.transport {
        AcpHarnessTransportConfig::Stdio {
            env,
            cwd,
            permission_mode,
            ..
        } => {
            assert_eq!(env.get("BASE").map(String::as_str), Some("1"));
            assert_eq!(
                env.get("ACP_TEST_TOKEN").map(String::as_str),
                Some("acp-token-secret")
            );
            assert_eq!(cwd, "/workspace");
            assert_eq!(*permission_mode, AcpPermissionMode::AllowOnce);
        }
        other => panic!("unexpected transport: {other:?}"),
    }
    match &config.harness.acp_harnesses[1].transport {
        AcpHarnessTransportConfig::Http {
            cwd,
            permission_mode,
            ..
        } => {
            assert_eq!(cwd, "/");
            assert_eq!(*permission_mode, AcpPermissionMode::Deny);
        }
        other => panic!("unexpected transport: {other:?}"),
    }
    let debug = format!("{config:?}");
    assert!(!debug.contains("acp-token-secret"), "{debug}");
    assert!(!debug.contains("acp-bearer-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(debug.contains("turn_timeout_seconds: 45"), "{debug}");

    let registry = crate::harness::registry_loader::load(&config).expect("registry");
    let descriptors = registry.list_descriptors();
    let ids: Vec<_> = descriptors
        .iter()
        .map(|descriptor| (descriptor.id.as_str(), descriptor.version))
        .collect();
    assert_eq!(ids, vec![("codex", 2), ("native", 1), ("remote", 1)]);
    for descriptor in descriptors {
        if descriptor.id != "native" {
            assert!(!descriptor.capabilities.worker_tool_dispatch);
            assert!(!descriptor.capabilities.mcp_tools);
        }
    }
}

#[test]
fn acp_stdio_pool_defaults_apply_when_json_omits_pool_fields() {
    let json = r#"[{"id":"pool","version":1,"transport":{"type":"stdio","command":"/usr/local/bin/agent-acp","cwd":"/workspace"}}]"#;
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_ACP_HARNESSES_JSON, json),
    ]))
    .expect("pool defaults config");
    match &config.harness.acp_harnesses[0].transport {
        AcpHarnessTransportConfig::Stdio {
            max_processes,
            max_sessions_per_process,
            idle_ttl_seconds,
            ephemeral,
            shared_trusted_execution_domain,
            ..
        } => {
            assert_eq!(*max_processes, 1);
            assert_eq!(*max_sessions_per_process, 16);
            assert_eq!(*idle_ttl_seconds, 300);
            assert!(!*ephemeral);
            assert!(!*shared_trusted_execution_domain);
        }
        other => panic!("unexpected transport: {other:?}"),
    }
    let debug = format!("{:?}", config.harness.acp_harnesses[0].transport);
    assert!(debug.contains("max_processes: 1"), "{debug}");
    assert!(debug.contains("max_sessions_per_process: 16"), "{debug}");
    assert!(debug.contains("idle_ttl_seconds: 300"), "{debug}");
    assert!(debug.contains("ephemeral: false"), "{debug}");
    assert!(
        debug.contains("shared_trusted_execution_domain: false"),
        "{debug}"
    );
    let registry = crate::harness::registry_loader::load(&config).expect("pool defaults registry");
    let descriptors = registry.list_descriptors();
    let ids: Vec<_> = descriptors
        .iter()
        .map(|descriptor| (descriptor.id.as_str(), descriptor.version))
        .collect();
    assert_eq!(ids, vec![("native", 1), ("pool", 1)]);
}

#[test]
fn acp_stdio_pool_overrides_parse_and_debug_never_leaks_env_values() {
    let json = r#"[{
        "id": "pool",
        "version": 1,
        "transport": {
            "type": "stdio",
            "command": "/usr/local/bin/agent-acp",
            "cwd": "/workspace",
            "env": {"POOL_ENV": "pool-env-secret"},
            "max_processes": 3,
            "max_sessions_per_process": 4,
            "idle_ttl_seconds": 60,
            "ephemeral": true,
            "shared_trusted_execution_domain": true
        }
    }]"#;
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_ACP_HARNESSES_JSON, json),
    ]))
    .expect("pool overrides config");
    match &config.harness.acp_harnesses[0].transport {
        AcpHarnessTransportConfig::Stdio {
            max_processes,
            max_sessions_per_process,
            idle_ttl_seconds,
            ephemeral,
            shared_trusted_execution_domain,
            ..
        } => {
            assert_eq!(*max_processes, 3);
            assert_eq!(*max_sessions_per_process, 4);
            assert_eq!(*idle_ttl_seconds, 60);
            assert!(*ephemeral);
            assert!(*shared_trusted_execution_domain);
        }
        other => panic!("unexpected transport: {other:?}"),
    }
    let debug = format!("{config:?}");
    assert!(debug.contains("max_processes: 3"), "{debug}");
    assert!(debug.contains("max_sessions_per_process: 4"), "{debug}");
    assert!(debug.contains("idle_ttl_seconds: 60"), "{debug}");
    assert!(debug.contains("ephemeral: true"), "{debug}");
    assert!(
        debug.contains("shared_trusted_execution_domain: true"),
        "{debug}"
    );
    assert!(debug.contains("POOL_ENV"), "{debug}");
    assert!(!debug.contains("pool-env-secret"), "{debug}");
    crate::harness::registry_loader::load(&config).expect("pool overrides registry");
}

#[test]
fn acp_stdio_pool_rejects_invalid_capacity_combinations() {
    let harness_json = |fields: &str| {
        format!(
            r#"[{{"id":"pool","version":1,"transport":{{"type":"stdio","command":"/bin/true","cwd":"/tmp",{fields}}}}}]"#
        )
    };
    for fields in [
        r#""max_processes":0"#,
        r#""idle_ttl_seconds":0"#,
        r#""max_sessions_per_process":16,"idle_ttl_seconds":0"#,
        r#""ephemeral":false,"idle_ttl_seconds":0"#,
    ] {
        let json = harness_json(fields);
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://localhost/runtide"),
            (ENV_ACP_HARNESSES_JSON, json.as_str()),
        ]))
        .expect_err("invalid stdio pool combination");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ACP_HARNESSES_JSON),
            "{error:?}"
        );
    }
}

#[test]
fn acp_stdio_pool_allows_one_shot_zero_ttl_combinations() {
    let harness_json = |fields: &str| {
        format!(
            r#"[{{"id":"pool","version":1,"transport":{{"type":"stdio","command":"/bin/true","cwd":"/tmp",{fields}}}}}]"#
        )
    };
    for (fields, expected_ephemeral, expected_ttl) in [
        (r#""ephemeral":true,"idle_ttl_seconds":0"#, true, 0_u64),
        (
            r#""max_sessions_per_process":0,"idle_ttl_seconds":0"#,
            false,
            0,
        ),
        (
            r#""ephemeral":true,"max_sessions_per_process":0,"idle_ttl_seconds":0"#,
            true,
            0,
        ),
    ] {
        let json = harness_json(fields);
        let config = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://localhost/runtide"),
            (ENV_ACP_HARNESSES_JSON, json.as_str()),
        ]))
        .unwrap_or_else(|error| panic!("valid stdio pool combination {fields}: {error:?}"));
        match &config.harness.acp_harnesses[0].transport {
            AcpHarnessTransportConfig::Stdio {
                max_processes,
                ephemeral,
                idle_ttl_seconds,
                ..
            } => {
                assert_eq!(*max_processes, 1);
                assert_eq!(*ephemeral, expected_ephemeral);
                assert_eq!(*idle_ttl_seconds, expected_ttl);
            }
            other => panic!("unexpected transport: {other:?}"),
        }
        let registry = crate::harness::registry_loader::load(&config).expect("pool registry");
        let descriptors = registry.list_descriptors();
        let ids: Vec<_> = descriptors
            .iter()
            .map(|descriptor| (descriptor.id.as_str(), descriptor.version))
            .collect();
        assert_eq!(ids, vec![("native", 1), ("pool", 1)]);
    }
}

#[test]
fn acp_parse_errors_do_not_echo_configuration_secrets() {
    let secret = "sk-ant-super-secret-value";
    let json = format!(
        r#"[{{"id":"bad-args","version":1,"transport":{{"type":"stdio","command":"/bin/true","cwd":"/tmp","args":"{secret}"}}}}]"#
    );
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_ACP_HARNESSES_JSON, json.as_str()),
    ]))
    .expect_err("invalid ACP config");
    let message = error.to_string();
    assert!(message.contains("invalid JSON"), "{message}");
    assert!(!message.contains(secret), "{message}");
}

#[test]
fn acp_harnesses_reject_bad_transport_identity_and_capabilities() {
    for json in [
        "not json",
        r#"[{"id":"native","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}]"#,
        r#"[{"id":"dup","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}},{"id":"dup","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}]"#,
        r#"[{"id":"bad","version":0,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}]"#,
        r#"[{"id":" bad","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}]"#,
        r#"[{"id":"missing-cwd","version":1,"transport":{"type":"stdio","command":"/bin/true"}}]"#,
        r#"[{"id":"relative-cwd","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"work"}}]"#,
        r#"[{"id":"bad-mode","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp","permission_mode":"always"}}]"#,
        r#"[{"id":"bad-http-cwd","version":1,"transport":{"type":"http","url":"https://acp.example.test/rpc","cwd":"relative"}}]"#,
        r#"[{"id":"missing-token","version":1,"transport":{"type":"http","url":"https://acp.example.test/rpc","bearer_token_env":"ACP_MISSING"}}]"#,
        r#"[{"id":"unsupported-worker","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"},"capabilities":{"worker_tool_dispatch":true}}]"#,
        r#"[{"id":"unsupported-custom","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"},"capabilities":{"custom_tools":true}}]"#,
        r#"[{"id":"unsupported-mcp","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"},"capabilities":{"mcp_tools":true}}]"#,
        r#"[{"id":"unsupported-confirm","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"},"capabilities":{"tool_confirmation":true}}]"#,
        r#"[{"id":"server-loop-off","version":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"},"capabilities":{"server_loop":false}}]"#,
        r#"[{"id":"zero-turn-timeout","version":1,"turn_timeout_seconds":0,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}]"#,
        r#"[{"id":"unknown-field","version":1,"unknown_field":1,"transport":{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}]"#,
    ] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://localhost/runtide"),
            (ENV_ACP_HARNESSES_JSON, json),
        ]))
        .expect_err("invalid ACP config");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ACP_HARNESSES_JSON),
            "{error:?}"
        );
    }

    let too_large = format!(
        r#"[{{"id":"large-turn-timeout","version":1,"turn_timeout_seconds":{},"transport":{{"type":"stdio","command":"/bin/true","cwd":"/tmp"}}}}]"#,
        MAX_ACP_TURN_TIMEOUT_SECONDS + 1
    );
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_ACP_HARNESSES_JSON, too_large.as_str()),
    ]))
    .expect_err("turn timeout above maximum must be rejected");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ACP_HARNESSES_JSON),
        "{error:?}"
    );
}

#[test]
fn production_acp_transport_validation_enforces_https_cwd_and_stdio_opt_in() {
    let base = production_config_pairs(&[
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
    ]);
    let validate = |extra: &[(&str, &str)]| {
        let mut pairs = base.clone();
        pairs.extend_from_slice(extra);
        Config::from_source(lookup(&pairs))
            .expect("production config")
            .validate_runtime()
    };

    let http = r#"[{"id":"remote","version":1,"transport":{"type":"http","url":"http://acp.example.test/rpc"}}]"#;
    assert!(validate(&[(ENV_ACP_HARNESSES_JSON, http)]).is_err());
    let loopback = r#"[{"id":"remote","version":1,"transport":{"type":"http","url":"https://127.0.0.1/rpc"}}]"#;
    assert!(validate(&[(ENV_ACP_HARNESSES_JSON, loopback)]).is_err());
    let public = r#"[{"id":"remote","version":1,"transport":{"type":"http","url":"https://acp.example.test/rpc"}}]"#;
    validate(&[(ENV_ACP_HARNESSES_JSON, public)]).expect("public https ACP endpoint");

    let stdio = r#"[{"id":"local","version":1,"transport":{"type":"stdio","command":"/usr/bin/true","cwd":"/tmp"}}]"#;
    let error = validate(&[(ENV_ACP_HARNESSES_JSON, stdio)]).expect_err("stdio opt-in required");
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ACP_ALLOW_STDIO_IN_PRODUCTION),
        "{error:?}"
    );
    validate(&[
        (ENV_ACP_HARNESSES_JSON, stdio),
        (ENV_ACP_ALLOW_STDIO_IN_PRODUCTION, "true"),
    ])
    .expect("opted-in absolute stdio command and cwd");
    let relative_command = r#"[{"id":"local","version":1,"transport":{"type":"stdio","command":"agent-acp","cwd":"/tmp"}}]"#;
    assert!(
        validate(&[
            (ENV_ACP_HARNESSES_JSON, relative_command),
            (ENV_ACP_ALLOW_STDIO_IN_PRODUCTION, "true"),
        ])
        .is_err()
    );
    let relative_cwd = r#"[{"id":"local","version":1,"transport":{"type":"stdio","command":"/usr/bin/true","cwd":"relative"}}]"#;
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_ACP_HARNESSES_JSON, relative_cwd),
    ]))
    .expect_err("relative cwd rejected in all profiles");
    assert!(matches!(error, ConfigError::Invalid { name, .. } if name == ENV_ACP_HARNESSES_JSON));
}
