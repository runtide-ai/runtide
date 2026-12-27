// SPDX-License-Identifier: Apache-2.0

use serde_json::json;

use super::*;

#[test]
fn agent_toolset_accepts_web_tool_configs() {
    let toolset = json!({
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}},
        "configs": [
            {"name": "web_fetch", "permission_policy": {"type": "always_ask"}},
            {"name": "web_search", "enabled": false}
        ]
    });
    assert!(validate_tools(&[toolset]).is_ok());
}

#[test]
fn agent_toolset_rejects_unknown_config_tool_names() {
    let toolset = json!({
        "type": "agent_toolset_20260401",
        "configs": [{"name": "web_crawl", "enabled": true}]
    });
    let error = validate_tools(&[toolset]).expect_err("unknown tool name must fail");
    assert!(
        error.message().contains("supported built-in tool"),
        "{error}"
    );
}

#[test]
fn mcp_toolset_still_accepts_arbitrary_tool_names() {
    let toolset = json!({
        "type": "mcp_toolset",
        "mcp_server_name": "docs",
        "configs": [{"name": "search_documents", "enabled": true}]
    });
    assert!(validate_tools(&[toolset]).is_ok());
}

#[test]
fn typed_web_tool_configs_validate_domains_content_cap_and_location() {
    let toolset = json!({
        "type": "agent_toolset_20260401",
        "configs": [
            {
                "type": "web_fetch",
                "name": "web_fetch",
                "enabled": true,
                "allowed_domains": ["docs.rs", "example.com"],
                "max_content_tokens": 50_000
            },
            {
                "type": "web_search",
                "name": "web_search",
                "enabled": true,
                "blocked_domains": ["spam.example", "blog.example.com"],
                "user_location": {
                    "type": "approximate",
                    "city": "San Francisco",
                    "country": "US",
                    "timezone": "America/Los_Angeles"
                }
            }
        ]
    });
    assert!(validate_tools(&[toolset]).is_ok());

    let both_domains = json!({
        "type": "agent_toolset_20260401",
        "configs": [{
            "name": "web_fetch",
            "allowed_domains": ["docs.rs"],
            "blocked_domains": ["bad.rs"]
        }]
    });
    let err = validate_tools(&[both_domains]).expect_err("mutually exclusive domains");
    assert!(err.message().contains("cannot set both"), "{err}");

    for (config, expected) in [
        (
            json!({"name": "web_fetch", "allowed_domains": []}),
            "1-64 domains",
        ),
        (
            json!({"name": "web_fetch", "allowed_domains": ["https://docs.rs"]}),
            "without scheme",
        ),
        (
            json!({"name": "web_fetch", "allowed_domains": ["127.0.0.1"]}),
            "IP address",
        ),
        (
            json!({"name": "web_fetch", "allowed_domains": ["docs.rs/path"]}),
            "without a path",
        ),
        (
            json!({"name": "web_fetch", "allowed_domains": ["docs.rs/"]}),
            "without a path",
        ),
        (
            json!({"name": "web_fetch", "allowed_domains": ["docs.rs//"]}),
            "without a path",
        ),
        (
            json!({"name": "web_search", "allowed_domains": ["docs.rs/path"]}),
            "without a path",
        ),
        (
            json!({"name": "web_search", "allowed_domains": ["docs.rs/"]}),
            "without a path",
        ),
        (
            json!({"name": "web_search", "blocked_domains": ["example.com/blog"]}),
            "without a path",
        ),
        (
            json!({"name": "web_fetch", "blocked_domains": ["docs.rs", "DOCS.RS"]}),
            "duplicates",
        ),
        (
            json!({"name": "web_search", "allowed_domains": ["com"]}),
            "multi-label",
        ),
        (
            json!({"name": "web_search", "allowed_domains": ["docs.rs?q=1"]}),
            "without scheme",
        ),
        (
            json!({"name": "web_fetch", "max_content_tokens": 0}),
            "positive integer",
        ),
        (
            json!({"name": "web_search", "user_location": {"type": "approximate"}}),
            "at least one",
        ),
        (
            json!({"name": "web_search", "user_location": {"type": "approximate", "country": "us"}}),
            "ISO 3166-1",
        ),
        (
            json!({"name": "bash", "allowed_domains": ["docs.rs"]}),
            "is not supported",
        ),
        (
            json!({"name": "web_fetch", "type": "web_search"}),
            "must match the config name",
        ),
        (
            json!({"name": "web_fetch", "max_uses": 5}),
            "is not supported",
        ),
    ] {
        let entry = json!({
            "type": "agent_toolset_20260401",
            "configs": [config]
        });
        let err = validate_tools(&[entry]).expect_err("invalid tool config");
        assert!(
            err.message().contains(expected),
            "expected {expected:?} in {err}"
        );
    }
}

#[test]
fn unsupported_upstream_drift_fields_fail_closed_with_clear_messages() {
    let auto_policy = json!({
        "type": "agent_toolset_20260401",
        "default_config": {"permission_policy": {"type": "auto", "mode": "strict"}}
    });
    let err = validate_tools(&[auto_policy]).expect_err("auto permission policy");
    assert!(
        err.message()
            .contains("permission_policy.type \"auto\" is not supported"),
        "{err}"
    );

    let gateway = json!({
        "type": "aws_agentcore_gateway",
        "name": "gw",
        "gateway_arn": "arn:aws:bedrock:us-east-1:123:gateway/1"
    });
    let err = validate_mcp_servers(&[gateway]).expect_err("aws_agentcore_gateway");
    assert!(
        err.message()
            .contains("mcp_servers[0].type \"aws_agentcore_gateway\" is not supported"),
        "{err}"
    );

    let s3_skill = json!({"type": "s3", "bucket": "my-bucket", "key": "skill.zip"});
    let err = validate_skills(&[s3_skill]).expect_err("s3 skill");
    assert!(
        err.message()
            .contains("skills[0].type \"s3\" is not supported"),
        "{err}"
    );

    assert!(
        validate_execution_identity(
            Some(&json!({"type": "service_account"})),
            "execution_identity"
        )
        .is_ok()
    );
    let err = validate_execution_identity(
        Some(&json!({"type": "aws_role", "role_arn": "arn:aws:iam::123:role/r"})),
        "execution_identity",
    )
    .expect_err("aws_role");
    assert!(
        err.message()
            .contains("execution_identity.type \"aws_role\" is not supported"),
        "{err}"
    );

    assert!(validate_async_tools(Some(&json!({"type": "disabled"})), "async_tools").is_ok());
    let err = validate_async_tools(Some(&json!({"type": "enabled"})), "async_tools")
        .expect_err("enabled async_tools");
    assert!(
        err.message()
            .contains("async_tools.type \"enabled\" is not supported"),
        "{err}"
    );

    let s3_resource: crate::sessions::SessionResourceParams = serde_json::from_value(json!({
        "type": "s3_mount",
        "bucket": "my-bucket",
        "prefix": "data/"
    }))
    .expect("deserialize unsupported resource type");
    let err = s3_resource.validate().expect_err("s3_mount must fail");
    assert!(
        err.message()
            .contains("resource type \"s3_mount\" is not supported"),
        "{err}"
    );
}
