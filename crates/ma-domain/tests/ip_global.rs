// SPDX-License-Identifier: Apache-2.0

//! Integration tests for shared global IP classification, the authorization
//! core, and worker launch domain rules.

#![allow(clippy::expect_used)]

use std::net::IpAddr;

#[path = "ip_global/authorization/mod.rs"]
mod authorization;

#[path = "ip_global/worker_launch.rs"]
mod worker_launch;

use ma_domain::net::is_global_ip;
use ma_domain::outcome::{is_outcome_feedback_message, outcome_feedback_text};
use serde_json::json;

fn parse(ip: &str) -> IpAddr {
    ip.parse().expect("valid IP address")
}

#[test]
fn rejects_non_global_ipv4_ranges() {
    for blocked in [
        "0.0.0.0",
        "0.1.2.3",
        "10.0.0.1",
        "100.64.0.1",
        "127.0.0.1",
        "169.254.169.254",
        "172.16.0.1",
        "192.0.0.1",
        "192.0.2.1",
        "192.88.99.1",
        "192.168.1.1",
        "198.18.0.1",
        "198.51.100.1",
        "203.0.113.1",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
    ] {
        assert!(
            !is_global_ip(parse(blocked)),
            "{blocked} should be non-global"
        );
    }
    for allowed in ["8.8.8.8", "93.184.216.34", "100.128.0.1"] {
        assert!(is_global_ip(parse(allowed)), "{allowed} should be global");
    }
}

#[test]
fn rejects_ipv6_special_purpose_ranges() {
    for blocked in [
        "::",
        "::1",
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.1",
        "::c000:201",
        "100::1",
        "64:ff9b::7f00:1",
        "64:ff9b::a9fe:a9fe",
        "64:ff9b:1::1",
        "64:ff9b:1:ffff::1",
        "2001::1",
        "2001:0:4136:e378:8000:63bf:3fff:fdd2",
        "2001:2::1",
        "2001:2:0:ffff::1",
        "2001:10::1",
        "2001:1f:ffff::1",
        "2001:20::1",
        "2001:2f:ffff::1",
        "2001:db8::1",
        "2002:7f00:1::1",
        "2002:c000:204::1",
        "3fff::1",
        "fc00::1",
        "fdff:ffff::1",
        "fe80::1",
        "febf:ffff::1",
        "fec0::1",
        "feff:ffff::1",
        "ff00::1",
        "ff02::1",
    ] {
        assert!(
            !is_global_ip(parse(blocked)),
            "{blocked} should be non-global"
        );
    }
}

#[test]
fn accepts_public_ipv6_addresses() {
    for allowed in [
        "2001:4860:4860::8888",
        "2606:4700:4700::1111",
        "2a00:1450:4001:81b::200e",
        "::ffff:8.8.8.8",
    ] {
        assert!(is_global_ip(parse(allowed)), "{allowed} should be global");
    }
}

#[test]
fn outcome_feedback_message_requires_single_valid_text_block() {
    let valid = json!({
        "type": "user.message",
        "content": [{"type": "text", "text": outcome_feedback_text(2, "tighten the report")}],
    });
    assert!(is_outcome_feedback_message(&valid));
    assert!(outcome_feedback_text(1, "   ").contains("(no explanation)"));

    for invalid in [
        json!({"type": "agent.message", "content": [{"type": "text", "text": "x"}]}),
        json!({"type": "user.message", "content": "not-an-array"}),
        json!({"type": "user.message", "content": []}),
        json!({
            "type": "user.message",
            "content": [
                {"type": "text", "text": outcome_feedback_text(1, "one")},
                {"type": "text", "text": outcome_feedback_text(1, "two")},
            ],
        }),
        json!({"type": "user.message", "content": [{"type": "image", "text": "x"}]}),
        json!({"type": "user.message", "content": [{"type": "text"}]}),
    ] {
        assert!(!is_outcome_feedback_message(&invalid), "{invalid}");
    }
}

#[test]
fn skill_directories_are_sanitized_consistently() {
    use ma_domain::sanitize_skill_directory;

    assert_eq!(sanitize_skill_directory("my-skill"), "my-skill");
    assert_eq!(sanitize_skill_directory("A.b_c-1"), "A.b_c-1");
    assert_eq!(sanitize_skill_directory(""), "skill");
    assert_eq!(sanitize_skill_directory("."), "skill");
    assert_eq!(sanitize_skill_directory(".."), "skill");
    let sanitized = sanitize_skill_directory("My Skill!");
    assert!(sanitized.starts_with("My_Skill_-"), "{sanitized}");
    assert!(!sanitized.contains(' '), "{sanitized}");
    assert_ne!(
        sanitize_skill_directory("a b"),
        sanitize_skill_directory("a?b"),
        "distinct raw directories must not collide after sanitization"
    );
}
