// SPDX-License-Identifier: Apache-2.0

use super::super::*;
use crate::sessions::validate_agent_mcp_references;
use ma_domain::SessionStatus;

#[test]
fn slugify_sanitizes_dot_and_trailing_dot_segments() {
    for name in [".", "..", "...", "-.-", "foo.", "foo..", "..foo..", " -.- "] {
        let slug = slugify(name);
        assert!(!slug.is_empty(), "{name:?}");
        assert!(!slug.ends_with('.'), "{name:?} -> {slug:?}");
        assert!(validate_mount_path(&format!("/mnt/memory/{slug}")).is_ok());
        assert!(validate_mount_path(&format!("/workspace/{slug}")).is_ok());
    }
    assert_eq!(slugify("."), "store");
    assert_eq!(slugify(".."), "store");
    assert_eq!(slugify("foo."), "foo");
    assert_eq!(slugify("..foo.."), "foo");
    assert_eq!(slugify("User Preferences"), "user-preferences");
    assert_eq!(repo_name("https://github.com/acme/widgets.git"), "widgets");
    assert_eq!(repo_name("https://github.com/acme/..git"), "store");
}

#[test]
fn mount_path_validation_rejects_non_absolute_and_bad_segments() {
    for valid in ["/workspace/repo", "/mnt/memory/store", "/a/b.c"] {
        assert!(validate_mount_path(valid).is_ok(), "{valid}");
    }
    for invalid in [
        "",
        "/",
        "relative/path",
        "/workspace/repo/",
        "/workspace//repo",
        "/workspace/./repo",
        "/workspace/../repo",
        "/workspace/..",
        "/workspace/.",
        "/workspace/repo.",
        "/workspace/repo\0x",
        "/a/...",
        "/workspace",
        "/skills/repo",
        "/SKILLS/repo",
        "/.tmp/work",
        "/workspace/.TMP/work",
    ] {
        assert!(validate_mount_path(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn mount_paths_overlap_uses_worker_canonical_keys() {
    for (left, right) in [
        ("/data", "/workspace/data"),
        ("/workspace/data", "/data"),
        ("/Data", "/data"),
        ("/workspace/A/B", "/a/b"),
        ("/workspace/repo", "/workspace/repo/sub"),
    ] {
        assert!(
            mount_paths_overlap(left, right),
            "{left} and {right} must overlap"
        );
    }
    assert!(!mount_paths_overlap("/workspace-one", "/workspace-two"));
    assert!(!mount_paths_overlap("/a", "/b"));
    assert_eq!(canonical_mount_key("/workspace/Data"), "data");
    assert_eq!(canonical_mount_key("/Workspace/Data"), "workspace/data");
}

#[test]
fn session_status_strings_match_schema_constraint_and_parser() {
    let migration =
        include_str!("../../../../../migrations/0048_multiagent_threads_and_events.sql");
    let mut schema_values: Vec<&str> = migration
        .split_once("CHECK (status IN (")
        .expect("session_threads status CHECK constraint present")
        .1
        .split_once("))")
        .expect("closed status CHECK constraint")
        .0
        .split(',')
        .map(|value| value.trim().trim_matches('\''))
        .collect();
    schema_values.sort_unstable();
    let mut domain_values: Vec<&str> = SessionStatus::ALL
        .into_iter()
        .map(|status| status.as_str())
        .collect();
    domain_values.sort_unstable();
    assert_eq!(domain_values, schema_values);
    for status in SessionStatus::ALL {
        assert_eq!(SessionStatus::parse(status.as_str()), Some(status));
        assert_eq!(parse_domain_status(status.as_str()).ok(), Some(status));
    }
    assert_eq!(SessionStatus::parse("unknown"), None);
    assert!(matches!(
        parse_domain_status("unknown"),
        Err(StoreError::Invalid(message))
            if message == "unknown session status \"unknown\""
    ));
}

#[test]
fn mcp_reference_validation_matches_merged_snapshot_rules() {
    let tools = vec![serde_json::json!({
        "type": "mcp_toolset",
        "mcp_server_name": "docs"
    })];
    let servers = vec![serde_json::json!({
        "type": "url",
        "name": "docs",
        "url": "https://mcp.example.com"
    })];
    assert!(validate_agent_mcp_references(&tools, &servers).is_ok());
    assert!(
        validate_agent_mcp_references(&tools, &[]).is_err(),
        "toolset naming an absent server must fail"
    );
    assert!(
        validate_agent_mcp_references(&[], &servers).is_err(),
        "unreferenced server must fail"
    );
}
