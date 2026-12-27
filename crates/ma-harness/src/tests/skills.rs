// SPDX-License-Identifier: Apache-2.0

//! Skill catalog rendering in the native system prompt: determinism, ordering,
//! escaping, truncation, and coexistence with the memory-store section.

use std::collections::{BTreeMap, HashMap};

use serde_json::json;

use super::context_helpers::derive_model_context_with_resources_and_checkpoint;
use crate::StoredEvent;
use crate::context::{MemoryStoreResource, SkillResource, derive_model_context_with_resources};

fn event(seq: i64, id: &str, event_type: &str, data: serde_json::Value) -> StoredEvent {
    StoredEvent {
        seq,
        id: id.to_owned(),
        thread_id: Some("thread".to_owned()),
        event_type: event_type.to_owned(),
        data,
    }
}

fn snapshot() -> serde_json::Value {
    json!({
        "system": "static agent system",
        "tools": []
    })
}

fn user_events() -> Vec<StoredEvent> {
    vec![event(
        1,
        "u1",
        "user.message",
        json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
    )]
}

fn skill(name: &str, description: &str, location: &str) -> SkillResource {
    SkillResource {
        name: name.to_owned(),
        description: description.to_owned(),
        location: location.to_owned(),
    }
}

fn derive_with_skills(skills: &[SkillResource]) -> String {
    let events = user_events();
    let snapshot = snapshot();
    derive_model_context_with_resources_and_checkpoint(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &BTreeMap::new(),
        &[],
        skills,
        None,
    )
    .expect("context")
    .system
}

#[test]
fn empty_skills_leave_the_system_prompt_unchanged() {
    let system = derive_with_skills(&[]);
    assert_eq!(system, "static agent system");
    assert!(!system.contains("<available_skills>"));
    assert!(!system.contains("# Skills"));
}

#[test]
fn multiple_skills_render_deterministically_with_memory_after_skills() {
    let events = user_events();
    let snapshot = snapshot();
    let stores = vec![MemoryStoreResource {
        name: "notes".to_owned(),
        description: Some("team notes".to_owned()),
        mount_path: "/mnt/notes".to_owned(),
        access: "read_only".to_owned(),
        instructions: None,
    }];
    // Deliberately unsorted input; projection sorts by name/location/description.
    let skills = vec![
        skill("zeta", "Uses zeta samples", "skills/zeta/SKILL.md"),
        skill(
            "alpha",
            "Uses alpha <rules> & tips",
            "skills/alpha/SKILL.md",
        ),
    ];
    let first = derive_model_context_with_resources_and_checkpoint(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &BTreeMap::new(),
        &stores,
        &skills,
        None,
    )
    .expect("context")
    .system;
    for _ in 0..4 {
        let next = derive_model_context_with_resources_and_checkpoint(
            &events,
            &snapshot,
            "thread",
            &HashMap::new(),
            "mock",
            "model",
            &BTreeMap::new(),
            &stores,
            &skills,
            None,
        )
        .expect("context")
        .system;
        assert_eq!(next, first, "skill section bytes must be stable");
    }
    assert!(first.starts_with("static agent system"));
    let skills_at = first.find("# Skills").expect("skills header");
    let catalog_at = first.find("<available_skills>").expect("catalog");
    let memory_at = first.find("# Memory Stores").expect("memory header");
    let alpha_at = first.find("<name>alpha</name>").expect("alpha");
    let zeta_at = first.find("<name>zeta</name>").expect("zeta");
    assert!(skills_at < catalog_at, "{first}");
    assert!(catalog_at < memory_at, "{first}");
    assert!(alpha_at < zeta_at, "skills must sort by name: {first}");
    assert!(first.contains("<description>Uses alpha &lt;rules&gt; &amp; tips</description>"));
    assert!(first.contains("<location>skills/alpha/SKILL.md</location>"));
    assert!(first.contains("<location>skills/zeta/SKILL.md</location>"));
    assert!(first.contains("# Memory Stores"));
    assert!(first.find("/mnt/notes").expect("memory mount") > memory_at);
    assert!(
        !first.contains("Uses zeta samples\n"),
        "description must not add raw newlines: {first}"
    );
}

#[test]
fn skill_text_is_normalized_escaped_and_bounded() {
    let long = "x".repeat(1100);
    let system = derive_with_skills(&[
        skill(
            "  odd\nname  ",
            &format!("line one\nline two\t{long}"),
            "skills/odd/SKILL.md",
        ),
        skill("fallback", "  ", "skills/fallback/SKILL.md"),
    ]);
    assert!(system.contains("<name>odd name</name>"), "{system}");
    assert!(
        system.contains("<description>line one line two x"),
        "{system}"
    );
    assert!(
        !system.contains(&long),
        "description must be truncated to the bounded length"
    );
    assert!(system.contains("..."), "{system}");
    assert!(
        system.contains("<name>fallback</name>"),
        "blank descriptions fall back to the name: {system}"
    );
    assert!(
        system.contains("<description>fallback</description>"),
        "blank description fallback: {system}"
    );
    assert!(system.contains("<available_skills>"));
    assert!(system.ends_with("</available_skills>"));
}

#[test]
fn derivation_without_skills_keeps_memory_section_behavior() {
    let events = user_events();
    let snapshot = snapshot();
    let stores = vec![MemoryStoreResource {
        name: "notes".to_owned(),
        description: Some("team notes".to_owned()),
        mount_path: "/mnt/notes".to_owned(),
        access: "read_only".to_owned(),
        instructions: Some("cite sources".to_owned()),
    }];
    let with_skills = derive_model_context_with_resources_and_checkpoint(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &BTreeMap::new(),
        &stores,
        &[],
        None,
    )
    .expect("context")
    .system;
    let without_skills = derive_model_context_with_resources(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &BTreeMap::new(),
        &stores,
    )
    .expect("context")
    .system;
    assert_eq!(with_skills, without_skills);
    assert!(with_skills.contains("# Memory Stores"));
    assert!(!with_skills.contains("<available_skills>"));
    assert!(with_skills.contains("cite sources"));
}

#[test]
fn memory_store_mount_paths_render_under_workspace_root() {
    let events = user_events();
    let snapshot = snapshot();
    let stores = vec![
        MemoryStoreResource {
            name: "notes".to_owned(),
            description: None,
            mount_path: "/mnt/notes".to_owned(),
            access: "read_only".to_owned(),
            instructions: None,
        },
        MemoryStoreResource {
            name: "repo".to_owned(),
            description: None,
            mount_path: "/workspace/repo".to_owned(),
            access: "read_write".to_owned(),
            instructions: None,
        },
        MemoryStoreResource {
            name: "relative".to_owned(),
            description: None,
            mount_path: "relative/store".to_owned(),
            access: "read_only".to_owned(),
            instructions: None,
        },
    ];
    let system = derive_model_context_with_resources(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &BTreeMap::new(),
        &stores,
    )
    .expect("context")
    .system;
    assert!(
        system.contains("Mount path: /workspace/mnt/notes"),
        "{system}"
    );
    assert!(system.contains("Mount path: /workspace/repo"), "{system}");
    assert!(
        system.contains("Mount path: /workspace/relative/store"),
        "{system}"
    );
    assert!(!system.contains("/workspace/workspace"), "{system}");
    assert!(!system.contains("Mount path: /mnt/notes"), "{system}");
}
