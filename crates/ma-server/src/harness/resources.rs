// SPDX-License-Identifier: Apache-2.0

//! Loads session resources and per-thread skill metadata for driver steps.

use std::collections::{HashMap, HashSet};

use ma_api::resources::sanitize_skill_directory;
use ma_harness::context::{MemoryStoreResource, SkillResource};
use ma_store::Store;
use ma_store::StoreError;
use ma_store::harness::HarnessLease;
use serde_json::Value;

pub(super) async fn load_memory_store_resources(
    store: &Store,
    lease: &HarnessLease,
) -> Result<Vec<MemoryStoreResource>, StoreError> {
    let resources = store
        .list_all_session_resources(&lease.workspace_id, &lease.session_id)
        .await?;
    Ok(resources
        .into_iter()
        .filter(|resource| resource.kind == "memory_store")
        .map(|resource| MemoryStoreResource {
            name: resource
                .name
                .or(resource.memory_store_id)
                .unwrap_or_else(|| "memory".to_owned()),
            description: resource.description,
            mount_path: resource.mount_path,
            access: resource.access.unwrap_or_else(|| "read_write".to_owned()),
            instructions: resource.instructions,
        })
        .collect())
}

fn declared_skill_version(skill: &Value) -> Option<String> {
    match skill.get("version") {
        Some(Value::String(version)) => Some(version.clone()),
        Some(Value::Number(number)) => Some(number.to_string()),
        None | Some(Value::Null) => Some("latest".to_owned()),
        Some(_) => None,
    }
}

/// Resolves the thread snapshot's declared custom skills to prompt metadata.
///
/// Prompt resolution is deliberately lenient: Anthropic/built-in entries and
/// malformed declarations are skipped, a skill id declared with conflicting
/// versions is omitted, and unresolved metadata is skipped rather than failing
/// the model step. Worker hydration remains fail-closed on malformed versions
/// and conflicting skill directories.
pub(super) async fn load_skill_resources(
    store: &Store,
    workspace_id: &str,
    agent_snapshot: &Value,
) -> Result<Vec<SkillResource>, StoreError> {
    let Some(skills) = agent_snapshot.get("skills").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut refs: Vec<(String, String)> = Vec::new();
    let mut seen: HashMap<String, String> = HashMap::new();
    let mut conflicting: HashSet<String> = HashSet::new();
    for skill in skills {
        if skill.get("type").and_then(Value::as_str) == Some("anthropic") {
            continue;
        }
        let Some(skill_id) = skill
            .get("skill_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        else {
            continue;
        };
        let Some(version) = declared_skill_version(skill) else {
            continue;
        };
        match seen.get(skill_id) {
            Some(existing) if existing == &version => {}
            Some(_) => {
                conflicting.insert(skill_id.to_owned());
            }
            None => {
                seen.insert(skill_id.to_owned(), version.clone());
                refs.push((skill_id.to_owned(), version));
            }
        }
    }
    refs.retain(|(skill_id, _)| !conflicting.contains(skill_id));
    let rows = store.resolve_skill_versions(workspace_id, &refs).await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let name = if row.name.trim().is_empty() {
                row.skill_id
            } else {
                row.name
            };
            let location = format!(
                "skills/{}/SKILL.md",
                sanitize_skill_directory(&row.directory)
            );
            SkillResource {
                name,
                description: row.description,
                location,
            }
        })
        .collect())
}
