// SPDX-License-Identifier: Apache-2.0

//! Skill archive extraction and target directory sanitization.

use std::collections::{HashMap, HashSet};

use ma_api::resources::{
    MAX_SKILL_BUNDLE_ENTRIES, MAX_SKILL_ENTRY_BYTES, MAX_SKILL_UNCOMPRESSED_BYTES,
};
use serde_json::Value;
use tracing::debug;

use crate::client::WorkerError;
use crate::sandbox::Sandbox;

/// Collects the deduplicated union of custom skills from the session coordinator and all
/// resolved multiagent roster members, failing closed if the same `skill_id` appears with
/// conflicting versions.
pub(super) fn collect_session_skills(
    session: &Value,
) -> Result<Vec<(String, String)>, WorkerError> {
    let parsed_multiagent = session
        .pointer("/agent/multiagent")
        .filter(|value| !value.is_null())
        .map(ma_domain::multiagent::SessionMultiagent::from_json)
        .transpose()
        .map_err(|error| WorkerError::InvalidResponse(error.to_string()))?;
    let mut sources: Vec<&[Value]> = Vec::new();
    if let Some(skills) = session.pointer("/agent/skills").and_then(Value::as_array) {
        sources.push(skills.as_slice());
    }
    if let Some(parsed) = &parsed_multiagent {
        for member in parsed.predefined_agents() {
            if let Some(skills) = member.snapshot.get("skills").and_then(Value::as_array) {
                sources.push(skills.as_slice());
            }
        }
    }
    let mut ordered: Vec<(String, String)> = Vec::new();
    let mut seen_versions: HashMap<String, String> = HashMap::new();
    for skills in sources {
        for skill in skills {
            if skill.get("type").and_then(Value::as_str) == Some("anthropic") {
                let skill_id = skill
                    .get("skill_id")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing>");
                debug!(
                    skill_id,
                    "skipping anthropic-managed skill; hydration loads custom skills only"
                );
                continue;
            }
            let Some(skill_id) = skill.get("skill_id").and_then(Value::as_str) else {
                continue;
            };
            let version = match skill.get("version") {
                Some(Value::String(version)) => version.clone(),
                Some(Value::Number(number)) => number.to_string(),
                None | Some(Value::Null) => "latest".to_owned(),
                Some(_) => {
                    return Err(WorkerError::InvalidResponse(
                        "skill version must be a string".to_owned(),
                    ));
                }
            };
            if let Some(existing) = seen_versions.get(skill_id) {
                if existing != &version {
                    return Err(WorkerError::InvalidResponse(format!(
                        "conflicting versions for skill {skill_id:?}: {existing} vs {version}"
                    )));
                }
                continue;
            }
            seen_versions.insert(skill_id.to_owned(), version.clone());
            ordered.push((skill_id.to_owned(), version));
        }
    }
    Ok(ordered)
}

pub(super) fn reserve_skill_directory(
    directories: &mut HashSet<String>,
    directory: &str,
) -> Result<(), WorkerError> {
    if !directories.insert(directory.to_lowercase()) {
        return Err(WorkerError::InvalidResponse(format!(
            "duplicate skill target directory {directory:?}"
        )));
    }
    Ok(())
}

pub(super) async fn extract_skill_zip(
    bytes: Vec<u8>,
    raw_directory: &str,
    directory: &str,
    sandbox: &dyn Sandbox,
) -> Result<(), WorkerError> {
    let raw_directory = raw_directory.to_owned();
    let directory = directory.to_owned();
    let entries = tokio::task::spawn_blocking(move || -> Result<Vec<(String, Vec<u8>)>, String> {
        let cursor = std::io::Cursor::new(bytes);
        let mut archive = zip::ZipArchive::new(cursor).map_err(|error| error.to_string())?;
        if archive.len() > MAX_SKILL_BUNDLE_ENTRIES {
            return Err("skill archive contains too many entries".to_owned());
        }
        let mut extracted = Vec::new();
        let mut seen_paths = HashSet::new();
        let mut total_bytes = 0usize;
        for index in 0..archive.len() {
            let mut file = archive.by_index(index).map_err(|error| error.to_string())?;
            if file.is_dir() {
                continue;
            }
            if file.size() > u64::try_from(MAX_SKILL_ENTRY_BYTES).unwrap_or(u64::MAX) {
                return Err("skill archive entry is too large".to_owned());
            }
            let Some(path) = file.enclosed_name() else {
                return Err("skill archive contains unsafe path".to_owned());
            };
            let mut components: Vec<String> = path
                .components()
                .filter_map(|component| match component {
                    std::path::Component::Normal(segment) => {
                        Some(segment.to_string_lossy().into_owned())
                    }
                    _ => None,
                })
                .collect();
            if components.is_empty() {
                continue;
            }
            if components.len() > 1 && components[0].as_str() == raw_directory.as_str() {
                components.remove(0);
            }
            if components.is_empty() {
                continue;
            }
            let relative = format!("skills/{}/{}", directory, components.join("/"));
            if !seen_paths.insert(relative.to_lowercase()) {
                return Err("skill archive contains duplicate paths".to_owned());
            }
            let mut content = Vec::new();
            std::io::Read::read_to_end(&mut file, &mut content)
                .map_err(|error| error.to_string())?;
            total_bytes = total_bytes.saturating_add(content.len());
            if total_bytes > MAX_SKILL_UNCOMPRESSED_BYTES {
                return Err("skill archive is too large".to_owned());
            }
            extracted.push((relative, content));
        }
        Ok(extracted)
    })
    .await
    .map_err(|error| {
        WorkerError::InvalidResponse(format!("skill extraction task failed: {error}"))
    })?
    .map_err(WorkerError::InvalidResponse)?;
    for (path, content) in entries {
        sandbox.write_file(&path, &content).await?;
    }
    Ok(())
}
