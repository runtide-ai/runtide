// SPDX-License-Identifier: Apache-2.0

//! Skill archive extraction and target directory sanitization.

use std::collections::HashSet;

use sha2::{Digest, Sha256};

use crate::client::WorkerError;
use crate::sandbox::Sandbox;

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

pub(super) fn sanitize_safe_segment(segment: &str) -> String {
    let mut result = String::new();
    for character in segment.chars() {
        if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
            result.push(character);
        } else {
            result.push('_');
        }
    }
    if result.is_empty() || result == "." || result == ".." {
        return "skill".to_owned();
    }
    if result != segment {
        let mut hasher = Sha256::new();
        hasher.update(segment.as_bytes());
        let digest = hex::encode(hasher.finalize());
        result.push('-');
        result.push_str(&digest[..8]);
    }
    result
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
        if archive.len() > 512 {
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
            if file.size() > 16 * 1024 * 1024 {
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
            if total_bytes > 64 * 1024 * 1024 {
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
