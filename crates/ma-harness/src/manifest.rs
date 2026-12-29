// SPDX-License-Identifier: Apache-2.0

//! Deterministic request-manifest fingerprints for system prompts and exposed tool catalogs.
//!
//! A provider-reported usage anchor stays valid only while the system prompt and exposed tool
//! catalog match the anchored request. Fingerprints hash canonical byte streams with explicit
//! field boundaries and sorted object keys so map insertion order and tool declaration order
//! cannot change the digest.

use ma_domain::sha256_hex;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::model::ToolEntry;

/// Deterministic request fingerprint recorded for one model attempt.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttemptManifest {
    /// SHA-256 of the rendered system prompt, when recorded.
    pub system_sha256: Option<String>,
    /// Number of tools exposed to the model, when recorded.
    pub tool_count: Option<usize>,
    /// SHA-256 of the exposed tool catalog, when recorded.
    pub tools_sha256: Option<String>,
}

impl AttemptManifest {
    /// Reads the fingerprint fields from a stored request-manifest JSON object.
    ///
    /// Missing or malformed fields stay `None` so callers treat the manifest as mismatched and
    /// fall back to full local prompt estimation.
    #[must_use]
    pub fn from_value(manifest: &Value) -> Self {
        let tool_count = manifest
            .get("tool_count")
            .and_then(Value::as_u64)
            .and_then(|count| usize::try_from(count).ok());
        Self {
            system_sha256: manifest
                .get("system_sha256")
                .and_then(Value::as_str)
                .map(str::to_owned),
            tool_count,
            tools_sha256: manifest
                .get("tools_sha256")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }
    }

    /// Returns whether this manifest matches the current rendered system and tool catalog.
    #[must_use]
    pub fn matches(&self, system_sha256: &str, tool_count: usize, tools_sha256: &str) -> bool {
        self.system_sha256.as_deref() == Some(system_sha256)
            && self.tool_count == Some(tool_count)
            && self.tools_sha256.as_deref() == Some(tools_sha256)
    }
}

/// Returns the lowercase hex SHA-256 digest of the rendered system prompt.
#[must_use]
pub fn system_sha256(system: &str) -> String {
    sha256_hex(system)
}

/// Returns the lowercase hex SHA-256 digest of the exposed tool catalog.
///
/// Each entry is hashed as `(name, description, canonical input_schema)` and entries are ordered
/// by `(name, description, schema digest)` with canonical object-key ordering inside the schema,
/// so equal tool counts with different names, descriptions, or schemas produce different digests
/// and declaration order cannot change the result.
#[must_use]
pub fn tools_sha256(tools: &[ToolEntry]) -> String {
    let mut entries: Vec<(&str, &str, [u8; 32])> = tools
        .iter()
        .map(|entry| {
            let ToolEntry::Tool(definition) = entry;
            let mut schema_hasher = Sha256::new();
            hash_value(&mut schema_hasher, &definition.input_schema);
            (
                definition.name.as_str(),
                definition.description.as_str(),
                schema_hasher.finalize().into(),
            )
        })
        .collect();
    entries.sort_unstable();
    let mut hasher = Sha256::new();
    hasher.update((entries.len() as u64).to_le_bytes());
    for (name, description, schema_digest) in entries {
        hash_bytes(&mut hasher, name.as_bytes());
        hash_bytes(&mut hasher, description.as_bytes());
        hasher.update(schema_digest);
    }
    hex::encode(hasher.finalize())
}

fn hash_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn hash_value(hasher: &mut Sha256, value: &Value) {
    match value {
        Value::Null => hasher.update(b"N"),
        Value::Bool(true) => hasher.update(b"T"),
        Value::Bool(false) => hasher.update(b"F"),
        Value::Number(number) => {
            hasher.update(b"D");
            hash_bytes(hasher, number.to_string().as_bytes());
        }
        Value::String(text) => {
            hasher.update(b"S");
            hash_bytes(hasher, text.as_bytes());
        }
        Value::Array(items) => {
            hasher.update(b"A");
            hasher.update((items.len() as u64).to_le_bytes());
            for item in items {
                hash_value(hasher, item);
            }
        }
        Value::Object(map) => {
            hasher.update(b"O");
            hasher.update((map.len() as u64).to_le_bytes());
            if map.keys().is_sorted() {
                for (key, item) in map {
                    hash_bytes(hasher, key.as_bytes());
                    hash_value(hasher, item);
                }
            } else {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
                for (key, item) in entries {
                    hash_bytes(hasher, key.as_bytes());
                    hash_value(hasher, item);
                }
            }
        }
    }
}
