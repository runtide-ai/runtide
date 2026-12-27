// SPDX-License-Identifier: Apache-2.0

//! Test-only defaulting wrappers around [`crate::context::derive_model_context_with_mcp_exposure`].

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

use crate::context::{
    AttemptState, CompactionCheckpoint, MemoryStoreResource, ModelContext, SkillResource,
    derive_model_context_with_mcp_exposure,
};
use crate::mcp_types::McpDiscoveredTool;
use crate::media::ResolvedMediaFile;
use crate::policy::McpExposurePlan;
use crate::{HarnessError, StoredEvent};

/// Derives a provider-neutral message history from committed canonical events.
pub(super) fn derive_model_context(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_mcp(
        events,
        snapshot,
        thread_id,
        attempts,
        route_provider,
        route_model,
        &BTreeMap::new(),
    )
}

/// Derives the next model request after registering discovered MCP tools.
pub(super) fn derive_model_context_with_mcp(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<McpDiscoveredTool>>,
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_mcp_exposure(
        events,
        snapshot,
        thread_id,
        attempts,
        route_provider,
        route_model,
        discovered_mcp,
        &[],
        &[],
        None,
        &HashMap::new(),
        &McpExposurePlan::default(),
    )
}

/// Derives the next model request using explicit resources and checkpoint override.
///
/// When `checkpoint` is `None`, the newest `agent.thread_context_compacted` event in
/// `events` defines the projection boundary.
#[allow(clippy::too_many_arguments)]
pub(super) fn derive_model_context_with_resources_and_checkpoint(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<McpDiscoveredTool>>,
    memory_stores: &[MemoryStoreResource],
    skills: &[SkillResource],
    checkpoint: Option<&CompactionCheckpoint>,
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_mcp_exposure(
        events,
        snapshot,
        thread_id,
        attempts,
        route_provider,
        route_model,
        discovered_mcp,
        memory_stores,
        skills,
        checkpoint,
        &HashMap::new(),
        &McpExposurePlan::default(),
    )
}

/// Derives the next model request with workspace-scoped resolved file media and no deferred
/// summary.
#[allow(clippy::too_many_arguments)]
pub(super) fn derive_model_context_with_resources_checkpoint_and_media(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<McpDiscoveredTool>>,
    memory_stores: &[MemoryStoreResource],
    skills: &[SkillResource],
    checkpoint: Option<&CompactionCheckpoint>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_mcp_exposure(
        events,
        snapshot,
        thread_id,
        attempts,
        route_provider,
        route_model,
        discovered_mcp,
        memory_stores,
        skills,
        checkpoint,
        resolved_files,
        &McpExposurePlan::default(),
    )
}
