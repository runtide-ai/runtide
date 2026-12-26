// SPDX-License-Identifier: Apache-2.0

//! Projects canonical session events into a provider-neutral model request.

use std::collections::{BTreeMap, HashMap};

use crate::model::{AssistantMessage, Message};
use serde_json::Value;

use crate::events::{content_text, data_str};
use crate::media::ResolvedMediaFile;
use crate::policy::{McpExposurePlan, ToolCatalog};
use crate::{HarnessError, StoredEvent};

mod anchor;
mod mount;
mod projection;
mod reinjection;
mod skills;

use self::anchor::select_usage_anchor;
use self::projection::{project_span, tool_results, user_content};
use self::reinjection::reinject_checkpoint_context;
pub use self::skills::SkillResource;
use self::skills::render_skill_section;

/// Internal provider attempt replay state keyed by model request start event id.
#[derive(Debug, Clone, Default)]
pub struct AttemptState {
    /// Provider id that produced the attempt.
    pub provider_id: String,
    /// Wire model id that produced the attempt.
    pub wire_model: String,
    /// Assistant message retained internally (may include reasoning/native metadata).
    pub message: Option<AssistantMessage>,
    /// Request manifest fingerprint used to validate usage-anchor compatibility.
    pub manifest: Option<crate::manifest::AttemptManifest>,
}

/// Memory store attached to the session, rendered into the system prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryStoreResource {
    /// Display name of the attached store.
    pub name: String,
    /// Store description snapshotted at attach time.
    pub description: Option<String>,
    /// Mount path as declared by the session resource (rendered under `/workspace` for the model).
    pub mount_path: String,
    /// Access mode (`read_only` or `read_write`).
    pub access: String,
    /// Per-attachment guidance for using the store.
    pub instructions: Option<String>,
}

/// Latest valid compaction checkpoint found in the canonical event log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionCheckpoint {
    /// Structured Markdown summary of earlier context.
    pub summary: String,
    /// Sequence of the last canonical event covered by the summary.
    pub boundary_seq: i64,
}

/// Derived model request inputs for one step.
#[derive(Debug, Clone)]
pub struct ModelContext {
    /// System prompt.
    pub system: String,
    /// Ordered canonical messages.
    pub messages: Vec<Message>,
    /// Tool catalog and policies.
    pub tools: ToolCatalog,
    /// Provider-reported usage anchor from the newest completed model request, when known.
    pub usage_anchor: Option<crate::budget::UsageAnchor>,
}

/// Finds the newest valid compaction checkpoint for the thread.
#[must_use]
pub fn latest_compaction_checkpoint(
    events: &[StoredEvent],
    thread_id: &str,
) -> Option<CompactionCheckpoint> {
    latest_compaction_checkpoint_entry(events, thread_id).map(|(checkpoint, _)| checkpoint)
}

fn latest_compaction_checkpoint_entry(
    events: &[StoredEvent],
    thread_id: &str,
) -> Option<(CompactionCheckpoint, i64)> {
    for event in events.iter().rev() {
        if event.event_type != crate::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE {
            continue;
        }
        if let Some(thread) = &event.thread_id
            && thread != thread_id
        {
            continue;
        }
        let Some(summary) = data_str(&event.data, "summary") else {
            continue;
        };
        if summary.is_empty() {
            continue;
        }
        let Some(boundary_seq) = event.data.get("boundary_seq").and_then(Value::as_i64) else {
            continue;
        };
        return Some((
            CompactionCheckpoint {
                summary: summary.to_owned(),
                boundary_seq,
            },
            event.seq,
        ));
    }
    None
}

fn append_system_section(system: &mut String, section: &str) {
    if !system.is_empty() {
        system.push_str("\n\n");
    }
    system.push_str(section);
}

fn render_memory_stores(memory_stores: &[MemoryStoreResource]) -> Option<String> {
    if memory_stores.is_empty() {
        return None;
    }
    let mut ordered: Vec<&MemoryStoreResource> = memory_stores.iter().collect();
    ordered.sort_by(|left, right| {
        (
            left.name.as_str(),
            left.mount_path.as_str(),
            left.description.as_deref(),
            left.access.as_str(),
            left.instructions.as_deref(),
        )
            .cmp(&(
                right.name.as_str(),
                right.mount_path.as_str(),
                right.description.as_deref(),
                right.access.as_str(),
                right.instructions.as_deref(),
            ))
    });
    let mut section = String::from(
        "# Memory Stores\n\nThe following memory stores are attached to this session:\n",
    );
    for store in ordered {
        section.push_str("\n## ");
        section.push_str(&store.name);
        section.push('\n');
        section.push_str("Name: ");
        section.push_str(&store.name);
        section.push('\n');
        if let Some(description) = &store.description
            && !description.is_empty()
        {
            section.push_str("Description: ");
            section.push_str(description);
            section.push('\n');
        }
        section.push_str("Mount path: ");
        section.push_str(&mount::display_mount_path(&store.mount_path));
        section.push('\n');
        section.push_str("Access: ");
        section.push_str(&store.access);
        section.push('\n');
        if let Some(instructions) = &store.instructions
            && !instructions.is_empty()
        {
            section.push_str("Instructions: ");
            section.push_str(instructions);
            section.push('\n');
        }
    }
    Some(section)
}

fn render_system(
    snapshot: &Value,
    memory_stores: &[MemoryStoreResource],
    skills: &[SkillResource],
    deferred_summary: &str,
) -> String {
    let mut system = snapshot
        .get("system")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    if let Some(section) = render_skill_section(skills) {
        append_system_section(&mut system, &section);
    }
    if let Some(section) = render_memory_stores(memory_stores) {
        append_system_section(&mut system, &section);
    }
    if !deferred_summary.is_empty() {
        append_system_section(&mut system, deferred_summary);
    }
    system
}

/// Derives a provider-neutral message history from committed canonical events.
///
/// Tool calls without a canonical `agent.tool_result` are an error; recovery must
/// materialize or close them before a new model request is assembled.
pub fn derive_model_context(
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
pub fn derive_model_context_with_mcp(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<crate::mcp_types::McpDiscoveredTool>>,
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_resources(
        events,
        snapshot,
        thread_id,
        attempts,
        route_provider,
        route_model,
        discovered_mcp,
        &[],
    )
}

/// Derives the next model request after registering MCP tools and attached
/// memory store resources.
#[allow(clippy::too_many_arguments)]
pub fn derive_model_context_with_resources(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<crate::mcp_types::McpDiscoveredTool>>,
    memory_stores: &[MemoryStoreResource],
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_resources_and_checkpoint(
        events,
        snapshot,
        thread_id,
        attempts,
        route_provider,
        route_model,
        discovered_mcp,
        memory_stores,
        &[],
        None,
    )
}

/// Derives the next model request using explicit resources and checkpoint override.
///
/// When `checkpoint` is `None`, the newest `agent.thread_context_compacted` event in
/// `events` defines the projection boundary. Summarized events stay stored and immutable;
/// projection begins after `checkpoint.boundary_seq` with the summary prepended.
#[allow(clippy::too_many_arguments)]
pub fn derive_model_context_with_resources_and_checkpoint(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<crate::mcp_types::McpDiscoveredTool>>,
    memory_stores: &[MemoryStoreResource],
    skills: &[SkillResource],
    checkpoint: Option<&CompactionCheckpoint>,
) -> Result<ModelContext, HarnessError> {
    derive_model_context_with_resources_checkpoint_and_media(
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
    )
}

/// Derives the next model request with workspace-scoped resolved file media.
///
/// Keeps the eager legacy catalog and no deferred summary by default; use
/// [`derive_model_context_with_mcp_exposure`] to apply a frozen exposure plan.
#[allow(clippy::too_many_arguments)]
pub fn derive_model_context_with_resources_checkpoint_and_media(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<crate::mcp_types::McpDiscoveredTool>>,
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

/// Derives the next model request with resolved file media and a frozen MCP exposure plan.
///
/// Applies [`ToolCatalog::apply_mcp_exposure`] so only exposed MCP tools reach the model
/// (plus internal meta-tools when any server is deferred), and appends the plan's
/// deterministic deferred summary to the end of the system prompt when non-empty.
#[allow(clippy::too_many_arguments)]
pub fn derive_model_context_with_mcp_exposure(
    events: &[StoredEvent],
    snapshot: &Value,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    discovered_mcp: &BTreeMap<String, Vec<crate::mcp_types::McpDiscoveredTool>>,
    memory_stores: &[MemoryStoreResource],
    skills: &[SkillResource],
    checkpoint: Option<&CompactionCheckpoint>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
    mcp_exposure: &McpExposurePlan,
) -> Result<ModelContext, HarnessError> {
    let system = render_system(
        snapshot,
        memory_stores,
        skills,
        &mcp_exposure.deferred_summary,
    );
    let mut tools = ToolCatalog::from_snapshot_with_mcp(snapshot, discovered_mcp)?;
    tools.apply_mcp_exposure(mcp_exposure);
    let (checkpoint, anchor_floor_seq) = match checkpoint {
        // An explicit override is used right after committing a checkpoint in this step; every
        // event in `events` predates it, so any reported usage anchor counts summarized context.
        Some(checkpoint) => (Some(checkpoint.clone()), Some(i64::MAX)),
        None => latest_compaction_checkpoint_entry(events, thread_id)
            .map_or((None, None), |(checkpoint, seq)| {
                (Some(checkpoint), Some(seq))
            }),
    };
    let slice = match &checkpoint {
        Some(checkpoint) => {
            let start = events
                .iter()
                .position(|event| event.seq > checkpoint.boundary_seq)
                .unwrap_or(events.len());
            &events[start..]
        }
        None => events,
    };
    let results = tool_results(slice, thread_id, resolved_files);
    let anchor_source = select_usage_anchor(
        slice,
        thread_id,
        attempts,
        anchor_floor_seq,
        &system,
        &tools.tools,
    );
    let mut anchor_prefix = None;
    let mut messages = Vec::new();
    if let Some(checkpoint) = &checkpoint {
        messages.push(Message::user(format!(
            "# Conversation Summary\n\n{}",
            checkpoint.summary
        )));
        reinject_checkpoint_context(&mut messages, events, thread_id, checkpoint, resolved_files);
    }
    let mut index = 0usize;
    while index < slice.len() {
        let event = &slice[index];
        if let Some(thread) = &event.thread_id
            && thread != thread_id
        {
            index += 1;
            continue;
        }
        if anchor_source
            .as_ref()
            .is_some_and(|source| source.start_event_index == index)
        {
            anchor_prefix = Some(messages.len());
        }
        match event.event_type.as_str() {
            "user.message" => {
                let content = user_content(event.data.get("content"), resolved_files);
                if !content.is_empty() {
                    messages.push(Message::user_parts(content));
                }
                index += 1;
            }
            "user.define_outcome" => {
                if let Some(text) = crate::outcome::render_outcome_message(&event.data) {
                    messages.push(Message::user(text));
                }
                index += 1;
            }
            "agent.thread_message_received" => {
                // Only child threads receive delegated prompts (from_agent_name is omitted when
                // the sender is the primary thread); primary-thread received messages are
                // excluded because the matching delegate_to_agent tool_result carries the output.
                if event.data.get("from_agent_name").is_none() {
                    let content = user_content(event.data.get("content"), resolved_files);
                    if !content.is_empty() {
                        messages.push(Message::user_parts(content));
                    }
                }
                index += 1;
            }
            "system.message" => {
                let text = content_text(event.data.get("content"));
                if !text.is_empty() {
                    messages.push(Message::system(text));
                }
                index += 1;
            }
            "span.model_request_start" => {
                let (span_messages, next_index, assistant_added) = project_span(
                    slice,
                    index,
                    event.id.as_str(),
                    thread_id,
                    attempts,
                    route_provider,
                    route_model,
                    &results,
                )?;
                if assistant_added
                    && anchor_source
                        .as_ref()
                        .is_some_and(|source| source.start_event_index == index)
                    && let Some(prefix) = anchor_prefix.as_mut()
                {
                    *prefix += 1;
                }
                messages.extend(span_messages);
                index = next_index;
            }
            // Extension thinking content is display/audit data only and never model context.
            crate::events::RUNTIDE_THINKING_EVENT_TYPE => {
                index += 1;
            }
            _ => {
                index += 1;
            }
        }
    }
    let usage_anchor = anchor_source.and_then(|source| {
        anchor_prefix.map(|prefix_message_count| crate::budget::UsageAnchor {
            tokens: source.tokens,
            prefix_message_count,
        })
    });
    Ok(ModelContext {
        system,
        messages,
        tools,
        usage_anchor,
    })
}
