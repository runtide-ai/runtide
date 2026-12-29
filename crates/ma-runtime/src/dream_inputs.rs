// SPDX-License-Identifier: Apache-2.0

//! Shared dream input-to-resource reference projection.

use ma_api::resources::DreamInput;
use ma_domain::authorization::ResourceType;

/// Projects dream memory-store and session inputs into authorization references.
#[must_use]
pub fn dream_input_references(inputs: &[DreamInput]) -> Vec<(ResourceType, String)> {
    let mut references = Vec::new();
    for input in inputs {
        match input {
            DreamInput::MemoryStore { memory_store_id } => {
                references.push((ResourceType::MemoryStore, memory_store_id.clone()));
            }
            DreamInput::Sessions { session_ids } => references.extend(
                session_ids
                    .iter()
                    .map(|session_id| (ResourceType::Session, session_id.clone())),
            ),
        }
    }
    references
}
