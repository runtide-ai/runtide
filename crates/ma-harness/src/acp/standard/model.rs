// SPDX-License-Identifier: Apache-2.0

//! Stable ACP session config-option model selection.

use super::request_frame;
use crate::acp::protocol::{AcpProtocolError, JsonRpcFrame, RequestId};
use agent_client_protocol_schema::v1::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectOptions, SessionConfigValueId, SessionId, SetSessionConfigOptionRequest,
};

fn protocol_error(message: impl Into<String>) -> AcpProtocolError {
    AcpProtocolError::Malformed(message.into())
}

/// Builds the stable standard ACP `session/set_config_option` request for a requested model
/// only when `session/new` advertised a `Model`-category select option containing that value.
///
/// Returns `Ok(None)` when the Agent does not advertise model selection, does not offer the
/// requested model id, or already has it selected; callers keep the Agent default in that case.
pub fn build_set_model_request(
    id: RequestId,
    session_id: &SessionId,
    config_options: &[SessionConfigOption],
    model: &str,
) -> Result<Option<JsonRpcFrame>, AcpProtocolError> {
    if model.trim().is_empty() {
        return Ok(None);
    }
    for option in config_options {
        let is_model = option.category.as_ref() == Some(&SessionConfigOptionCategory::Model)
            || option.id.0.as_ref() == "model";
        if !is_model {
            continue;
        }
        let SessionConfigKind::Select(select) = &option.kind else {
            continue;
        };
        if select.current_value.0.as_ref() == model {
            return Ok(None);
        }
        if !select_options_contain(&select.options, model) {
            continue;
        }
        let request = SetSessionConfigOptionRequest::new(
            session_id.clone(),
            option.id.clone(),
            SessionConfigOptionValue::from(SessionConfigValueId::new(model)),
        );
        let params = serde_json::to_value(request).map_err(|error| {
            protocol_error(format!("encode ACP session/set_config_option: {error}"))
        })?;
        return Ok(Some(request_frame(id, "session/set_config_option", params)));
    }
    Ok(None)
}

fn select_options_contain(options: &SessionConfigSelectOptions, model: &str) -> bool {
    match options {
        SessionConfigSelectOptions::Ungrouped(items) => {
            items.iter().any(|item| item.value.0.as_ref() == model)
        }
        SessionConfigSelectOptions::Grouped(groups) => groups.iter().any(|group| {
            group
                .options
                .iter()
                .any(|item| item.value.0.as_ref() == model)
        }),
        _ => false,
    }
}
