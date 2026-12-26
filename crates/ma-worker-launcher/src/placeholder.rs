// SPDX-License-Identifier: Apache-2.0

//! Deterministic placeholder validation and substitution for provider argv
//! templates and `local-process` worker arguments.

use std::collections::BTreeMap;

use thiserror::Error;

/// Placeholder names accepted in provider argument templates.
pub const PLACEHOLDERS: [&str; 8] = [
    "launch_request_id",
    "environment_id",
    "workspace_id",
    "worker_id",
    "credential_file",
    "api_url",
    "image",
    "provider_ref",
];

/// Values substituted into an argument template.
///
/// Only the configured keys are present; a template that references a key
/// absent from the value set fails rendering instead of substituting an empty
/// string.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlaceholderValues {
    values: BTreeMap<&'static str, String>,
}

impl PlaceholderValues {
    /// Creates an empty value set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores one placeholder value.
    pub fn set(&mut self, key: &'static str, value: impl Into<String>) {
        self.values.insert(key, value.into());
    }

    /// Returns a stored value.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }
}

/// Placeholder validation or rendering errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PlaceholderError {
    /// A `{` was not closed by `}`.
    #[error("unclosed placeholder brace")]
    Unclosed,
    /// The placeholder name is not in the accepted set.
    #[error("unknown placeholder `{{{0}}}`")]
    Unknown(String),
    /// The placeholder is known but has no value for this operation.
    #[error("placeholder `{{{0}}}` is not available here")]
    Missing(&'static str),
    /// A substituted value is not label-safe or contains forbidden bytes.
    #[error("placeholder `{{{0}}}` value is not label-safe")]
    UnsafeValue(&'static str),
}

pub use ma_domain::worker_launch::is_label_safe;

/// Returns the known placeholder name for a token.
fn known(token: &str) -> Option<&'static str> {
    PLACEHOLDERS.iter().copied().find(|name| *name == token)
}

/// Whether a placeholder receives label validation when substituted.
fn requires_label(name: &'static str) -> bool {
    matches!(
        name,
        "launch_request_id" | "environment_id" | "workspace_id" | "worker_id" | "provider_ref"
    )
}

fn scan<F>(template: &str, mut on_placeholder: F) -> Result<(), PlaceholderError>
where
    F: FnMut(&'static str, &mut String) -> Result<(), PlaceholderError>,
{
    let bytes = template.as_bytes();
    let mut index = 0;
    let mut rendered = String::new();
    while index < bytes.len() {
        if bytes[index] == b'{' {
            if bytes.get(index + 1) == Some(&b'{') {
                rendered.push_str("{{");
                index += 2;
                continue;
            }
            let Some(offset) = template[index + 1..].find('}') else {
                return Err(PlaceholderError::Unclosed);
            };
            let close = index + 1 + offset;
            let token = &template[index + 1..close];
            if token.is_empty() || token.contains('{') {
                return Err(PlaceholderError::Unknown(token.chars().take(64).collect()));
            }
            let Some(name) = known(token) else {
                return Err(PlaceholderError::Unknown(token.chars().take(64).collect()));
            };
            on_placeholder(name, &mut rendered)?;
            index = close + 1;
        } else {
            let character = template[index..]
                .chars()
                .next()
                .ok_or(PlaceholderError::Unclosed)?;
            rendered.push(character);
            index += character.len_utf8();
        }
    }
    Ok(())
}

/// Lists the placeholders used by a template, in first-seen order.
pub fn template_placeholders(template: &str) -> Result<Vec<&'static str>, PlaceholderError> {
    let mut found = Vec::new();
    scan(template, |name, _| {
        if !found.contains(&name) {
            found.push(name);
        }
        Ok(())
    })?;
    Ok(found)
}

/// Validates placeholders in a template without rendering it.
pub fn validate_template(template: &str) -> Result<Vec<&'static str>, PlaceholderError> {
    template_placeholders(template)
}

/// Renders one placeholder inside a template.
fn render_placeholder(
    name: &'static str,
    values: &PlaceholderValues,
    rendered: &mut String,
) -> Result<(), PlaceholderError> {
    let Some(value) = values.get(name) else {
        return Err(PlaceholderError::Missing(name));
    };
    if value.contains('\0') {
        return Err(PlaceholderError::UnsafeValue(name));
    }
    if requires_label(name) && !is_label_safe(value) {
        return Err(PlaceholderError::UnsafeValue(name));
    }
    rendered.push_str(value);
    Ok(())
}

/// Renders a template into a rendered argument.
pub fn render_template(
    template: &str,
    values: &PlaceholderValues,
) -> Result<String, PlaceholderError> {
    let bytes = template.as_bytes();
    let mut index = 0;
    let mut rendered = String::with_capacity(template.len());
    while index < bytes.len() {
        if bytes[index] == b'{' {
            if bytes.get(index + 1) == Some(&b'{') {
                rendered.push_str("{{");
                index += 2;
                continue;
            }
            let Some(offset) = template[index + 1..].find('}') else {
                return Err(PlaceholderError::Unclosed);
            };
            let close = index + 1 + offset;
            let token = &template[index + 1..close];
            if token.is_empty() || token.contains('{') {
                return Err(PlaceholderError::Unknown(token.chars().take(64).collect()));
            }
            let Some(name) = known(token) else {
                return Err(PlaceholderError::Unknown(token.chars().take(64).collect()));
            };
            render_placeholder(name, values, &mut rendered)?;
            index = close + 1;
        } else {
            let character = template[index..]
                .chars()
                .next()
                .ok_or(PlaceholderError::Unclosed)?;
            rendered.push(character);
            index += character.len_utf8();
        }
    }
    Ok(rendered)
}

/// Renders a list of argument templates.
pub fn render_args(
    templates: &[String],
    values: &PlaceholderValues,
) -> Result<Vec<String>, PlaceholderError> {
    templates
        .iter()
        .map(|template| render_template(template, values))
        .collect()
}
