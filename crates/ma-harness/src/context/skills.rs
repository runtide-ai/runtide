// SPDX-License-Identifier: Apache-2.0

//! Deterministic skill catalog rendering for the native system prompt.

/// Skill metadata rendered into the native system prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillResource {
    /// Human-readable skill name.
    pub name: String,
    /// Skill description shown to the model.
    pub description: String,
    /// Workspace-relative path to the skill's `SKILL.md` entrypoint.
    pub location: String,
}

const MAX_SKILL_DESCRIPTION_CHARS: usize = 1024;

fn normalize_text(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_owned();
    }
    let mut truncated: String = value.chars().take(max_chars.saturating_sub(3)).collect();
    truncated.push_str("...");
    truncated
}

fn escape_xml(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

/// Renders the skill catalog section appended to the native system prompt.
///
/// Returns `None` when no skills are available. Entries are sorted by
/// `(name, location, description)` so the prompt prefix is byte-stable across
/// turns and independent of declaration order.
pub(super) fn render_skill_section(skills: &[SkillResource]) -> Option<String> {
    if skills.is_empty() {
        return None;
    }
    let mut ordered: Vec<&SkillResource> = skills.iter().collect();
    ordered.sort_by(|left, right| {
        (
            left.name.as_str(),
            left.location.as_str(),
            left.description.as_str(),
        )
            .cmp(&(
                right.name.as_str(),
                right.location.as_str(),
                right.description.as_str(),
            ))
    });
    let mut section = String::from("# Skills\n\n");
    section.push_str(
        "The following skills are available in the session workspace. When a task matches a skill's description, read its SKILL.md file before applying it.\n\n<available_skills>\n",
    );
    for skill in ordered {
        let name = normalize_text(&skill.name);
        let name = if name.is_empty() {
            "skill".to_owned()
        } else {
            name
        };
        let description = normalize_text(&skill.description);
        let description = if description.is_empty() {
            name.clone()
        } else {
            description
        };
        let description = truncate_chars(&description, MAX_SKILL_DESCRIPTION_CHARS);
        section.push_str("  <skill>\n    <name>");
        section.push_str(&escape_xml(&name));
        section.push_str("</name>\n    <description>");
        section.push_str(&escape_xml(&description));
        section.push_str("</description>\n    <location>");
        section.push_str(&escape_xml(&skill.location));
        section.push_str("</location>\n  </skill>\n");
    }
    section.push_str("</available_skills>");
    Some(section)
}
