// SPDX-License-Identifier: Apache-2.0

//! Workspace path normalization and local shell path rewriting.
//!
//! Every sandbox exposes the workspace logical root at `/workspace`. Built-in file tools accept
//! workspace-relative paths or `/workspace/...` paths; other absolute paths are rejected. Mount
//! and internal hydration paths are API-absolute logical paths under the same root
//! (`/workspace/repo` and `/repo` both resolve to `repo`). The local shell runs on the worker's
//! host filesystem, so its `/workspace` path tokens are rewritten to the real sandbox root before
//! execution.

use std::path::{Component, Path};

const WORKSPACE_ROOT: &str = "/workspace";

/// Parses a file-tool path into root-relative UTF-8 components and a canonical display path.
pub(crate) fn normalize_tool_path(raw: &str) -> Result<(Vec<String>, String), String> {
    normalize_tool_path_parts(raw, false)
}

/// Parses a `glob`/`grep` search path; an empty path, `.`, or `/workspace` selects the root.
pub(crate) fn normalize_tool_search_path(raw: &str) -> Result<(Vec<String>, String), String> {
    if raw.is_empty() || raw == "." {
        return Ok((Vec::new(), String::new()));
    }
    normalize_tool_path_parts(raw, true)
}

fn normalize_tool_path_parts(raw: &str, allow_root: bool) -> Result<(Vec<String>, String), String> {
    if raw.is_empty() {
        return Err("path is required".to_owned());
    }
    if raw.contains('\0') {
        return Err("path must not contain NUL".to_owned());
    }
    let relative = if let Some(rest) = raw.strip_prefix(WORKSPACE_ROOT) {
        if rest.is_empty() || rest.starts_with('/') {
            rest.trim_start_matches('/')
        } else {
            return Err(tool_absolute_path_error(raw));
        }
    } else if raw.starts_with('/') {
        return Err(tool_absolute_path_error(raw));
    } else {
        raw
    };
    let (parts, display) = parse_components(relative, raw)?;
    if parts.is_empty() {
        if allow_root {
            return Ok((parts, display));
        }
        return Err(format!("path resolves to sandbox root: {raw}"));
    }
    Ok((parts, display))
}

fn tool_absolute_path_error(raw: &str) -> String {
    format!("path must be relative to the workspace or start with /workspace: {raw}")
}

/// Normalizes an API-absolute or relative mount/internal logical path to a root-relative display
/// path. `/workspace/repo`, `/repo`, and `repo` all normalize to `repo`; parent traversal is
/// rejected.
pub(crate) fn normalize_logical_path(raw: &str) -> Result<(Vec<String>, String), String> {
    if raw.is_empty() {
        return Err("path is required".to_owned());
    }
    if raw.contains('\0') {
        return Err("path must not contain NUL".to_owned());
    }
    let stripped = if raw == WORKSPACE_ROOT || raw.starts_with("/workspace/") {
        &raw[WORKSPACE_ROOT.len()..]
    } else {
        raw
    };
    let relative = stripped.trim_start_matches('/');
    let (parts, display) = parse_components(relative, raw)?;
    if parts.is_empty() {
        return Err(format!("path resolves to sandbox root: {raw}"));
    }
    Ok((parts, display))
}

fn parse_components(relative: &str, raw: &str) -> Result<(Vec<String>, String), String> {
    let mut parts = Vec::new();
    for component in Path::new(relative).components() {
        match component {
            Component::Normal(segment) => {
                parts.push(segment.to_string_lossy().into_owned());
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!("path escapes sandbox root: {raw}"));
            }
        }
    }
    let display = parts.join("/");
    Ok((parts, display))
}

/// Rewrites complete `/workspace` path tokens in a local shell command to the actual sandbox
/// root. Returns `None` when the command contains no such token.
///
/// A token starts at the beginning of the command or after whitespace, a quote, `=`, `:`, `(`,
/// `{`, `[`, `,`, `` ` ``, a common shell separator, or an operator inside a `${name...}` parameter
/// expansion, and ends at the end of the command or before `/`, whitespace, a quote, `,`, `:`, `=`,
/// `(`, `)`, `}` or `]`, or a common shell separator. That accepts parameter expansions and
/// array subscripts such as `${VAR:-/workspace}`, `${VAR#/workspace}`, and `arr[/workspace]`.
/// `/workspaces` and `/workspace2` are left untouched. A `/workspace` embedded after a mid-word
/// character is deliberately left untouched, including after `}` in `${VAR}/workspace` and after
/// a `#` outside `${...}`. When the root path contains characters that are not safe to insert
/// into an unquoted shell word, rewriting fails instead of quoting a possibly hostile path.
pub(crate) fn rewrite_workspace_paths(
    command: &str,
    root: &Path,
) -> Result<Option<String>, String> {
    const PREFIX: &[u8] = WORKSPACE_ROOT.as_bytes();
    let bytes = command.as_bytes();
    let mut output: Option<String> = None;
    let mut copied = 0usize;
    let mut index = 0usize;
    let mut root_text: Option<&str> = None;
    while index + PREFIX.len() <= bytes.len() {
        if !bytes[index..].starts_with(PREFIX)
            || !boundary_before(bytes, index)
            || !boundary_after(bytes, index + PREFIX.len())
        {
            index += 1;
            continue;
        }
        let root = match root_text {
            Some(root) => root,
            None => {
                let root = root
                    .to_str()
                    .filter(|root| {
                        root.chars().all(|character| {
                            character.is_ascii_alphanumeric()
                                || matches!(character, '/' | '.' | '_' | '-')
                        })
                    })
                    .ok_or_else(|| {
                        "cannot rewrite /workspace paths: the local sandbox root is not a \
                         shell-safe path; use a workspace-relative path instead"
                            .to_owned()
                    })?;
                root_text = Some(root);
                root
            }
        };
        let rewritten =
            output.get_or_insert_with(|| String::with_capacity(command.len() + root.len()));
        rewritten.push_str(&command[copied..index]);
        rewritten.push_str(root);
        copied = index + PREFIX.len();
        index = copied;
    }
    let Some(mut rewritten) = output else {
        return Ok(None);
    };
    rewritten.push_str(&command[copied..]);
    Ok(Some(rewritten))
}

fn boundary_before(bytes: &[u8], index: usize) -> bool {
    index == 0
        || matches!(
            bytes[index - 1],
            b' ' | b'\t'
                | b'\n'
                | b'\r'
                | b'\''
                | b'"'
                | b'='
                | b':'
                | b'('
                | b'`'
                | b';'
                | b'&'
                | b'|'
                | b'<'
                | b'>'
                | b'{'
                | b'['
                | b','
        )
        || parameter_expansion_operator(bytes, index)
}

/// Returns true when the character before `/workspace` at `index` belongs to the operator
/// sequence of a `${name...}` parameter expansion (`${VAR:-/workspace}`, `${VAR#/workspace}`,
/// `${VAR%%/workspace}`), so the following `/workspace` starts a complete token while a mid-word
/// operator such as `https://host/#/workspace` does not.
fn parameter_expansion_operator(bytes: &[u8], index: usize) -> bool {
    const OPERATORS: &[u8] = b":-+=?#%";
    if index == 0 || !OPERATORS.contains(&bytes[index - 1]) {
        return false;
    }
    let mut cursor = index - 1;
    while cursor > 0 && OPERATORS.contains(&bytes[cursor - 1]) {
        cursor -= 1;
    }
    let name_end = cursor;
    while cursor > 0 && (bytes[cursor - 1].is_ascii_alphanumeric() || bytes[cursor - 1] == b'_') {
        cursor -= 1;
    }
    cursor >= 2 && cursor < name_end && bytes[cursor - 1] == b'{' && bytes[cursor - 2] == b'$'
}

fn boundary_after(bytes: &[u8], index: usize) -> bool {
    index >= bytes.len()
        || matches!(
            bytes[index],
            b'/' | b' '
                | b'\t'
                | b'\n'
                | b'\r'
                | b'\''
                | b'"'
                | b'`'
                | b';'
                | b'&'
                | b'|'
                | b'<'
                | b'>'
                | b')'
                | b'('
                | b','
                | b':'
                | b'='
                | b'}'
                | b']'
        )
}
