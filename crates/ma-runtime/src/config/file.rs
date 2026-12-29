// SPDX-License-Identifier: Apache-2.0

//! Declarative TOML-subset configuration file parsing.
//!
//! The schema is flat: top-level `key = value` entries where values are quoted
//! strings, booleans, integers, or floats. Each documented key maps to the
//! matching existing `MA_*` environment variable so file and environment
//! layers share the same parser and validation rules.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::schema::spec_for_key;
use super::*;

/// Parsed configuration file values keyed by their canonical environment variable.
#[derive(Debug, Clone)]
pub(crate) struct ConfigFile {
    path: PathBuf,
    values: BTreeMap<&'static str, String>,
    warning: Option<String>,
}

impl ConfigFile {
    /// Parses the supported flat TOML subset.
    pub(crate) fn parse(path: PathBuf, contents: &str) -> Result<Self, ConfigError> {
        let mut values = BTreeMap::new();
        let contents = contents.strip_prefix('\u{feff}').unwrap_or(contents);
        for (index, line) in contents.lines().enumerate() {
            let line_number = index + 1;
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if trimmed.starts_with('[') {
                return Err(file_error(
                    &path,
                    line_number,
                    "table headers are not supported; use top-level `key = value` entries",
                ));
            }
            let Some((raw_key, raw_value)) = trimmed.split_once('=') else {
                return Err(file_error(&path, line_number, "expected `key = value`"));
            };
            let key = raw_key.trim();
            if key.is_empty() {
                return Err(file_error(
                    &path,
                    line_number,
                    "missing configuration key before `=`",
                ));
            }
            let Some(spec) = spec_for_key(key) else {
                return Err(file_error(
                    &path,
                    line_number,
                    format!(
                        "unknown configuration key `{key}`; supported keys are documented in docs/architecture.md"
                    ),
                ));
            };
            if values.contains_key(spec.env) {
                return Err(file_error(
                    &path,
                    line_number,
                    format!("duplicate configuration key `{key}`"),
                ));
            }
            let value = parse_value(&path, line_number, raw_value)?;
            values.insert(spec.env, value);
        }
        Ok(Self {
            path,
            values,
            warning: None,
        })
    }

    /// Reads and parses a configuration file asynchronously.
    pub(crate) async fn read(path: PathBuf) -> Result<Self, ConfigError> {
        let metadata = tokio::fs::symlink_metadata(&path)
            .await
            .map_err(|error| read_error(&path, &error))?;
        if metadata.file_type().is_symlink() {
            return Err(ConfigError::ConfigFile {
                path: path.display().to_string(),
                reason: "configuration file must not be a symlink".to_owned(),
            });
        }
        if !metadata.is_file() {
            return Err(ConfigError::ConfigFile {
                path: path.display().to_string(),
                reason: "configuration file must be a regular file".to_owned(),
            });
        }
        #[cfg(unix)]
        let warning = {
            use std::os::unix::fs::PermissionsExt;
            let mode = metadata.permissions().mode();
            (!ma_domain::worker_contract::mode_allows_only_owner(mode)).then(|| {
                format!(
                    "configuration file {} is accessible by group or others (mode {:04o}); restrict to 0600 because it may contain secrets",
                    path.display(),
                    mode & 0o777
                )
            })
        };
        #[cfg(not(unix))]
        let warning: Option<String> = None;
        let contents = tokio::fs::read_to_string(&path)
            .await
            .map_err(|error| read_error(&path, &error))?;
        let mut file = Self::parse(path, &contents)?;
        file.warning = warning;
        Ok(file)
    }

    pub(crate) fn warning(&self) -> Option<&str> {
        self.warning.as_deref()
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn get(&self, env_name: &str) -> Option<&str> {
        self.values.get(env_name).map(String::as_str)
    }
}

fn file_error(path: &Path, line: usize, reason: impl Into<String>) -> ConfigError {
    ConfigError::ConfigFile {
        path: path.display().to_string(),
        reason: format!("line {line}: {}", reason.into()),
    }
}

fn read_error(path: &Path, error: &std::io::Error) -> ConfigError {
    use std::io::ErrorKind;
    let reason = match error.kind() {
        ErrorKind::NotFound => "file not found",
        ErrorKind::PermissionDenied => "permission denied",
        _ => "could not read configuration file",
    };
    ConfigError::ConfigFile {
        path: path.display().to_string(),
        reason: reason.to_owned(),
    }
}

fn parse_value(path: &Path, line: usize, raw: &str) -> Result<String, ConfigError> {
    let value = raw.trim();
    if value.is_empty() {
        return Err(file_error(path, line, "missing value after `=`"));
    }
    if let Some(rest) = value.strip_prefix('"') {
        return parse_basic_string(path, line, rest);
    }
    if let Some(rest) = value.strip_prefix('\'') {
        return parse_literal_string(path, line, rest);
    }
    let token = match value.find('#') {
        Some(index)
            if index == 0
                || value[..index]
                    .chars()
                    .last()
                    .is_some_and(char::is_whitespace) =>
        {
            value[..index].trim()
        }
        _ => value,
    };
    if token.is_empty() {
        return Err(file_error(path, line, "missing value after `=`"));
    }
    parse_bare_value(path, line, token)
}

fn parse_basic_string(path: &Path, line: usize, rest: &str) -> Result<String, ConfigError> {
    let mut out = String::new();
    let mut chars = rest.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                let trailing = chars.as_str().trim();
                if trailing.is_empty() || trailing.starts_with('#') {
                    return Ok(out);
                }
                return Err(file_error(
                    path,
                    line,
                    "unexpected characters after closing quote",
                ));
            }
            '\\' => {
                let escaped = chars.next().ok_or_else(|| {
                    file_error(path, line, "unterminated escape sequence in string")
                })?;
                match escaped {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    'b' => out.push('\u{0008}'),
                    'f' => out.push('\u{000c}'),
                    'u' => out.push(take_unicode_escape(&mut chars, 4, path, line)?),
                    'U' => out.push(take_unicode_escape(&mut chars, 8, path, line)?),
                    _ => {
                        return Err(file_error(
                            path,
                            line,
                            "unsupported escape sequence in string",
                        ));
                    }
                }
            }
            other => out.push(other),
        }
    }
    Err(file_error(path, line, "unterminated string value"))
}

fn take_unicode_escape(
    chars: &mut std::str::Chars<'_>,
    digits: usize,
    path: &Path,
    line: usize,
) -> Result<char, ConfigError> {
    let mut value = 0u32;
    for _ in 0..digits {
        let ch = chars
            .next()
            .ok_or_else(|| file_error(path, line, "incomplete unicode escape in string"))?;
        let digit = ch
            .to_digit(16)
            .ok_or_else(|| file_error(path, line, "invalid unicode escape in string"))?;
        value = value.saturating_mul(16).saturating_add(digit);
    }
    char::from_u32(value)
        .ok_or_else(|| file_error(path, line, "unicode escape is not a valid character"))
}

fn parse_literal_string(path: &Path, line: usize, rest: &str) -> Result<String, ConfigError> {
    let Some((value, trailing)) = rest.split_once('\'') else {
        return Err(file_error(path, line, "unterminated string value"));
    };
    let trailing = trailing.trim();
    if trailing.is_empty() || trailing.starts_with('#') {
        return Ok(value.to_owned());
    }
    Err(file_error(
        path,
        line,
        "unexpected characters after closing quote",
    ))
}

fn parse_bare_value(path: &Path, line: usize, token: &str) -> Result<String, ConfigError> {
    if matches!(token, "true" | "false") {
        return Ok(token.to_owned());
    }
    if is_integer_token(token) || is_float_token(token) {
        return Ok(token.to_owned());
    }
    Err(file_error(
        path,
        line,
        "unsupported value; expected a quoted string, boolean, or number",
    ))
}

fn is_integer_token(token: &str) -> bool {
    let digits = token.strip_prefix(['+', '-']).unwrap_or(token);
    !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && (token.parse::<i64>().is_ok() || token.parse::<u64>().is_ok())
}

fn is_float_token(token: &str) -> bool {
    (token.contains('.') || token.contains(['e', 'E']))
        && token.parse::<f64>().is_ok_and(f64::is_finite)
}
