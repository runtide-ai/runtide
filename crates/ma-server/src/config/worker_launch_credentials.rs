// SPDX-License-Identifier: Apache-2.0

//! Launcher credential configuration, hashing, and constant-time matching.
//!
//! Accepted launcher credentials are reduced at startup to SHA-256 digests
//! plus stable per-line labels (`default`, `credential-2`, ...). Plaintext
//! values are never stored in configuration, logs, audit details, or responses.

use std::collections::HashSet;
use std::fmt;

use ma_store::identity::hash_secret;

use super::worker_launch::ENV_WORKER_LAUNCH_CREDENTIAL_FILE;
use super::{Config, ConfigError};

const PLAINTEXT_PREFIX: &str = "ma_lau_";
const PREHASH_PREFIX: &str = "sha256:";
const PLAINTEXT_SUFFIX_LEN: usize = 43;
const SHA256_HEX_LEN: usize = 64;

/// One accepted launcher credential: a stable label and its SHA-256 digest.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct LauncherCredential {
    label: String,
    digest: [u8; 32],
}

impl LauncherCredential {
    pub(crate) fn new(label: String, digest: [u8; 32]) -> Self {
        Self { label, digest }
    }

    pub(crate) fn label(&self) -> &str {
        &self.label
    }

    pub(crate) fn digest(&self) -> &[u8; 32] {
        &self.digest
    }
}

impl fmt::Debug for LauncherCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LauncherCredential")
            .field("label", &self.label)
            .field("digest", &"<redacted>")
            .finish()
    }
}

pub(super) fn parse_credential_value(value: &str) -> Result<[u8; 32], &'static str> {
    if let Some(hex_digest) = value.strip_prefix(PREHASH_PREFIX) {
        if hex_digest.len() != SHA256_HEX_LEN
            || !hex_digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err("a pre-hashed credential must be sha256:<64 hex characters>");
        }
        let bytes = hex::decode(hex_digest)
            .map_err(|_| "a pre-hashed credential must be sha256:<64 hex characters>")?;
        let digest: [u8; 32] = bytes
            .try_into()
            .map_err(|_| "a pre-hashed credential must be 32 bytes")?;
        return Ok(digest);
    }
    let Some(suffix) = value.strip_prefix(PLAINTEXT_PREFIX) else {
        return Err(
            "a credential must be a plaintext ma_lau_... value or sha256:<64 hex characters>",
        );
    };
    if suffix.len() != PLAINTEXT_SUFFIX_LEN
        || !suffix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(
            "a plaintext credential must be ma_lau_ followed by 43 url-safe base64 characters",
        );
    }
    hash_secret(value)
        .try_into()
        .map_err(|_| "credential hashing failed")
}

fn label_for_index(index: usize) -> String {
    if index == 0 {
        "default".to_owned()
    } else {
        format!("credential-{}", index + 1)
    }
}

pub(crate) fn parse_single_credential(value: &str) -> Result<Vec<LauncherCredential>, String> {
    let digest = parse_credential_value(value.trim()).map_err(str::to_owned)?;
    Ok(vec![LauncherCredential::new(label_for_index(0), digest)])
}

pub(crate) fn parse_credentials_text(text: &str) -> Result<Vec<LauncherCredential>, String> {
    let mut credentials = Vec::new();
    let mut seen = HashSet::new();
    for (index, raw_line) in text.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let line_number = index + 1;
        let digest = parse_credential_value(line)
            .map_err(|reason| format!("line {line_number}: {reason}"))?;
        if !seen.insert(digest) {
            return Err(format!("line {line_number}: duplicate launcher credential"));
        }
        let label = label_for_index(credentials.len());
        credentials.push(LauncherCredential::new(label, digest));
    }
    if credentials.is_empty() {
        return Err("credential file contains no credentials".to_owned());
    }
    Ok(credentials)
}

fn inspect_error_reason(error: &std::io::Error) -> String {
    use std::io::ErrorKind;
    match error.kind() {
        ErrorKind::PermissionDenied => "permission denied".to_owned(),
        ErrorKind::NotFound => "file not found".to_owned(),
        _ => "could not read credential file".to_owned(),
    }
}

fn credential_file_error(reason: impl Into<String>) -> ConfigError {
    ConfigError::Invalid {
        name: ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
        reason: reason.into(),
    }
}

async fn load_credential_file(path: &str) -> Result<Vec<LauncherCredential>, ConfigError> {
    let metadata = tokio::fs::symlink_metadata(path).await.map_err(|error| {
        credential_file_error(format!("{path}: {}", inspect_error_reason(&error)))
    })?;
    if metadata.file_type().is_symlink() {
        return Err(credential_file_error(format!(
            "{path}: must not be a symlink"
        )));
    }
    if !metadata.is_file() {
        return Err(credential_file_error(format!(
            "{path}: must be a regular file"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(credential_file_error(format!(
                "{path}: must not be accessible by group or others (mode 0600 or stricter)"
            )));
        }
    }
    let file = tokio::fs::File::open(path).await.map_err(|error| {
        credential_file_error(format!("{path}: {}", inspect_error_reason(&error)))
    })?;
    let opened = file.metadata().await.map_err(|error| {
        credential_file_error(format!("{path}: {}", inspect_error_reason(&error)))
    })?;
    if !opened.is_file() {
        return Err(credential_file_error(format!(
            "{path}: must be a regular file"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if opened.permissions().mode() & 0o077 != 0 {
            return Err(credential_file_error(format!(
                "{path}: must not be accessible by group or others (mode 0600 or stricter)"
            )));
        }
    }
    use tokio::io::AsyncReadExt;
    let mut contents = String::new();
    let mut file = file;
    file.read_to_string(&mut contents).await.map_err(|error| {
        credential_file_error(format!("{path}: {}", inspect_error_reason(&error)))
    })?;
    parse_credentials_text(&contents)
        .map_err(|reason| credential_file_error(format!("{path}: {reason}")))
}

#[allow(deprecated)]
pub(super) fn verify_digest(presented: &[u8], digest: &[u8; 32]) -> bool {
    ring::constant_time::verify_slices_are_equal(presented, digest).is_ok()
}

pub(super) fn match_credential<'a, F>(
    presented: &[u8],
    credentials: &'a [LauncherCredential],
    verify: F,
) -> Option<&'a LauncherCredential>
where
    F: Fn(&[u8], &[u8; 32]) -> bool,
{
    let mut matched = None;
    for credential in credentials {
        if verify(presented, credential.digest()) {
            matched = Some(credential);
        }
    }
    matched
}

pub(crate) fn authenticate_launcher(
    credentials: &[LauncherCredential],
    presented: &str,
) -> Option<String> {
    if credentials.is_empty() || presented.trim().is_empty() {
        return None;
    }
    let digest = hash_secret(presented);
    match_credential(&digest, credentials, verify_digest)
        .map(|credential| credential.label().to_owned())
}

impl Config {
    pub(crate) async fn load_worker_launch_credentials(&mut self) -> Result<(), ConfigError> {
        let Some(path) = self.worker_launch.credential_file.clone() else {
            return Ok(());
        };
        let credentials = load_credential_file(&path).await?;
        self.worker_launch.set_launcher_credentials(credentials);
        Ok(())
    }
}
