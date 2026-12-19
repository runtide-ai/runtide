// SPDX-License-Identifier: Apache-2.0

//! Host-side in-memory credential store scoped to one claim generation.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Mutex;

use base64::Engine;
use secrecy::{ExposeSecret, SecretString};

use super::{CredentialBinding, EgressCredentialProvider, EgressError};

/// Claim-generation identity that credentials are scoped to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressCredentialScope {
    /// Bound session id.
    pub session_id: String,
    /// Claimed work id.
    pub work_id: String,
    /// Claim generation that owns the credentials.
    pub claim_generation: u64,
}

/// In-memory host-side credential store.
///
/// Secrets are held only in this process's proxy memory for the claim generation and are dropped
/// (and zeroized by `SecretString`) when the store is cleared or dropped.
pub struct EgressCredentialStore {
    scope: EgressCredentialScope,
    secrets: Mutex<BTreeMap<String, SecretString>>,
}

impl fmt::Debug for EgressCredentialStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EgressCredentialStore")
            .field("scope", &self.scope)
            .field(
                "entries",
                &self.secrets.lock().map(|map| map.len()).unwrap_or(0),
            )
            .finish()
    }
}

impl EgressCredentialStore {
    /// Creates an empty store for `scope`.
    #[must_use]
    pub fn new(scope: EgressCredentialScope) -> Self {
        Self {
            scope,
            secrets: Mutex::new(BTreeMap::new()),
        }
    }

    /// The scope credentials in this store are bound to.
    #[must_use]
    pub fn scope(&self) -> &EgressCredentialScope {
        &self.scope
    }

    /// Inserts or replaces the secret for one validated credential binding.
    pub fn insert(
        &self,
        binding: &CredentialBinding,
        secret: SecretString,
    ) -> Result<(), EgressError> {
        let mut secrets = self.lock_secrets();
        secrets.insert(binding.credential_id().to_owned(), secret);
        Ok(())
    }

    /// Removes one credential binding.
    pub fn remove(&self, credential_id: &str) {
        let mut secrets = self.lock_secrets();
        secrets.remove(credential_id);
    }

    /// Drops every credential held by this store.
    pub fn clear(&self) {
        let mut secrets = self.lock_secrets();
        secrets.clear();
    }

    /// Number of credentials currently held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock_secrets().len()
    }

    /// Whether no credentials are held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock_secrets().is_empty()
    }

    fn lock_secrets(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, SecretString>> {
        self.secrets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl EgressCredentialProvider for EgressCredentialStore {
    fn resolve(&self, binding: &CredentialBinding) -> Result<SecretString, EgressError> {
        let secrets = self.lock_secrets();
        let Some(secret) = secrets.get(binding.credential_id()) else {
            return Err(EgressError::CredentialUnavailable);
        };
        Ok(SecretString::from(secret.expose_secret().to_owned()))
    }
}

/// Formats a Git HTTP Basic authorization header value as a secret string.
#[must_use]
pub fn basic_authorization_secret(username: &str, password: &str) -> SecretString {
    let encoded = base64::engine::general_purpose::STANDARD
        .encode(format!("{username}:{password}").as_bytes());
    SecretString::from(format!("Basic {encoded}"))
}

/// Builds the git resource credential binding id for one session resource.
pub fn git_resource_credential_id(resource_id: &str) -> String {
    format!("git:{resource_id}")
}
