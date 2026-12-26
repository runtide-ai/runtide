// SPDX-License-Identifier: Apache-2.0

//! Prefixed, time-ordered resource identifiers.

use std::fmt;

/// Prefix identifying the resource family an identifier belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IdPrefix {
    /// Workspace owning every resource of one tenant.
    Workspace,
    /// Workspace API key record.
    ApiKey,
    /// Workspace principal record.
    Principal,
    /// Resource grant record.
    Grant,
    /// Harness model attempt record.
    ModelAttempt,
    /// Environment service key record.
    EnvironmentKey,
    /// Claim-bound session token record.
    SessionToken,
    /// Agent configuration.
    Agent,
    /// Environment configuration.
    Environment,
    /// Session.
    Session,
    /// Uploaded file.
    File,
    /// Memory store.
    MemoryStore,
    /// Memory inside a memory store.
    Memory,
    /// Immutable memory version.
    MemoryVersion,
    /// Skill.
    Skill,
    /// Immutable skill version.
    SkillVersion,
    /// Vault holding credentials.
    Vault,
    /// Credential inside a vault.
    Credential,
    /// Environment work item.
    Work,
    /// Session event.
    Event,
    /// Session thread.
    Thread,
    /// Resource attached to a session.
    SessionResource,
    /// Outcome definition and evaluation.
    Outcome,
    /// Deployment.
    Deployment,
    /// Deployment run.
    DeploymentRun,
    /// Dream memory-consolidation job.
    Dream,
    /// MCP tunnel.
    Tunnel,
    /// Connector token identifier for a tunnel.
    TunnelToken,
    /// CA certificate attached to a tunnel.
    TunnelCertificate,
    /// User profile.
    UserProfile,
    /// User profile enrollment URL record.
    UserProfileEnrollment,
    /// Environment worker launch request record.
    WorkerLaunch,
    /// Workspace invitation record.
    Invitation,
}

impl IdPrefix {
    /// Lowercase prefix string placed before the underscore.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "ws",
            Self::ApiKey => "key",
            Self::Principal => "prin",
            Self::Grant => "grnt",
            Self::ModelAttempt => "matt",
            Self::EnvironmentKey => "envkey",
            Self::SessionToken => "stok",
            Self::Agent => "agent",
            Self::Environment => "env",
            Self::Session => "sesn",
            Self::File => "file",
            Self::MemoryStore => "memstore",
            Self::Memory => "mem",
            Self::MemoryVersion => "memver",
            Self::Skill => "skill",
            Self::SkillVersion => "skillver",
            Self::Vault => "vlt",
            Self::Credential => "vcrd",
            Self::Work => "work",
            Self::Event => "sevt",
            Self::Thread => "sthr",
            Self::SessionResource => "sesrsc",
            Self::Outcome => "outc",
            Self::Deployment => "depl",
            Self::DeploymentRun => "drun",
            Self::Dream => "drm",
            Self::Tunnel => "tnl",
            Self::TunnelToken => "ttok",
            Self::TunnelCertificate => "tcrt",
            Self::UserProfile => "uprof",
            Self::UserProfileEnrollment => "upe",
            Self::WorkerLaunch => "launch",
            Self::Invitation => "invt",
        }
    }
}

impl fmt::Display for IdPrefix {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Generates a new `<prefix>_<32 hex characters>` identifier.
///
/// The UUIDv7 payload is time-ordered, so identifiers sort roughly by creation
/// time while remaining opaque to clients.
#[must_use]
pub fn new_id(prefix: IdPrefix) -> String {
    format!("{}_{}", prefix.as_str(), uuid::Uuid::now_v7().simple())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn display_matches_as_str() {
        let mut seen = BTreeSet::new();
        for prefix in [
            IdPrefix::Workspace,
            IdPrefix::ApiKey,
            IdPrefix::EnvironmentKey,
            IdPrefix::SessionToken,
            IdPrefix::Agent,
            IdPrefix::Environment,
            IdPrefix::Session,
            IdPrefix::File,
            IdPrefix::MemoryStore,
            IdPrefix::Memory,
            IdPrefix::MemoryVersion,
            IdPrefix::Skill,
            IdPrefix::SkillVersion,
            IdPrefix::Vault,
            IdPrefix::Credential,
            IdPrefix::Work,
            IdPrefix::Event,
            IdPrefix::Thread,
            IdPrefix::SessionResource,
            IdPrefix::Outcome,
            IdPrefix::Deployment,
            IdPrefix::DeploymentRun,
            IdPrefix::WorkerLaunch,
        ] {
            assert_eq!(prefix.to_string(), prefix.as_str());
            assert!(!prefix.as_str().is_empty());
            assert!(
                seen.insert(prefix.as_str()),
                "duplicate prefix {}",
                prefix.as_str()
            );
        }
    }

    #[test]
    fn upstream_resource_prefixes_match() {
        assert!(new_id(IdPrefix::Vault).starts_with("vlt_"));
        assert!(new_id(IdPrefix::Credential).starts_with("vcrd_"));
        assert!(new_id(IdPrefix::Deployment).starts_with("depl_"));
        assert!(new_id(IdPrefix::DeploymentRun).starts_with("drun_"));
    }

    #[test]
    fn generated_ids_are_prefixed_and_unique() {
        let mut seen = BTreeSet::new();
        for _ in 0..100 {
            let id = new_id(IdPrefix::Session);
            let suffix = id.strip_prefix("sesn_").expect("session prefix");
            assert_eq!(suffix.len(), 32, "{id}");
            assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
            assert!(seen.insert(id), "duplicate identifier generated");
        }
    }
}
