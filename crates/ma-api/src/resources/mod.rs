// SPDX-License-Identifier: Apache-2.0

//! Request bodies and validation rules for the resource endpoints.

mod agent_tool_web;
mod agent_tools;
mod agents;
mod common;
mod complete;
mod credentials;
mod deployments;
mod dreams;
mod environments;
mod memory;
mod multiagent;
mod skills;
mod tunnels;
mod user_profiles;
mod vaults;

#[cfg(test)]
mod tests;

pub use agent_tools::{
    BUILTIN_TOOL_NAMES, CUSTOM_TOOL_NAME_PATTERN, MCP_META_TOOL_NAMES,
    RESERVED_ORCHESTRATION_TOOL_NAMES, is_mcp_meta_tool_name, is_orchestration_tool_name,
    is_valid_custom_tool_name,
};
pub use agents::{
    CreateAgentRequest, UpdateAgentRequest, normalize_model, validate_agent_mcp_references,
    validate_mcp_servers, validate_model, validate_skills, validate_tools,
};
pub use common::{
    AGENT_MEMORY_BETA, DREAMING_BETA, ListParams, MANAGED_AGENTS_BETA, MCP_TUNNELS_BETA,
    PINNED_SDK_ANTHROPIC_VERSION, SUPPORTED_ANTHROPIC_VERSION, format_timestamp,
    is_supported_anthropic_version, validate_async_tools, validate_execution_identity,
};
pub use complete::{
    CompleteMetadata, CompleteRequest, CompleteResponse, MAX_COMPLETE_USER_ID_CHARS,
};
pub use credentials::{CreateCredentialRequest, UpdateCredentialRequest, validate_credential_auth};
pub use deployments::{
    CreateDeploymentRequest, DeploymentAgentSelector, DeploymentScheduleParams,
    MAX_DEPLOYMENT_INITIAL_EVENTS, MAX_DEPLOYMENT_RESOURCES, MAX_DEPLOYMENT_VAULT_IDS,
    UpdateDeploymentRequest, parse_deployment_agent, run_error_auto_pauses, run_error_json,
};
pub use dreams::{
    CreateDreamRequest, DreamError, DreamInput, DreamInputRequest, DreamListResponse,
    DreamModelConfig, DreamModelConfigParams, DreamModelParams, DreamOutput, DreamResponse,
    DreamSpeed, DreamStatus, DreamType, DreamUsage, MAX_DREAM_INSTRUCTIONS_CHARS,
    MAX_DREAM_MODEL_ID_CHARS, ValidatedCreateDream,
};
pub use environments::{
    CreateEnvironmentRequest, UpdateEnvironmentRequest, validate_environment_config,
};
pub use memory::{
    CreateMemoryRequest, CreateMemoryStoreRequest, MAX_MEMORY_CONTENT_BYTES, UpdateMemoryRequest,
    UpdateMemoryStoreRequest, validate_content_sha256, validate_memory_path,
    validate_memory_path_prefix,
};
pub use multiagent::{
    MAX_AGENT_ID_CHARS, MAX_PREDEFINED_AGENTS, MULTIAGENT_TYPE_20261001,
    validate_multiagent_create, validate_multiagent_update,
};
pub use skills::{
    MAX_SKILL_BUNDLE_ENTRIES, MAX_SKILL_DISPLAY_TITLE_CHARS, MAX_SKILL_ENTRY_BYTES,
    MAX_SKILL_UNCOMPRESSED_BYTES, SkillBundleError, validate_skill_bundle,
};
pub use tunnels::{
    CreateTunnelCertificateRequest, CreateTunnelRequest, MAX_TUNNEL_CERTIFICATE_BYTES,
    MAX_TUNNEL_CERTIFICATES, MAX_TUNNEL_DISPLAY_NAME_CHARS, MAX_TUNNEL_ROTATE_REASON_CHARS,
    ParsedPemCertificate, ParsedTunnelCertificate, RotateTunnelTokenRequest,
    TunnelCertificateListResponse, TunnelCertificateResponse, TunnelCertificateType,
    TunnelListResponse, TunnelResponse, TunnelTokenResponse, TunnelTokenType, TunnelType,
    parse_tunnel_certificate_pem, parse_tunnel_certificate_pem_at,
};
pub use user_profiles::{
    CreateUserProfileRequest, EnrollmentCompleteResponse, EnrollmentContextResponse,
    EnrollmentProfileContext, EnrollmentUrlResponse, EnrollmentUrlType,
    MAX_USER_PROFILE_METADATA_KEY_CHARS, MAX_USER_PROFILE_METADATA_PAIRS,
    MAX_USER_PROFILE_METADATA_VALUE_CHARS, MAX_USER_PROFILE_TEXT_CHARS, TrustGrantStatus,
    UpdateUserProfileRequest, UserProfileEnrollmentStatus, UserProfileEnrollmentType,
    UserProfileListOrder, UserProfileListResponse, UserProfileRelationship, UserProfileResponse,
    UserProfileTrustGrant, UserProfileType, ValidatedCreateUserProfile, ValidatedUpdateUserProfile,
};
pub use vaults::{CreateVaultRequest, UpdateVaultRequest};
