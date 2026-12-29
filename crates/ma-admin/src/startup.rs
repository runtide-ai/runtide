// SPDX-License-Identifier: Apache-2.0

//! Testable CLI and startup helpers shared by the `ma-server` binary.

use clap::{Args, Parser, Subcommand};
use thiserror::Error;

/// CLI resolution errors.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CliError {
    /// The required workspace name flag was omitted.
    #[error("--workspace-name is required")]
    MissingWorkspaceName,
    /// No API key was supplied via flags or environment.
    #[error("--api-key or MA_API_KEY is required")]
    MissingAdminApiKey,
    /// The admin API base URL is malformed or uses an insecure scheme.
    #[error("invalid admin API base URL: {0}")]
    InvalidBaseUrl(String),
    /// A serve-only flag was combined with an administrative subcommand.
    #[error("{0} is only valid when serving (omit the subcommand)")]
    ServeOnlyFlag(&'static str),
}

// Running with no subcommand serves the HTTP API. Every option overrides
// itself so a repeated flag keeps the historical last-wins semantics
// instead of erroring.
/// ma-server — Anthropic Managed Agents compatible API server
#[derive(Debug, Parser)]
#[command(name = "ma-server")]
pub struct Cli {
    /// Path to a TOML configuration file (overrides MA_CONFIG_FILE and runtide.toml)
    #[arg(long, global = true, value_name = "path", overrides_with = "config")]
    pub config: Option<String>,
    /// Allow serve startup to relax the database isolation profile marker to the
    /// configured weaker profile (recorded in marker metadata and operational logs)
    #[arg(long, global = true)]
    pub allow_isolation_profile_relaxation: bool,
    /// Administrative operation to run; omit to serve the API
    #[command(subcommand)]
    pub command: Option<Command>,
}

impl Cli {
    /// Rejects serve-only flags combined with administrative subcommands.
    ///
    /// # Errors
    ///
    /// Returns [`CliError::ServeOnlyFlag`] when
    /// `--allow-isolation-profile-relaxation` is supplied with a subcommand.
    pub fn validate(&self) -> Result<(), CliError> {
        if self.command.is_some() && self.allow_isolation_profile_relaxation {
            return Err(CliError::ServeOnlyFlag(
                "--allow-isolation-profile-relaxation",
            ));
        }
        Ok(())
    }
}

/// One-shot administrative commands parsed from the CLI.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Apply pending database migrations and exit
    Migrate,
    /// Validate remaining `NOT VALID` foreign key constraints and exit
    ValidateConstraints,
    /// Reapply recorded deletion tombstones and exit
    ReplayTombstones,
    /// Provision a workspace and print one API key once
    Bootstrap(BootstrapCli),
    /// Manage workspace API keys through the admin API
    ApiKey(ApiKeyCli),
    /// Manage environment keys through the admin API
    EnvKey(EnvKeyCli),
    /// Read or rename workspaces through the admin API
    Workspace(WorkspaceCli),
    /// Alias canonical admin API commands as `admin <api-key|env-key|workspace>`
    Admin {
        /// Admin API command to run
        #[command(subcommand)]
        command: AdminCommand,
    },
    /// Inspect effective configuration and validate deployment-profile rules
    Config {
        /// Configuration inspection action
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Run one-shot configuration, path, connectivity, and schema diagnostics
    Doctor(DoctorCli),
}

/// Subcommands under `ma-server config`.
#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Load configuration, run runtime validation, and print effective settings
    Check(ConfigCheckCli),
}

/// Flags accepted after `config check`.
#[derive(Debug, Args)]
pub struct ConfigCheckCli {
    /// Include descriptions, actionable remediation, and security warnings
    #[arg(long)]
    pub explain: bool,
}

/// Flags accepted after `doctor`.
#[derive(Debug, Args)]
pub struct DoctorCli {
    /// Emit machine-readable JSON
    #[arg(long)]
    pub json: bool,
    /// Exit nonzero when any check reports a warning
    #[arg(long)]
    pub strict: bool,
}

/// Admin API aliases for `api-key`, `env-key`, and `workspace`.
#[derive(Debug, Subcommand)]
pub enum AdminCommand {
    /// Manage workspace API keys through the admin API
    ApiKey(ApiKeyCli),
    /// Manage environment keys through the admin API
    EnvKey(EnvKeyCli),
    /// Read or rename workspaces through the admin API
    Workspace(WorkspaceCli),
}

/// Resolved arguments for `ma-server bootstrap`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapArgs {
    /// Name of the workspace to create.
    pub workspace_name: String,
    /// Whether to issue an admin API key.
    pub admin: bool,
}

/// CLI flags accepted after `bootstrap`.
#[derive(Debug, Args)]
pub struct BootstrapCli {
    /// Name of the workspace to create
    #[arg(long, value_name = "name", overrides_with = "workspace_name")]
    pub workspace_name: Option<String>,
    /// Issue an admin-scoped API key
    #[arg(long)]
    pub admin: bool,
}

impl BootstrapCli {
    /// Resolves parsed flags into [`BootstrapArgs`].
    pub fn resolve(self) -> Result<BootstrapArgs, CliError> {
        Ok(BootstrapArgs {
            workspace_name: self.workspace_name.ok_or(CliError::MissingWorkspaceName)?,
            admin: self.admin,
        })
    }
}

/// Flags accepted after `api-key <create|revoke>`.
#[derive(Debug, Args)]
pub struct ApiKeyCli {
    /// Action to perform: `create` or `revoke`
    pub action: Option<String>,
    /// Assert the authenticated workspace ID before issuing or revoking keys
    #[arg(long, value_name = "id", overrides_with = "workspace_id")]
    pub workspace_id: Option<String>,
    /// Key to revoke
    #[arg(long, value_name = "id", overrides_with = "key_id")]
    pub key_id: Option<String>,
    /// Grant `workspace_admin` scopes to a created key
    #[arg(long)]
    pub admin: bool,
    /// Omit `workspace_write` scopes from a created key
    #[arg(long)]
    pub read_only: bool,
    /// Comma-separated scope list for a created key
    #[arg(long, value_name = "scopes", overrides_with = "scopes")]
    pub scopes: Option<String>,
    /// Admin API base URL (MA_BASE_URL; default http://127.0.0.1:8080)
    #[arg(long, value_name = "url", overrides_with = "base_url")]
    pub base_url: Option<String>,
    /// Admin API key on argv (MA_API_KEY is preferred)
    #[arg(long, value_name = "ma_...", overrides_with = "api_key")]
    pub api_key: Option<String>,
}

/// Flags accepted after `env-key <create|revoke>`.
#[derive(Debug, Args)]
pub struct EnvKeyCli {
    /// Action to perform: `create` or `revoke`
    pub action: Option<String>,
    /// Environment to manage keys for
    #[arg(long, value_name = "id", overrides_with = "environment_id")]
    pub environment_id: Option<String>,
    /// Assert the authenticated workspace ID before managing environment keys
    #[arg(long, value_name = "id", overrides_with = "workspace_id")]
    pub workspace_id: Option<String>,
    /// Key to revoke
    #[arg(long, value_name = "id", overrides_with = "key_id")]
    pub key_id: Option<String>,
    /// Admin API base URL (MA_BASE_URL; default http://127.0.0.1:8080)
    #[arg(long, value_name = "url", overrides_with = "base_url")]
    pub base_url: Option<String>,
    /// Admin API key on argv (MA_API_KEY is preferred)
    #[arg(long, value_name = "ma_...", overrides_with = "api_key")]
    pub api_key: Option<String>,
}

/// Flags accepted after `workspace <get|update-name>`.
#[derive(Debug, Args)]
pub struct WorkspaceCli {
    /// Action to perform: `get` or `update-name`
    pub action: Option<String>,
    /// Assert the authenticated workspace ID before reading or renaming
    #[arg(long, value_name = "id", overrides_with = "workspace_id")]
    pub workspace_id: Option<String>,
    /// New workspace name for `update-name`
    #[arg(long, value_name = "name", overrides_with = "name")]
    pub name: Option<String>,
    /// Admin API base URL (MA_BASE_URL; default http://127.0.0.1:8080)
    #[arg(long, value_name = "url", overrides_with = "base_url")]
    pub base_url: Option<String>,
    /// Admin API key on argv (MA_API_KEY is preferred)
    #[arg(long, value_name = "ma_...", overrides_with = "api_key")]
    pub api_key: Option<String>,
}

/// Resolved admin CLI connection settings.
#[derive(Debug, Clone)]
pub struct AdminCli {
    /// Normalized server base URL.
    pub base_url: String,
    /// API key used for admin requests.
    pub api_key: secrecy::SecretString,
}

fn validate_admin_base_url(value: &str) -> Result<(), CliError> {
    let parsed =
        url::Url::parse(value).map_err(|error| CliError::InvalidBaseUrl(error.to_string()))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(CliError::InvalidBaseUrl(
            "must be an http or https URL without credentials, query, or fragment".to_owned(),
        ));
    }
    if parsed.scheme() == "http" {
        let loopback = match parsed.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
            None => false,
        };
        if !loopback {
            return Err(CliError::InvalidBaseUrl(
                "plaintext http is allowed only for loopback addresses; use https".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Resolves explicit, environment, and default admin CLI connection settings.
pub fn resolve_admin_cli(
    base_url: Option<String>,
    api_key: Option<String>,
    env_base_url: Option<String>,
    env_api_key: Option<String>,
) -> Result<AdminCli, CliError> {
    let base_url = base_url
        .or(env_base_url)
        .unwrap_or_else(|| "http://127.0.0.1:8080".to_owned());
    let base_url = base_url.trim().trim_end_matches('/').to_owned();
    validate_admin_base_url(&base_url)?;
    let api_key = api_key
        .or(env_api_key)
        .filter(|value| !value.trim().is_empty())
        .ok_or(CliError::MissingAdminApiKey)?;
    Ok(AdminCli {
        base_url,
        api_key: secrecy::SecretString::from(api_key),
    })
}

#[cfg(test)]
mod tests;
