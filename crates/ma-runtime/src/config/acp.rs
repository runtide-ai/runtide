// SPDX-License-Identifier: Apache-2.0

//! Typed configuration parsing for configured ACP Lane A harness drivers.

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use ma_harness::acp::{
    AcpPermissionMode, DEFAULT_ACP_TURN_TIMEOUT_SECONDS, DEFAULT_STDIO_IDLE_TTL_SECONDS,
    DEFAULT_STDIO_MAX_PROCESSES, DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS,
    MAX_ACP_TURN_TIMEOUT_SECONDS,
};
use ma_harness::driver::HarnessCapabilities;
use secrecy::SecretString;
use serde::Deserialize;

use super::ConfigError;
use super::harness::ENV_ACP_HARNESSES_JSON;

/// Resolved ACP harness transport configuration.
#[derive(Clone)]
pub enum AcpHarnessTransportConfig {
    /// Stdio subprocess transport with its complete child environment.
    Stdio {
        /// Executable command.
        command: String,
        /// Command arguments.
        args: Vec<String>,
        /// Explicit child environment variables.
        env: BTreeMap<String, String>,
        /// Absolute session working directory.
        cwd: String,
        /// Standard permission response policy.
        permission_mode: AcpPermissionMode,
        /// Maximum persistent processes per isolation key.
        max_processes: usize,
        /// Maximum ACP sessions multiplexed per process; `0` forces ephemeral mode.
        max_sessions_per_process: usize,
        /// Idle TTL in seconds for cached session bindings and processes.
        idle_ttl_seconds: u64,
        /// Force one-shot per-step subprocess mode.
        ephemeral: bool,
        /// Explicitly share one trusted execution domain across workspaces.
        shared_trusted_execution_domain: bool,
    },
    /// HTTP JSON-RPC transport.
    Http {
        /// Endpoint URL.
        url: String,
        /// Optional bearer token.
        bearer_token: Option<SecretString>,
        /// Absolute session working directory.
        cwd: String,
        /// Standard permission response policy.
        permission_mode: AcpPermissionMode,
    },
}

impl fmt::Debug for AcpHarnessTransportConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdio {
                command,
                args,
                env,
                cwd,
                permission_mode,
                max_processes,
                max_sessions_per_process,
                idle_ttl_seconds,
                ephemeral,
                shared_trusted_execution_domain,
            } => formatter
                .debug_struct("Stdio")
                .field("command", command)
                .field("args_count", &args.len())
                .field("env_keys", &env.keys().collect::<Vec<_>>())
                .field("cwd", cwd)
                .field("permission_mode", permission_mode)
                .field("max_processes", max_processes)
                .field("max_sessions_per_process", max_sessions_per_process)
                .field("idle_ttl_seconds", idle_ttl_seconds)
                .field("ephemeral", ephemeral)
                .field(
                    "shared_trusted_execution_domain",
                    shared_trusted_execution_domain,
                )
                .finish(),
            Self::Http {
                url,
                bearer_token,
                cwd,
                permission_mode,
            } => formatter
                .debug_struct("Http")
                .field("url", &redacted_http_url(url))
                .field("bearer_token", &bearer_token.as_ref().map(|_| "<redacted>"))
                .field("cwd", cwd)
                .field("permission_mode", permission_mode)
                .finish(),
        }
    }
}

fn redacted_http_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut parsed) => {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);
            parsed.to_string()
        }
        Err(_) => "<unparseable>".to_owned(),
    }
}

/// One configured external ACP harness driver.
#[derive(Clone)]
pub struct AcpHarnessConfig {
    /// Registered driver identifier.
    pub id: String,
    /// Registered driver version.
    pub version: i32,
    /// Operator-facing description.
    pub description: String,
    /// Transport configuration.
    pub transport: AcpHarnessTransportConfig,
    /// Capabilities advertised by this driver.
    pub capabilities: HarnessCapabilities,
    /// Independent hard deadline in seconds for ACP setup and prompt phases.
    pub turn_timeout_seconds: u64,
}

impl fmt::Debug for AcpHarnessConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AcpHarnessConfig")
            .field("id", &self.id)
            .field("version", &self.version)
            .field("description", &self.description)
            .field("transport", &self.transport)
            .field("capabilities", &self.capabilities)
            .field("turn_timeout_seconds", &self.turn_timeout_seconds)
            .finish()
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHarness {
    id: String,
    #[serde(default = "default_version")]
    version: i32,
    #[serde(default)]
    description: String,
    transport: RawTransport,
    #[serde(default)]
    capabilities: RawCapabilities,
    #[serde(default = "default_turn_timeout_seconds")]
    turn_timeout_seconds: u64,
}

const fn default_version() -> i32 {
    1
}

const fn default_turn_timeout_seconds() -> u64 {
    DEFAULT_ACP_TURN_TIMEOUT_SECONDS
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum RawTransport {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(default)]
        env_allowlist: Vec<String>,
        cwd: Option<String>,
        #[serde(default)]
        permission_mode: Option<String>,
        #[serde(default)]
        max_processes: Option<usize>,
        #[serde(default)]
        max_sessions_per_process: Option<usize>,
        #[serde(default)]
        idle_ttl_seconds: Option<u64>,
        #[serde(default)]
        ephemeral: Option<bool>,
        #[serde(default)]
        shared_trusted_execution_domain: Option<bool>,
    },
    Http {
        url: String,
        #[serde(default)]
        bearer_token_env: Option<String>,
        #[serde(default)]
        bearer_token: Option<String>,
        cwd: Option<String>,
        #[serde(default)]
        permission_mode: Option<String>,
    },
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCapabilities {
    server_loop: Option<bool>,
    worker_tool_dispatch: Option<bool>,
    steering: Option<bool>,
    interrupt: Option<bool>,
    custom_tools: Option<bool>,
    tool_confirmation: Option<bool>,
    mcp_tools: Option<bool>,
    subagents: Option<bool>,
    compaction: Option<bool>,
}

impl RawCapabilities {
    fn into_capabilities(self) -> Result<HarnessCapabilities, ConfigError> {
        let unsupported = [
            ("worker_tool_dispatch", self.worker_tool_dispatch),
            ("steering", self.steering),
            ("custom_tools", self.custom_tools),
            ("tool_confirmation", self.tool_confirmation),
            ("mcp_tools", self.mcp_tools),
            ("subagents", self.subagents),
            ("compaction", self.compaction),
        ];
        if let Some((name, _)) = unsupported
            .into_iter()
            .find(|(_, enabled)| *enabled == Some(true))
        {
            return Err(invalid(format!(
                "ACP harness does not support capability {name}=true"
            )));
        }
        if self.server_loop == Some(false) {
            return Err(invalid("ACP harness requires server_loop=true"));
        }
        Ok(HarnessCapabilities {
            server_loop: true,
            worker_tool_dispatch: false,
            steering: false,
            interrupt: self.interrupt.unwrap_or(true),
            custom_tools: false,
            tool_confirmation: false,
            mcp_tools: false,
            mcp_tool_exposure: false,
            subagents: false,
            compaction: false,
        })
    }
}

pub(super) fn parse_acp_harnesses<F>(
    raw: Option<String>,
    lookup: &F,
) -> Result<Vec<AcpHarnessConfig>, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(raw) = raw.filter(|value| !value.trim().is_empty()) else {
        return Ok(Vec::new());
    };
    let parsed: Vec<RawHarness> =
        serde_json::from_str(&raw).map_err(|error| ConfigError::Invalid {
            name: ENV_ACP_HARNESSES_JSON,
            reason: format!(
                "invalid JSON ({:?} at line {}, column {})",
                error.classify(),
                error.line(),
                error.column()
            ),
        })?;
    let mut seen = HashSet::new();
    let mut harnesses = Vec::with_capacity(parsed.len());
    for entry in parsed {
        validate_identity(&entry.id, entry.version)?;
        if !seen.insert((entry.id.clone(), entry.version)) {
            return Err(invalid(format!(
                "duplicate ACP harness {}@{}",
                entry.id, entry.version
            )));
        }
        if entry.turn_timeout_seconds == 0 {
            return Err(invalid(
                "ACP harness turn_timeout_seconds must be at least 1",
            ));
        }
        if entry.turn_timeout_seconds > MAX_ACP_TURN_TIMEOUT_SECONDS {
            return Err(invalid(format!(
                "ACP harness turn_timeout_seconds must be at most {MAX_ACP_TURN_TIMEOUT_SECONDS}"
            )));
        }
        let transport = resolve_transport(entry.transport, lookup)?;
        let capabilities = entry.capabilities.into_capabilities()?;
        harnesses.push(AcpHarnessConfig {
            id: entry.id,
            version: entry.version,
            description: entry.description,
            transport,
            capabilities,
            turn_timeout_seconds: entry.turn_timeout_seconds,
        });
    }
    Ok(harnesses)
}

fn validate_identity(id: &str, version: i32) -> Result<(), ConfigError> {
    if id.trim().is_empty() || id.trim() != id || id.len() > 64 {
        return Err(invalid(
            "ACP harness id must be 1-64 characters without surrounding whitespace",
        ));
    }
    if version <= 0 {
        return Err(invalid("ACP harness version must be positive"));
    }
    if id == "native" && version == 1 {
        return Err(invalid(
            "ACP harness configuration must not override native@1",
        ));
    }
    Ok(())
}

fn resolve_transport<F>(
    transport: RawTransport,
    lookup: &F,
) -> Result<AcpHarnessTransportConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match transport {
        RawTransport::Stdio {
            command,
            args,
            mut env,
            env_allowlist,
            cwd,
            permission_mode,
            max_processes,
            max_sessions_per_process,
            idle_ttl_seconds,
            ephemeral,
            shared_trusted_execution_domain,
        } => {
            for name in env_allowlist {
                let name = name.trim();
                if name.is_empty() {
                    return Err(invalid("ACP env_allowlist entries must not be empty"));
                }
                if let Some(value) = lookup(name).filter(|value| !value.is_empty()) {
                    env.insert(name.to_owned(), value);
                }
            }
            if command.trim().is_empty() {
                return Err(invalid("ACP stdio command must not be empty"));
            }
            let cwd = cwd
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| invalid("ACP stdio cwd is required"))?;
            if !std::path::Path::new(&cwd).is_absolute() {
                return Err(invalid("ACP stdio cwd must be an absolute path"));
            }
            let max_processes = max_processes.unwrap_or(DEFAULT_STDIO_MAX_PROCESSES);
            let max_sessions_per_process =
                max_sessions_per_process.unwrap_or(DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS);
            let idle_ttl_seconds = idle_ttl_seconds.unwrap_or(DEFAULT_STDIO_IDLE_TTL_SECONDS);
            let ephemeral = ephemeral.unwrap_or(false);
            let shared_trusted_execution_domain = shared_trusted_execution_domain.unwrap_or(false);
            if max_processes == 0 {
                return Err(invalid("ACP stdio max_processes must be at least 1"));
            }
            if !ephemeral && max_sessions_per_process > 0 && idle_ttl_seconds == 0 {
                return Err(invalid(
                    "ACP stdio idle_ttl_seconds must be at least 1 when pooling is enabled",
                ));
            }
            Ok(AcpHarnessTransportConfig::Stdio {
                command,
                args,
                env,
                cwd,
                permission_mode: parse_permission_mode(permission_mode)?,
                max_processes,
                max_sessions_per_process,
                idle_ttl_seconds,
                ephemeral,
                shared_trusted_execution_domain,
            })
        }
        RawTransport::Http {
            url,
            bearer_token_env,
            bearer_token,
            cwd,
            permission_mode,
        } => {
            if bearer_token_env.is_some() && bearer_token.is_some() {
                return Err(invalid(
                    "ACP HTTP transport must set only one of bearer_token_env or bearer_token",
                ));
            }
            let token = if let Some(token) = bearer_token {
                if token.is_empty() {
                    return Err(invalid("ACP HTTP bearer_token must not be empty"));
                }
                Some(SecretString::from(token))
            } else if let Some(name) = bearer_token_env {
                let name = name.trim();
                if name.is_empty() {
                    return Err(invalid("ACP bearer_token_env must not be empty"));
                }
                let value = lookup(name)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| invalid(format!("missing ACP bearer token env {name}")))?;
                Some(SecretString::from(value))
            } else {
                None
            };
            if url.trim().is_empty() {
                return Err(invalid("ACP HTTP url must not be empty"));
            }
            let cwd = cwd.unwrap_or_else(|| "/".to_owned());
            if !std::path::Path::new(&cwd).is_absolute() {
                return Err(invalid("ACP HTTP cwd must be an absolute path"));
            }
            Ok(AcpHarnessTransportConfig::Http {
                url,
                bearer_token: token,
                cwd,
                permission_mode: parse_permission_mode(permission_mode)?,
            })
        }
    }
}

fn parse_permission_mode(mode: Option<String>) -> Result<AcpPermissionMode, ConfigError> {
    match mode.as_deref() {
        None | Some("deny") => Ok(AcpPermissionMode::Deny),
        Some("allow_once") => Ok(AcpPermissionMode::AllowOnce),
        Some(other) => Err(invalid(format!(
            "ACP permission_mode must be deny or allow_once, got {other:?}"
        ))),
    }
}

fn invalid(reason: impl Into<String>) -> ConfigError {
    ConfigError::Invalid {
        name: ENV_ACP_HARNESSES_JSON,
        reason: reason.into(),
    }
}
