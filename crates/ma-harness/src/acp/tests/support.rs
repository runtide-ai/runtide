// SPDX-License-Identifier: Apache-2.0

//! Shared scaffolding for the ACP test suite: the python interpreter the stdio mocks execute
//! under, the Python preamble every mock agent script splices onto, and the suite-default stdio
//! transport and bridge driver configuration builders.

use std::collections::BTreeMap;
use std::path::Path;

use crate::acp::{
    AcpBridgeConfig, AcpPermissionMode, AcpTransportConfig, AcpTransportError,
    DEFAULT_STDIO_IDLE_TTL_SECONDS, DEFAULT_STDIO_MAX_PROCESSES,
    DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS, StdioAcpConfig, StdioAcpTransport,
};

/// Interpreter location used when `PATH` carries no `python3`.
const FALLBACK_PYTHON: &str = "/usr/bin/python3";

/// Absolute path of the python 3 interpreter that runs every stdio mock: the first `python3`
/// executable on `PATH`, otherwise [`FALLBACK_PYTHON`].
///
/// # Panics
/// When neither location holds an interpreter: every stdio-backed ACP mock needs a python 3
/// runtime, so there is nothing left for those tests to exercise.
pub(super) fn python3() -> String {
    std::env::var_os("PATH")
        .iter()
        .flat_map(|entries| std::env::split_paths(entries))
        .map(|dir| dir.join("python3"))
        .chain(std::iter::once(Path::new(FALLBACK_PYTHON).to_path_buf()))
        .find(|candidate| candidate.is_absolute() && candidate.is_file())
        .unwrap_or_else(|| {
            panic!(
                "no python3 interpreter found on PATH or at {FALLBACK_PYTHON}; \
                 the ACP stdio mocks need a python 3 runtime"
            )
        })
        .display()
        .to_string()
}

/// Python preamble spliced in front of every mock agent script: the imports plus the
/// newline-delimited JSON-RPC `send`/`recv` helpers the agents share.
pub(super) const MOCK_PRELUDE: &str = r#"import json, os, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def recv():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)
"#;

/// Assembles a `python3 -c` mock script: [`MOCK_PRELUDE`] followed by the agent's own `body`.
pub(super) fn mock_script(body: &str) -> String {
    format!("\n{MOCK_PRELUDE}{body}")
}

/// Suite-default stdio transport configuration for the ACP mocks: absolute `/tmp` working
/// directory, fail-closed permissions, one process, `DEFAULT_STDIO_*` capacities, and no shared
/// execution domain. Call sites override only the fields their assertions depend on.
#[derive(Clone)]
pub(super) struct MockStdio {
    config: StdioAcpConfig,
}

impl MockStdio {
    /// Runs an assembled python script (see [`mock_script`]) under the located interpreter.
    pub(super) fn python(script: &str) -> Self {
        Self::base(&python3(), &[String::from("-c"), script.to_owned()])
    }

    /// Runs a bare executable with no arguments: spawn-failure and validation fixtures.
    pub(super) fn command(command: &str) -> Self {
        Self::base(command, &[])
    }

    fn base(command: &str, args: &[String]) -> Self {
        Self {
            config: StdioAcpConfig {
                command: command.to_owned(),
                args: args.to_vec(),
                env: BTreeMap::new(),
                cwd: "/tmp".to_owned(),
                permission_mode: AcpPermissionMode::Deny,
                max_processes: DEFAULT_STDIO_MAX_PROCESSES,
                max_sessions_per_process: DEFAULT_STDIO_MAX_SESSIONS_PER_PROCESS,
                idle_ttl_seconds: DEFAULT_STDIO_IDLE_TTL_SECONDS,
                ephemeral: false,
                shared_trusted_execution_domain: false,
            },
        }
    }

    /// Appends positional arguments after the script; python exposes them as `sys.argv[1..]`.
    #[must_use]
    pub(super) fn args(mut self, args: &[&str]) -> Self {
        self.config
            .args
            .extend(args.iter().copied().map(str::to_owned));
        self
    }

    /// Complete child environment; the parent environment is never inherited.
    #[must_use]
    pub(super) fn env(mut self, env: BTreeMap<String, String>) -> Self {
        self.config.env = env;
        self
    }

    /// Working directory passed to `session/new`; transport validation requires an absolute path.
    #[must_use]
    pub(super) fn cwd(mut self, cwd: impl AsRef<Path>) -> Self {
        self.config.cwd = cwd.as_ref().display().to_string();
        self
    }

    /// Permission response policy for reverse `session/request_permission` requests.
    #[must_use]
    pub(super) fn permission_mode(mut self, permission_mode: AcpPermissionMode) -> Self {
        self.config.permission_mode = permission_mode;
        self
    }

    /// Sessions multiplexed per process; `0` forces one-shot mode.
    #[must_use]
    pub(super) fn sessions_per_process(mut self, sessions: usize) -> Self {
        self.config.max_sessions_per_process = sessions;
        self
    }

    /// One-shot per-step subprocess mode.
    #[must_use]
    pub(super) fn ephemeral(mut self, ephemeral: bool) -> Self {
        self.config.ephemeral = ephemeral;
        self
    }

    /// The completed transport configuration.
    #[must_use]
    pub(super) fn build(self) -> StdioAcpConfig {
        self.config
    }

    /// One-shot stdio transport over this configuration.
    pub(super) fn transport(self) -> Result<StdioAcpTransport, AcpTransportError> {
        StdioAcpTransport::new(self.config)
    }

    /// Bridge driver configuration with default capabilities around this transport.
    #[must_use]
    pub(super) fn bridge(self, id: &str, description: &str) -> AcpBridgeConfig {
        AcpBridgeConfig::new(
            id,
            1,
            description,
            AcpTransportConfig::Stdio(self.config),
            AcpBridgeConfig::default_capabilities(),
        )
    }
}
