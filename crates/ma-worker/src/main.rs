// SPDX-License-Identifier: Apache-2.0

//! CLI entrypoint for the reference environment worker.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use std::fmt;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use clap::Parser;
use ma_worker::config::{LogFormat, log_format_from_env};
use ma_worker::sandbox::{SandboxEgressMode, parse_egress_allowlist};
use ma_worker::{DeploymentProfile, SandboxProvider, Worker, WorkerConfig};
use serde_json::{Map, Value};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::watch;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if let Some(result) = ma_worker::run_egress_proxy_child_if_requested().await {
        result.map_err(anyhow::Error::msg)?;
        return Ok(());
    }
    let log_format = log_format_from_env().context("invalid logging configuration")?;
    init_tracing(log_format).map_err(|message| anyhow::anyhow!("{message}"))?;
    let Some(config) = parse_args()? else {
        return Ok(());
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let _probe = ma_worker::probe::start_probe(&config, shutdown_rx.clone()).await?;
    let worker = Worker::new(config).context("invalid worker configuration")?;
    let mut worker_task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    tokio::select! {
        result = &mut worker_task => {
            result.context("worker task join failed")?.map_err(|error| anyhow::anyhow!(error))?;
        }
        result = shutdown_signal() => {
            result.context("listen for shutdown signal")?;
            let _ = shutdown_tx.send(true);
            match tokio::time::timeout(Duration::from_secs(10), &mut worker_task).await {
                Ok(result) => {
                    result.context("worker task join failed")?.map_err(|error| anyhow::anyhow!(error))?;
                }
                Err(_) => {
                    tracing::warn!(
                        "worker shutdown exceeded grace period; waiting for sandbox cleanup to finish"
                    );
                    worker_task
                        .await
                        .context("worker task join failed")?
                        .map_err(|error| anyhow::anyhow!(error))?;
                }
            }
        }
    }
    Ok(())
}

fn read_environment_key_file(path: &Path) -> anyhow::Result<String> {
    let metadata = std::fs::symlink_metadata(path)
        .with_context(|| format!("inspect --environment-key-file {path:?}"))?;
    if metadata.file_type().is_symlink() {
        bail!("--environment-key-file must not be a symlink: {path:?}");
    }
    if !metadata.is_file() {
        bail!("--environment-key-file must be a regular file: {path:?}");
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits());
    }
    let mut file = options
        .open(path)
        .with_context(|| format!("open --environment-key-file {path:?}"))?;
    let opened = file
        .metadata()
        .with_context(|| format!("inspect --environment-key-file {path:?}"))?;
    if !opened.is_file() {
        bail!("--environment-key-file must be a regular file: {path:?}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if opened.permissions().mode() & 0o077 != 0 {
            bail!(
                "--environment-key-file must not be accessible by group or others (mode 0600 or stricter): {path:?}"
            );
        }
    }
    let mut value = String::new();
    file.read_to_string(&mut value)
        .with_context(|| format!("read --environment-key-file {path:?}"))?;
    Ok(value)
}

#[allow(clippy::disallowed_methods)] // CLI boundary: read the worker key without argv exposure
fn environment_key_from_env() -> Option<String> {
    std::env::var("MA_WORKER_ENVIRONMENT_KEY")
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

const REDACTED: &str = "<redacted>";
const SENSITIVE_FIELD_FRAGMENTS: &[&str] = &[
    "secret",
    "token",
    "password",
    "key",
    "authorization",
    "cookie",
    "credential",
];

fn is_sensitive_field(name: &str) -> bool {
    let lowered = name.to_ascii_lowercase();
    SENSITIVE_FIELD_FRAGMENTS
        .iter()
        .any(|fragment| lowered.contains(fragment))
}

fn redact_field(name: &str, value: Value) -> Value {
    if is_sensitive_field(name) {
        Value::String(REDACTED.to_owned())
    } else {
        value
    }
}

#[derive(Debug, Default)]
struct WorkerEventFields {
    message: Option<String>,
    fields: Map<String, Value>,
}

impl WorkerEventFields {
    fn record_text(&mut self, name: &str, value: String) {
        if name == "message" {
            self.message = Some(value);
            return;
        }
        let value = redact_field(name, Value::String(value));
        self.fields.insert(name.to_owned(), value);
    }

    fn record_value(&mut self, name: &str, value: Value) {
        let value = redact_field(name, value);
        self.fields.insert(name.to_owned(), value);
    }
}

impl Visit for WorkerEventFields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_text(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_text(field.name(), value.to_owned());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_value(field.name(), Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_value(field.name(), Value::from(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record_value(field.name(), Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_value(field.name(), Value::from(value));
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct WorkerJsonEventFormatter;

impl<S, N> FormatEvent<S, N> for WorkerJsonEventFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let mut visitor = WorkerEventFields::default();
        event.record(&mut visitor);
        let mut root = Map::new();
        root.insert(
            "timestamp".to_owned(),
            Value::String(
                OffsetDateTime::now_utc()
                    .format(&Rfc3339)
                    .unwrap_or_default(),
            ),
        );
        root.insert(
            "level".to_owned(),
            Value::String(metadata.level().as_str().to_owned()),
        );
        root.insert(
            "target".to_owned(),
            Value::String(metadata.target().to_owned()),
        );
        root.insert(
            "message".to_owned(),
            Value::String(visitor.message.unwrap_or_default()),
        );
        root.insert("fields".to_owned(), Value::Object(visitor.fields));
        let line = serde_json::to_string(&Value::Object(root)).map_err(|_| fmt::Error)?;
        writeln!(writer, "{line}")
    }
}

#[derive(Debug)]
struct WorkerRedactingFieldVisitor<'writer> {
    writer: Writer<'writer>,
    result: fmt::Result,
    first: bool,
}

impl WorkerRedactingFieldVisitor<'_> {
    fn record_value(&mut self, name: &str, value: String) {
        let value = if is_sensitive_field(name) {
            REDACTED.to_owned()
        } else {
            value
        };
        if !self.first {
            self.result = self.result.and_then(|_| write!(self.writer, " "));
        }
        self.first = false;
        self.result = self
            .result
            .and_then(|_| write!(self.writer, "{name}={value}"));
    }
}

impl Visit for WorkerRedactingFieldVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_value(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_value(field.name(), value.to_owned());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_value(field.name(), value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_value(field.name(), value.to_string());
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record_value(field.name(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_value(field.name(), value.to_string());
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct WorkerRedactingFields;

impl<'writer> FormatFields<'writer> for WorkerRedactingFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut visitor = WorkerRedactingFieldVisitor {
            writer,
            result: Ok(()),
            first: true,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

fn init_tracing(format: LogFormat) -> Result<(), String> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    match format {
        LogFormat::Text => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .fmt_fields(WorkerRedactingFields)
            .try_init()
            .map_err(|error| error.to_string()),
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .event_format(WorkerJsonEventFormatter)
            .try_init()
            .map_err(|error| error.to_string()),
    }
}

/// Command-line definition parsed with clap. Parsed values are applied after
/// [`WorkerConfig::new`] and [`WorkerConfig::apply_env`] so the precedence stays
/// CLI flags over environment variables over defaults.
///
/// Every option overrides itself so a repeated flag keeps the historical
/// last-wins semantics instead of erroring.
#[derive(Debug, Parser)]
#[command(
    name = "ma-worker",
    about = "ma-worker — official-protocol reference environment worker",
    allow_negative_numbers = true
)]
struct Cli {
    /// Server base URL, for example http://127.0.0.1:8080
    #[arg(long, value_name = "url", overrides_with = "base_url")]
    base_url: String,
    /// Environment to poll
    #[arg(long, value_name = "id", overrides_with = "environment_id")]
    environment_id: String,
    /// Environment key on argv (prefer --environment-key-file or MA_WORKER_ENVIRONMENT_KEY)
    #[arg(long, value_name = "ma_env_...", overrides_with = "environment_key")]
    environment_key: Option<String>,
    /// 0600 file containing the environment key
    #[arg(long, value_name = "path", overrides_with = "environment_key_file")]
    environment_key_file: Option<PathBuf>,
    /// Worker identity
    #[arg(long, value_name = "id", overrides_with = "worker_id")]
    worker_id: Option<String>,
    /// Concurrent work slots (MA_WORKER_CONCURRENCY; default 1)
    #[arg(long, value_name = "n", overrides_with = "concurrency")]
    concurrency: Option<usize>,
    /// Sandbox workspace root
    #[arg(long, value_name = "dir", overrides_with = "work_root")]
    work_root: Option<PathBuf>,
    /// Long-poll block time in milliseconds
    #[arg(long, value_name = "ms", overrides_with = "poll_block_ms")]
    poll_block_ms: Option<u64>,
    /// Stale claim reclaim threshold in milliseconds
    #[arg(long, value_name = "ms", overrides_with = "reclaim_older_than_ms")]
    reclaim_older_than_ms: Option<i64>,
    /// Requested lease TTL in seconds
    #[arg(long, value_name = "seconds", overrides_with = "heartbeat_ttl_seconds")]
    heartbeat_ttl_seconds: Option<i32>,
    /// Heartbeat interval in seconds
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "heartbeat_interval_seconds"
    )]
    heartbeat_interval_seconds: Option<u64>,
    /// Event stream connect timeout in seconds (MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS)
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "stream_connect_timeout_seconds"
    )]
    stream_connect_timeout_seconds: Option<u64>,
    /// Event stream idle timeout in seconds (MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS)
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "stream_idle_timeout_seconds"
    )]
    stream_idle_timeout_seconds: Option<u64>,
    /// Keep sandboxes for debugging
    #[arg(long, overrides_with = "keep_workdirs")]
    keep_workdirs: bool,
    /// Default bash timeout in milliseconds
    #[arg(long, value_name = "ms", overrides_with = "bash_timeout_ms")]
    bash_timeout_ms: Option<u64>,
    /// Tool output truncation limit in bytes
    #[arg(long, value_name = "bytes", overrides_with = "max_output_bytes")]
    max_output_bytes: Option<usize>,
    /// Glob/grep result limit
    #[arg(long, value_name = "n", overrides_with = "max_search_results")]
    max_search_results: Option<usize>,
    /// production or development (MA_DEPLOYMENT_PROFILE; default production); production refuses the local sandbox
    #[arg(
        long,
        value_name = "profile",
        value_parser = DeploymentProfile::parse,
        overrides_with = "deployment_profile"
    )]
    deployment_profile: Option<DeploymentProfile>,
    /// local, container, or kubernetes (MA_SANDBOX_PROVIDER; default local)
    #[arg(
        long,
        value_name = "provider",
        value_parser = SandboxProvider::parse,
        overrides_with = "sandbox_provider"
    )]
    sandbox_provider: Option<SandboxProvider>,
    /// Container image (MA_SANDBOX_CONTAINER_IMAGE; required)
    #[arg(long, value_name = "image", overrides_with = "sandbox_container_image")]
    sandbox_container_image: Option<String>,
    /// docker, podman, or an absolute runtime path (MA_SANDBOX_CONTAINER_RUNTIME; default docker)
    #[arg(
        long,
        value_name = "runtime",
        overrides_with = "sandbox_container_runtime"
    )]
    sandbox_container_runtime: Option<String>,
    /// CPU limit in cores (MA_SANDBOX_CONTAINER_CPUS; default 1.0)
    #[arg(long, value_name = "cpus", overrides_with = "sandbox_container_cpus")]
    sandbox_container_cpus: Option<f64>,
    /// Memory limit in MiB (MA_SANDBOX_CONTAINER_MEMORY_MB; default 512)
    #[arg(
        long,
        value_name = "mb",
        overrides_with = "sandbox_container_memory_mb"
    )]
    sandbox_container_memory_mb: Option<u64>,
    /// PID limit (MA_SANDBOX_CONTAINER_PIDS_LIMIT; default 256)
    #[arg(
        long,
        value_name = "pids",
        overrides_with = "sandbox_container_pids_limit"
    )]
    sandbox_container_pids_limit: Option<u64>,
    /// Egress policy: none or proxied (MA_SANDBOX_CONTAINER_EGRESS; default none)
    #[arg(
        long,
        value_name = "mode",
        value_parser = SandboxEgressMode::parse,
        overrides_with = "sandbox_container_egress"
    )]
    sandbox_container_egress: Option<SandboxEgressMode>,
    /// Comma-separated exact proxied egress allowlist host[:port] entries
    /// (MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST)
    #[arg(
        long,
        value_name = "hosts",
        overrides_with = "sandbox_container_egress_allowlist"
    )]
    sandbox_container_egress_allowlist: Option<String>,
    /// Allow explicit plaintext HTTP proxying in development only
    /// (MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP)
    #[arg(long, overrides_with = "sandbox_container_egress_allow_http")]
    sandbox_container_egress_allow_http: bool,
    /// Proxied egress DNS timeout seconds (MA_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS)
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "sandbox_container_egress_dns_timeout_seconds"
    )]
    sandbox_container_egress_dns_timeout_seconds: Option<u64>,
    /// Proxied egress connect timeout seconds (MA_SANDBOX_CONTAINER_EGRESS_CONNECT_TIMEOUT_SECONDS)
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "sandbox_container_egress_connect_timeout_seconds"
    )]
    sandbox_container_egress_connect_timeout_seconds: Option<u64>,
    /// Proxied egress request timeout seconds (MA_SANDBOX_CONTAINER_EGRESS_REQUEST_TIMEOUT_SECONDS)
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "sandbox_container_egress_request_timeout_seconds"
    )]
    sandbox_container_egress_request_timeout_seconds: Option<u64>,
    /// Proxied egress maximum concurrent connections
    /// (MA_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS)
    #[arg(
        long,
        value_name = "n",
        overrides_with = "sandbox_container_egress_max_connections"
    )]
    sandbox_container_egress_max_connections: Option<usize>,
    /// Proxied egress maximum request-header bytes
    /// (MA_SANDBOX_CONTAINER_EGRESS_MAX_HEADER_BYTES)
    #[arg(
        long,
        value_name = "bytes",
        overrides_with = "sandbox_container_egress_max_header_bytes"
    )]
    sandbox_container_egress_max_header_bytes: Option<usize>,
    /// Proxied egress maximum request-body bytes
    /// (MA_SANDBOX_CONTAINER_EGRESS_MAX_REQUEST_BYTES)
    #[arg(
        long,
        value_name = "bytes",
        overrides_with = "sandbox_container_egress_max_request_bytes"
    )]
    sandbox_container_egress_max_request_bytes: Option<usize>,
    /// Proxied egress maximum response-body bytes
    /// (MA_SANDBOX_CONTAINER_EGRESS_MAX_RESPONSE_BYTES)
    #[arg(
        long,
        value_name = "bytes",
        overrides_with = "sandbox_container_egress_max_response_bytes"
    )]
    sandbox_container_egress_max_response_bytes: Option<usize>,
    /// Proxied egress ephemeral CA validity seconds
    /// (MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS)
    #[arg(
        long,
        value_name = "seconds",
        overrides_with = "sandbox_container_egress_ca_validity_seconds"
    )]
    sandbox_container_egress_ca_validity_seconds: Option<u64>,
    /// Fixed per-session proxy listener port on the network gateway
    /// (MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT; default 3128)
    #[arg(
        long,
        value_name = "port",
        overrides_with = "sandbox_container_egress_proxy_port"
    )]
    sandbox_container_egress_proxy_port: Option<u16>,
    /// Acknowledge enforced host gateway firewall prerequisite for proxied egress
    /// (MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED)
    #[arg(
        long,
        overrides_with = "sandbox_container_egress_host_gateway_firewall_acknowledged"
    )]
    sandbox_container_egress_host_gateway_firewall_acknowledged: bool,
}

/// Parses the process arguments. Returns `Ok(None)` after printing help so `main`
/// exits cleanly; clap usage errors (unknown flags, missing or invalid values)
/// become anyhow errors with a failing exit code.
fn parse_args() -> anyhow::Result<Option<WorkerConfig>> {
    resolve_cli_args(
        Cli::try_parse_from(std::env::args_os()),
        environment_key_from_env(),
    )
}

/// Applies a parsed [`Cli`] (or its help/error rendering) to produce the worker
/// configuration. Split out from [`parse_args`] so tests can inject parsed
/// arguments and an environment key without touching process state.
fn resolve_cli_args(
    parsed: clap::error::Result<Cli>,
    env_key: Option<String>,
) -> anyhow::Result<Option<WorkerConfig>> {
    match parsed {
        Ok(cli) => Ok(Some(build_config(cli, env_key)?)),
        // clap reports --help through an error whose rendering belongs on stdout.
        Err(error) if !error.use_stderr() => {
            error
                .print()
                .map_err(|print_error| anyhow::anyhow!("print help: {print_error}"))?;
            Ok(None)
        }
        Err(error) => Err(anyhow::Error::new(error)),
    }
}

/// Resolves the environment key: `--environment-key-file` wins over
/// `--environment-key`, which wins over `MA_WORKER_ENVIRONMENT_KEY`.
fn resolve_environment_key(
    key_file: Option<&Path>,
    key_flag: Option<String>,
    key_env: Option<String>,
) -> anyhow::Result<String> {
    if let Some(path) = key_file {
        let value = read_environment_key_file(path)?;
        let value = value.trim().to_owned();
        if value.is_empty() {
            bail!("--environment-key-file is empty");
        }
        return Ok(value);
    }
    if let Some(value) = key_flag {
        return Ok(value);
    }
    key_env.ok_or_else(|| {
        anyhow::anyhow!(
            "--environment-key-file, --environment-key, or MA_WORKER_ENVIRONMENT_KEY is required"
        )
    })
}

fn build_config(cli: Cli, env_key: Option<String>) -> anyhow::Result<WorkerConfig> {
    let environment_key = resolve_environment_key(
        cli.environment_key_file.as_deref(),
        cli.environment_key.clone(),
        env_key,
    )?;
    let mut config = WorkerConfig::new(
        cli.base_url.clone(),
        cli.environment_id.clone(),
        environment_key,
    );
    config.apply_env().map_err(|error| anyhow::anyhow!(error))?;
    apply_egress_cli_overrides(&mut config, &cli)?;
    if let Some(worker_id) = cli.worker_id {
        config.worker_id = worker_id;
    }
    if let Some(value) = cli.concurrency {
        config.concurrency = value;
    }
    if let Some(value) = cli.work_root {
        config.work_root = value;
    }
    if let Some(value) = cli.poll_block_ms {
        config.poll_block_ms = value;
    }
    if let Some(value) = cli.reclaim_older_than_ms {
        config.reclaim_older_than_ms = value;
    }
    if let Some(value) = cli.heartbeat_ttl_seconds {
        config.heartbeat_ttl_seconds = value;
    }
    if let Some(value) = cli.heartbeat_interval_seconds {
        config.heartbeat_interval_seconds = value;
    }
    if let Some(value) = cli.stream_connect_timeout_seconds {
        config.stream_connect_timeout_seconds = value;
    }
    if let Some(value) = cli.stream_idle_timeout_seconds {
        config.stream_idle_timeout_seconds = value;
    }
    config.keep_workdirs = cli.keep_workdirs;
    if let Some(value) = cli.bash_timeout_ms {
        config.bash_timeout_ms = value;
    }
    if let Some(value) = cli.max_output_bytes {
        config.max_output_bytes = value;
    }
    if let Some(value) = cli.max_search_results {
        config.max_search_results = value;
    }
    if let Some(value) = cli.deployment_profile {
        config.deployment_profile = value;
    }
    if let Some(value) = cli.sandbox_provider {
        config.sandbox_provider = value;
    }
    if let Some(value) = cli.sandbox_container_image {
        config.sandbox_container_image = Some(value);
    }
    if let Some(value) = cli.sandbox_container_runtime {
        config.sandbox_container_runtime = value;
    }
    if let Some(value) = cli.sandbox_container_cpus {
        config.sandbox_container_cpus = value;
    }
    if let Some(value) = cli.sandbox_container_memory_mb {
        config.sandbox_container_memory_mb = value;
    }
    if let Some(value) = cli.sandbox_container_pids_limit {
        config.sandbox_container_pids_limit = value;
    }
    if let Some(value) = cli.sandbox_container_egress {
        config.sandbox_container_egress = value;
    }
    Ok(config)
}

fn apply_egress_cli_overrides(config: &mut WorkerConfig, cli: &Cli) -> anyhow::Result<()> {
    if let Some(value) = cli.sandbox_container_egress_allowlist.as_deref() {
        config.sandbox_container_egress_config.allowed =
            parse_egress_allowlist(value).map_err(|error| anyhow::anyhow!(error))?;
    }
    if cli.sandbox_container_egress_allow_http {
        config.sandbox_container_egress_config.allow_plaintext_http = true;
    }
    if let Some(seconds) = cli.sandbox_container_egress_dns_timeout_seconds {
        config.sandbox_container_egress_config.dns_timeout = Duration::from_secs(seconds);
    }
    if let Some(seconds) = cli.sandbox_container_egress_connect_timeout_seconds {
        config.sandbox_container_egress_config.connect_timeout = Duration::from_secs(seconds);
    }
    if let Some(seconds) = cli.sandbox_container_egress_request_timeout_seconds {
        config.sandbox_container_egress_config.request_timeout = Duration::from_secs(seconds);
    }
    if let Some(count) = cli.sandbox_container_egress_max_connections {
        config.sandbox_container_egress_config.max_connections = count;
    }
    if let Some(bytes) = cli.sandbox_container_egress_max_header_bytes {
        config.sandbox_container_egress_config.max_header_bytes = bytes;
    }
    if let Some(bytes) = cli.sandbox_container_egress_max_request_bytes {
        config.sandbox_container_egress_config.max_request_bytes = bytes;
    }
    if let Some(bytes) = cli.sandbox_container_egress_max_response_bytes {
        config.sandbox_container_egress_config.max_response_bytes = bytes;
    }
    if let Some(seconds) = cli.sandbox_container_egress_ca_validity_seconds {
        config.sandbox_container_egress_config.ca_validity = Duration::from_secs(seconds);
    }
    if let Some(port) = cli.sandbox_container_egress_proxy_port {
        config.sandbox_container_egress_config.proxy_port = port;
    }
    if cli.sandbox_container_egress_host_gateway_firewall_acknowledged {
        config.sandbox_container_egress_host_gateway_firewall_acknowledged = true;
    }
    Ok(())
}

#[cfg(test)]
#[path = "main/tests.rs"]
mod tests;
