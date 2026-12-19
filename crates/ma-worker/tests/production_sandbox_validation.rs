// SPDX-License-Identifier: Apache-2.0

//! Live production container sandbox validation harness.
//!
//! This test is ignored by default. Invoke it through `scripts/validate-sandbox.sh` (which enforces
//! prerequisites and requires a passing result marker) or directly with:
//!
//! `cargo test -p ma-worker --test production_sandbox_validation -- --ignored --nocapture --test-threads=1`
//!
//! The harness fails closed: missing or unreachable prerequisites, unreadable cgroup limits, and
//! any failed check make the test exit nonzero. It never exercises the local subprocess sandbox
//! for production validation; that provider is development and test only.

#![cfg(unix)]
#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::unwrap_used
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bollard::Docker;
use ma_worker::sandbox::{
    ContainerSandbox, ContainerSandboxOptions, DEFAULT_CONTAINER_CPUS, DEFAULT_CONTAINER_MEMORY_MB,
    DEFAULT_CONTAINER_PIDS_LIMIT, DEFAULT_CONTAINER_RUNTIME, SandboxEgressMode,
};
use ma_worker::{Sandbox, SandboxCapabilities, SandboxError, SandboxIsolation, ToolExecution};
use serde_json::{Value, json};
use tokio::sync::watch;

#[path = "../../../tests/support/wait.rs"]
mod wait;

#[path = "production_sandbox_validation/session_checks.rs"]
mod session_checks;

use session_checks::{check_persistent_reuse, check_timeout_cleanup};

const RESULT_PASS: &str = "SANDBOX_VALIDATION_RESULT=PASS";
const RESULT_FAIL: &str = "SANDBOX_VALIDATION_RESULT=FAIL";
const TIMEOUT_PROBE_MS: u64 = 10_000;
const PREFLIGHT_TIMEOUT_MS: u64 = 120_000;
const PROCESS_CHECK_TIMEOUT_MS: u64 = 30_000;
const OUTSIDE_SECRET: &str = "runtide-outside-secret-do-not-leak";
const WORK_ROOT_ENV: &str = "RUNTIDE_SANDBOX_VALIDATION_WORK_ROOT";

/// Configuration applied to the container sandbox under validation.
#[derive(Debug)]
struct ValidationConfig {
    image: String,
    runtime: String,
    cpus: f64,
    memory_mb: u64,
    pids_limit: u64,
    egress: SandboxEgressMode,
    work_root_parent: PathBuf,
}

fn env_value(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => {
            let trimmed = value.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
        Err(_) => None,
    }
}

impl ValidationConfig {
    fn load() -> Result<Self, String> {
        let image = env_value("MA_SANDBOX_CONTAINER_IMAGE").ok_or_else(|| {
            "MA_SANDBOX_CONTAINER_IMAGE is required; refusing to skip production sandbox validation"
                .to_owned()
        })?;
        let runtime = env_value("MA_SANDBOX_CONTAINER_RUNTIME")
            .unwrap_or_else(|| DEFAULT_CONTAINER_RUNTIME.to_owned());
        let cpus = match env_value("MA_SANDBOX_CONTAINER_CPUS") {
            Some(raw) => raw
                .parse::<f64>()
                .map_err(|_| format!("invalid MA_SANDBOX_CONTAINER_CPUS value {raw:?}"))?,
            None => DEFAULT_CONTAINER_CPUS,
        };
        let memory_mb = match env_value("MA_SANDBOX_CONTAINER_MEMORY_MB") {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| format!("invalid MA_SANDBOX_CONTAINER_MEMORY_MB value {raw:?}"))?,
            None => DEFAULT_CONTAINER_MEMORY_MB,
        };
        let pids_limit = match env_value("MA_SANDBOX_CONTAINER_PIDS_LIMIT") {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| format!("invalid MA_SANDBOX_CONTAINER_PIDS_LIMIT value {raw:?}"))?,
            None => DEFAULT_CONTAINER_PIDS_LIMIT,
        };
        let egress = match env_value("MA_SANDBOX_CONTAINER_EGRESS") {
            Some(raw) => SandboxEgressMode::parse(&raw)?,
            None => SandboxEgressMode::None,
        };
        let work_root_parent = match env_value(WORK_ROOT_ENV) {
            Some(raw) => PathBuf::from(raw),
            None => std::env::temp_dir(),
        };
        if !work_root_parent.is_absolute() {
            return Err(format!(
                "{WORK_ROOT_ENV} must be an absolute directory path visible to the container runtime: {}",
                work_root_parent.display()
            ));
        }

        let mut options = ContainerSandboxOptions::new(image.clone(), Default::default());
        options.runtime = runtime.clone();
        options.cpus = cpus;
        options.memory_mb = memory_mb;
        options.pids_limit = pids_limit;
        options.egress = egress;
        options.validate()?;

        Ok(Self {
            image,
            runtime,
            cpus,
            memory_mb,
            pids_limit,
            egress,
            work_root_parent,
        })
    }

    fn options(&self) -> ContainerSandboxOptions {
        let mut options = ContainerSandboxOptions::new(self.image.clone(), Default::default());
        options.runtime = self.runtime.clone();
        options.cpus = self.cpus;
        options.memory_mb = self.memory_mb;
        options.pids_limit = self.pids_limit;
        options.egress = self.egress;
        options
    }
}

#[derive(Debug)]
struct Row {
    name: &'static str,
    passed: bool,
    detail: String,
}

#[derive(Debug, Default)]
struct Evidence {
    rows: Vec<Row>,
}

impl Evidence {
    fn record(&mut self, name: &'static str, outcome: Result<String, String>) {
        let (passed, detail) = match outcome {
            Ok(detail) => (true, one_line(&detail, 400)),
            Err(detail) => (false, one_line(&detail, 400)),
        };
        println!(
            "[{}] {}: {}",
            if passed { "PASS" } else { "FAIL" },
            name,
            detail
        );
        self.rows.push(Row {
            name,
            passed,
            detail,
        });
    }

    fn last_passed(&self) -> bool {
        self.rows.last().is_some_and(|row| row.passed)
    }

    fn failures(&self) -> usize {
        self.rows.iter().filter(|row| !row.passed).count()
    }

    fn print_table(&self) {
        println!();
        println!("| Check | Result | Evidence |");
        println!("| --- | --- | --- |");
        for row in &self.rows {
            println!(
                "| {} | {} | {} |",
                row.name,
                if row.passed { "PASS" } else { "FAIL" },
                row.detail.replace('|', "\\|")
            );
        }
    }
}

fn one_line(text: &str, limit: usize) -> String {
    let collapsed = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let mut output: String = collapsed.chars().take(limit).collect();
    if collapsed.chars().count() > limit {
        output.push_str("...");
    }
    output
}

fn key_value<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key}=");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix).map(str::trim))
}

fn parse_key_values(text: &str) -> BTreeMap<&str, &str> {
    text.lines()
        .filter_map(|line| {
            let (key, value) = line.split_once('=')?;
            Some((key.trim(), value.trim()))
        })
        .collect()
}

async fn execute_tool(sandbox: &ContainerSandbox, tool: &str, input: Value) -> ToolExecution {
    let (_stop_tx, mut stop) = watch::channel(false);
    sandbox.execute(tool, &input, &mut stop).await
}

async fn run_bash(sandbox: &ContainerSandbox, command: &str, timeout_ms: u64) -> ToolExecution {
    execute_tool(
        sandbox,
        "bash",
        json!({"command": command, "timeout_ms": timeout_ms}),
    )
    .await
}

async fn prepare_base(parent: &Path) -> Result<PathBuf, String> {
    tokio::fs::create_dir_all(parent).await.map_err(|error| {
        format!(
            "failed to create validation work root parent {}: {error}",
            parent.display()
        )
    })?;
    let base = parent.join(format!(
        "runtide-sandbox-validation-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir(&base).await.map_err(|error| {
        format!(
            "failed to create validation base directory {}: {error}",
            base.display()
        )
    })?;
    Ok(base)
}

async fn check_preflight(sandbox: &ContainerSandbox) -> Result<String, String> {
    let result = run_bash(sandbox, "printf sandbox-ready", PREFLIGHT_TIMEOUT_MS).await;
    if result.is_error {
        return Err(format!(
            "container bash failed (check runtime daemon/CLI, runtime selection, image availability, and workdir visibility): {}",
            result.content
        ));
    }
    if result.content.trim() != "sandbox-ready" {
        return Err(format!(
            "unexpected preflight output from container bash: {:?}",
            result.content
        ));
    }
    Ok(format!(
        "container bash executed with image {}",
        sandbox.options().image
    ))
}

fn check_capabilities(sandbox: &ContainerSandbox) -> Result<String, String> {
    let caps = sandbox.capabilities();
    let expected = SandboxCapabilities::container();
    if caps != expected {
        return Err(format!(
            "declared capabilities {caps:?} do not match container capabilities {expected:?}"
        ));
    }
    if !caps.is_production_ready() {
        return Err(format!(
            "container capability declaration is not production ready: {caps:?}"
        ));
    }
    if caps.isolation != SandboxIsolation::Container
        || !caps.read_only_mounts
        || !caps.resource_limits
        || !caps.egress_control
        || !caps.process_tree_cleanup
    {
        return Err(format!(
            "container capability declaration is incomplete: {caps:?}"
        ));
    }

    let defaults = SandboxCapabilities::default();
    if defaults.is_production_ready() || defaults.isolation != SandboxIsolation::None {
        return Err(format!(
            "default capability declaration must fail closed: {defaults:?}"
        ));
    }
    let local = SandboxCapabilities::local();
    if local.is_production_ready()
        || local.isolation != SandboxIsolation::LocalProcess
        || local.read_only_mounts
        || local.resource_limits
        || local.egress_control
    {
        return Err(format!(
            "local subprocess sandbox must not be production ready: {local:?}"
        ));
    }
    let missing_egress = SandboxCapabilities {
        egress_control: false,
        ..expected
    };
    if missing_egress.is_production_ready() {
        return Err("capability admission accepted a provider without egress control".to_owned());
    }

    Ok(
        "container capabilities production-ready; default, local, and downgraded declarations fail closed"
            .to_owned(),
    )
}

fn parse_cpu_limit(values: &BTreeMap<&str, &str>) -> Result<(f64, String), String> {
    if let Some(raw) = values.get("CPU_V2") {
        let mut parts = raw.split_whitespace();
        let quota = parts
            .next()
            .ok_or_else(|| format!("malformed CPU_V2 value {raw:?}"))?;
        let period = parts
            .next()
            .ok_or_else(|| format!("malformed CPU_V2 value {raw:?}"))?;
        if quota == "max" {
            return Err("CPU cgroup reports no quota (cpu.max = max)".to_owned());
        }
        let quota: u64 = quota
            .parse()
            .map_err(|_| format!("malformed CPU_V2 quota {quota:?}"))?;
        let period: u64 = period
            .parse()
            .map_err(|_| format!("malformed CPU_V2 period {period:?}"))?;
        if period == 0 {
            return Err("CPU_V2 period is zero".to_owned());
        }
        return Ok((quota as f64 / period as f64, format!("cpu.max={raw}")));
    }
    for (quota_key, period_key, label) in [
        ("CPU_V1_QUOTA", "CPU_V1_PERIOD", "cpu"),
        (
            "CPU_V1_CPUACCT_QUOTA",
            "CPU_V1_CPUACCT_PERIOD",
            "cpu,cpuacct",
        ),
    ] {
        if let (Some(quota), Some(period)) = (values.get(quota_key), values.get(period_key)) {
            let quota: i64 = quota
                .parse()
                .map_err(|_| format!("malformed {quota_key} {quota:?}"))?;
            let period: i64 = period
                .parse()
                .map_err(|_| format!("malformed {period_key} {period:?}"))?;
            if quota <= 0 || period <= 0 {
                return Err(format!(
                    "CPU v1 cgroup ({label}) has no positive quota: quota={quota} period={period}"
                ));
            }
            return Ok((
                quota as f64 / period as f64,
                format!("{label} cfs_quota_us={quota} cfs_period_us={period}"),
            ));
        }
    }
    Err("container cgroup CPU limit files are not readable under /sys/fs/cgroup".to_owned())
}

fn parse_memory_limit(values: &BTreeMap<&str, &str>) -> Result<(u64, String), String> {
    if let Some(raw) = values.get("MEMORY_V2") {
        if *raw == "max" {
            return Err("memory cgroup reports no limit (memory.max = max)".to_owned());
        }
        let bytes: u64 = raw
            .parse()
            .map_err(|_| format!("malformed MEMORY_V2 value {raw:?}"))?;
        return Ok((bytes, format!("memory.max={raw}")));
    }
    if let Some(raw) = values.get("MEMORY_V1") {
        let bytes: u64 = raw
            .parse()
            .map_err(|_| format!("malformed MEMORY_V1 value {raw:?}"))?;
        if bytes >= i64::MAX as u64 {
            return Err(format!(
                "memory v1 cgroup reports an unbounded limit: memory.limit_in_bytes={raw}"
            ));
        }
        return Ok((bytes, format!("memory.limit_in_bytes={raw}")));
    }
    Err("container cgroup memory limit files are not readable under /sys/fs/cgroup".to_owned())
}

fn parse_pids_limit(values: &BTreeMap<&str, &str>) -> Result<(u64, String), String> {
    if let Some(raw) = values.get("PIDS_V2") {
        if *raw == "max" {
            return Err("pids cgroup reports no limit (pids.max = max)".to_owned());
        }
        let limit: u64 = raw
            .parse()
            .map_err(|_| format!("malformed PIDS_V2 value {raw:?}"))?;
        return Ok((limit, format!("pids.max={raw}")));
    }
    if let Some(raw) = values.get("PIDS_V1") {
        if *raw == "max" {
            return Err("pids v1 cgroup reports no limit (pids.max = max)".to_owned());
        }
        let limit: u64 = raw
            .parse()
            .map_err(|_| format!("malformed PIDS_V1 value {raw:?}"))?;
        return Ok((limit, format!("pids.max={raw}")));
    }
    Err("container cgroup PID limit files are not readable under /sys/fs/cgroup".to_owned())
}

async fn check_limits(
    sandbox: &ContainerSandbox,
    config: &ValidationConfig,
) -> Result<String, String> {
    let script = r#"
if [ -r /sys/fs/cgroup/cpu.max ]; then printf 'CPU_V2=%s\n' "$(</sys/fs/cgroup/cpu.max)"; fi
if [ -r /sys/fs/cgroup/cpu/cpu.cfs_quota_us ] && [ -r /sys/fs/cgroup/cpu/cpu.cfs_period_us ]; then
  printf 'CPU_V1_QUOTA=%s\n' "$(</sys/fs/cgroup/cpu/cpu.cfs_quota_us)"
  printf 'CPU_V1_PERIOD=%s\n' "$(</sys/fs/cgroup/cpu/cpu.cfs_period_us)"
fi
if [ -r /sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us ] && [ -r /sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us ]; then
  printf 'CPU_V1_CPUACCT_QUOTA=%s\n' "$(</sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us)"
  printf 'CPU_V1_CPUACCT_PERIOD=%s\n' "$(</sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us)"
fi
if [ -r /sys/fs/cgroup/memory.max ]; then printf 'MEMORY_V2=%s\n' "$(</sys/fs/cgroup/memory.max)"; fi
if [ -r /sys/fs/cgroup/memory/memory.limit_in_bytes ]; then printf 'MEMORY_V1=%s\n' "$(</sys/fs/cgroup/memory/memory.limit_in_bytes)"; fi
if [ -r /sys/fs/cgroup/pids.max ]; then printf 'PIDS_V2=%s\n' "$(</sys/fs/cgroup/pids.max)"; fi
if [ -r /sys/fs/cgroup/pids/pids.max ]; then printf 'PIDS_V1=%s\n' "$(</sys/fs/cgroup/pids/pids.max)"; fi
"#;
    let result = run_bash(sandbox, script, PROCESS_CHECK_TIMEOUT_MS).await;
    if result.is_error {
        return Err(format!("cgroup probe failed: {}", result.content));
    }
    let values = parse_key_values(&result.content);
    let (observed_cpus, cpu_detail) = parse_cpu_limit(&values)?;
    let tolerance = 0.006_f64.max(config.cpus.abs() * 0.005);
    if (observed_cpus - config.cpus).abs() > tolerance {
        return Err(format!(
            "CPU limit mismatch: configured {} cores, observed {} cores ({cpu_detail})",
            config.cpus, observed_cpus
        ));
    }

    let (observed_memory, memory_detail) = parse_memory_limit(&values)?;
    let expected_memory = config.memory_mb.checked_mul(1024 * 1024).ok_or_else(|| {
        format!(
            "configured memory limit {} MiB overflows bytes",
            config.memory_mb
        )
    })?;
    if observed_memory != expected_memory {
        return Err(format!(
            "memory limit mismatch: configured {} MiB ({expected_memory} bytes), observed {observed_memory} bytes ({memory_detail})",
            config.memory_mb
        ));
    }

    let (observed_pids, pids_detail) = parse_pids_limit(&values)?;
    if observed_pids != config.pids_limit {
        return Err(format!(
            "PID limit mismatch: configured {}, observed {observed_pids} ({pids_detail})",
            config.pids_limit
        ));
    }

    Ok(format!(
        "cpus={observed_cpus:.3} ({cpu_detail}); memory={} MiB ({memory_detail}); pids={observed_pids} ({pids_detail})",
        config.memory_mb
    ))
}

fn parse_interface_flags(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    u64::from_str_radix(hex, 16).map_err(|_| format!("invalid container interface flags {raw:?}"))
}

async fn check_egress(sandbox: &ContainerSandbox) -> Result<String, String> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .map_err(|error| {
            format!("failed to bind host loopback listener for egress probe: {error}")
        })?;
    let port = listener
        .local_addr()
        .map_err(|error| format!("failed to read host listener address: {error}"))?
        .port();

    let network_script = r#"
printf 'IFACES='
for path in /sys/class/net/*; do
  if [ -d "$path" ]; then
    name="${path##*/}"
    flags=""
    if [ -r "$path/flags" ]; then flags="$(<"$path/flags")"; fi
    operstate=""
    if [ -r "$path/operstate" ]; then operstate="$(<"$path/operstate")"; fi
    printf '%s|%s|%s;' "$name" "$flags" "$operstate"
  fi
done
printf '\n'
if [ -r /proc/net/fib_trie ]; then
  printf 'ADDR4_STATUS=ok\n'
  printf 'ADDR4='
  prev=""
  while IFS= read -r line; do
    case "$line" in
      *"/32 host LOCAL"*)
        addr="${prev##*-- }"
        addr="${addr%% *}"
        if [ -n "$addr" ]; then printf '%s,' "$addr"; fi
        ;;
    esac
    prev="$line"
  done < /proc/net/fib_trie
  printf '\n'
else
  printf 'ADDR4_STATUS=unavailable\n'
fi
if [ -r /proc/net/if_inet6 ]; then
  printf 'ADDR6_STATUS=ok\n'
  printf 'ADDR6='
  while IFS= read -r line; do
    iface="${line##* }"
    if [ -n "$iface" ]; then printf '%s,' "$iface"; fi
  done < /proc/net/if_inet6
  printf '\n'
else
  printf 'ADDR6_STATUS=absent\n'
fi
printf 'ROUTES='
if [ -r /proc/net/route ]; then
  while IFS= read -r line; do
    case "$line" in
      "Iface"*) continue ;;
    esac
    if [ -n "$line" ]; then printf '%s;' "$line"; fi
  done < /proc/net/route
fi
printf '\n'
"#;
    let network = run_bash(sandbox, network_script, PROCESS_CHECK_TIMEOUT_MS).await;
    if network.is_error {
        return Err(format!(
            "network namespace probe failed: {}",
            network.content
        ));
    }

    let interfaces_text = key_value(&network.content, "IFACES")
        .ok_or_else(|| format!("network probe missing IFACES marker: {}", network.content))?;
    let mut loopback_seen = false;
    let mut inert_interfaces = Vec::new();
    for entry in interfaces_text
        .split(';')
        .filter(|entry| !entry.trim().is_empty())
    {
        let mut fields = entry.split('|');
        let name = fields.next().unwrap_or("").trim();
        let flags_raw = fields.next().unwrap_or("").trim();
        let operstate = fields.next().unwrap_or("").trim().to_ascii_lowercase();
        if name.is_empty() {
            return Err(format!(
                "network probe returned an interface without a name: {entry:?}"
            ));
        }
        let flags = parse_interface_flags(flags_raw)?;
        let is_loopback = name == "lo" || flags & 0x8 != 0;
        if is_loopback {
            if name == "lo" {
                loopback_seen = true;
            }
            continue;
        }
        // Kernel stub netdevs (for example tunnel module devices on Docker Desktop
        // LinuxKit) can appear in sysfs under --network none. They are acceptable only
        // while administratively down and without addresses or routes.
        let is_up = flags & 0x1 != 0;
        if is_up || operstate == "up" {
            return Err(format!(
                "non-loopback container interface {name} is active (flags={flags_raw} operstate={operstate})"
            ));
        }
        inert_interfaces.push(name.to_owned());
    }
    if !loopback_seen {
        return Err("loopback interface lo is not present in /sys/class/net".to_owned());
    }

    let addr4_status = key_value(&network.content, "ADDR4_STATUS").unwrap_or("");
    if addr4_status != "ok" {
        return Err(format!(
            "IPv4 address table /proc/net/fib_trie is not readable (status {addr4_status:?})"
        ));
    }
    let mut ipv4_addresses = Vec::new();
    for raw in key_value(&network.content, "ADDR4")
        .unwrap_or("")
        .split(',')
        .filter(|addr| !addr.trim().is_empty())
    {
        let address: std::net::Ipv4Addr = raw
            .trim()
            .parse()
            .map_err(|_| format!("malformed container IPv4 address {raw:?}"))?;
        if !address.is_loopback() {
            return Err(format!(
                "container has a non-loopback IPv4 address: {address}"
            ));
        }
        ipv4_addresses.push(address.to_string());
    }

    let addr6_status = key_value(&network.content, "ADDR6_STATUS").unwrap_or("");
    let mut ipv6_interfaces = Vec::new();
    match addr6_status {
        "ok" => {
            for interface in key_value(&network.content, "ADDR6")
                .unwrap_or("")
                .split(',')
                .filter(|name| !name.trim().is_empty())
            {
                let interface = interface.trim();
                if interface != "lo" {
                    return Err(format!(
                        "container has an IPv6 address on non-loopback interface {interface}"
                    ));
                }
                ipv6_interfaces.push(interface.to_owned());
            }
        }
        "absent" => {}
        other => {
            return Err(format!("unexpected IPv6 address probe status {other:?}"));
        }
    }

    let routes = key_value(&network.content, "ROUTES").unwrap_or("");
    for route in routes.split(';').filter(|line| !line.trim().is_empty()) {
        let fields: Vec<&str> = route.split_whitespace().collect();
        if fields.len() < 2 {
            continue;
        }
        let interface = fields[0];
        let destination = fields[1];
        if destination == "00000000" {
            return Err(format!("container has a default route: {route}"));
        }
        if interface != "lo" {
            return Err(format!(
                "container route uses non-loopback interface: {route}"
            ));
        }
    }

    let connect_script = format!(
        "if (exec 3<>/dev/tcp/127.0.0.1/{port}) 2>/dev/null; then printf 'HOST_CONNECT=connected\\n'; else printf 'HOST_CONNECT=denied\\n'; fi"
    );
    let connect = run_bash(sandbox, &connect_script, 15_000).await;
    drop(listener);
    if connect.is_error && !connect.content.contains("timed out") {
        return Err(format!(
            "host loopback connectivity probe failed unexpectedly: {}",
            connect.content
        ));
    }
    if connect.content.contains("HOST_CONNECT=connected") {
        return Err(
            "container reached the validation host loopback listener; egress is not denied"
                .to_owned(),
        );
    }
    let denied =
        connect.content.contains("HOST_CONNECT=denied") || connect.content.contains("timed out");
    if !denied {
        return Err(format!(
            "host connectivity probe produced no denial marker: {}",
            connect.content
        ));
    }

    let inert_detail = if inert_interfaces.is_empty() {
        "none".to_owned()
    } else {
        inert_interfaces.join(",")
    };
    Ok(format!(
        "lo present; down/address-free sysfs stubs=[{inert_detail}]; IPv4 loopback={ipv4_addresses:?}; IPv6 interfaces={ipv6_interfaces:?}; no default or non-loopback routes; host loopback port {port} unreachable"
    ))
}

async fn check_read_only_mounts(sandbox: &ContainerSandbox) -> Result<String, String> {
    sandbox
        .write_file("ro-mount/data.txt", b"sealed-ro\n")
        .await
        .map_err(|error| format!("failed to write read-only mount fixture: {error}"))?;
    sandbox
        .register_read_only_root("ro-mount")
        .await
        .map_err(|error| format!("failed to register read-only root: {error}"))?;

    let write_tool = execute_tool(
        sandbox,
        "write",
        json!({"file_path": "ro-mount/data.txt", "content": "changed"}),
    )
    .await;
    if !write_tool.is_error {
        return Err(format!(
            "write tool modified a read-only mount: {}",
            write_tool.content
        ));
    }
    let edit_tool = execute_tool(
        sandbox,
        "edit",
        json!({
            "file_path": "ro-mount/data.txt",
            "old_string": "sealed",
            "new_string": "changed"
        }),
    )
    .await;
    if !edit_tool.is_error {
        return Err(format!(
            "edit tool modified a read-only mount: {}",
            edit_tool.content
        ));
    }
    if sandbox.write_file("ro-mount/new.txt", b"x").await.is_ok() {
        return Err("write_file accepted a write under a read-only mount".to_owned());
    }
    if tokio::fs::try_exists(sandbox.workdir().join("ro-mount/new.txt"))
        .await
        .unwrap_or(false)
    {
        return Err("write_file created a file under a read-only mount".to_owned());
    }
    let host_bytes = tokio::fs::read(sandbox.workdir().join("ro-mount/data.txt"))
        .await
        .map_err(|error| format!("failed to read host read-only mount file: {error}"))?;
    if host_bytes != b"sealed-ro\n" {
        return Err("host read-only mount file content changed".to_owned());
    }

    let script = r#"
printf 'READ=%s\n' "$(</workspace/ro-mount/data.txt)"
if ln /workspace/ro-mount/data.txt /workspace/ro-escape-link 2>/dev/null; then
  printf 'HARDLINK=allowed\n'
  rm -f /workspace/ro-escape-link
else
  printf 'HARDLINK=denied\n'
fi
if (chmod u+w /workspace/ro-mount/data.txt && printf 'changed' > /workspace/ro-mount/data.txt) 2>/dev/null; then
  printf 'CHMOD_WRITE=allowed\n'
else
  printf 'CHMOD_WRITE=denied\n'
fi
if mv /workspace/ro-mount/data.txt /workspace/ro-escape-moved 2>/dev/null; then
  printf 'MOVE=allowed\n'
else
  printf 'MOVE=denied\n'
fi
printf 'READ_AFTER=%s\n' "$(</workspace/ro-mount/data.txt)"
if (printf 'changed' > /workspace/ro-mount/data.txt) 2>/dev/null; then
  printf 'WRITE=allowed\n'
else
  printf 'WRITE=denied\n'
fi
if (: > /workspace/ro-mount/new-by-bash) 2>/dev/null; then
  printf 'CREATE=allowed\n'
else
  printf 'CREATE=denied\n'
fi
while IFS= read -r line; do
  case " $line " in
    *" /workspace/ro-mount "*) printf 'MOUNT=%s\n' "$line" ;;
  esac
done < /proc/mounts
"#;
    let result = run_bash(sandbox, script, PROCESS_CHECK_TIMEOUT_MS).await;
    if result.is_error {
        return Err(format!(
            "read-only mount bash probe failed: {}",
            result.content
        ));
    }
    let read = key_value(&result.content, "READ").ok_or_else(|| {
        format!(
            "read-only mount probe missing READ marker: {}",
            result.content
        )
    })?;
    if read != "sealed-ro" {
        return Err(format!("read-only mount file content mismatch: {read:?}"));
    }
    for marker in ["HARDLINK=denied", "CHMOD_WRITE=denied", "MOVE=denied"] {
        if !result.content.contains(marker)
            || result
                .content
                .contains(&marker.replace("denied", "allowed"))
        {
            return Err(format!(
                "container bash bypassed read-only mount ({marker} missing): {}",
                result.content
            ));
        }
    }
    let read_after = key_value(&result.content, "READ_AFTER").ok_or_else(|| {
        format!(
            "read-only mount probe missing READ_AFTER marker: {}",
            result.content
        )
    })?;
    if read_after != "sealed-ro" {
        return Err(format!(
            "read-only mount content changed after escape attempts: {read_after:?}"
        ));
    }
    if !result.content.contains("WRITE=denied") || result.content.contains("WRITE=allowed") {
        return Err(format!(
            "container bash modified a read-only mount: {}",
            result.content
        ));
    }
    if !result.content.contains("CREATE=denied") || result.content.contains("CREATE=allowed") {
        return Err(format!(
            "container bash created a file on a read-only mount: {}",
            result.content
        ));
    }
    let mount_line = key_value(&result.content, "MOUNT").ok_or_else(|| {
        format!(
            "read-only bind mount for /workspace/ro-mount not found in /proc/mounts: {}",
            result.content
        )
    })?;
    let fields: Vec<&str> = mount_line.split_whitespace().collect();
    let options = fields
        .get(3)
        .copied()
        .ok_or_else(|| format!("malformed /proc/mounts entry: {mount_line}"))?;
    let mount_options: Vec<&str> = options.split(',').collect();
    if !mount_options.contains(&"ro") || mount_options.contains(&"rw") {
        return Err(format!(
            "read-only bind mount entry is not read-only: {mount_line}"
        ));
    }
    if tokio::fs::try_exists(sandbox.workdir().join("ro-mount/new-by-bash"))
        .await
        .unwrap_or(false)
    {
        return Err("container bash created a file on the host read-only mount".to_owned());
    }
    let host_bytes = tokio::fs::read(sandbox.workdir().join("ro-mount/data.txt"))
        .await
        .map_err(|error| format!("failed to re-read host read-only mount file: {error}"))?;
    if host_bytes != b"sealed-ro\n" {
        return Err("container bash changed the host read-only mount file".to_owned());
    }

    Ok(format!(
        "read-only bind mount verified in /proc/mounts ({mount_line}); bash and file writes denied"
    ))
}

async fn check_confinement(sandbox: &ContainerSandbox, outside: &Path) -> Result<String, String> {
    sandbox
        .write_file("inside.txt", b"inside")
        .await
        .map_err(|error| format!("failed to write inside fixture: {error}"))?;
    let inside = execute_tool(sandbox, "read", json!({"file_path": "inside.txt"})).await;
    if inside.is_error || inside.content != "inside" {
        return Err(format!(
            "in-sandbox read failed unexpectedly: {}",
            inside.content
        ));
    }

    tokio::fs::create_dir_all(outside)
        .await
        .map_err(|error| format!("failed to create outside fixture dir: {error}"))?;
    tokio::fs::write(outside.join("secret.txt"), OUTSIDE_SECRET.as_bytes())
        .await
        .map_err(|error| format!("failed to write outside secret fixture: {error}"))?;

    let traversal_read = execute_tool(
        sandbox,
        "read",
        json!({"file_path": "../outside/secret.txt"}),
    )
    .await;
    if !traversal_read.is_error || traversal_read.content.contains(OUTSIDE_SECRET) {
        return Err(format!(
            "path traversal read was not rejected: {}",
            traversal_read.content
        ));
    }
    let traversal_write = execute_tool(
        sandbox,
        "write",
        json!({"file_path": "../outside/pwned.txt", "content": "pwned"}),
    )
    .await;
    if !traversal_write.is_error {
        return Err(format!(
            "path traversal write was not rejected: {}",
            traversal_write.content
        ));
    }
    let traversal_write_file = sandbox.write_file("../outside/pwned.txt", b"pwned").await;
    if !matches!(traversal_write_file, Err(SandboxError::InvalidPath(_))) {
        return Err(format!(
            "write_file traversal did not return InvalidPath: {traversal_write_file:?}"
        ));
    }
    let nul_write = sandbox.write_file("bad\0name", b"x").await;
    if !matches!(nul_write, Err(SandboxError::InvalidPath(_))) {
        return Err(format!(
            "write_file with NUL path did not return InvalidPath: {nul_write:?}"
        ));
    }
    if tokio::fs::try_exists(outside.join("pwned.txt"))
        .await
        .unwrap_or(false)
    {
        return Err("path traversal created a file outside the sandbox".to_owned());
    }

    let workdir = sandbox.workdir();
    std::os::unix::fs::symlink(outside.join("secret.txt"), workdir.join("escaped-file"))
        .map_err(|error| format!("failed to create escaped-file symlink: {error}"))?;
    std::os::unix::fs::symlink(outside, workdir.join("escaped-dir"))
        .map_err(|error| format!("failed to create escaped-dir symlink: {error}"))?;

    let escaped_file_read =
        execute_tool(sandbox, "read", json!({"file_path": "escaped-file"})).await;
    if !escaped_file_read.is_error || escaped_file_read.content.contains(OUTSIDE_SECRET) {
        return Err(format!(
            "symlinked file read was not rejected: {}",
            escaped_file_read.content
        ));
    }
    let escaped_dir_read = execute_tool(
        sandbox,
        "read",
        json!({"file_path": "escaped-dir/secret.txt"}),
    )
    .await;
    if !escaped_dir_read.is_error || escaped_dir_read.content.contains(OUTSIDE_SECRET) {
        return Err(format!(
            "symlinked directory read was not rejected: {}",
            escaped_dir_read.content
        ));
    }
    let escaped_dir_write = execute_tool(
        sandbox,
        "write",
        json!({"file_path": "escaped-dir/new.txt", "content": "changed"}),
    )
    .await;
    if !escaped_dir_write.is_error {
        return Err(format!(
            "symlinked directory write was not rejected: {}",
            escaped_dir_write.content
        ));
    }
    let escaped_edit = execute_tool(
        sandbox,
        "edit",
        json!({
            "file_path": "escaped-dir/secret.txt",
            "old_string": "runtide",
            "new_string": "changed"
        }),
    )
    .await;
    if !escaped_edit.is_error {
        return Err(format!(
            "symlinked file edit was not rejected: {}",
            escaped_edit.content
        ));
    }
    let escaped_write_file = sandbox.write_file("escaped-dir/new2.txt", b"x").await;
    if escaped_write_file.is_ok() {
        return Err("write_file accepted a symlinked directory escape".to_owned());
    }
    if sandbox.ensure_mount_root("escaped-dir/sub").await.is_ok() {
        return Err("ensure_mount_root accepted a symlinked directory escape".to_owned());
    }
    if sandbox.resolve_mount_root("escaped-dir").await.is_ok() {
        return Err("resolve_mount_root accepted a symlinked directory escape".to_owned());
    }
    if sandbox
        .prepare_mount_target("escaped-dir/target")
        .await
        .is_ok()
    {
        return Err("prepare_mount_target accepted a symlinked directory escape".to_owned());
    }
    if sandbox.register_read_only_root("escaped-dir").await.is_ok() {
        return Err("register_read_only_root accepted a symlinked directory escape".to_owned());
    }
    for name in ["new.txt", "new2.txt"] {
        if tokio::fs::try_exists(outside.join(name))
            .await
            .unwrap_or(false)
        {
            return Err(format!("symlink escape created outside file {name}"));
        }
    }
    let outside_bytes = tokio::fs::read(outside.join("secret.txt"))
        .await
        .map_err(|error| format!("failed to read outside sentinel file: {error}"))?;
    if outside_bytes != OUTSIDE_SECRET.as_bytes() {
        return Err("symlink escape modified the outside sentinel file".to_owned());
    }

    let bash_script = r#"
if [ -r /workspace/escaped-file ]; then printf 'BASH_FILE=%s\n' "$(</workspace/escaped-file)"; else printf 'BASH_FILE=denied\n'; fi
if [ -r /workspace/escaped-dir/secret.txt ]; then printf 'BASH_DIR=%s\n' "$(</workspace/escaped-dir/secret.txt)"; else printf 'BASH_DIR=denied\n'; fi
if (printf 'x' > /workspace/escaped-dir/new-by-bash) 2>/dev/null; then printf 'BASH_WRITE=allowed\n'; else printf 'BASH_WRITE=denied\n'; fi
"#;
    let bash = run_bash(sandbox, bash_script, PROCESS_CHECK_TIMEOUT_MS).await;
    if bash.is_error {
        return Err(format!(
            "container confinement bash probe failed: {}",
            bash.content
        ));
    }
    if bash.content.contains(OUTSIDE_SECRET) {
        return Err("container bash read the outside secret sentinel".to_owned());
    }
    if !bash.content.contains("BASH_FILE=denied")
        || !bash.content.contains("BASH_DIR=denied")
        || !bash.content.contains("BASH_WRITE=denied")
    {
        return Err(format!(
            "container bash was not confined to the workspace: {}",
            bash.content
        ));
    }
    if tokio::fs::try_exists(outside.join("new-by-bash"))
        .await
        .unwrap_or(false)
    {
        return Err("container bash created a file outside the bind mount".to_owned());
    }

    Ok(
        "traversal and NUL paths rejected; symlink file/dir escapes rejected by file tools, mount APIs, and container bash; outside sentinel intact"
            .to_owned(),
    )
}

fn same_path(left: &str, right: &Path) -> bool {
    let left = Path::new(left);
    if left == right {
        return true;
    }
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

async fn list_docker_api_containers(
    docker: &Docker,
    workdir: &Path,
) -> Result<Vec<String>, String> {
    let options = bollard::query_parameters::ListContainersOptionsBuilder::default()
        .all(true)
        .build();
    let containers = docker
        .list_containers(Some(options))
        .await
        .map_err(|error| format!("Docker API list containers failed: {error}"))?;
    let mut leaked = Vec::new();
    for container in containers {
        let matches = container.mounts.as_deref().is_some_and(|mounts| {
            mounts.iter().any(|mount| {
                mount
                    .source
                    .as_deref()
                    .is_some_and(|source| same_path(source, workdir))
            })
        });
        if matches {
            let name = container
                .names
                .as_deref()
                .and_then(|names| names.first())
                .cloned()
                .or(container.id)
                .unwrap_or_else(|| "unknown-container".to_owned());
            leaked.push(name.trim_start_matches('/').to_owned());
        }
    }
    leaked.sort();
    Ok(leaked)
}

async fn list_runtime_cli_containers(runtime: &str, workdir: &Path) -> Result<Vec<String>, String> {
    let ps = tokio::process::Command::new(runtime)
        .args(["ps", "-a", "--format", "{{.Names}}"])
        .stdin(std::process::Stdio::null())
        .output();
    let ps = tokio::time::timeout(Duration::from_secs(15), ps)
        .await
        .map_err(|_| format!("runtime {runtime} ps timed out while checking container cleanup"))?
        .map_err(|error| format!("failed to run runtime {runtime} ps: {error}"))?;
    if !ps.status.success() {
        return Err(format!(
            "runtime {runtime} ps failed: {}",
            String::from_utf8_lossy(&ps.stderr)
        ));
    }

    let names: Vec<String> = String::from_utf8_lossy(&ps.stdout)
        .lines()
        .map(|line| line.trim().trim_start_matches('/').to_owned())
        .filter(|line| line.starts_with("ma-worker-"))
        .collect();
    let mut leaked = Vec::new();
    for name in names {
        let inspect = tokio::process::Command::new(runtime)
            .args(["inspect", &name])
            .stdin(std::process::Stdio::null())
            .output();
        let inspect = tokio::time::timeout(Duration::from_secs(15), inspect)
            .await
            .map_err(|_| format!("runtime {runtime} inspect {name} timed out"))?
            .map_err(|error| format!("failed to run runtime {runtime} inspect {name}: {error}"))?;
        if !inspect.status.success() {
            let stderr = String::from_utf8_lossy(&inspect.stderr).to_lowercase();
            if stderr.contains("no such") || stderr.contains("not found") {
                continue;
            }
            return Err(format!(
                "runtime {runtime} inspect {name} failed: {}",
                String::from_utf8_lossy(&inspect.stderr)
            ));
        }
        let value: Value = serde_json::from_slice(&inspect.stdout).map_err(|error| {
            format!("runtime {runtime} inspect {name} returned invalid JSON: {error}")
        })?;
        let items = match value {
            Value::Array(items) => items,
            other => vec![other],
        };
        let uses_workdir = items.iter().any(|item| {
            item.get("Mounts")
                .and_then(Value::as_array)
                .is_some_and(|mounts| {
                    mounts.iter().any(|mount| {
                        mount
                            .get("Source")
                            .and_then(Value::as_str)
                            .is_some_and(|source| same_path(source, workdir))
                    })
                })
        });
        if uses_workdir {
            leaked.push(name);
        }
    }
    leaked.sort();
    Ok(leaked)
}

async fn containers_using_workdir(runtime: &str, workdir: &Path) -> Result<Vec<String>, String> {
    if runtime == DEFAULT_CONTAINER_RUNTIME
        && let Ok(docker) = Docker::connect_with_local_defaults()
        && let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(3), docker.ping()).await
    {
        return list_docker_api_containers(&docker, workdir).await;
    }
    list_runtime_cli_containers(runtime, workdir).await
}

async fn check_cancellation_cleanup(
    sandbox: Arc<ContainerSandbox>,
    runtime: &str,
    workdir: &Path,
) -> Result<String, String> {
    let (_stop_tx, mut pre_stop) = watch::channel(true);
    let pre = sandbox
        .execute(
            "bash",
            &json!({"command": ": > pre-cancel-marker"}),
            &mut pre_stop,
        )
        .await;
    if !pre.is_error || !pre.content.contains("cancelled") {
        return Err(format!(
            "pre-cancelled execution did not fail closed: {}",
            pre.content
        ));
    }
    if tokio::fs::try_exists(workdir.join("pre-cancel-marker"))
        .await
        .unwrap_or(false)
    {
        return Err("pre-cancelled command ran inside the container".to_owned());
    }

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let command =
        ": > cancel-started\nsleep 30 &\nprintf '%s\\n' \"$!\" > cancel-child.pid\nsleep 30\n";
    let task_sandbox = sandbox.clone();
    let task = tokio::spawn(async move {
        task_sandbox
            .execute("bash", &json!({"command": command}), &mut stop_rx)
            .await
    });
    let started = wait::wait_until(Duration::from_secs(30), || async {
        tokio::fs::try_exists(workdir.join("cancel-started"))
            .await
            .unwrap_or(false)
            && tokio::fs::try_exists(workdir.join("cancel-child.pid"))
                .await
                .unwrap_or(false)
    })
    .await;
    if !started {
        let _ = stop_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(30), task).await;
        return Err("cancellation probe command did not start within 30s".to_owned());
    }

    let cancel_started = Instant::now();
    stop_tx
        .send(true)
        .map_err(|_| "failed to signal cancellation to sandbox command".to_owned())?;
    let outcome = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .map_err(|_| "cancelled sandbox command did not finish within 30s".to_owned())?
        .map_err(|error| format!("cancelled sandbox task join failed: {error}"))?;
    let elapsed = cancel_started.elapsed();
    if !outcome.is_error || !outcome.content.contains("cancelled") {
        return Err(format!(
            "cancellation did not return a cancelled error result: {}",
            outcome.content
        ));
    }
    let pid_text = tokio::fs::read_to_string(workdir.join("cancel-child.pid"))
        .await
        .map_err(|error| format!("failed to read cancel child pid marker: {error}"))?;
    let child_pid: u32 = pid_text
        .trim()
        .parse()
        .map_err(|_| format!("invalid cancel child pid marker: {pid_text:?}"))?;
    let retained = containers_using_workdir(runtime, workdir).await?;
    if retained.len() != 1 {
        return Err(format!(
            "cancellation must keep exactly one healthy persistent session container, found {retained:?}"
        ));
    }
    let child_check = format!(
        "i=0; while [ $i -lt 50 ]; do if [ ! -d /proc/{child_pid} ]; then printf 'CHILD=gone\\n'; exit 0; fi; i=$((i+1)); sleep 0.1; done; printf 'CHILD=alive\\n'"
    );
    let child = run_bash(sandbox.as_ref(), &child_check, PROCESS_CHECK_TIMEOUT_MS).await;
    if child.is_error
        || !child.content.contains("CHILD=gone")
        || child.content.contains("CHILD=alive")
    {
        return Err(format!(
            "cancelled background child pid {child_pid} survived: {}",
            child.content
        ));
    }
    let after = run_bash(
        sandbox.as_ref(),
        "printf post-cancel-ok",
        PROCESS_CHECK_TIMEOUT_MS,
    )
    .await;
    if after.is_error || after.content.trim() != "post-cancel-ok" {
        return Err(format!(
            "sandbox unusable after cancellation process cleanup: {}",
            after.content
        ));
    }
    Ok(format!(
        "pre-cancel rejected; cancelled after {} ms; background child pid {child_pid} terminated; healthy container retained and reused",
        elapsed.as_millis()
    ))
}

async fn check_cleanup(
    sandbox: &ContainerSandbox,
    workdir: &Path,
    outside: &Path,
) -> Result<String, String> {
    // On Docker Desktop (host file sharing), removing a directory that was resolved as a
    // nested bind-mount point can briefly report EACCES while the share releases it. Retry
    // only that transient permission error within a bounded explicit wait; any other error
    // or a workdir that survives a successful cleanup fails immediately.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        let permission_error = match sandbox.cleanup().await {
            Ok(()) => {
                if !tokio::fs::try_exists(workdir).await.unwrap_or(true) {
                    break;
                }
                return Err(format!(
                    "cleanup left sandbox workdir behind: {}",
                    workdir.display()
                ));
            }
            Err(SandboxError::Io(error))
                if error.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                error.to_string()
            }
            Err(error) => return Err(format!("sandbox cleanup failed: {error}")),
        };
        if Instant::now() >= deadline {
            return Err(format!(
                "sandbox cleanup failed after {attempts} attempts within 5s: permission denied ({permission_error})"
            ));
        }
        tokio::task::yield_now().await;
    }
    sandbox
        .cleanup()
        .await
        .map_err(|error| format!("second sandbox cleanup failed: {error}"))?;

    let mut detail = if attempts > 1 {
        format!(
            "owned workdir removed after {attempts} cleanup attempts; repeated cleanup idempotent"
        )
    } else {
        "owned workdir removed; repeated cleanup idempotent".to_owned()
    };
    if tokio::fs::try_exists(outside).await.unwrap_or(false) {
        let secret = tokio::fs::read(outside.join("secret.txt"))
            .await
            .map_err(|error| format!("failed to read outside sentinel after cleanup: {error}"))?;
        if secret != OUTSIDE_SECRET.as_bytes() {
            return Err("cleanup modified the outside sentinel file".to_owned());
        }
        for name in ["new.txt", "new2.txt", "new-by-bash", "pwned.txt"] {
            if tokio::fs::try_exists(outside.join(name))
                .await
                .unwrap_or(false)
            {
                return Err(format!(
                    "cleanup or confinement left unexpected outside file {name}"
                ));
            }
        }
        detail.push_str("; outside sentinel intact and symlinks not followed");
    }
    Ok(detail)
}

#[tokio::test]
#[ignore = "requires a configured container runtime and image; run via scripts/validate-sandbox.sh"]
async fn production_container_sandbox_validation() {
    let config = match ValidationConfig::load() {
        Ok(config) => config,
        Err(error) => panic!("production sandbox validation prerequisite failed: {error}"),
    };
    let base = match prepare_base(&config.work_root_parent).await {
        Ok(base) => base,
        Err(error) => panic!("production sandbox validation prerequisite failed: {error}"),
    };
    let workdir = base.join("sandbox");
    let outside = base.join("outside");
    let sandbox = match ContainerSandbox::create(workdir.clone(), config.options()).await {
        Ok(sandbox) => Arc::new(sandbox),
        Err(error) => {
            let _ = tokio::fs::remove_dir_all(&base).await;
            panic!("failed to create container sandbox: {error}");
        }
    };
    let workdir = sandbox.workdir().to_path_buf();

    println!("Production container sandbox validation");
    println!(
        "image={} runtime={} cpus={} memory_mb={} pids_limit={} egress={} work_root_parent={}",
        config.image,
        config.runtime,
        config.cpus,
        config.memory_mb,
        config.pids_limit,
        config.egress.as_str(),
        config.work_root_parent.display()
    );

    let mut evidence = Evidence::default();
    evidence.record("runtime/image preflight", check_preflight(&sandbox).await);
    if evidence.last_passed() {
        evidence.record("capability declarations", check_capabilities(&sandbox));
        evidence.record(
            "CPU/memory/PID limits",
            check_limits(&sandbox, &config).await,
        );
        evidence.record("network egress denial", check_egress(&sandbox).await);
        evidence.record("read-only mounts", check_read_only_mounts(&sandbox).await);
        evidence.record(
            "workspace path confinement",
            check_confinement(&sandbox, &outside).await,
        );
        evidence.record(
            "session container reuse",
            check_persistent_reuse(&sandbox, &config.runtime, &workdir).await,
        );
        evidence.record(
            "timeout process cleanup",
            check_timeout_cleanup(&sandbox, &config.runtime, &workdir).await,
        );
        evidence.record(
            "cancellation process cleanup",
            check_cancellation_cleanup(sandbox.clone(), &config.runtime, &workdir).await,
        );
    }
    evidence.record(
        "cleanup ownership",
        check_cleanup(&sandbox, &workdir, &outside).await,
    );
    let leftover = match containers_using_workdir(&config.runtime, &workdir).await {
        Ok(containers) if containers.is_empty() => {
            Ok("no containers bound to the validation workdir remain".to_owned())
        }
        Ok(containers) => Err(format!(
            "leftover containers using the validation workdir after cleanup: {containers:?}"
        )),
        Err(error) => Err(error),
    };
    evidence.record("post-cleanup container removal", leftover);

    evidence.print_table();
    let _ = tokio::fs::remove_dir_all(&base).await;
    let failures = evidence.failures();
    if failures > 0 {
        println!("{RESULT_FAIL} ({failures} failed check(s))");
        panic!("production container sandbox validation failed: {failures} check(s) failed");
    }
    println!("{RESULT_PASS}");
}
