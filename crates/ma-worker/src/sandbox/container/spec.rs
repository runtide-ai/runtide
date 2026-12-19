// SPDX-License-Identifier: Apache-2.0

//! Persistent session container specification, validation, and CLI/API renderers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use bollard::models::{ContainerCreateBody, HostConfig};

use super::backend::ContainerSpec;
use super::{ContainerSandboxOptions, SandboxEgressMode};
use crate::sandbox::session::SessionContainerLabels;

pub(super) const CONTAINER_WORKDIR: &str = "/workspace";
const CONTAINER_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const CONTAINER_TMPFS_PATH: &str = "/tmp";
const CONTAINER_TMPFS_OPTIONS: &str = "rw,noexec,nosuid,size=64m";
/// Long-running entry command that keeps the session container alive between tool execs.
const CONTAINER_ENTRY_CMD: &str = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done";

/// Docker API `NanoCpus` units per CPU core.
const NANOCPUS_PER_CORE: f64 = 1_000_000_000.0;

const MIN_CONTAINER_CPUS: f64 = 0.01;
const MAX_CONTAINER_CPUS: f64 = 1024.0;
const MIN_CONTAINER_MEMORY_MB: u64 = 16;
pub(super) const MAX_CONTAINER_MEMORY_MB: u64 = 1_048_576;
pub(super) const MAX_CONTAINER_PIDS_LIMIT: u64 = 1_000_000;
const MIN_CONTAINER_DISK_MB: u64 = 16;
const MAX_CONTAINER_DISK_MB: u64 = 1_048_576;

/// Validates a container image reference.
pub(crate) fn validate_container_image(image: &str) -> Result<(), String> {
    if image.trim().is_empty() {
        return Err("container image is required".to_owned());
    }
    if image
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err("container image must not contain whitespace or control characters".to_owned());
    }
    if image.starts_with('-') {
        return Err("container image must not start with '-'".to_owned());
    }
    Ok(())
}

/// Validates a container runtime binary name or absolute path.
pub(crate) fn validate_container_runtime(runtime: &str) -> Result<(), String> {
    if runtime.trim().is_empty() {
        return Err("container runtime is required".to_owned());
    }
    if runtime
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(
            "container runtime must not contain whitespace or control characters".to_owned(),
        );
    }
    if runtime == "docker" || runtime == "podman" {
        return Ok(());
    }
    let path = Path::new(runtime);
    if path.is_absolute() && path.file_name().is_some() {
        return Ok(());
    }
    Err(format!(
        "invalid container runtime {runtime:?}: expected docker, podman, or an absolute path to a runtime binary"
    ))
}

/// Validates a container CPU limit in cores.
pub(crate) fn validate_container_cpus(cpus: f64) -> Result<(), String> {
    if !cpus.is_finite() || !(MIN_CONTAINER_CPUS..=MAX_CONTAINER_CPUS).contains(&cpus) {
        return Err(format!(
            "container cpus must be a finite number between {MIN_CONTAINER_CPUS} and {MAX_CONTAINER_CPUS}"
        ));
    }
    Ok(())
}

/// Validates a container memory limit in MiB.
pub(crate) fn validate_container_memory_mb(memory_mb: u64) -> Result<(), String> {
    if !(MIN_CONTAINER_MEMORY_MB..=MAX_CONTAINER_MEMORY_MB).contains(&memory_mb) {
        return Err(format!(
            "container memory_mb must be between {MIN_CONTAINER_MEMORY_MB} and {MAX_CONTAINER_MEMORY_MB}"
        ));
    }
    Ok(())
}

/// Validates a container PID limit.
pub(crate) fn validate_container_pids_limit(pids_limit: u64) -> Result<(), String> {
    if pids_limit == 0 || pids_limit > MAX_CONTAINER_PIDS_LIMIT {
        return Err(format!(
            "container pids_limit must be between 1 and {MAX_CONTAINER_PIDS_LIMIT}"
        ));
    }
    Ok(())
}

/// Validates a container disk quota in MiB.
pub(crate) fn validate_container_disk_mb(disk_mb: u64) -> Result<(), String> {
    if !(MIN_CONTAINER_DISK_MB..=MAX_CONTAINER_DISK_MB).contains(&disk_mb) {
        return Err(format!(
            "container disk_mb must be between {MIN_CONTAINER_DISK_MB} and {MAX_CONTAINER_DISK_MB}"
        ));
    }
    Ok(())
}

pub(super) fn format_cpus(cpus: f64) -> String {
    let text = format!("{cpus:.2}");
    let trimmed = text.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() {
        "0".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub(super) fn validate_container_name(container_name: &str) -> Result<(), String> {
    if container_name.is_empty()
        || !container_name.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.')
        })
    {
        return Err("container name contains unsupported characters".to_owned());
    }
    Ok(())
}

/// Container read-only directory holding the public egress CA certificate.
pub(super) const CONTAINER_EGRESS_CA_DIR: &str = "/run/runtide";
/// Container read-only path of the public egress CA certificate.
pub(super) const CONTAINER_EGRESS_CA_FILE: &str = "/run/runtide/ca.pem";
/// Prefix for per-session internal Docker networks used by proxied egress.
pub(super) const CONTAINER_EGRESS_NETWORK_PREFIX: &str = "ma-worker-net-";

/// Dynamic per-container binding supplied by the session egress provisioner.
#[derive(Debug, Clone)]
pub(super) struct EgressContainerBinding {
    /// Per-session internal network name.
    pub network: String,
    /// Proxy URL and read-only CA trust environment entries.
    pub env: Vec<String>,
    /// Host directory containing the public CA certificate mounted read-only.
    pub ca_host_dir: PathBuf,
}

/// Fixed environment passed to every session container and tool exec.
pub(super) fn container_environment() -> Vec<String> {
    vec![
        format!("PATH={CONTAINER_PATH}"),
        format!("HOME={CONTAINER_WORKDIR}"),
        format!("PWD={CONTAINER_WORKDIR}"),
        format!("TMPDIR={CONTAINER_WORKDIR}/.tmp"),
        "TERM=dumb".to_owned(),
    ]
}

fn entry_command() -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        CONTAINER_ENTRY_CMD.to_owned(),
    ]
}

/// Builds bind mount specs (`host:container:mode`) for the rw workdir and every ro mount.
fn container_binds(
    workdir: &Path,
    read_only_mounts: &[(PathBuf, String)],
) -> Result<Vec<String>, String> {
    let workdir = workdir
        .to_str()
        .ok_or_else(|| "sandbox workdir is not valid UTF-8".to_owned())?;
    if workdir.contains(':') {
        return Err("sandbox workdir must not contain ':' for bind mounting".to_owned());
    }
    let mut binds = vec![format!("{workdir}:{CONTAINER_WORKDIR}:rw")];
    for (host, display) in read_only_mounts {
        if display.is_empty()
            || display.starts_with('/')
            || display.contains(':')
            || display.chars().any(char::is_control)
            || !display
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != "..")
        {
            return Err(format!(
                "invalid read-only mount path {display:?} for container bind mount"
            ));
        }
        if !host.is_absolute() {
            return Err("read-only mount host path must be absolute".to_owned());
        }
        if host.starts_with(workdir) {
            return Err(format!(
                "read-only mount source for {display:?} must live outside the writable workdir"
            ));
        }
        let host = host
            .to_str()
            .ok_or_else(|| "read-only mount host path is not valid UTF-8".to_owned())?;
        if host.contains(':') {
            return Err("read-only mount host path must not contain ':'".to_owned());
        }
        binds.push(format!("{host}:{CONTAINER_WORKDIR}/{display}:ro"));
    }
    Ok(binds)
}

/// Converts a CPU core limit to the Docker API `NanoCpus` representation.
pub(super) fn container_nano_cpus(cpus: f64) -> i64 {
    (cpus * NANOCPUS_PER_CORE).round() as i64
}

/// Converts a MiB memory limit to the Docker API memory limit in bytes.
pub(super) fn container_memory_bytes(memory_mb: u64) -> Result<i64, String> {
    memory_mb
        .checked_mul(1024 * 1024)
        .and_then(|bytes| i64::try_from(bytes).ok())
        .ok_or_else(|| "container memory limit overflows the Docker API range".to_owned())
}

/// Splits an image reference into `(repository, tag)` for the Docker pull API.
pub(crate) fn split_image_reference(image: &str) -> (&str, Option<&str>) {
    if image.contains('@') {
        return (image, None);
    }
    match image.rfind(':') {
        Some(index) if !image[index..].contains('/') => {
            let tag = &image[index + 1..];
            (
                &image[..index],
                Some(if tag.is_empty() { "latest" } else { tag }),
            )
        }
        _ => (image, Some("latest")),
    }
}

/// Joins captured stdout and stderr into the single text body the CLI path produces.
pub(super) fn combine_stream_text(stdout: &[u8], stderr: &[u8]) -> String {
    let mut text = String::new();
    if !stdout.is_empty() {
        text.push_str(&String::from_utf8_lossy(stdout));
    }
    if !stderr.is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&String::from_utf8_lossy(stderr));
    }
    text
}

/// Builds the persistent session container specification.
pub(super) fn build_session_spec(
    options: &ContainerSandboxOptions,
    container_name: &str,
    workdir: &Path,
    runtime_user: &str,
    read_only_mounts: &[(PathBuf, String)],
    labels: &SessionContainerLabels,
) -> Result<ContainerSpec, String> {
    build_session_spec_with_egress(
        options,
        container_name,
        workdir,
        runtime_user,
        read_only_mounts,
        labels,
        None,
    )
}

/// Builds the persistent session container specification with an optional proxied egress binding.
pub(super) fn build_session_spec_with_egress(
    options: &ContainerSandboxOptions,
    container_name: &str,
    workdir: &Path,
    runtime_user: &str,
    read_only_mounts: &[(PathBuf, String)],
    labels: &SessionContainerLabels,
    egress: Option<&EgressContainerBinding>,
) -> Result<ContainerSpec, String> {
    options.validate()?;
    validate_container_name(container_name)?;
    let mut binds = container_binds(workdir, read_only_mounts)?;
    let mut env = container_environment();
    let mut dns_servers = Vec::new();
    let network = match (options.egress, egress) {
        (SandboxEgressMode::None, None) => "none".to_owned(),
        (SandboxEgressMode::None, Some(_)) => {
            return Err("egress binding is invalid when egress mode is none".to_owned());
        }
        (SandboxEgressMode::Proxied, None) => {
            return Err("proxied egress requires a session proxy binding".to_owned());
        }
        (SandboxEgressMode::Proxied, Some(binding)) => {
            validate_container_name(&binding.network)?;
            let ca_dir = binding
                .ca_host_dir
                .to_str()
                .ok_or_else(|| "egress CA directory is not valid UTF-8".to_owned())?;
            if !binding.ca_host_dir.is_absolute() {
                return Err("egress CA directory must be absolute".to_owned());
            }
            if ca_dir.contains(':') {
                return Err("egress CA directory must not contain ':'".to_owned());
            }
            if binding.ca_host_dir.starts_with(workdir) {
                return Err("egress CA directory must live outside the writable workdir".to_owned());
            }
            binds.push(format!("{ca_dir}:{CONTAINER_EGRESS_CA_DIR}:ro"));
            env.extend(binding.env.iter().cloned());
            dns_servers.push("127.0.0.1".to_owned());
            binding.network.clone()
        }
    };
    let pids_limit = i64::try_from(options.pids_limit)
        .map_err(|_| "container pids limit overflows the Docker API range".to_owned())?;
    let memory_bytes = container_memory_bytes(options.memory_mb)?;
    Ok(ContainerSpec {
        name: container_name.to_owned(),
        image: options.image.clone(),
        entry_cmd: entry_command(),
        workdir: CONTAINER_WORKDIR.to_owned(),
        env,
        user: runtime_user.to_owned(),
        binds,
        network,
        dns_servers,
        nano_cpus: container_nano_cpus(options.cpus),
        memory_bytes,
        pids_limit,
        disk_mb: options.disk_mb,
        labels: labels.to_labels(),
    })
}

/// Renders CLI `create` arguments (including the leading `create` subcommand).
pub(super) fn build_container_create_args(spec: &ContainerSpec) -> Vec<String> {
    let mut args = vec![
        "create".to_owned(),
        "--init".to_owned(),
        "--network".to_owned(),
        spec.network.clone(),
    ];
    for server in &spec.dns_servers {
        args.push("--dns".to_owned());
        args.push(server.clone());
    }
    args.extend([
        "--cpus".to_owned(),
        format_cpus(spec.nano_cpus as f64 / NANOCPUS_PER_CORE),
        "--memory".to_owned(),
        format!("{}m", spec.memory_bytes / (1024 * 1024)),
        "--pids-limit".to_owned(),
        spec.pids_limit.to_string(),
        "--user".to_owned(),
        spec.user.clone(),
        "--cap-drop".to_owned(),
        "ALL".to_owned(),
        "--security-opt".to_owned(),
        "no-new-privileges".to_owned(),
        "--read-only".to_owned(),
        "--tmpfs".to_owned(),
        format!("{CONTAINER_TMPFS_PATH}:{CONTAINER_TMPFS_OPTIONS}"),
        "--storage-opt".to_owned(),
        format!("size={}m", spec.disk_mb),
        "--name".to_owned(),
        spec.name.clone(),
        "--workdir".to_owned(),
        spec.workdir.clone(),
    ]);
    for label in &spec.labels {
        args.push("--label".to_owned());
        args.push(format!("{}={}", label.0, label.1));
    }
    for value in &spec.env {
        args.push("-e".to_owned());
        args.push(value.clone());
    }
    for bind in &spec.binds {
        args.push("-v".to_owned());
        args.push(bind.clone());
    }
    args.push(spec.image.clone());
    args.extend(spec.entry_cmd.iter().cloned());
    args
}

/// Renders the Docker API container create request.
pub(super) fn render_create_config(spec: &ContainerSpec) -> ContainerCreateBody {
    let mut tmpfs = HashMap::with_capacity(1);
    tmpfs.insert(
        CONTAINER_TMPFS_PATH.to_owned(),
        CONTAINER_TMPFS_OPTIONS.to_owned(),
    );
    let labels = spec
        .labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let mut storage_opt = HashMap::with_capacity(1);
    storage_opt.insert("size".to_owned(), format!("{}m", spec.disk_mb));
    ContainerCreateBody {
        image: Some(spec.image.clone()),
        cmd: Some(spec.entry_cmd.clone()),
        env: Some(spec.env.clone()),
        working_dir: Some(spec.workdir.clone()),
        user: Some(spec.user.clone()),
        labels: Some(labels),
        host_config: Some(HostConfig {
            binds: Some(spec.binds.clone()),
            network_mode: Some(spec.network.clone()),
            dns: (!spec.dns_servers.is_empty()).then(|| spec.dns_servers.clone()),
            nano_cpus: Some(spec.nano_cpus),
            memory: Some(spec.memory_bytes),
            pids_limit: Some(spec.pids_limit),
            cap_drop: Some(vec!["ALL".to_owned()]),
            security_opt: Some(vec!["no-new-privileges".to_owned()]),
            readonly_rootfs: Some(true),
            tmpfs: Some(tmpfs),
            init: Some(true),
            auto_remove: Some(false),
            storage_opt: Some(storage_opt),
            ..HostConfig::default()
        }),
        ..ContainerCreateBody::default()
    }
}

/// Builds the CLI `exec` arguments used by the runtime CLI fallback.
pub(super) fn build_exec_args(spec: &super::backend::ExecSpec) -> Vec<String> {
    let mut args = vec!["exec".to_owned()];
    if let Some(user) = spec.user.as_deref() {
        args.push("-u".to_owned());
        args.push(user.to_owned());
    }
    if let Some(workdir) = spec.working_dir.as_deref() {
        args.push("-w".to_owned());
        args.push(workdir.to_owned());
    }
    if let Some(env) = spec.env.as_ref() {
        for value in env {
            args.push("-e".to_owned());
            args.push(value.clone());
        }
    }
    args.push(spec.container.clone());
    args.extend(spec.command.iter().cloned());
    args
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn build_container_run_args(
    options: &ContainerSandboxOptions,
    container_name: &str,
    workdir: &Path,
    runtime_user: &str,
    read_only_mounts: &[(PathBuf, String)],
    labels: &SessionContainerLabels,
) -> Result<Vec<String>, String> {
    let spec = build_session_spec(
        options,
        container_name,
        workdir,
        runtime_user,
        read_only_mounts,
        labels,
    )?;
    Ok(build_container_create_args(&spec))
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn build_container_create_config(
    options: &ContainerSandboxOptions,
    container_name: &str,
    workdir: &Path,
    runtime_user: &str,
    read_only_mounts: &[(PathBuf, String)],
    labels: &SessionContainerLabels,
) -> Result<ContainerCreateBody, String> {
    let spec = build_session_spec(
        options,
        container_name,
        workdir,
        runtime_user,
        read_only_mounts,
        labels,
    )?;
    Ok(render_create_config(&spec))
}
