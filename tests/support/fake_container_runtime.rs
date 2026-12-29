// SPDX-License-Identifier: Apache-2.0

//! Offline fake container runtime CLI used by container sandbox and worker lifecycle tests.
//!
//! It stores container metadata under a per-test state directory, records every invocation, and
//! executes `exec` commands with the host `/bin/bash` in the container's bound workdir. It is a
//! test double for runtime orchestration, not evidence of container isolation.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::path::{Path, PathBuf};

use serde_json::Value;

/// One fake runtime installation with isolated state and log files.
#[derive(Debug, Clone)]
pub struct FakeContainerRuntime {
    /// Per-test root directory.
    pub base: PathBuf,
    /// Executable passed as `MA_SANDBOX_CONTAINER_RUNTIME`.
    pub runtime: PathBuf,
    /// State directory holding container metadata.
    pub state: PathBuf,
    /// Command invocation log.
    pub log: PathBuf,
}

impl FakeContainerRuntime {
    /// Creates a fake runtime under a unique temp directory.
    pub fn new(label: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "runtide-fake-runtime-{label}-{}",
            uuid::Uuid::now_v7().simple()
        ));
        let bin = base.join("bin");
        let state = base.join("state");
        std::fs::create_dir_all(&bin).expect("create fake runtime bin");
        std::fs::create_dir_all(&state).expect("create fake runtime state");
        let log = base.join("runtime.log");
        let runtime = bin.join("docker");
        let script = SCRIPT
            .replace("__STATE__", &shell_quote(&state))
            .replace("__LOG__", &shell_quote(&log));
        std::fs::write(&runtime, script).expect("write fake runtime");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&runtime, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake runtime");
        }
        Self {
            base,
            runtime,
            state,
            log,
        }
    }

    /// Runtime path suitable for `ContainerSandboxOptions::runtime`.
    pub fn runtime_path(&self) -> String {
        self.runtime.to_string_lossy().into_owned()
    }

    /// Full log of runtime invocations.
    pub fn log_contents(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Lines logged for commands starting with `prefix`.
    pub fn invocations(&self, prefix: &str) -> Vec<String> {
        self.log_contents()
            .lines()
            .filter(|line| line.starts_with(prefix))
            .map(str::to_owned)
            .collect()
    }

    /// Number of logged invocations starting with `prefix`.
    pub fn count(&self, prefix: &str) -> usize {
        self.invocations(prefix).len()
    }

    /// Pre-populates a container metadata record (for orphan/foreign tests).
    pub fn seed_container(&self, name: &str, labels: &[(&str, &str)], workdir: &str) {
        std::fs::write(self.state.join(format!("{name}.meta")), b"managed\n").expect("seed meta");
        std::fs::write(self.state.join(format!("{name}.state")), b"running").expect("seed state");
        std::fs::write(self.state.join(format!("{name}.workdir")), workdir).expect("seed workdir");
        std::fs::write(
            self.state.join(format!("{name}.id")),
            format!("seeded-{name}\n"),
        )
        .expect("seed id");
        let mut content = String::new();
        for (key, value) in labels {
            content.push_str(key);
            content.push('=');
            content.push_str(value);
            content.push('\n');
        }
        std::fs::write(self.state.join(format!("{name}.labels")), content).expect("seed labels");
    }

    /// Marks a container as not running and terminates its attached exec processes.
    pub fn mark_stopped(&self, name: &str) {
        let _ = std::fs::remove_file(self.state.join(format!("{name}.state")));
        if let Ok(contents) = std::fs::read_to_string(self.state.join(format!("{name}.exec"))) {
            for pid in contents
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
            {
                let _ = std::process::Command::new("/bin/sh")
                    .arg("-c")
                    .arg(format!("kill -KILL {pid} 2>/dev/null || true"))
                    .status();
            }
        }
    }

    /// Creates a one-shot failure flag consumed by the fake runtime.
    pub fn fail_once(&self, flag: &str) {
        std::fs::write(self.state.join(format!("fail-once-{flag}")), b"1")
            .expect("write fail-once flag");
    }

    /// Creates a persistent failure flag consumed by the fake runtime.
    pub fn fail_always(&self, flag: &str) {
        std::fs::write(self.state.join(format!("fail-{flag}")), b"1").expect("write fail flag");
    }

    /// Reads the labels stored for `name`, if present.
    pub fn labels(&self, name: &str) -> Option<Value> {
        let content = std::fs::read_to_string(self.state.join(format!("{name}.labels"))).ok()?;
        let mut map = serde_json::Map::new();
        for line in content.lines() {
            let (key, value) = line.split_once('=')?;
            map.insert(key.to_owned(), Value::String(value.to_owned()));
        }
        Some(Value::Object(map))
    }

    /// Pre-populates a network metadata record (for orphan tests).
    pub fn seed_network(&self, name: &str, labels: &[(&str, &str)]) {
        std::fs::write(
            self.state.join(format!("network-{name}.meta")),
            b"managed\n",
        )
        .expect("seed network meta");
        let mut content = String::new();
        for (key, value) in labels {
            content.push_str(key);
            content.push('=');
            content.push_str(value);
            content.push('\n');
        }
        std::fs::write(self.state.join(format!("network-{name}.labels")), content)
            .expect("seed network labels");
    }

    /// Returns all network names currently present in fake runtime state.
    pub fn network_names(&self) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(&self.state) else {
            return Vec::new();
        };
        let mut names: Vec<String> = entries
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name().into_string().ok()?;
                let name = name.strip_prefix("network-")?;
                name.strip_suffix(".meta").map(str::to_owned)
            })
            .collect();
        names.sort();
        names
    }

    /// Removes the fake runtime directory tree.
    pub fn cleanup(&self) {
        let _ = std::fs::remove_dir_all(&self.base);
    }

    /// Returns all container names currently present in fake runtime state.
    pub fn container_names(&self) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(&self.state) else {
            return Vec::new();
        };
        let mut names: Vec<String> = entries
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name().into_string().ok()?;
                name.strip_suffix(".meta").map(str::to_owned)
            })
            .collect();
        names.sort();
        names
    }
}

fn shell_quote(path: &Path) -> String {
    path.to_string_lossy().replace('\'', "'\\''")
}

const SCRIPT: &str = r#"#!/bin/sh
STATE='__STATE__'
LOG='__LOG__'
log_line=$(printf '%s\n' "$*" | tr '\n' ' ')
printf '%s\n' "$log_line" >> "$LOG"
cmd="$1"
shift
tree_kill() {
  root="$1"
  [ -n "$root" ] || return 0
  list=""
  if [ -d /proc ]; then
    for status in /proc/[0-9]*/status; do
      [ -r "$status" ] || continue
      p=${status#/proc/}
      p=${p%/status}
      parent=""
      while read -r key value _; do
        if [ "$key" = "PPid:" ]; then parent="$value"; break; fi
      done < "$status" 2>/dev/null
      if [ -n "$parent" ]; then
        list="$list$p $parent
"
      fi
    done
  fi
  if [ -z "$list" ] && command -v ps >/dev/null 2>&1; then
    list=$(ps -ax -o pid=,ppid= 2>/dev/null || true)
  fi
  collect() {
    local parent="$1" pid ppid
    while read -r pid ppid; do
      case "$pid$ppid" in ''|*[!0-9]*) continue ;; esac
      if [ "$ppid" = "$parent" ]; then
        collect "$pid"
        printf '%s\n' "$pid"
      fi
    done <<EOF
$list
EOF
  }
  victims=$(collect "$root"; printf '%s\n' "$root")
  for victim in $victims; do kill -TERM "$victim" 2>/dev/null || true; done
  for victim in $victims; do kill -KILL "$victim" 2>/dev/null || true; done
}
case "$cmd" in
  ps)
    if [ -f "$STATE/fail-ps" ]; then
      echo "runtime daemon unreachable" >&2
      exit 1
    fi
    if [ -f "$STATE/fail-once-ps" ]; then
      rm -f "$STATE/fail-once-ps"
      echo "runtime ps transient failure" >&2
      exit 1
    fi
    case " $* " in
      *" -aq "*)
        for f in "$STATE"/*.meta; do
          [ -e "$f" ] || continue
          basename "$f" .meta
        done
        ;;
      *)
        for f in "$STATE"/*.meta; do
          [ -e "$f" ] || continue
          name=$(basename "$f" .meta)
          if grep -q '^runtide.managed=true$' "$STATE/$name.labels" 2>/dev/null; then
            printf '%s\n' "$name"
          fi
        done
        ;;
    esac
    exit 0
    ;;
  image)
    sub="$1"
    case "$sub" in
      inspect)
        if [ -f "$STATE/fail-once-image-inspect" ]; then
          rm -f "$STATE/fail-once-image-inspect"
          echo "Error: No such image" >&2
          exit 1
        fi
        printf '[{"Id":"sha256:fake"}]\n'
        exit 0
        ;;
      *)
        echo "unsupported image command: $sub" >&2
        exit 1
        ;;
    esac
    ;;
  network)
    sub="$1"
    shift
    case "$sub" in
      ls)
        for f in "$STATE"/network-*.meta; do
          [ -e "$f" ] || continue
          name=$(basename "$f" .meta)
          printf '%s\n' "${name#network-}"
        done
        exit 0
        ;;
      inspect)
        name="$1"
        if [ ! -f "$STATE/network-$name.meta" ]; then
          echo "Error: No such network: $name" >&2
          exit 1
        fi
        printf '{"Name":"%s","Labels":{' "$name"
        first=1
        if [ -f "$STATE/network-$name.labels" ]; then
          while IFS= read -r line; do
            [ -n "$line" ] || continue
            key=${line%%=*}
            value=${line#*=}
            if [ $first -eq 1 ]; then first=0; else printf ','; fi
            printf '"%s":"%s"' "$key" "$value"
          done < "$STATE/network-$name.labels"
        fi
        printf '},"IPAM":{"Config":[{"Gateway":"127.0.0.1"}]}}\n'
        exit 0
        ;;
      create)
        if [ -f "$STATE/fail-network-create" ]; then
          echo "mock network create failure" >&2
          exit 1
        fi
        name=""
        labels=""
        while [ $# -gt 0 ]; do
          case "$1" in
            --driver) shift 2 ;;
            --internal) shift ;;
            --label) labels="${labels}$2
"; shift 2 ;;
            --) shift ;;
            *) name="$1"; shift ;;
          esac
        done
        if [ -z "$name" ]; then
          echo "network name is required" >&2
          exit 1
        fi
        printf 'managed\n' > "$STATE/network-$name.meta"
        printf '%s' "$labels" > "$STATE/network-$name.labels"
        exit 0
        ;;
      rm)
        name="$1"
        if [ -f "$STATE/fail-once-network-rm" ]; then
          rm -f "$STATE/fail-once-network-rm"
          echo "network is busy" >&2
          exit 1
        fi
        if [ -f "$STATE/network-$name.meta" ]; then
          rm -f "$STATE/network-$name.meta" "$STATE/network-$name.labels"
          exit 0
        fi
        echo "Error: No such network: $name" >&2
        exit 1
        ;;
      *)
        echo "unsupported network command: $sub" >&2
        exit 1
        ;;
    esac
    ;;
  create)
    if [ -f "$STATE/fail-create" ]; then
      rm -f "$STATE/fail-create"
      echo "mock create failure" >&2
      exit 1
    fi
    name=""
    hostworkdir=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --name) name="$2"; shift 2 ;;
        --workdir) shift 2 ;;
        --label) printf '%s\n' "$2" >> "$STATE/$name.labels"; shift 2 ;;
        -v)
          case "$2" in
            *:/workspace:rw) hostworkdir="${2%%:/workspace:rw}" ;;
          esac
          shift 2
          ;;
        --init|--read-only) shift ;;
        --network|--dns|--cpus|--memory|--pids-limit|--user|--cap-drop|--security-opt|--tmpfs|--storage-opt|-e) shift 2 ;;
        *) break ;;
      esac
    done
    if [ -z "$name" ]; then
      echo "container name is required" >&2
      exit 1
    fi
    printf '%s\n' "$hostworkdir" > "$STATE/$name.workdir"
    printf '%s-%s\n' "$name" "$$" > "$STATE/$name.id"
    printf 'created\n' > "$STATE/$name.meta"
    exit 0
    ;;
  pull)
    exit 0
    ;;
  start)
    name="$1"
    if [ ! -f "$STATE/$name.meta" ]; then
      echo "No such container: $name" >&2
      exit 1
    fi
    printf 'running\n' > "$STATE/$name.state"
    exit 0
    ;;
  inspect)
    name="$1"
    if [ ! -f "$STATE/$name.meta" ]; then
      echo "Error: No such object: $name" >&2
      exit 1
    fi
    running=false
    if [ -f "$STATE/$name.state" ]; then running=true; fi
    id=$(cat "$STATE/$name.id" 2>/dev/null || printf '%s' "$name")
    printf '{"Id":"%s","State":{"Running":%s},"Config":{"Labels":{' "$id" "$running"
    first=1
    if [ -f "$STATE/$name.labels" ]; then
      while IFS= read -r line; do
        [ -n "$line" ] || continue
        key=${line%%=*}
        value=${line#*=}
        if [ $first -eq 1 ]; then first=0; else printf ','; fi
        printf '"%s":"%s"' "$key" "$value"
      done < "$STATE/$name.labels"
    fi
    printf '}}}\n'
    exit 0
    ;;
  rm)
    if [ -f "$STATE/rm-being-removed" ]; then
      rm -f "$STATE/rm-being-removed"
      echo "Error: container is being removed" >&2
      exit 1
    fi
    if [ -f "$STATE/fail-once-rm" ]; then
      rm -f "$STATE/fail-once-rm"
      echo "mock remove failure" >&2
      exit 1
    fi
    if [ "$1" = "-f" ]; then shift; fi
    name="$1"
    if [ -f "$STATE/$name.exec" ]; then
      while IFS= read -r pid; do
        tree_kill "$pid"
      done < "$STATE/$name.exec"
    fi
    rm -f "$STATE/$name.meta" "$STATE/$name.state" "$STATE/$name.workdir" \
      "$STATE/$name.labels" "$STATE/$name.exec" "$STATE/$name.id"
    exit 0
    ;;
  exec)
    while [ $# -gt 0 ]; do
      case "$1" in
        -u|-w|-e) shift 2 ;;
        -i) shift ;;
        *) break ;;
      esac
    done
    name="$1"
    shift
    if [ ! -f "$STATE/$name.meta" ]; then
      echo "Error: No such container: $name" >&2
      exit 1
    fi
    if [ -f "$STATE/fail-once-exec" ]; then
      rm -f "$STATE/fail-once-exec"
      echo "mock exec failure" >&2
      exit 1
    fi
    if [ -f "$STATE/$name.state" ] && [ ! -f "$STATE/allow-stopped" ]; then :; fi
    wd=$(cat "$STATE/$name.workdir")
    spec_flag="$2"
    script="$3"
    shift 3
    cd "$wd" || exit 97
    printf '%s\n' "$$" >> "$STATE/$name.exec"
    exec /bin/bash "$spec_flag" "$script" "$@"
    ;;
  *)
    echo "unsupported runtime command: $cmd" >&2
    exit 1
    ;;
esac
"#;
