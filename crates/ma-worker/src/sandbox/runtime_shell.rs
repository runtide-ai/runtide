// SPDX-License-Identifier: Apache-2.0

//! Shared shell launcher and process-tree kill argv used by container and Pod exec backends.
//!
//! Both providers run commands through the same pid-file launcher and kill script so timeout,
//! cancellation, shell restart, and cleanup terminate exactly the recorded process tree.

/// Launcher that records the persistent shell pid and execs `/bin/bash --noprofile --norc`.
pub(super) const SHELL_LAUNCHER: &str =
    r#"printf '%s\n' "$$" > "$1"; shift; exec /bin/bash --noprofile --norc"#;

/// Kills the process tree rooted at the pid recorded in `$1` (TERM then KILL).
///
/// Uses `ps` when present (Linux images with procps and the host fake runtime) and falls back to
/// `/proc/<pid>/status` so minimal Linux images need no extra tools.
pub(super) const KILL_TREE_SCRIPT: &str = r#"
pidfile="$1"
root=$(cat "$pidfile" 2>/dev/null)
rm -f "$pidfile"
case "$root" in ''|*[!0-9]*) exit 0 ;; esac
list=""
if [ -d /proc ]; then
  for status in /proc/[0-9]*/status; do
    [ -r "$status" ] || continue
    p=${status#/proc/}
    p=${p%/status}
    parent=""
    while IFS=$' \t' read -r key value _; do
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
exit 0
"#;

/// Builds the `/bin/bash` argv for one pid-file script invocation.
fn bash_argv(flag: &str, script: &str, label: &str, pid_file: &str) -> Vec<String> {
    vec![
        "/bin/bash".to_owned(),
        flag.to_owned(),
        script.to_owned(),
        label.to_owned(),
        pid_file.to_owned(),
    ]
}

/// Builds argv that records the persistent shell pid in `pid_file` and execs `/bin/bash`.
pub(super) fn shell_argv(pid_file: &str) -> Vec<String> {
    bash_argv("-c", SHELL_LAUNCHER, "runtide-shell", pid_file)
}

/// Builds argv that kills the process tree rooted at the pid recorded in `pid_file`.
pub(super) fn kill_argv(pid_file: &str) -> Vec<String> {
    bash_argv("-lc", KILL_TREE_SCRIPT, "runtide-kill", pid_file)
}
