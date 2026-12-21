# ADR 0050: Persistent bash shell per claim and `restart`

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0003](0003-tenancy-and-auth.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0009](0009-provisioning-and-clarifications.md), [ADR 0021](0021-work-queue-hot-path-fencing-and-indexes.md), [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0043](0043-kubernetes-pod-sandbox-backend.md), [`docs/compatibility.md`](../compatibility.md)
- **Amends**: [ADR 0040](0040-session-containers-and-egress-proxy.md) (tool execution becomes a persistent shell within the claim container; timeout/cancel kill the shell and require `restart`), [ADR 0043](0043-kubernetes-pod-sandbox-backend.md) (persistent shell over `pods/exec` with the stdin channel)

## Context

The pinned Managed Agents `agent_toolset_20260401` bash tool runs commands in a persistent
`/bin/bash` session: cwd, environment, and background jobs survive across calls, output is framed
with per-call sentinels, and once the shell ends (timeout, cancellation, process exit, or transport
loss) every call is refused with an explicit hint until one passes `restart: true`. Empty command
with `restart: true` returns `bash session restarted`; `restart: true` kills the old shell and its
background jobs and starts a fresh shell in the original workdir and environment.

Before this ADR, Runtide's `ma-worker` started a new `/bin/bash -c` or `docker exec` per call
(local, container, and Kubernetes Pod providers), so `cd` and `export` did not persist, background
jobs did not belong to a session shell, and the bash tool schema had no `restart` input. The
session containers and Pods already carry claim labels and are destroyed at claim cleanup
(ADR 0040/0043); the shell must fit that lifecycle rather than becoming a cross-claim process.

## Decision

### 1. Claim-scoped lifecycle

A persistent shell is owned by one `Sandbox`/work claim and is never shared across claims or
workers. Local workdirs, session containers, and sandbox Pods are already created and cleaned per
claim generation; the shell process lives only as long as that sandbox and is killed when the
sandbox cleanup runs (including `cleanup_containers`, stop, lease loss, idle reclamation, and
worker shutdown). Dropping the sandbox also kills a still-live shell and its process group. There
is no persistence across claims, restarts, or workers, and no database migration or worker-protocol
change is needed.

### 2. Tool schema and request semantics

The model-facing `bash` tool keeps `command` and `timeout_ms` and adds optional
`restart: boolean`; `command` is optional only for a restart-only call, and the description states
that the shell is persistent and that cwd/environment persist across calls. The worker parses the
same input shape in all providers:

- `restart` must be a boolean when present; `timeout_ms` must be an integer (0/omitted uses the
  configured default clamped to `1..=600000`).
- `restart: true` with no `command` (or a blank command) closes any live shell and returns
  `bash session restarted` without lazily spawning a shell.
- `restart: true` with a command closes the old shell and its background jobs, starts a new shell
  from the original workdir and environment, then runs that command.
- Without `restart`, a missing/blank command is an input error, and any previously ended shell is
  reported as gone: the command is not sent and the result contains an explicit instruction to
  call `bash` with `restart: true`.

### 3. Shell protocol and serialization

Each shell is a long-lived `/bin/bash --noprofile --norc` process using pipes (never a PTY).
Startup duplicates the output pipes onto file descriptors 30/31, detaches shell diagnostics, and
writes a NUL byte to stderr; the worker ignores stderr bytes before that marker. Each call runs
`eval` inside a fixed frame with a per-call random nonce sentinel printed on both streams, so a
command that prints a fixed sentinel cannot spoof the exit status. `</dev/null` prevents stdin
blocking and output redirection restores fd 30/31 after commands change them. Calls are serialized
per sandbox. Captured stdout/stderr retain the existing bounded capture, tail-truncation, and
`.tmp/bash-output-*` spill format (`max_output_bytes`), and non-zero exit codes are reported as
tool errors.

### 4. Gone and restart semantics

The shell is marked gone when the command times out, cancellation signals the stop watch, the
shell process exits (for example `exit`), or the exec/WebSocket transport closes unexpectedly.
The driver kills the shell process tree/group and background jobs, discards the old session, and
returns the timeout/cancellation/exit result (including a shell-gone hint for process exit and
transport failure). Subsequent calls without `restart: true` are refused; `restart: true` kills any
remaining old jobs and starts a fresh shell at the original workdir/environment. A healthy
session container or Pod is kept on timeout/cancel/restart; only claim cleanup removes it.

### 5. Provider behavior

- **Local (development/tests):** `/bin/bash --noprofile --norc` in its own process group anchored
  by an unreaped group anchor, with a watchdog process that kills the group when the worker's
  stdin pipe closes. The sanitized environment keeps `PATH`, `HOME`, `PWD`, `TMPDIR`, and
  `TERM=dumb` plus `PS1=`, `PS2=`, and `HISTFILE=`; inherited worker credentials are not passed.
  Timeout/cancel/restart/cleanup signal the group and Linux descendants (including `setsid`
  escapes) and reap the anchor.
- **Container (production):** one long-lived `docker exec -i` (or Docker API exec with
  `attach_stdin: true`) runs the shell launcher that records its pid in a container-local pid file
  before `exec`ing the shell. Stdin is forwarded to the exec; timeout/cancel/restart/cleanup use
  the existing `kill_exec` process-tree script and pid file, keeping the healthy container.
  Disconnect/exit of the exec stream marks the shell gone and is not silently reconnected.
- **Kubernetes Pod (production):** one long-lived `pods/exec` WebSocket with `stdin=true` and
  `v4.channel.k8s.io` channel-0 binary frames carries stdin; the same launcher records the pid file
  used by the existing in-Pod kill exec. A dropped/closed WebSocket marks the shell gone and never
  silently reconnects; restart opens a fresh exec in the same Pod, and claim cleanup removes the
  Pod as before.

The shared environment baseline is fixed and contains no credentials: `PATH`, `HOME`, `PWD`,
`TMPDIR`, `TERM=dumb`, `PS1=`, `PS2=`, `HISTFILE=`. Additional provider egress environment entries
remain unchanged.

### 6. Compatibility and tests

The official SDK/CLI workers already implement the persistent shell and `restart` semantics. An
older Runtide worker binary that predates this change does not persist state and does not honor
`restart` (its bash handler requires a string command, so restart-only calls fail); upgraded
servers that expose the new schema should be paired with upgraded workers. No wire event shape,
worker protocol endpoint, or database schema changes.

Offline tests cover the shared protocol (sentinel nonce, fake-sentinel rejection, exit codes,
output truncation/spill), local/container-mock/Kubernetes-fake persistent cwd/env/background jobs,
empty and command `restart`, Gone rejection after timeout/cancel/exit/transport loss, killing
background/`setsid` descendants, sandbox/claim cleanup, environment sanitization, per-sandbox
isolation, and the Kubernetes exec stdin channel against local HTTP/WebSocket doubles. The
existing live target-cluster/manual gates remain manual.

## Consequences

- Coding sessions can `cd`, export environment, and keep background jobs across bash calls within
  one claimed work item, matching the pinned tool semantics.
- Timeout/cancel/exit/transport loss no longer silently starts a new shell; models receive an
  explicit restart instruction and must pass `restart: true`.
- Each claimed sandbox holds one extra long-lived shell process (plus local anchor/watchdog) and
  container/Pod exec stream; cleanup and sandbox drop kill it. Idle container/Pod reclamation still
  removes an idle container/Pod, which marks its shell gone and requires `restart: true` on reuse.
- Old Runtide worker binaries remain wire-compatible but lack the new shell/restart behavior;
  operators should upgrade workers with the control plane.
- No new dependencies, migrations, or worker-protocol changes.

## Rejected alternatives

- **Cross-claim or cross-worker persistent shell daemon.** Violates claim isolation, complicates
  cleanup/fencing, and leaks model-generated state across sessions and tenants.
- **PTY-backed shell.** Echoes input, adds terminal state/line-discipline complexity, and changes
  output semantics; pipes with fd 30/31 sentinels already provide exit codes and clean stdout/stderr.
- **Automatic shell respawn after timeout/exit.** Hides the loss of cwd/environment/background
  jobs and diverges from the official contract that refuses calls until `restart: true`.
- **Removing/killing the session container or Pod on shell Gone.** Wastes the persistent workspace
  and contradicts ADR 0040/0043's rule that timeout/cancellation keeps the healthy container/Pod.
- **Fixed sentinel strings.** A command or background job printing a known marker could spoof
  framing; per-call random nonces avoid this without tool-schema changes.
