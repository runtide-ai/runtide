# Production sandbox validation

This document describes the repeatable sandbox validation harness referenced by
[`release-checklist.md`](release-checklist.md), [`compatibility.md`](compatibility.md), and ADRs
[0006](adr/0006-deployment-and-sandbox-isolation.md),
[0018](adr/0018-region-deployment-and-sandbox-boundary.md), and
[0024](adr/0024-container-sandbox-docker-api-with-bollard.md).

The harness exercises the **container sandbox provider** (`MA_SANDBOX_PROVIDER=container`) against
a real container runtime, image, and cgroup resource limits — and runs automatically on every pull
request and release tag in CI (`container-sandbox-docker-api`). The **Kubernetes Pod sandbox
provider** (`MA_SANDBOX_PROVIDER=kubernetes`, ADR 0043) provides a dedicated target-cluster test,
`kubernetes_pod_sandbox_manual_target_runtime_gate` in `sandbox_conformance`, for validating live
Kubernetes API, namespace, RBAC, NetworkPolicy, and shared work-volume enforcement. The local
subprocess sandbox (`MA_SANDBOX_PROVIDER=local`, `LocalSandbox`) is development and test only;
`production` profile admission refuses it.

Hermetic tests under `crates/ma-worker/tests/sandbox_conformance.rs` continuously verify the
provider contract offline; operators should also run `scripts/validate-sandbox.sh` (or the
Kubernetes target-cluster gate) on their own production node pool to confirm host cgroup, mount,
and network isolation behavior.

## What is validated

The ignored integration test
[`crates/ma-worker/tests/production_sandbox_validation.rs`](../crates/ma-worker/tests/production_sandbox_validation.rs)
runs through the public `Sandbox` surface and checks all of the following without skipping missing
checks:

| Area | Evidence collected | Pass criteria |
| --- | --- | --- |
| Prerequisites and preflight | Sandbox creation and a container `bash` command printing `sandbox-ready` | Runtime/image reachable and the configured workdir is visible to the container runtime |
| Capability declarations | `Sandbox::capabilities()` plus `SandboxCapabilities::default()`, `local()`, and a downgraded declaration | Declares `Container` isolation with read-only mounts, resource limits, egress control, and process-tree cleanup; `is_production_ready()` is true; default, local, and downgraded declarations fail closed |
| CPU limit | `/sys/fs/cgroup/cpu.max` (cgroup v2) or `cpu.cfs_quota_us` / `cpu.cfs_period_us` (cgroup v1) read inside the container | Effective CPU quota matches `MA_SANDBOX_CONTAINER_CPUS` within runtime rounding tolerance; missing or `max` quotas fail |
| Memory limit | `/sys/fs/cgroup/memory.max` (v2) or `memory.limit_in_bytes` (v1) read inside the container | Limit bytes equal `MA_SANDBOX_CONTAINER_MEMORY_MB` × 1 MiB; missing or unbounded limits fail |
| PID limit | `/sys/fs/cgroup/pids.max` (v2 or v1) read inside the container | Limit equals `MA_SANDBOX_CONTAINER_PIDS_LIMIT`; missing or `max` limits fail |
| Read-only mounts | `/proc/mounts` entry for `/workspace/ro-mount`; in-container write/create, hard-link, `chmod` + write, and move attempts; `write`, `edit`, and `write_file` against the registered read-only root; host file contents | Bind mount options contain `ro` and not `rw`; bash and file tools cannot modify, create, link, chmod, or move files; host files remain unchanged |
| Network egress denial | `/sys/class/net` interface state/flags, IPv4 local addresses (`/proc/net/fib_trie`), IPv6 interfaces (`/proc/net/if_inet6`), `/proc/net/route`, and a bash `/dev/tcp` connection attempt to a loopback listener bound on the validation host | No active non-loopback interface, no non-loopback IPv4/IPv6 address, and no default or non-loopback route exists; inert down kernel stub netdevs (for example Docker Desktop LinuxKit tunnel stubs) are tolerated only while down and address-free; container cannot reach the validation host listener |
| Workspace path confinement | Traversal and NUL writes, symlinked file and directory escapes for `read`/`write`/`edit`/`write_file`, mount root APIs (`ensure_mount_root`, `resolve_mount_root`, `prepare_mount_target`, `register_read_only_root`), in-container bash reads through the symlinks, and outside sentinel checks | All escapes are rejected, outside sentinel content is unchanged, and no outside files are created |
| Timeout process cleanup | Timed-out command writes start and background-child markers, result text, runtime container query filtered by the validation workdir mount, and a subsequent bash command | Result reports timeout, command started, no container still mounts the validation workdir, and the sandbox remains usable |
| Cancellation process cleanup | Pre-cancelled command marker check, running command with start and child markers, stop signal, result text, container query, and a subsequent bash command | Pre-cancelled command does not start; running command returns a cancelled error promptly; no container remains; sandbox remains usable |
| Cleanup ownership | Sandbox cleanup removes the owned workdir, repeated cleanup succeeds, outside sentinel remains intact, no symlink target was followed | Owned workdir removed, cleanup idempotent, outside sentinel unchanged; on Docker Desktop host file sharing, a transient permission error while a nested mountpoint is released is retried within a bounded wait and persistent errors fail |

Every check is recorded as a PASS/FAIL row and printed as a Markdown evidence table. The test prints
`SANDBOX_VALIDATION_RESULT=PASS` only when every row passes. Missing `MA_SANDBOX_CONTAINER_IMAGE`,
an unreachable runtime/image, unreadable cgroup files, or any failed check exits nonzero; there is
no skip or warning-only path.

## Topology prerequisites

Run the harness on the target production-like runtime topology (or a host/job with the same
runtime access and path visibility) at the release commit.

- **Build/run host**: a checkout of the repository plus a Rust toolchain (`cargo`) to compile the
  `ma-worker` integration test. The production runtime image does not need to contain Rust; run the
  harness from a build/ops host or a dedicated validation job that can access the runtime.
- **Runtime selection** (`MA_SANDBOX_CONTAINER_RUNTIME`):
  - `docker` (default): the Docker daemon must be reachable through a `unix://` `DOCKER_HOST` URI or
    the default `/var/run/docker.sock` (the provider uses the Docker API via `bollard`; non-unix
    `DOCKER_HOST`/context values are ignored by this code path). The worker image does
    not need a Docker CLI when the daemon socket is reachable. If the API socket is unavailable,
    the provider falls back to the `docker` CLI, so the validation host must then have a working
    `docker` CLI. Container cleanup verification uses the Docker API when reachable and otherwise
    the configured runtime CLI.
  - `podman` or an absolute path to a runtime binary: the runtime must be executable on the
    validation host and able to create/start containers. The provider invokes that runtime binary
    for each command, so that binary must be present and functional.
- **Sandbox image** (`MA_SANDBOX_CONTAINER_IMAGE`, required): the image must be loaded locally or
  pullable by the configured runtime (the Docker API pull path is anonymous; private images must
  be pre-pulled or the CLI runtime used). It must provide `bash` (the provider entry command) and
  `sleep` (used as a cancellable workload), and it must expose readable `/proc` and
  `/sys/fs/cgroup` files for cgroup v1 or v2. The container runs as the validation host/worker
  UID and GID; the image must accept that numeric user and allow access to `/workspace`.
- **Resource limits** (`MA_SANDBOX_CONTAINER_CPUS`, `MA_SANDBOX_CONTAINER_MEMORY_MB`,
  `MA_SANDBOX_CONTAINER_PIDS_LIMIT`, `MA_SANDBOX_CONTAINER_EGRESS`): set these to the production
  worker values being validated (defaults `1.0`, `512`, `256`, `none`). This harness accepts
  `egress=none`; proxied egress has a separate ignored manual acceptance gate
  (`egress_proxy::container::real_docker_proxied_egress_manual_gate` in the
  `sandbox_conformance` suite) that requires `MA_SANDBOX_PROXY_E2E=1`, a sandbox image, and an
  allowlisted HTTPS Git URL. Before running that gate, enforce the ADR 0042 host/network firewall
  prerequisite (block sandbox-subnet traffic to the host/gateway except the fixed proxy port
  `MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT`, default `3128`), and set
  `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true` for the worker. The gate
  also probes a non-proxy host gateway port and a non-allowlisted host and fails if either is
  reachable, and verifies that `HTTPS_PROXY` plus the standard CA trust variables
  (`SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`,
  `CURL_CA_BUNDLE`, `PIP_CERT`) point at the readable read-only `/run/runtide/ca.pem` without
  private key material. The runtime must enforce CPU, memory, and PID limits and expose the
  corresponding container cgroup files; a runtime that hides these files fails validation instead
  of skipping.
- **Workdir visibility**: the sandbox workdir is a host path bind-mounted into each command
  container. `RUNTIDE_SANDBOX_VALIDATION_WORK_ROOT` can set an absolute parent directory that the
  runtime daemon sees at the same path; otherwise `TMPDIR` is used. The path must not contain `:`.
  With a host Docker daemon or Kubernetes hostPath, the path seen by the daemon must match the path
  the harness writes. For the Helm chart, set `worker.workRootVolume.type=hostPath` with
  `hostPath` equal to `worker.workRoot`, use `hostPathType=Directory`, and pre-create that
  directory owned by the worker UID/GID (for example `10001:10001`; `fsGroup` does not apply to
  hostPath volumes). Run the harness where that same path is mounted; an `emptyDir` or `pvc` path
  inside a pod is not a path the host daemon resolves. See [`helm.md`](helm.md) for the chart's
  container sandbox wiring and `worker.runtimeSocket`.
- **Host loopback listener**: the egress check binds an ephemeral TCP listener on `127.0.0.1` of
  the validation host and verifies the container cannot reach it. No external internet access is
  required for validation.
- **Permissions**: the user running `cargo test` must be allowed to use the configured runtime
  (socket access or CLI) and bind mount the validation workdir. Run against an isolated host or
  validation job; the harness inspects runtime containers that mount its unique validation workdir.
- **Kubernetes production topology**: for the container provider use the chart's production values
  (`worker.sandbox.provider=container`, the configured image/runtime/limits/egress, and
  `worker.runtimeSocket.enabled=true` for the Docker socket). For the Kubernetes provider use the
  dedicated target-cluster gate below with `worker.sandbox.provider=kubernetes`. The Helm
  NetworkPolicy and worker pod settings are deployment controls; they do not replace runtime
  validation.

## Commands

> Note: `MA_SANDBOX_CONTAINER_IMAGE` must reference an image that provides `bash` and `sleep`
> (and readable `/proc` / `/sys/fs/cgroup`). A minimal image such as `bash:5` can be used for a
> local smoke where it provides `sleep`; production validation must use the actual sandbox runtime
> image reference or digest from the target topology.

Compile the harness:

```sh
cargo test -p ma-worker --test production_sandbox_validation --no-run
```

Run the wrapper with Docker and record the evidence file:

```sh
MA_SANDBOX_CONTAINER_IMAGE=<image> \
MA_SANDBOX_CONTAINER_RUNTIME=docker \
MA_SANDBOX_CONTAINER_CPUS=1.0 \
MA_SANDBOX_CONTAINER_MEMORY_MB=512 \
MA_SANDBOX_CONTAINER_PIDS_LIMIT=256 \
MA_SANDBOX_CONTAINER_EGRESS=none \
bash scripts/validate-sandbox.sh \
  --evidence-out target/sandbox-validation-$(date -u +%Y%m%dT%H%M%SZ).log
```

Select `podman` or an absolute runtime path with `MA_SANDBOX_CONTAINER_RUNTIME` (or
`--runtime`). For a Kubernetes hostPath/shared work root, add:

```sh
RUNTIDE_SANDBOX_VALIDATION_WORK_ROOT=/var/lib/runtide/work \
  bash scripts/validate-sandbox.sh --image <image> --evidence-out <file>
```

The equivalent direct command is:

```sh
MA_SANDBOX_CONTAINER_IMAGE=<image> \
MA_SANDBOX_CONTAINER_RUNTIME=docker \
cargo test -p ma-worker --test production_sandbox_validation \
  -- --ignored --nocapture --test-threads=1
```

`scripts/validate-sandbox.sh` requires the image and runtime prerequisites, runs the ignored live
test, and exits nonzero if `cargo test` fails, if
`SANDBOX_VALIDATION_RESULT=PASS` is absent, or if any `[FAIL]` row appears. It fails closed rather
than silently passing when prerequisites are missing. The local subprocess sandbox is never
selected by this validation.

## Kubernetes Pod sandbox target-cluster gate

The Kubernetes Pod sandbox provider is validated separately from the Docker harness. Run the
ignored test from a workload with the worker ServiceAccount token, CA bundle, and shared work
volume mounted, against an existing sandbox namespace whose CNI enforces NetworkPolicy:

```sh
MA_SANDBOX_KUBERNETES_E2E=1 \
MA_SANDBOX_KUBERNETES_E2E_IMAGE=<image> \
MA_SANDBOX_KUBERNETES_E2E_NAMESPACE=<namespace> \
MA_SANDBOX_KUBERNETES_E2E_WORK_ROOT=<mounted work root> \
MA_SANDBOX_KUBERNETES_E2E_WORK_VOLUME=<pvc:claim or hostPath:/path> \
cargo test -p ma-worker --test sandbox_conformance \
  kubernetes_pod_sandbox_manual_target_runtime_gate -- --ignored --nocapture
```

The gate fails closed on missing variables or failed checks and validates real Pod creation,
persistent `pods/exec`, the hardened Pod environment (no Kubernetes ServiceAccount token or
service-host environment in the sandbox), and bounded cleanup. It does not by itself prove
NetworkPolicy denial or per-Pod PID/disk quota enforcement; record separate target-cluster
evidence for those controls (and the ADR 0043 acknowledgement) in the release validation record.
No target-cluster run is recorded in this repository tree; leave the result blank until it is
actually executed.

## Pass/fail evidence table

Fill this run record with the passing validation output and attach the saved evidence file to the
release acceptance record. Leave it blank until the run actually happens; do not pre-fill a result.

| Field | Value |
| --- | --- |
| Release commit | |
| Date/time (UTC) | |
| Topology (cluster/host, runtime version) | |
| Sandbox image reference/digest | |
| Runtime / limits / egress settings | |
| Command run | |
| Evidence file path/checksum | |
| Result (`SANDBOX_VALIDATION_RESULT`) | |
| Operator | |

Per-check evidence copied from the run table:

| Check | Result | Evidence |
| --- | --- | --- |
| Runtime/image preflight | | |
| Capability declarations | | |
| CPU/memory/PID limits | | |
| Network egress denial | | |
| Read-only mounts | | |
| Workspace path confinement | | |
| Timeout process cleanup | | |
| Cancellation process cleanup | | |
| Post-check container cleanup | | |
| Cleanup ownership | | |
