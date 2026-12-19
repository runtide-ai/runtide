# ADR 0024: Container sandbox Docker execution via the Docker API

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0018](0018-region-deployment-and-sandbox-boundary.md)

## Context

`ma-worker` executed each bash command by spawning the configured runtime CLI (`docker` or
`podman`). That required every worker image to bundle a matching runtime binary and relied on CLI
argument parsing for resource limits, mounts, and container cleanup. `bollard` exposes the Docker
daemon API directly over the local runtime socket while keeping the same container isolation
boundary.

## Decision

- For `MA_SANDBOX_CONTAINER_RUNTIME=docker`, `ContainerSandbox` lazily probes the local Docker daemon
  through `bollard` on first bash execution. If the daemon socket is reachable, container creation,
  start, log streaming, wait, image pull on missing-image, and forced cleanup use the Docker API.
- The API path preserves the CLI contract: image, container name, `bash -lc <command>`, working
  directory `/workspace`, fixed environment, host UID/GID, read-only rootfs, `/tmp` tmpfs, read-write
  workdir and read-only mount binds, `none` network, CPU/memory/PID limits, `cap-drop ALL`,
  `no-new-privileges`, init, and auto-remove.
- If the daemon probe fails (socket absent or unreachable), the sandbox falls back to the existing
  CLI path for `docker`. `podman` and absolute runtime paths always use the CLI. Sandbox creation
  does not require a live daemon; only bash execution does.
- Timeout or cancellation kills and force-removes the container through the active backend; cleanup
  removes active containers through the same backend. Output capture keeps the existing per-stream
  bound and truncation behavior.

## Consequences

- Default Docker deployments no longer need a Docker CLI in the worker image; they need read/write
  access to the mounted Docker socket. The Helm values and deployment docs describe this split.
- `podman` and absolute-path runtimes retain the existing CLI behavior and still require the CLI in
  the worker image.
- Image pulls performed by the API path are anonymous (`bollard` does not read the daemon's stored
  registry credentials); private images must be pre-pulled or the `podman`/CLI runtime used until
  credential discovery is added.
- Long-running commands that buffer output inside the container may lose that buffered output on a
  forced kill; both CLI and API paths share this pipe/daemon behavior. A wedged daemon can add up to
  the probe timeout once per sandbox before falling back to the CLI path.
- The workspace adds the `bollard` dependency with only the `pipe` feature (local Unix socket
  transport, no TLS stack).

## Rejected alternatives

- **Keep shelling out to `docker` only.** Forces a runtime CLI into every worker image and keeps
  container lifecycle/output handling coupled to CLI argument/text parsing.
- **Use `bollard` for all runtime values.** `podman` and custom absolute-path runtimes may not expose
  a compatible API socket; retaining the CLI path preserves compatibility.
- **Fail sandbox creation when the Docker socket is absent.** Breaks local tests and prevents file
  tools and development flows that never invoke containers; selection remains lazy at bash time.
