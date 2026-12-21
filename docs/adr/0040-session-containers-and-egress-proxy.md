# ADR 0040: Session-scoped persistent containers and credential-injecting egress proxy

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0018](0018-region-deployment-and-sandbox-boundary.md), [ADR 0024](0024-container-sandbox-docker-api-with-bollard.md), [ADR 0031](0031-security-hardening-for-1.0.md), [sandbox and egress threat model](../threat-model-sandbox-egress.md)
- **Amended by**: [ADR 0042](0042-proxied-egress-host-firewall-prerequisite.md) (host/network firewall prerequisite and fixed proxy port for proxied egress; internal network alone does not isolate the host bridge gateway); [ADR 0043](0043-kubernetes-pod-sandbox-backend.md) (adds the Kubernetes Pod Sandbox provider with the same claim-label/lifecycle contract; container provider unchanged); [ADR 0050](0050-persistent-bash-shell-and-restart.md) (persistent bash shell per claim with `restart`/Gone semantics; timeout/cancel kill the shell and keep the healthy container); [ADR 0051](0051-proxied-egress-ca-trust-env.md) (expands the proxied-egress public CA trust environment to standard Node, Python, curl, and pip variables; system trust store unchanged)

## Context

The production container sandbox creates one short-lived container per `bash` command. Each command
runs with `--network none`, a read-only root filesystem, CPU/memory/PID limits, dropped
capabilities, and read-only resource mounts. That model is a strong isolation boundary, but it
cannot support coding workflows that need persistent state inside a session (installed packages,
build caches, long-lived checkouts) or controlled network access for `git fetch`/`git push`,
package installation, and API calls.

Giving that persistent container network access introduces two risks that the current sandbox
does not have: unrestricted egress can reach host services, cloud metadata, other tenants, or the
control plane, and putting real Git/MCP/API tokens in the container lets model-generated commands
read, copy, or exfiltrate them. Overturning the existing worker protocol is not an option:
[ADR 0001](0001-official-worker-compatibility.md) keeps the agent loop, session event log, and
model-provider credentials in `ma-server`; the worker claims work and executes tools.

The rollout proceeds in stages: first settling the architecture and shipping offline test seams,
followed by persistent container lifecycle management and the host-side credential-injecting egress
proxy. This ADR does not add a database migration or change `ma-store`.

## Decision

### 1. Boundary and no agent loop in the worker

- The server harness remains the single agent loop and canonical event writer. `ma-worker` only
  polls/claims work, hydrates session resources, executes open tool calls, heartbeats, and submits
  `user.tool_result` events through the existing official Environment Worker protocol.
- The persistent container runs tool commands for one claimed work item. It never calls a model
  provider, never runs a model loop, never receives model-provider API keys, and never receives the
  claim-bound `sessions_token` in its environment, filesystem, mounts, or command arguments.
- The egress proxy is a data-plane component for sandbox tool traffic only. It is not a tunnel to
  the control plane, does not proxy model traffic, and does not expose an admin or control API to
  the sandbox.
- No custom tunnel or worker-side protocol extension is introduced. Session events, heartbeats,
  stop handling, and tool results continue to flow through the existing worker client.

### 2. Container identity, lifecycle, quotas, and orphan cleanup

A session container is persistent across tool calls within one claimed work item, not across work
claims or workers.

- **Identity labels.** Every managed container carries Docker labels
  `runtide.managed=true`, `runtide.worker_id`, `runtide.work_id`, and
  `runtide.claim_generation`. Container names are not identity, contain no secrets, and are never
  used to prove ownership. Only containers whose labels parse and match the current worker and
  active `(work_id, claim_generation)` pair are reused.
- **Reuse and replacement.** A worker reuses a live container for the same active claim. If the
  container is missing or unhealthy, it creates a new one. A container whose work id or claim
  generation does not match an active claim is stale and is killed and removed; it is never
  adopted by a later claim. Containers from another worker are never touched.
- **Creation.** The worker probes runtime availability before admitting a session container. In
  the `production` deployment profile the container provider remains mandatory; an unavailable
  runtime fails the work item closed. There is no fallback to the local subprocess sandbox and no
  fallback to a container without the configured network policy.
- **Tool execution.** Tool calls execute in the existing session container (`docker exec` or the
  equivalent Docker API operation through `bollard`). Timeouts and cancellation terminate the
  in-container process tree and bound output; a cancelled command does not remove a healthy
  persistent container. The container process tree is isolated from the worker process tree.
- **Shutdown and lease loss.** On normal work completion, server-reported stop, lease loss,
  heartbeat fence failure, or worker `SIGTERM`, the worker cancels running execs, kills remaining
  container processes, and force-removes the container within a bounded cleanup timeout. Cleanup is
  idempotent and safe when the container auto-removal or another cleanup already won the race.
  Lease loss does not attempt a final write-back from a fenced claim.
- **Startup orphan reconciliation.** Before claiming new work, the worker lists containers carrying
  Runtide managed labels and plans cleanup from metadata only. Containers owned by this worker
  whose `(work_id, claim_generation)` is not active are removed. Containers owned by another worker
  or lacking valid managed labels are reported as foreign and left untouched. Individual removal
  failures are logged with metadata (no tokens) and retried; they are never adopted by new work.
  If the runtime is unreachable during reconciliation, the worker fails closed rather than claim
  work it cannot bound.
- **Idle cleanup.** A session container with no active execution is reclaimed after the configured
  idle timeout. The default policy is 8 containers per worker, a 30-minute idle timeout, and a
  10-second cleanup timeout; all values are validated and bounded at startup.
- **Quotas.** Default per-container limits are 1.0 CPU core, 512 MiB memory, 256 PIDs, and 1024 MiB
  disk. CPU, memory, and PID limits are enforced by the runtime. Disk enforcement uses the
  runtime's storage quota or a dedicated quota-backed volume; a provider that cannot enforce the
  configured disk quota is rejected for production admission rather than silently ignoring it.
  The per-worker container cap rejects new admission once reached. All containers keep the
  existing container hardening baseline: non-root worker UID/GID, read-only root filesystem,
  noexec/nosuid bounded `/tmp`, `cap-drop ALL`, `no-new-privileges`, init process, fixed container
  environment, no inherited host environment, no privileged mode, and no host PID/IPC/network/
  user namespace sharing.
- **Runtime trust boundary.** The container runtime socket grants host-equivalent control and is
  never mounted into a sandbox or exposed over the network. Only the trusted worker host process
  talks to the daemon. Production deployment should use a dedicated node pool or a runtime designed
  for multi-tenant sandbox scheduling as described in `docs/helm.md`; the host daemon compromise
  remains an operator-level residual risk.

### 3. Network mode and isolation

Session containers support only two network postures:

- **`none` (default).** No network namespace access beyond loopback, no DNS, no proxy attachment.
  This is the current `MA_SANDBOX_CONTAINER_EGRESS=none` behavior.
- **`proxied`.** The container attaches to a per-session internal network whose only reachable
  destination is the session's host-side egress proxy listener. The container has no direct
  internet route, no default bridge/NAT egress, no host network, no cloud metadata route, and no
  reachable control-plane/Postgres/KMS endpoint. DNS needed for allowed destinations is performed
  by the proxy; the container does not get unrestricted external DNS or non-HTTP egress. Non-HTTP
  protocols such as SSH, raw TCP, and UDP/QUIC are blocked by default.
- **Proxy placement.** The proxy runs outside the sandbox trust domain on the worker host or in a
  worker-managed sidecar, with its own process/user boundary and no access to the sandbox
  filesystem. Its data-plane listener is isolated per session (dedicated per-session network
  listener or equivalent source-bound mapping). Identity is derived from that listener/network
  binding, never from client-supplied headers such as `X-Session-Id`, `X-Forwarded-User`, or
  `Proxy-Authorization`. If a deployment shares one proxy across sessions, it must still isolate
  each session with a separate listener/port or network mapping; raw client headers are never
  trusted for session selection.
- **TLS interception for credential injection.** The proxy presents an ephemeral per-session
  upstream-facing leaf certificate signed by an ephemeral per-session CA. Only the public CA
  certificate is provided to the sandbox through a read-only trust file or tool environment
  (`SSL_CERT_FILE`/`GIT_SSL_CAINFO`); the CA private key exists only in the host-side proxy and is
  destroyed when the session container is removed. The proxy verifies upstream TLS against the
  normal system trust store and never disables certificate verification. The sandbox cannot route
  around the proxy, so trusting the ephemeral CA does not create a bypass.
- **DNS and SSRF defenses.** The proxy resolves allowlisted hostnames itself, rejects the request
  if any resolved address is not globally routable (using the shared `ma_domain::net::is_global_ip`
  classification, including IPv4-mapped IPv6 and special-purpose ranges), and connects only to the
  pinned checked addresses. It never accepts IP-literal destinations, never follows redirects on
  the client's behalf, and rejects hostnames that fail strict DNS label validation.

### 4. Credential injection protocol

Real Git/MCP/API tokens never enter the container environment, rootfs, bind mounts, command line,
stdout/stderr, event log, or worker log.

1. **Request path.** Tools use the proxy via `HTTPS_PROXY` and a read-only CA trust file. For an
   HTTPS request the client sends `CONNECT host:port`; for proxied HTTP requests only explicit
   allowlisted hosts are accepted (production bindings are HTTPS-only). The proxy rejects
   CONNECT to IP literals and to destinations not in the exact `(host, port)` allowlist.
2. **Policy check.** After authenticating the session from the per-session listener/network
   mapping, the proxy evaluates the destination against the session's `EgressPolicy`: gateway
   available, valid non-IP hostname, exact host and port allowlisted, non-empty DNS result, and
   every resolved address globally routable. A denial returns a generic error without contacting
   the destination. If the proxy is unavailable, there is no direct fallback; clients fail closed.
3. **TLS interception and validation.** The proxy terminates the sandbox-side TLS with the
   per-session ephemeral certificate and validates that SNI and the HTTP `Host`/authority header
   match the policy-checked destination. It then opens an upstream TLS connection to a pinned
   resolved address with normal certificate verification.
4. **Header sanitization and injection.** The proxy strips hop-by-hop headers and any
   client-supplied `Authorization`, `Proxy-Authorization`, `Cookie`, and configured injection
   header before forwarding. Only after destination validation does it resolve the session's
   credential binding through the host-side `EgressCredentialProvider` (scoped to workspace,
   session, work id, and claim generation) and replace the configured header (for example
   `Authorization` for Git over HTTPS). Injection is a replacement, never an append. A binding is
   scoped to one destination and one logical credential id; cookie, host, content-length,
   transfer-encoding, connection, upgrade, TE, trailer, keep-alive, and proxy-* headers are rejected
   as injection targets.
5. **Credential lifecycle.** Credential material is held in proxy memory only for the lifetime of
   the claim generation, is never persisted to disk or returned to the sandbox, and is dropped on
   claim rotation, lease loss, session stop, or proxy shutdown. Credential resolution failures
   return a generic failure and do not forward the request.
6. **Observability.** Proxy logs record metadata only (session/work labels, destination host and
   port, method, status, byte counts, latency, denial reason). They never record headers, bodies,
   tokens, or TLS key material. Error responses and events never echo injected credentials or
   upstream headers. The sandbox receives no upstream token even when a request is denied.

### 5. Seam types and offline conformance fixtures

The architecture starts from production seam types under `crates/ma-worker/src/sandbox/` with safe
defaults and offline fixtures:

- `sandbox::runtime`: `ContainerRuntimeProbe` trait, production `DockerRuntimeProbe` (bounded local
  Docker daemon ping through `bollard`), and `ContainerRuntimeAvailability`/reasons. The existing
  container sandbox Docker probe uses the same local probe helper, so probe behavior stays single-
  sourced.
- `sandbox::egress`: default-deny `EgressPolicy` with exact host/port allow entries, strict
  hostname validation (no IP literals or wildcards), `evaluate(destination, gateway_state,
  resolved_addresses)` with global-IP enforcement, `EgressGateway` trait, `CredentialBinding`
  validation, `EgressCredentialProvider`/`inject_credential` resolver seam, and
  `InjectedCredential` whose `Debug` output redacts the secret. `EgressGatewayState` defaults to
  `Unavailable`.
- `sandbox::session`: managed container label encode/parse with validation, `SessionContainerQuotas`
  and `SessionLifecyclePolicy` defaults/validation, fail-closed `admit_session_container` (runtime
  available, proxy available when egress is required, per-worker quota not exceeded), and
  deterministic `plan_orphan_cleanup` (remove stale own containers, keep active claims, leave
  foreign/unmanaged containers untouched).
- `crates/ma-worker/tests/sandbox_conformance/egress_seams_fixtures.rs` and recorded JSON fixtures under
  `crates/ma-worker/tests/fixtures/egress_seams/` exercise Docker-available/unavailable fixtures, safe
  defaults, policy/credential denial cases, admission outcomes, and orphan cleanup without a
  Docker daemon. They run in the existing offline `sandbox_conformance` suite.
- The persistent container lifecycle provider and the live host-side TLS-intercepting egress proxy
  layer directly onto these seams; live Docker/K8s runtime, `git fetch/push`, TLS, and secret
  scanning evidence are verified against real runtimes rather than offline fixtures alone.

### 6. Failure modes and fail-safe defaults

| Failure | Required behavior |
| --- | --- |
| Docker daemon/socket unavailable at startup, admission, create, or exec | Reject the work/session container; no local-sandbox fallback, no unproxied container, no stale claim adoption. |
| Container runtime not `production-ready` capability | Production admission rejects the provider before work executes. |
| Egress proxy unavailable or timing out when egress is required | Admission rejects the session container; existing proxied requests fail closed with no direct fallback. |
| Credential provider unavailable or binding invalid | Deny the request before upstream contact; never fall back to client-supplied credentials. |
| DNS resolves to any non-global address, is empty, times out, or changes after check | Deny; connect only to pinned checked global addresses; no redirects. |
| Host not allowlisted, IP literal, port mismatch, invalid hostname, forbidden header | Deny at policy evaluation; return generic error with no destination contact. |
| Quota limit reached (memory/CPU/PID/disk or per-worker cap) | Reject new admission/exec with explicit tool error; never relax limits silently. |
| Worker crash, `SIGTERM`, or lease loss | Cancel execs, kill process tree, force-remove container within cleanup timeout; startup reconciliation removes leftovers by labels before new claims. |
| Cleanup/remove fails or races auto-removal | Idempotent retry; stale container is never adopted; metadata-only warning. |
| Unknown/foreign/malformed container labels | Never remove or adopt; report foreign for operator attention. |
| Unexpected sandbox egress or protocol attempt | Network isolation and proxy policy deny by default; container capabilities/socket mount rules prevent runtime access. |

### 7. No worker agent loop and no control-plane exposure

- `ma-worker` does not call model providers, does not hold model API keys, and does not write
  `agent.*` events. Session containers do not receive server credentials, environment keys,
  service keys, database URLs, KMS material, or the claim-bound `sessions_token`.
- The egress proxy forwards only sandbox tool HTTP(S) traffic covered by the session policy. It
  does not proxy server control-plane requests, model calls, or MCP server-side execution, and it
  exposes no admin/metrics/control listener to the session network.
- The worker's existing control-plane connection remains worker-to-server over HTTP/TLS; no tunnel
  is created from the container into the server, and the session token never crosses into the
  sandbox boundary.

## Consequences

- The seam modules, safe defaults, and offline fixtures are covered by the `sandbox_conformance`
  suite.
- Persistent container lifecycle (creation, reuse, quotas, admission, cancellation, lease-loss,
  crash/restart cleanup, and concurrency) builds on the tested label/quota/admission/cleanup seams
  and is verified with real container-runtime tests.
- The host-side egress proxy (TLS interception, allowlist/SSRF checks, and credential injection)
  builds on the tested policy/injection seams and is verified with live `git fetch/push`,
  package/HTTP, denial/SSRF, and container/rootfs/mount/log secret-scan tests.
- No database schema, migration, `ma-store`, API wire type, or worker protocol change is needed.
- Operators must treat a reachable container runtime daemon as privileged host infrastructure; the
  Helm guidance for dedicated node pools/runtime sockets continues to apply.
- Residual risks and verification mapping are documented in
  [`docs/threat-model-sandbox-egress.md`](../threat-model-sandbox-egress.md).

## Rejected alternatives

- **Put real tokens in container environment variables, git config, or mounted secret files.**
  Untrusted tool code runs inside the session container and can read environment, files, process
  arguments, and memory; this violates the credential boundary and cannot be made safe by file
  permissions.
- **Use a host-network or direct-NAT container with domain-based firewall rules only.** Without
  TLS interception and proxy enforcement, credential injection is impossible, DNS/SNI tricks and
  IP-based rules are bypassable, and egress cannot be audited per session.
- **Pass `CONNECT` tunnels through without TLS termination.** The proxy cannot safely inspect
  destination-bound HTTP requests or inject per-host headers, and blind tunneling weakens the
  allowlist and credential boundary.
- **Mount the Docker socket or runtime API inside the sandbox.** It gives root-equivalent control
  of the host and other tenants' containers.
- **Adopt persistent containers by name or session id without claim generation.** A stale or
  foreign container can survive a lease change and leak workspace state or run under another
  claim; labels with `work_id` and `claim_generation` prevent this.
- **Claiming runtime completion with offline fixtures alone.** Shipping the seams first with
  offline fixtures keeps policy and reconciliation logic deterministic, while live container,
  proxy, TLS, and Git validation gates runtime readiness separately.
- **Move the agent loop or model credentials into the worker to simplify execution.** Violates
  ADR 0001 and expands the credential and control-plane blast radius.
