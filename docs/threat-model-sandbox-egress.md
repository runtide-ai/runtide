# Threat model: session containers and credential-injecting egress

- **Status**: Session container lifecycle and credential-injecting egress proxy controls are
  implemented in `ma-worker` under [ADR 0040](adr/0040-session-containers-and-egress-proxy.md)
  and [ADR 0042](adr/0042-proxied-egress-host-firewall-prerequisite.md).
  `ma-worker` runs persistent claim-labeled session containers with exec process-tree
  timeout/cancellation, startup orphan reconciliation, idle reclamation, quota, and bounded
  cleanup. `MA_SANDBOX_CONTAINER_EGRESS` supports `none` (default, no network) and `proxied`
  (per-session internal network with DNS pinned to `127.0.0.1`, a fixed-port host-side per-session
  HTTP(S) proxy with ephemeral TLS interception, exact allowlist/SSRF enforcement, pinned DNS,
  header sanitization, and host-side credential injection). Proxied mode requires the deployment
  to enforce the host/network firewall prerequisite in ADR 0042 and to acknowledge it via
  `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true`; startup and Helm
  rendering fail closed without it. Offline conformance tests cover policy, proxy protocol/TLS,
  path ambiguity/trailer rejection, header and credential handling, logging redaction, and
  container/network/proxy cleanup; fake-runtime tests assert the pinned DNS flag and cleanup. Crash/restart
  orphan reconciliation requires a stable worker identity (`MA_WORKER_ID` / `--worker-id`; Helm
  defaults it to the pod name and requires fixed identities to be unique per live worker); the
  default random per-process identity is unique live but cannot reclaim a crashed predecessor's
  containers. Operators enabling `proxied` egress should also verify the ADR 0042 host firewall
  rule and real `git fetch`/`git push` flows on their target runtime before enabling production
  traffic.
- **Scope**: session-scoped persistent container execution in `ma-worker`, the host-side
  credential-injecting egress proxy, container lifecycle/quotas/orphan cleanup, and the boundary
  with `ma-server` and the session event log.
  The Kubernetes Pod sandbox provider (ADR 0043) applies the same claim-label, credentials,
  fail-closed admission, and cleanup controls with Pods in a dedicated namespace: no
  ServiceAccount token or service links in sandbox Pods, per-Pod deny-all NetworkPolicy (`none`
  egress only), per-workdir `subPath` volume mounts, hardened security contexts, and a required
  operator acknowledgement for per-Pod PID/disk quota and NetworkPolicy enforcement. CNI
  NetworkPolicy enforcement and kubelet/volume quota controls are deployment dependencies verified
  by the target-cluster gate, not proven by offline fixtures.
- **Related**: [ADR 0001](adr/0001-official-worker-compatibility.md) (agent loop stays on the
  server), [ADR 0006](adr/0006-deployment-and-sandbox-isolation.md), [ADR 0018](adr/0018-region-deployment-and-sandbox-boundary.md),
  [ADR 0024](adr/0024-container-sandbox-docker-api-with-bollard.md), [ADR 0031](adr/0031-security-hardening-for-1.0.md),
  [ADR 0040](adr/0040-session-containers-and-egress-proxy.md), [ADR 0042](adr/0042-proxied-egress-host-firewall-prerequisite.md), [ADR 0043](adr/0043-kubernetes-pod-sandbox-backend.md), [ADR 0051](adr/0051-proxied-egress-ca-trust-env.md),
  [internal security review](security-review.md).

## 1. Assets

- **Upstream credentials**: Git credentials/tokens, MCP/API tokens, and other workspace-scoped
  secrets that the sandbox must use for allowed destinations.
- **Workspace and session data**: session workspace files, hydrated files/skills/memory, and
  session event/result data.
- **Control-plane credentials and interfaces**: environment service keys, claim-bound
  `sessions_token`, Postgres access, KMS/Vault material, admin endpoints, and model-provider API
  keys.
- **Worker host and runtime**: worker process, host filesystem, Docker socket/container runtime
  daemon, other containers on the host, and the egress proxy process/CA key.
- **Other sessions/workspaces**: containers, workspaces, credentials, and proxy listeners belonging
  to other work claims or tenants.
- **Audit and logs**: worker, proxy, server, and event logs that must not contain credentials or
  sensitive request bodies.

## 2. Trust boundaries

| Zone | Trust level | Notes |
| --- | --- | --- |
| `ma-server` control plane | Trusted | Agent loop, canonical event writer, model-provider calls, credential authority. Never exposed to the sandbox. |
| Worker process | Trusted but least-privilege | Holds environment key and claim-bound session token in memory; executes tool calls and coordinates container lifecycle. Does not hold model-provider credentials or run the agent loop. |
| Container runtime daemon / socket | Trusted, host-privileged | Root-equivalent host control; must not be reachable from the sandbox. Dedicated node pool/runtime preferred. |
| Host-side egress proxy | Trusted data-plane component | Holds upstream credentials and per-session CA private key in memory; isolated from sandbox; no admin/control interface on the sandbox network. |
| Session container | **Untrusted** | Runs arbitrary model-generated user/tool commands. Can read/write its workspace mounts, spawn processes, open allowed network connections, and inspect everything inside the container. Assumed root inside its container boundary. |
| Network between container and proxy | Untrusted | Only HTTP(S) proxy traffic; all policy, identity, TLS termination, and credential injection happen at the proxy boundary. |
| Upstream internet | Untrusted | TLS verified by the proxy; allowlisted hostnames are the only reachable destinations. |
| Other sessions/workspaces | Untrusted | Separate networks, labels, volumes, and credential scopes. |

## 3. Attacker capabilities and non-goals

The primary attacker controls commands executed inside a session container (directly or through a
compromised dependency/tool) and can:

- read files, environment variables, process arguments, and memory inside its container and
  writable workspace mounts;
- write files, spawn or hide processes, emit arbitrary stdout/stderr, and attempt resource
  exhaustion;
- open connections to any address reachable on its network namespace, issue arbitrary HTTP(S) or
  CONNECT requests, supply arbitrary headers, and attempt DNS rebinding/SSRF;
- attempt to keep or reuse a container across work claims and to confuse worker cleanup.

The attacker does not initially control the worker process, the host runtime daemon/socket, the
egress proxy, the server control plane, or another tenant's credentials. Compromise of the
container runtime daemon or worker host is treated as a host-level compromise whose blast radius
must be limited by deployment posture and is a residual risk, not a control claimed by this model.
The model does not cover physical access, supply-chain compromise of signed worker/container images,
or side channels outside the listed boundaries.

## 4. Threats and controls

| ID | Threat | Impact | Required controls | Verification |
| --- | --- | --- | --- | --- |
| T-01 | **Upstream token exposure in sandbox**: token in env, rootfs, bind mount, command line, git config, stdout/stderr, or log. | Credential theft and misuse outside the session. | Real tokens never enter the container; proxy injects host-side only (ADR 0040 §4). Container receives only proxy URL/read-only public CA cert/ephemeral session trust, never a real upstream token. Proxy/provider logs metadata only; `Debug` for injected headers redacts values. | Unit seam tests (`InjectedCredential` redaction + default-deny policy) and offline proxy tests verify host-side injection, client credential stripping, secret absence from container env/create-args/response bodies/proxy logs, and credential clearing on shutdown; live container/rootfs/mount/env/stdout/stderr/event scan remains a target-runtime gate. |
| T-02 | **Egress bypass / SSRF**: sandbox reaches metadata service, host loopback, Postgres/KMS, control plane, another tenant, or arbitrary internet. | Credential/data theft, lateral movement, control-plane compromise. | Default `none` network; proxied mode gives a per-session internal network with no default internet route and DNS pinned to `127.0.0.1`; the deployment enforces the ADR 0042 host/network firewall rule so sandbox subnets reach only the fixed proxy port on the session gateway and cannot reach host services, Postgres/KMS, control plane, metadata `169.254.169.254`, or other tenants; worker startup and Helm fail closed unless the prerequisite is acknowledged. Proxy exact host/port allowlist, rejects IP literals and ambiguous paths, resolves itself, rejects any non-global address via shared global-IP classifier, pins resolved addresses, blocks redirects/trailers/non-HTTP egress. | `EgressPolicy` fixtures (allow, default deny, gateway unavailable, private/loopback/metadata/IPv4-mapped/mixed/empty DNS, IP literal, port mismatch), offline proxy tests (unlisted/IP-literal/port-mismatch denial, non-global/mixed/empty/failed DNS, non-HTTP/HTTP2-preface and ambiguous path/trailer rejection, fixed-port config/ack failures, stopped listener fail-closed), and an ignored Docker gate probing a non-proxy host gateway port and non-allowlisted host; live network/SSRF and host firewall evidence remain target-runtime gates. |
| T-03 | **Credential exfiltration to an allowed host**: malware in sandbox sends workspace data or attempts to reuse a credential through an allowed destination. | Data exfiltration to an allowlisted domain. | Narrow per-session destination allowlist; credential bound to one destination+header; client-supplied `Authorization`/`Cookie`/configured headers stripped; proxy replaces instead of appending; deny by default when no binding matches; metadata-only audit. Domain allowlists do not inspect request bodies or prevent data sent to an explicitly allowed host. | Policy/injection fixtures and proxy tests verify client `Authorization`/`Proxy-Authorization`/`Cookie`/identity headers and hop-by-hop headers are stripped, the configured injection header is replaced (never appended), and missing credentials deny before upstream contact; domain allowlists do not inspect request bodies, and narrow allowlist review remains an operational control. |
| T-04 | **Cross-claim/workspace container reuse**: stale or foreign container continues after lease change or is adopted by another work item/session. | Workspace data leak, wrong-claim execution, credential misuse. | `runtide.managed`, `runtide.worker_id`, `runtide.work_id`, `runtide.claim_generation` labels; reuse only for exact active claim; stale generation killed/removed; foreign/unmanaged containers left untouched and reported; credential scope tied to claim generation; no cross-session network/volumes. | Label encode/parse and orphan-cleanup fixtures, offline container create/reuse/exec/timeout/cancel/orphan/idle/quota/shutdown/concurrency tests, worker reconcile-before-claim, lease-loss and SIGTERM cleanup tests, managed-network reconciliation tests, and the ignored Docker production gate. |
| T-05 | **Container escape / runtime socket abuse**: sandbox accesses Docker socket, runs privileged/host-namespace, or exploits runtime. | Host root, other tenants, credentials. | Runtime socket never mounted into sandbox; no host PID/IPC/network/user namespaces; read-only rootfs; non-root UID/GID; `cap-drop ALL`; `no-new-privileges`; init; bounded tmpfs; fixed env; dedicated node pool/runtime posture. Runtime daemon vulnerability remains a host-level residual risk. | Existing container hardening tests/conformance; runtime validation on target topology; container/rootfs/log scan. |
| T-06 | **Proxy trust-boundary abuse**: sandbox forges session identity via headers, reaches another session's listener, abuses proxy control/admin endpoints, or exploits proxy parsing. | Cross-session credential use, token theft, proxy compromise. | Proxy outside sandbox trust domain; per-session listener/network mapping for identity, never client-supplied session/identity headers; admin/metrics listener not on session network; strict request/header parsing and hop-by-hop stripping; bounded request/response handling; no token/body/header logging; fail closed on proxy unavailable. | Gateway-unavailable/default-deny and forbidden-header binding fixtures; proxy tests cover strict request/header parsing, duplicate framing/smuggling rejection, header stripping, listener-derived identity, per-session listeners, and credential isolation. |
| T-07 | **TLS interception weakness**: proxy skips upstream verification or CA key leaks; sandbox bypasses proxy. | MITM or credential disclosure. | Ephemeral per-session CA; private key host-side memory only, destroyed on container removal; only public CA cert trusted inside sandbox via read-only file and standard CA env vars (`SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, `PIP_CERT`) on proxied containers only; system trust store is not modified and TLS verification is never disabled via env; upstream TLS uses normal system roots, never insecure skip; container has no internet route and host reachability is denied by the ADR 0042 firewall prerequisite, leaving only the fixed proxy listener; SNI/Host must match validated destination. | Policy/TLS contract tests; offline TLS tests verify the ephemeral CA/leaf chain with a rustls client, SNI and Host mismatch rejection before upstream contact, untrusted upstream certificate rejection, and redirect non-following; live Git/TLS tests remain a target-runtime gate. |
| T-08 | **DNS rebinding / TOCTOU**: hostname resolves to public IP at check time and private/host IP at connect time. | SSRF into host/private network. | Proxy resolves once, rejects if any answer is non-global, connects only to pinned checked addresses, preserves Host/SNI, never re-resolves for connect, no redirect-following; session container DNS is pinned to `127.0.0.1` so it cannot use host DNS to bypass the proxy. | `EgressPolicy::evaluate` resolved-address fixtures; offline proxy DNS-rebinding test resolves once and pins the first checked global address to the upstream transport; live resolver/SSRF tests remain a target-runtime gate. |
| T-09 | **Resource exhaustion / noisy neighbor**: unbounded processes, memory, CPU, disk, or containers starve worker/host. | DoS of worker/host/other sessions. | Per-container CPU/memory/PID/disk quotas enforced by runtime; per-worker max container admission; idle timeout; bounded cleanup timeout; output caps; proxy request size/time bounds. Disk quota must be enforced or provider rejected. | Quota/lifecycle defaults, validation boundaries, admission quota fixture, per-worker container cap, storage-quota create arguments, idle reclamation, and bounded cleanup tests; proxy config validates bounded DNS/connect/request timeouts, concurrency, header/body byte limits, and CA validity. |
| T-10 | **Orphan accumulation and cleanup leaks**: crash, SIGTERM, or lease loss leaves live containers or unremoved network/proxy state. | Data residue, resource leak, stale credential availability. | Startup metadata-only orphan reconciliation; SIGTERM/lease-loss kill+remove; idempotent force-remove with race handling; proxy session listener/CA/secret dropped on stop; cleanup failures retried and never adopted; idempotent cleanup; foreign containers untouched. | Orphan cleanup plan fixtures, startup reconciliation (including same stable identity restart recovery and foreign-identity isolation), SIGTERM/lease-loss/idle/quota/concurrent cleanup tests, proxied container tests proving container/network/proxy-listener/public-CA cleanup, network failure fail-closed behavior, and the ignored Docker production validation gate. |
| T-11 | **Control-plane/credential boundary violation**: worker or container receives server secrets or runs the agent loop. | Full credential compromise, protocol violation. | ADR 0001 boundary: agent loop and model calls stay in `ma-server`; worker holds only environment key/session token; token never enters container; proxy is tool data-plane only; no tunnel; no custom protocol. | Existing worker/protocol tests plus architectural review; no-secret scanning of container/args/env/logs remains a target-runtime gate. |
| T-12 | **Image/supply-chain and registry credential exposure**: mutable image or private registry credentials exposed to sandbox. | Malicious image or credential leak. | Pin images by digest in production; private image pull uses host/daemon credentials, never sandbox credentials; container image validation; no registry creds in env. | Existing image/pin checks; container admission/config validation; deployment policy. |
| T-13 | **Log/observability leakage**: tokens or request bodies written to worker/proxy/event logs or metrics labels. | Credential exposure via logs/metrics. | Metadata-only logs, redacted `Debug`, no headers/bodies/secrets in errors/metrics; synthetic fixtures only in tests and narrowly allowlisted if needed. | `InjectedCredential` Debug redaction test; proxy test captures tracing output for a request with client headers/body/query/token markers and asserts only metadata fields are logged; live scan evidence and existing secret scanning gates remain target-runtime gates. |

## 5. Fail-closed defaults

The sandbox policy and lifecycle types encode these defaults so implementations cannot accidentally
start open:

- `EgressPolicy::default()` allows no destinations; an allowlist entry is required for both host
  and exact port.
- `EgressGatewayState::default()` is `Unavailable`; every evaluation returns
  `Deny(ProxyUnavailable)` until a proxy is explicitly healthy.
- `EgressCredentialProvider` resolution errors deny the request; `CredentialBinding` rejects
  invalid/reserved headers and unallowlisted destinations; injected credential `Debug` redacts the
  value.
- `admit_session_container` rejects unavailable runtime, rejects required egress with unavailable
  proxy, and rejects at the per-worker container cap.
- `SessionContainerQuotas`/`SessionLifecyclePolicy` defaults are bounded and validate at startup;
  invalid/zero limits are rejected rather than treated as unlimited.
- `SessionContainerLabels::from_labels` requires the managed marker and complete validated labels;
  malformed or unmanaged containers are foreign and never removed or adopted.
- `plan_orphan_cleanup` removes only containers owned by the current worker whose claim is inactive;
  it never removes another worker's containers.
- Production admission rejects providers that do not declare a production-ready capability set
  (existing `SandboxCapabilities::is_production_ready` check).
- Proxied egress defaults to a deny-all allowlist, rejects plaintext HTTP in production, requires
  the container sandbox provider, requires a fixed proxy port (`>= 1024`, `0` only for library
  tests) and the ADR 0042 host gateway firewall acknowledgement at worker startup/Helm render,
  fails container admission/create closed when the per-session internal network or proxy listener
  cannot start, pins container DNS to `127.0.0.1`, resolves DNS once and pins only checked global
  addresses, rejects ambiguous request paths and chunked trailers, strips client
  credentials/hop-by-hop headers, and denies missing credentials before upstream contact;
  stopping a container or proxy clears credentials and CA material.
- Proxy logs contain only session/work labels, destination host/port, method, status, byte counts,
  latency, and a fixed denial reason; headers, bodies, query strings, tokens, and TLS keys are
  never logged.

## 6. Residual risks and open verification

- A compromised host runtime daemon or worker process can control all sandboxes on the host; this
  model relies on runtime isolation, least privilege, and dedicated nodes for multi-tenant
  production.
- An allowlisted upstream host can receive any data the sandbox chooses to send to it; domain
  allowlists are not a data-loss-prevention system. Keep allowlists narrow and review per-workspace.
- Kernel/runtime vulnerabilities enable container escape class risks that require host/runtime
  patching and an independent security review.
- The egress proxy runs as a separate worker-managed child process with a cleared environment,
  `/` working directory, its own process group, and no sandbox mounts or sandbox paths; it still
  runs on the host under the worker's UID/trust domain unless the deployment isolates the worker
  account. Worker-host compromise remains a host-level residual risk as stated above.
- If the ADR 0042 host/network firewall rule is missing or misconfigured, a sandbox may reach
  host gateway listeners even though the proxy still enforces its allowlist and the container has
  no direct internet route. The acknowledgment flag records operator responsibility and is not
  enforcement; the manual gate must be run on the target host/network policy before claiming
  proxied egress support, and a missing rule is an operator incident.
- Proxied container TLS trust is injected through standard client environment variables
  (`SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`,
  `CURL_CA_BUNDLE`, `PIP_CERT`) pointing at the read-only `/run/runtide/ca.pem`. The container
  root filesystem is read-only and the system trust store is intentionally not modified
  (ADR 0051), so tools that ignore these variables and consult only the system trust store fail
  TLS verification against the ephemeral proxy CA.
- Offline fixtures verify policy, defaults, and local proxy/container mechanics; operators enabling
  proxied egress should also run the target-runtime container/proxy/firewall checks in
  [`production-sandbox-validation.md`](production-sandbox-validation.md) on their production nodes.
- Operators deploying in regulated environments should pair this threat model and
  [`security-review.md`](security-review.md) with their organization's security review process.
