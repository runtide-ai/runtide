# ADR 0043: Kubernetes Pod Sandbox as the first cloud-native production sandbox backend

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0018](0018-region-deployment-and-sandbox-boundary.md), [ADR 0024](0024-container-sandbox-docker-api-with-bollard.md), [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0042](0042-proxied-egress-host-firewall-prerequisite.md), [sandbox and egress threat model](../threat-model-sandbox-egress.md)
- **Amended by**: [ADR 0050](0050-persistent-bash-shell-and-restart.md) (persistent bash shell over `pods/exec` with the stdin channel, `restart`/Gone semantics, and unchanged claim cleanup)

## Context

ADR 0040 defines session-scoped persistent sandboxes and the fail-closed provider contract; the
implemented production provider (`MA_SANDBOX_PROVIDER=container`) runs persistent containers on
the worker host through the local Docker API or a runtime CLI. That provider is production-ready,
but it couples sandbox placement to the worker host: it mounts the host runtime socket, requires
the worker node to expose the host work root path, and leaves multi-tenant scheduling to
operators (dedicated node pools or a sandbox runtime).

A cloud-native production deployment should be able to place sandboxes through the Kubernetes
scheduler without exposing a host container-runtime socket to the worker pod and without sending
workspace data or credentials to a third-party sandbox service. The repository already deploys
the control plane and worker with Kubernetes resources and a Helm chart, and the production
profile requires an isolation provider with a fail-closed contract.

The candidates for the first cloud-native production sandbox backend were:

| Criterion | Kubernetes Pod Sandbox | E2B | Daytona |
| --- | --- | --- | --- |
| Isolation boundary | Pod/container boundary enforced by the cluster runtime; optional RuntimeClass/gVisor/Kata | Hosted Firecracker microVM | Self-hosted or hosted container/VM sandbox |
| Deployment and topology | Uses the existing cluster and Helm chart; one extra namespace and scoped RBAC; no second platform | External SaaS control plane and data plane; credentials and session data leave the operator's cluster | Requires a separate self-hosted Daytona control plane or hosted service; a second deployment topology to operate and secure |
| Dependencies | Existing workspace dependencies only (`reqwest`, `rustls`, `tokio`, `base64`, `ring`); Kubernetes REST plus the standard exec WebSocket subprotocol implemented in `ma-worker` | External API client dependency/contract tied to a hosted service; API version/contract drift | External API client dependency/contract and self-hosted platform version coupling |
| Credentials and egress | Worker authenticates to the cluster API with a scoped ServiceAccount token; sandboxes get no API token; per-pod deny-all NetworkPolicy; credentials stay host-side as in ADR 0040 | External API key and sandbox tokens must be stored and egressed; the hosted provider's network policy replaces operator control | Platform credentials plus sandbox tokens; network policy controlled by the platform |
| Offline verification | Pod/NetworkPolicy manifests, label ownership, admission, orphan cleanup, exec framing, and cancellation can all be tested offline against a fake `PodRuntime` and a local HTTP/WebSocket API double | Contract can only be approximated by a mock of a proprietary/hosted API; no offline proof against the real service | Same contract-mocking problem; needs a full second platform for realistic validation |
| Workload | Persistent claim-labelled Pod per work item, exec through the Kubernetes exec subresource, workspace volume mounted by `subPath` (only that claim's workdir and sealed read-only mirrors) | Requires syncing the host-side workspace to a remote VM; file tools and `bash` operate on different filesystems | Requires the same remote workspace synchronization seam |
| Operational security | Uses already-required cluster primitives (Pod Security, ResourceQuota, CNI NetworkPolicy, kubelet limits) and the existing node/pool story | Trusts a third party with untrusted model-generated code and workspace data | Operates a second control plane with its own auth and update surface |

## Decision

### 1. Selected backend

The first cloud-native production sandbox backend is the **Kubernetes Pod Sandbox** provider
(`MA_SANDBOX_PROVIDER=kubernetes`). `ma-worker` creates one persistent Pod per claimed work item
in a dedicated sandbox namespace, executes `bash` tool calls inside it through the Kubernetes
`pods/exec` subresource, keeps the built-in file tools and sealed read-only mirrors on the
worker-side workspace, and reuses the ADR 0040 claim-label, admission, quota, orphan-cleanup, and
bounded-removal semantics.

The existing `container` provider remains supported and unchanged. Production admission accepts
`container` or `kubernetes`; the local subprocess sandbox remains development-only.

### 2. Worker-to-cluster trust boundary

- The worker talks to the Kubernetes API server over HTTPS using a mounted ServiceAccount token
  file (`MA_SANDBOX_KUBERNETES_TOKEN_FILE`) and CA bundle
  (`MA_SANDBOX_KUBERNETES_CA_CERT_FILE`); the token is read per request so projected token
  rotation works, is never logged, and is never placed in a sandbox Pod, environment, argv, or
  volume. The worker requires `https` for the API URL in the production profile (plaintext `http`
  is accepted only by explicit test-only options).
- The Helm chart renders a namespaced `Role`/`RoleBinding` for the worker ServiceAccount limited
  to `pods`, `pods/exec`, and `networkpolicies` in the sandbox namespace, and enables the
  ServiceAccount token mount for the worker pod when the Kubernetes provider is selected.
- Sandbox Pods set `automountServiceAccountToken: false` and `enableServiceLinks: false`: the
  sandbox never receives cluster credentials or service discovery environment variables.

### 3. Pod identity, lifecycle, and workspace scoping

- Managed Pods carry the ADR 0040 labels `runtide.managed=true`, `runtide.worker_id`,
  `runtide.work_id`, and `runtide.claim_generation`; label values are validated against the
  Kubernetes label syntax (fail-closed) before creation. A Pod is reused only for the exact
  active claim; stale generations are removed and foreign/unmanaged Pods are reported and left
  untouched. Startup reconciliation, idle reclamation, per-worker quota, shutdown, and bounded
  force-removal match the container provider semantics.
- The Pod has one container named `sandbox`, running the configured image as the worker
  workdir's UID/GID with `runAsNonRoot`, a read-only root filesystem, all capabilities dropped,
  `allowPrivilegeEscalation: false`, `seccompProfile: RuntimeDefault`, `restartPolicy: Never`,
  and a fixed environment (no host environment inheritance).
- The workspace volume is mounted at `/workspace` with `subPath` equal to the sandbox workdir
  relative to `MA_WORKER_ROOT`/`--work-root`, so the Pod sees only its own workdir. Registered
  read-only resource roots are copied to sealed mirrors outside the writable workdir and mounted
  read-only at their logical workspace paths as additional `subPath` volume mounts. The volume is
  either a PVC shared with the worker (`pvc:<claim>`) or a node `hostPath` equal to the worker
  work root (`hostPath:<absolute path>`) with the Pod pinned to the worker node via
  `MA_SANDBOX_KUBERNETES_NODE_NAME` (rendered from the Downward API `spec.nodeName`).
- CPU and memory limits are Pod `resources.limits`; the disk quota is requested as an
  `ephemeral-storage` limit. A `sizeLimit`-bounded `emptyDir` provides `/tmp`. Process-tree
  timeout/cancellation runs a separate in-pod kill exec and keeps the healthy Pod, as in the
  container provider.
- Kubernetes Pod objects do not carry a per-Pod PID limit or a hard per-volume disk quota.
  Consistent with ADR 0042's acknowledgement model, the Kubernetes provider requires an explicit
  operator acknowledgement (`MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED=true` and the
  Helm value `worker.sandbox.kubernetes.quotaEnforcementAcknowledged=true`) that the target
  deployment enforces per-Pod PID limits (for example kubelet `podPidsLimit`), volume/storage
  quota, and NetworkPolicy enforcement. Startup and Helm rendering fail closed without it. The
  flag records operator responsibility and is verified by the target-cluster acceptance gate, not
  by the worker.

### 4. Egress and credentials

- The Kubernetes provider supports `none` egress only. For every sandbox Pod the worker creates
  and removes a matching `networking.k8s.io/v1` `NetworkPolicy` selected by the Pod's claim
  labels with `policyTypes: [Ingress, Egress]` and no ingress or egress rules, denying all
  traffic when the cluster CNI enforces NetworkPolicy. Configuring `proxied` egress with the
  Kubernetes provider is rejected fail-closed at worker startup and Helm render; proxied egress
  remains implemented by the container provider under ADR 0040/0042.
- No upstream Git/MCP/API credential enters the sandbox Pod. Repository hydration and credential
  handling remain host-side and unchanged; a sandbox has no Kubernetes API token and no
  control-plane or worker-host network route.
- The worker deletes the Pod and waits for it to disappear before deleting the matching
  NetworkPolicy, so a terminating Pod does not outlive its deny-all policy.

### 5. Offline verification and target-runtime gate

- The provider exposes a `PodRuntime` seam. Offline conformance tests drive the public
  `Sandbox` contract with a fake `PodRuntime` (including exec timeout/cancellation, persistent
  reuse, claim labels, orphan reconciliation, idle reclamation, quota, shutdown, read-only
  mounts, and capability reporting) and exercise the real Kubernetes API runtime against a local
  HTTP/WebSocket double to verify the rendered Pod/NetworkPolicy hardening, authentication
  header, exec channel framing, exit-status mapping, fail-closed probe/admission, and cleanup
  ordering. These tests run in the existing `sandbox_conformance` suite without a cluster or
  network access.
- A live target-cluster validation remains an explicit ignored/manual gate
  (`kubernetes_pod_sandbox_manual_target_runtime_gate` in the conformance suite). It requires a
  reachable cluster, namespace, RBAC, image, and work volume, and must be run on the target
  topology to verify actual Pod scheduling, exec, cleanup, NetworkPolicy enforcement, PID/disk
  quota enforcement, and pod security admission before claiming production support for that
  cluster. Local fixtures are not cluster evidence; the ADR does not claim that gate has passed.

### 6. Configuration and Helm

New worker settings: `MA_SANDBOX_KUBERNETES_NAMESPACE`,
`MA_SANDBOX_KUBERNETES_IMAGE`, `MA_SANDBOX_KUBERNETES_API_URL` (default
`https://kubernetes.default.svc`), `MA_SANDBOX_KUBERNETES_TOKEN_FILE`,
`MA_SANDBOX_KUBERNETES_CA_CERT_FILE`, `MA_SANDBOX_KUBERNETES_WORK_VOLUME`
(`pvc:<claim>` or `hostPath:<absolute path>`), `MA_SANDBOX_KUBERNETES_NODE_NAME`, and
`MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED`. CPU/memory/PID/disk limits and session
lifecycle bounds remain the shared sandbox limit and `MA_SANDBOX_CONTAINER_SESSION_*` settings
(validated at startup). The Helm chart adds `worker.sandbox.kubernetes.*`, conditional worker
ServiceAccount token mount, node-name injection, and scoped RBAC, and rejects invalid production
combinations at render time.

## Consequences

- Operators with a Kubernetes deployment can select a production sandbox backend that needs no
  host container-runtime socket and no third-party sandbox account; sandbox placement is
  scheduled by Kubernetes in a dedicated namespace with scoped RBAC.
- The Kubernetes provider supports egress `none` and host-side credentials only. Proxied egress
  and credential injection for Kubernetes Pods remain out of scope and require a new ADR.
- Quota and NetworkPolicy enforcement depend on the cluster (CNI, kubelet limits, Pod Security,
  volume quotas); the acknowledgement flag plus the manual target-cluster gate make that
  dependency explicit instead of silently claiming enforcement.
- Live target-cluster evidence (Pod scheduling/exec/cleanup, CNI denial, PID/disk limits, and
  sandbox secret scanning) is still required before the Kubernetes provider is claimed as
  validated for a specific production cluster. The existing Docker provider and its validation
  harness are unchanged.
- No wire/API, database, migration, or worker-protocol change is introduced; the agent loop and
  model credentials remain in `ma-server`.

## Rejected alternatives

- **E2B as the first cloud-native backend.** It places untrusted sandbox execution and session
  data in a third-party hosted control/data plane, requires external API credentials and egress,
  introduces a hosted API contract/dependency not present in the workspace, and cannot be
  verified offline beyond a mock of that external contract. It also needs a workspace
  synchronization seam because the host workdir is not shared with the remote VM.
- **Daytona as the first cloud-native backend.** Self-hosted Daytona would require operating a
  second control plane alongside Kubernetes (its own auth, storage, updates, and network
  policy), while the hosted option has the same third-party trust and egress drawbacks as E2B.
  Workspace synchronization and offline contract verification are equally open.
- **Run the sandbox as a one-shot Pod per `bash` command.** It breaks persistent session state
  across tool calls (installed packages, caches, background state) and the ADR 0040 reuse/label
  lifecycle contract; Kubernetes `pods/exec` provides the needed persistent Pod semantics.
- **Mount the worker's whole work root into each sandbox Pod.** It would expose every other
  claim's workdir and sealed mirrors. Per-workdir `subPath` mounts keep the volume scoped to one
  claim.
- **Grant the sandbox Pod a ServiceAccount token or share the worker ServiceAccount.** The
  sandbox runs model-generated commands; any cluster credential lets it reach the API server and
  escape the intended boundary. The Pod runs with token automount disabled.
- **Silently ignore PID/disk limits or NetworkPolicy enforcement that Kubernetes does not
  expose per Pod.** Rejected because production admission must fail closed rather than claim
  enforcement it does not have; the acknowledgement plus manual gate keeps the residual
  dependency visible.
