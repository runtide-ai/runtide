# Deployment topology

This document fixes the recommended production topology for Runtide, the supported and unsupported
deployment combinations, component responsibilities, and the first-run path from an empty
deployment to a working session. It complements [`architecture.md`](architecture.md),
[`helm.md`](helm.md), [`production-validation.md`](production-validation.md),
[`capacity-and-failure.md`](capacity-and-failure.md), [`backup-restore.md`](backup-restore.md),
and [`upgrade.md`](upgrade.md).

The deployment profile guards in `ma-server`, `ma-worker`, and `charts/runtide` enforce the
security boundary: the `production` profile refuses local KMS, local blob storage, the local
subprocess sandbox, `MA_AUTO_MIGRATE=true`, and plaintext external URLs. The production profile
also requires the background database URL to be set; the chart's production migration Job and
the validation script require the migration URL, and the script enforces distinct roles and
role privileges against the target database. Partial OIDC
configuration is rejected by server configuration parsing/validation (the chart additionally
requires configured OIDC issuer and JWKS URLs to use `https`).

## Recommended production topology

The recommended production deployment is Kubernetes 1.27+ with the Helm chart in
[`charts/runtide`](../charts/runtide):

| Area | Recommended production choice |
| --- | --- |
| Orchestration | Kubernetes 1.27+ (chart `kubeVersion: ">=1.27.0"`) with Helm 3 and `charts/runtide`; `deploymentProfile: production` (`MA_DEPLOYMENT_PROFILE=production`) for server and worker. |
| Database | External PostgreSQL 17 with three distinct roles: a schema-owner/migration role (`MA_DATABASE_MIGRATE_URL`), a non-owner non-`BYPASSRLS` application role (`MA_DATABASE_URL`), and a privileged `BYPASSRLS`/superuser background role (`MA_DATABASE_BACKGROUND_URL`). Forced RLS is enabled on workspace-owned tables; migrations run in a dedicated Job, never from server startup. |
| Blob storage | External S3-compatible object storage over `https` (`MA_BLOB_BACKEND=s3`, `MA_S3_ENDPOINT`, `MA_S3_BUCKET`, `MA_S3_REGION`, and access keys in a Secret). |
| Secrets and envelope encryption | External HashiCorp Vault Transit over `https` (`MA_KMS_PROVIDER=vault`, `MA_VAULT_ADDR`, `MA_VAULT_TRANSIT_KEY`, token in a Secret; optional namespace). |
| Identity and ingress | An external OIDC Identity Provider, an operator-provided same-origin auth BFF, and a TLS ingress/reverse proxy in front of the server Service. The BFF is an authentication and deployment boundary only: it completes the OIDC flow, holds the browser session, and forwards the verified OIDC bearer plus the non-authorizing `x-runtide-workspace-id` selector. The repository does not ship a BFF, and `ma-server` does not distinguish a BFF-forwarded OIDC bearer from a direct one. |
| Control plane | `ma-server` Deployment with at least two replicas, `RollingUpdate` with `maxUnavailable: 0`, startup/liveness/readiness probes, a PodDisruptionBudget, non-root read-only containers, disabled ServiceAccount token automount, and at least two ready Service endpoints. |
| Environment execution | `ma-worker` Deployment with at least two replicas and a PodDisruptionBudget. The recommended production sandbox provider is `container` (`MA_SANDBOX_PROVIDER=container`): it uses the Docker API socket (`worker.runtimeSocket.enabled=true` with `MA_SANDBOX_CONTAINER_RUNTIME=docker`) and a `hostPath` work root equal to `worker.workRoot`, on a dedicated worker node pool, with a pinned sandbox image and configured CPU/memory/PID/disk limits. |
| Environment worker auto-launch (optional, disabled by default) | `ma-worker-launcher` Deployment (single replica default; one is the documented default topology) with `server.workerLaunch.enabled=true` and `launcher.enabled=true`, a `runtide-launcher.toml` ConfigMap, a launcher credential Secret mounted read-only as a `0600`-or-stricter file, `launcher.apiUrl` over `https`, and a writable per-launcher work-root volume (`/var/lib/runtide/launcher`). Profiles are deployment-owned and homogeneous across replicas; the server's default profile must exist in the deployed profile set. The default chart values keep both switches `false`, and the server's `MA_WORKER_LAUNCH_ENABLED=false` default makes extension writes return `409 worker_launch_disabled` while `worker-status` and `capabilities.worker_launch` stay available. |
| Worker egress | `none` by default. `proxied` requires exact allowlist entries, the fixed proxy port, and the ADR 0042 host/network firewall acknowledgement; plaintext HTTP proxying is development-only. |
| Network policy | Chart NetworkPolicies deny worker ingress by default and restrict server/worker egress; tighten the default CIDRs and add `extraEgress` for Vault/S3 endpoints on non-443 ports. |
| Observability | Server `/metrics` with `MA_METRICS_TOKEN`, optional OTLP/HTTP request spans (`MA_OTEL_EXPORTER_OTLP_ENDPOINT`), structured redacted logs, and the worker probe listener (`MA_WORKER_PROBE_ADDR`) enabled by the chart. |

### Sandbox provider support and non-default providers

The container sandbox provider using the Docker API socket and a `hostPath` work root is the
recommended production choice because it maps one claim to one persistent runtime container on a
dedicated worker node pool. The Kubernetes Pod sandbox provider (`MA_SANDBOX_PROVIDER=kubernetes`)
remains fully supported as an alternate under the same `Sandbox` contract: it uses the same claim
labels, reuse, startup orphan reconciliation, idle reclamation, per-worker cap, bounded removal,
fail-closed admission, and resource-limit contract, with its own namespace, ServiceAccount RBAC,
shared work volume, deny-all NetworkPolicy, and quota/NetworkPolicy acknowledgement (ADR 0043).
Deploy either provider; do not mix providers for one worker Deployment.

The repository `docker-compose.yml` `app` and `worker` profiles are development-only (ADR 0018);
`make quickstart` enables worker auto-launch and starts `ma-worker-launcher` in the `worker` profile.
The local subprocess sandbox, local KMS, and local blob directory remain development-only providers
and are refused by the `production` profile. This default deployment does not delete non-default
providers: the Kubernetes Pod sandbox provider, operator-maintained production-like Compose
deployments, and the development profile remain supported in the roles described below.

### Configuration layers

[`.env.example`](../.env.example) is the deployment-facing environment reference and starts with
the 12-item **core required** checklist for a production server and worker (deployment profile,
three database roles, public URL, Vault Transit, S3, model provider credentials, sandbox
provider/image, OIDC all-or-nothing, and the metrics token). Configuration layers are classified
by operational intent; the file keeps related variables in their existing ownership order:

- **Core required**: deployment profile, database roles/URLs, KMS, blobs, public URL, model
  provider, sandbox provider/image, OIDC, and metrics protection. Missing or unsafe combinations
  fail startup or render validation instead of falling back to development providers.
- **Common operational tuning**: pool sizes and timeouts, HTTP transport bounds, retention, harness,
  MCP, and web limits, worker concurrency, and optional worker auto-launch.
- **Advanced/internal**: experimental extensions (`MA_TUNNELS_ENABLED`), sandbox egress proxy
  internals, test gates, and OIDC claim overrides. Most deployments should leave these at defaults.

For Kubernetes, the Helm chart values are the production source of truth; the environment reference
lists the equivalent `MA_*` variables for non-Helm deployments and local development. For
non-Kubernetes `ma-server` deployments, [`runtide.toml.example`](../runtide.toml.example) shows the
flat TOML file form with the same keys; `ma-worker` reads only flags/environment, and the launcher
uses its own table-based `runtide-launcher.toml`.

## Supported and unsupported combinations

| Combination | Status | Notes |
| --- | --- | --- |
| Local development stack (`make quickstart`, `.env.example` local providers, loopback HTTP) | Supported, development only | `MA_DEPLOYMENT_PROFILE=development`; local KMS/blob/subprocess sandbox, loopback HTTP, Compose Postgres + launcher-auto-launched worker. Never production. |
| Kubernetes 1.27+ with `charts/runtide` + container sandbox (Docker API socket + matching `hostPath` work root) | Supported, recommended production | `deploymentProfile: production`; external PostgreSQL 17, S3, Vault Transit, OIDC/BFF, TLS ingress; server and worker replicas >= 2; migration hook or Job. |
| Kubernetes 1.27+ with `charts/runtide` + Kubernetes Pod sandbox provider | Supported, production alternate | Same `Sandbox` contract as the container provider; requires an existing sandbox namespace, pinned image, shared `pvc:` or `hostPath:` work volume matching `worker.workRootVolume`, `https` API URL, and `quotaEnforcementAcknowledged=true` after enforcing per-Pod PID/disk quota and NetworkPolicy; `proxied` egress is rejected. |
| Operator-maintained production-like Compose | Supported only with target validation | Must use external PostgreSQL roles, Vault Transit, HTTPS S3, an `https` worker server URL, and a reachable container/Kubernetes sandbox runtime. The repository compose file intentionally fails production validation; the operator maintains this configuration and validates it in `compose`/`env` mode. |
| Local KMS (`MA_KMS_PROVIDER=local`) in production | Unsupported | Refused by the production profile and chart render validation; use Vault Transit. |
| Local blob storage (`MA_BLOB_BACKEND=local`) in production | Unsupported | Refused by the production profile and chart render validation; use S3-compatible storage. |
| Local subprocess sandbox (`MA_SANDBOX_PROVIDER=local`) in production | Unsupported | Refused by worker startup and chart render validation; use `container` or `kubernetes`. |
| `MA_AUTO_MIGRATE=true` / `server.autoMigrate=true` in production | Unsupported | Server production profile and chart reject it; run `ma-server migrate` in the migration Job/hook before rolling Deployments. |
| Mixed database roles in production | Unsupported | Application, background, and migration URLs must be distinct roles as documented; the application role must be non-owner and non-`BYPASSRLS`, the background and migration roles privileged. The production profile requires the background URL to be present; the chart's production migration Job and `scripts/validate-production-deployment.sh` require the migration URL, and the script rejects mixed roles and missing/unsafe role privileges against the target database. |
| Plaintext external URLs in production | Unsupported | `http://` is refused for the server public base URL, OIDC issuer/JWKS, Vault, S3, OTLP, model-provider base URLs, the worker `--base-url`, and the Kubernetes API URL. Loopback endpoints are development-only; validation accepts loopback `http` only for local port-forward tunnel checks. |
| Partial OIDC configuration | Unsupported | Leave `MA_OIDC_ISSUER`, `MA_OIDC_AUDIENCE`, and `MA_OIDC_JWKS_URI` all empty to disable OIDC, or set all three; a partial configuration fails server startup, the chart requires any configured issuer/JWKS URL to use `https`, and `scripts/validate-production-deployment.sh` rejects partial configuration. Production requires `https` issuer and JWKS. |
| Non-pinned sandbox images or workloads in production | Unsupported | `MA_SANDBOX_CONTAINER_IMAGE` and `MA_SANDBOX_KUBERNETES_IMAGE` (and release images) must use an explicit tag or `@sha256:` digest, not `:latest` or an implicit tag; the validation script checks image pinning. |
| Runtime socket / `hostPath` work-root mismatch | Unsupported | With the Docker runtime the host daemon resolves the work root on the host: `worker.runtimeSocket.enabled=true` requires `worker.workRootVolume.type=hostPath` with `hostPath` equal to `worker.workRoot` and `hostPathType=Directory`, pre-created owned by UID/GID 10001. An `emptyDir` or `pvc` path inside the pod is not the host daemon's path; the chart rejects mismatches. |
| Container sandbox without runtime access, or unsupported egress combinations | Unsupported | `container` with the `docker` runtime requires a mounted socket; `podman`/absolute-path runtimes require the CLI in the worker image and a runtime that rejects `storage-opt` fail closed. `proxied` egress requires an allowlist, fixed `egressProxyPort >= 1024`, ADR 0042 firewall acknowledgement, and internal-network support; `egressAllowHttp` is development-only. The Kubernetes provider supports `none` egress only and rejects `proxied`. |
| Mixed old/new server binaries across the OIDC/membership migration | Unsupported | Complete the migration Job through `0056` and stop old servers before rolling the new server image; old binaries that call the dropped `runtide_oidc_principal` helper or use legacy OIDC JIT provisioning are unsupported against the new schema. Deploy the server cutover together with a client that supports the Workspace selector contract. |
| Launcher enabled without the server plane, heterogeneous profiles, or an exposed internal path | Unsupported | The chart requires `server.workerLaunch.enabled=true` when `launcher.enabled=true`; `server.workerLaunch.defaultProfile` and `launcher.defaultProfile` must exist in every homogeneous replica's `launcher.profiles` set. NetworkPolicy is L3/L4 and cannot filter `/internal/launcher/**` by path: never route `/internal/launcher/**` or `/metrics` through a public Ingress/edge (the chart rejects covering and normalized dot-segment paths whenever `ingress.enabled=true`), use a separate private HTTPS route for production `launcher.apiUrl`, and keep the launcher credential `ma_lau_...` only in the mounted Secret/plaintext file. |
| Worker probe disabled (`worker.probe.enabled=false`) | Supported with recorded skip | The chart enables `worker.probe.enabled=true` by default; with probes disabled, the validation script records a skip when `--worker-probe-url` is omitted and fails if a supplied URL is unreachable. Observe worker readiness through pod status, logs, claim activity, and restart counts. |

## Component responsibilities, configuration, health, and observability

Configuration precedence for `ma-server` is built-in defaults < declarative config file
< `MA_*` environment variables < explicit CLI flags. In Kubernetes, chart values render non-secret
settings into `<fullname>-server`/`<fullname>-worker` ConfigMaps (and `<fullname>-launcher` when
the launcher is enabled) and secrets into the referenced Secret; the optional `runtide.toml` file
must be regular, mode `0600`, and is rejected under the
production profile when group/other-accessible. `ma-server config check` and `ma-server doctor`
inspect effective configuration without mutating state. `ma-worker` reads its flags and
`MA_WORKER_*`/`MA_SANDBOX_*` environment variables from the worker ConfigMap, Secret, and CLI args.
`ma-worker-launcher` resolves `--config <path>` (or `MA_LAUNCHER_CONFIG_FILE`), then
`MA_LAUNCHER_*` environment overrides, then `runtide-launcher.toml` (the chart mounts it at
`/etc/runtide/launcher/runtide-launcher.toml`), then built-in defaults; its credential is a
mode-`0600`-or-stricter regular non-symlink plaintext `ma_lau_...` file mounted read-only, and its
profiles exist only in the TOML `[[profiles]]` tables.

| Component | Responsibility | Configuration source | Health and readiness | Logs, metrics, OTel |
| --- | --- | --- | --- | --- |
| `ma-server` | Stateless HTTP/SSE control plane: REST resources, durable event log and outbox, authentication/authorization and forced-RLS workspace scoping, harness and deployment schedulers, server-side MCP/web tools, outcome evaluation, retention and maintenance tasks. | Helm server ConfigMap and Secret (`MA_*` variables), chart values, optional `runtide.toml` (`MA_CONFIG_FILE`/`--config`), CLI flags. The shared Secret carries the three database URLs, Vault token, S3 keys, model-provider keys, and `MA_WORKER_ENVIRONMENT_KEY` for the worker. | Kubernetes startup/liveness use `GET /healthz` (`200` + `{"status":"ok"}`, no database round trip); readiness uses `GET /readyz` (`200` + `{"status":"ready"}`, or `503` `api_error` when PostgreSQL is unreachable or the schema is behind/out-of-order/checksum-mismatched). Probes are exempt from pre-auth rate limiting. | Structured logs via `RUST_LOG`/`logFilter` and `MA_LOG_FORMAT=json|text`; sensitive structured fields are redacted. Prometheus `GET /metrics` is protected by `MA_METRICS_TOKEN` when set (otherwise open; treat as internal). Optional OTLP/HTTP JSON root request spans via `MA_OTEL_EXPORTER_OTLP_ENDPOINT`, `MA_OTEL_SERVICE_NAME`, `MA_OTEL_SAMPLE_RATE`; unset disables export, production requires `https`. |
| `ma-worker` | Environment Work client for one environment: poll/claim, heartbeat/stop/ack, session event streaming, resource hydration (files, skills, memory, GitHub), sandbox execution, memory write-back, and bounded cleanup. It does not run the agent loop or hold model-provider credentials. | Worker ConfigMap/Secret and Deployment args: `--base-url` (`worker.serverUrl`), `--environment-id` (`worker.environmentId`), `--work-root`, `MA_WORKER_ENVIRONMENT_KEY` (Secret), `MA_WORKER_ID`, `MA_WORKER_CONCURRENCY`, sandbox provider/runtime/image/egress variables, and optional `MA_WORKER_PROBE_ADDR`. | Optional lightweight HTTP listener when `MA_WORKER_PROBE_ADDR` is set (chart default `0.0.0.0:9090`): `GET /healthz` returns `200` text `ok` (startup/liveness), `GET /readyz` returns `200` text `ready` while running and `503` during shutdown drain (readiness), `GET /metrics` returns `200` Prometheus text. A bind failure stops worker startup with an error naming `MA_WORKER_PROBE_ADDR`. The listener has no bearer token: bind it only to loopback or to a network whose ingress to that port is restricted; the chart's NetworkPolicy denies worker ingress by default and admits probe/metrics sources only through `networkPolicy.worker.probeIngressFrom`. Worker readiness does not probe the server or sandbox runtime. | Structured logs via `RUST_LOG`/`logFilter` and `MA_LOG_FORMAT=json|text` with redaction. Probe `/metrics` exposes `runtide_worker_up`, `runtide_worker_active`, `runtide_worker_concurrency`, `runtide_worker_info{worker_id,environment_id}`, attachment/permit/reaper counters, cleanup failures, and lease losses. The worker has no OTLP exporter; use platform log/metric collection. |
| `ma-worker-launcher` (optional) | Reconciles server-owned launch requests into workers: claims launches, issues and delivers launch-bound worker credentials through per-launch `0600` files, starts/probes/stops `local-process` or `external-spec` provider resources, renews leases, adopts/reaps by work root and complete snapshots, and exposes liveness/metrics. | Launcher ConfigMap (`runtide-launcher.toml`), Deployment env (`MA_LAUNCHER_CONFIG_FILE`, `MA_LAUNCHER_API_URL`, `MA_LAUNCHER_ID`, `MA_LAUNCHER_CREDENTIAL_FILE`, `MA_LAUNCHER_WORK_ROOT`, `MA_LAUNCHER_PROBE_ADDR`), plaintext launcher credential Secret file mounted read-only, and a writable work-root volume (default `/var/lib/runtide/launcher`). Profiles come only from the TOML `[[profiles]]` tables and must be homogeneous across replicas and include the server default profile. | Optional HTTP/1.1 listener when `MA_LAUNCHER_PROBE_ADDR` is set (chart default `0.0.0.0:9090`): `GET /healthz` returns `200` while running, `GET /metrics` returns Prometheus text (`runtide_launcher_reconciles_total`, `runtide_launcher_claims_total`, `runtide_launcher_managed_launches`, `runtide_launcher_starts_total`, `runtide_launcher_reports_total`, `runtide_launcher_reaped_total`, `runtide_launcher_request_duration_seconds`). The probe has no `/readyz` and no bearer token; the chart NetworkPolicy denies launcher ingress by default and admits probe/metrics sources only through `networkPolicy.launcher.probeIngressFrom`. | Structured logs via `RUST_LOG`/`logFilter`; launcher probe `/metrics` covers reconcile/claim/start/report/reaper latency and error paths, while server-side metrics stay authoritative for launch state. The launcher has no OTLP exporter; use platform log/metric collection. |
| Migration Job | One-shot `ma-server migrate`: applies pending append-only migrations with the privileged `MA_DATABASE_MIGRATE_URL`, then, when OIDC is configured, runs the issuer preflight against stored `user_identities`. Also supports `validate-constraints` when release notes require it. | Rendered by the chart as a `pre-install,pre-upgrade` hook Job when `migrations.enabled=true` (requires an externally managed Secret) or created manually with the release image, server ConfigMap, and Secret. | No long-running health endpoint. Success/failure is the Job status (default `backoffLimit: 0`); server `/readyz` fails until migrations are complete. Capture `kubectl logs job/<fullname>-migrate` before TTL cleanup. | Migration logs are structured/redacted stdout/stderr from `ma-server`; the Job does not expose `/metrics` or OTLP spans. Use Kubernetes Job events, logs, and the validation script's migration checksum checks. |
| PostgreSQL 17 | System of record for workspaces, resources, sessions/events, work queue, harness runs, identity/memberships, audit, usage, outbox, and deletion tombstones; forced RLS enforces workspace isolation. Also serves `LISTEN`/`NOTIFY` for SSE and scheduler wakeups. | External operator-managed service. Application/background/migration credentials are supplied through the server Secret; role grants and migration setup follow [`production-validation.md`](production-validation.md). Connection pool sizing, `MA_DATABASE_POOL_MODE` (`direct` or PgBouncer `transaction_pooler` with `MA_DATABASE_LISTEN_URL`), and connection bounds (`MA_DATABASE_ACQUIRE_TIMEOUT_MS`, `MA_DATABASE_STATEMENT_TIMEOUT_MS`, `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS`, `MA_DATABASE_MAX_LIFETIME_MS`) are server settings. | Not probed by `/healthz`; `/readyz` pings PostgreSQL and checks schema state. Use platform database health checks, replication/backup monitoring, and connection-pool metrics. | PostgreSQL logs/metrics are platform-owned; no OTel spans are emitted by the database. Server `/metrics` exposes `runtide_db_pool_connections`; connection budgeting is documented in [`performance.md`](performance.md). |
| S3-compatible blob storage | Stores file uploads, skill bundles, and content-addressed blob objects under `<workspace_id>/<sha256>/<record_id>`; object integrity is verified on download. | `MA_BLOB_BACKEND=s3` with `MA_S3_ENDPOINT` (`https`), bucket, region, access key, and secret in the server Secret. | Not probed by `/readyz`; storage failures surface as typed 5xx responses without records or layout details, and corrupted/missing objects fail closed. Use the provider's health/object-storage monitoring. | Provider logs/metrics/audit are operator-owned; server logs request failures and `/metrics` exposes HTTP error counters. No OTel instrumentation on blob calls. |
| Vault Transit | Wraps/unwraps per-workspace DEKs for envelope encryption of credentials, session resources, tunnel tokens, and OAuth secrets; supports DEK versioning. | `MA_KMS_PROVIDER=vault` (`https` address, token in Secret, transit key, optional namespace). The local KMS is development-only. | Not probed by `/readyz`; unreachable/failing Vault surfaces as typed errors on credential operations, and startup/doctor checks verify Vault client construction. Use Vault health/monitoring. | Vault audit/log/metrics are operator-owned; server logs redact tokens and never logs plaintext secrets. No OTel instrumentation on KMS calls. |
| OIDC IdP and same-origin auth BFF | External IdP issues and signs OIDC tokens/JWKS; the operator-provided BFF handles login/session boundaries and forwards the verified OIDC bearer with the non-authorizing Workspace selector. `ma-server` verifies tokens, maps subjects to global users, and enforces active Workspace membership. | Server `MA_OIDC_ISSUER`, `MA_OIDC_AUDIENCE`, `MA_OIDC_JWKS_URI` (all empty or all set; `https` in production), plus claim-name settings. IdP/BFF configuration is operator-owned. | Not probed by `/readyz`; OIDC authentication failures return `401`/`403` error envelopes. Use IdP/BFF health checks and server request errors. | IdP/BFF logs/metrics are operator-owned. Server logs authentication/authorization failures without token contents; OIDC requests are covered by server request spans when OTLP is configured. |
| TLS ingress / reverse proxy | Terminates TLS for the public server URL and routes API/SSE traffic to the server Service; may also provide L4 source-address preservation if pre-auth rate limiting needs per-client buckets. | Chart `ingress.*` values or the platform ingress/reverse-proxy configuration; TLS secret/certificate management is operator-owned. `server.publicBaseUrl` and worker `serverUrl` use the resulting `https` URL. | Use ingress controller health and server `/healthz`/`/readyz` probes. `X-Forwarded-For` is ignored by the server's pre-auth limiter (keyed by TCP peer IP); PROXY protocol headers are not parsed. | Ingress access logs/metrics are operator-owned. Server traces/logs cover the upstream request; ingress must not buffer or cache SSE streams. |

The server's internal launcher surface (`/internal/launcher/**`) is a non-Workspace backend API on
the same HTTP listener as `/v1/**`. The server splits authentication by credential family: only a
`ma_lau_...` bearer reaches `/internal/launcher/**`, and Workspace/session credentials are rejected
there. NetworkPolicy can restrict the server port to worker/launcher pods and configured ingress
sources, but Kubernetes NetworkPolicy is L3/L4 only and cannot filter by `/internal/launcher/**`
path; never route `/internal/launcher/**` or `/metrics` through the public Ingress or edge, and
enforce the path boundary there when an edge proxy is used (the chart's Ingress render validation
rejects covering paths whenever `ingress.enabled=true`). One launcher replica is the supported
default topology;
homogeneous replicas may also run, sharing server-issued leases and converging through the
singleflight/cleanup/adoption rules rather than local state. Every replica must carry the same
`launcher.profiles` tables, and `MA_WORKER_LAUNCH_DEFAULT_PROFILE`/`launcher.defaultProfile` must
exist in that set; otherwise a claimed launch is reported with `error_code = "unknown_profile"` and
becomes terminal until `worker-retry` after the profile is deployed.

Server and launcher coupling: set the server's `MA_WORKER_LAUNCH_CREDENTIAL_FILE` (Helm
`server.workerLaunch.credentialSecret`, mounted read-only as a mode-`0600`-or-stricter file) to a
regular non-symlink file containing the accepted credentials (one plaintext `ma_lau_...` or
`sha256:<64 hex>` value per line), and give the launcher its own plaintext `ma_lau_...` file
(`MA_LAUNCHER_CREDENTIAL_FILE`, Helm `launcher.credentialSecret`), which must contain exactly one
plaintext line. The chart's default Secret key (`MA_WORKER_LAUNCH_CREDENTIAL`) is shared by both
roles, so it must hold one plaintext `ma_lau_...` line when both Deployments are enabled, and that
shared key cannot be used for a two-line append-then-roll rotation: the launcher rejects multi-line
files. For zero-downtime rotation use separate server and launcher Secret keys (server key may hold
old+new lines while the launcher key holds one plaintext line) as described in
[`helm.md`](helm.md); with the shared default key, stop/scale the launcher to zero, replace the
shared key with the single new plaintext credential, roll the server, then start/roll the launcher
(accepting a brief launcher-API interruption; already-issued worker credentials keep working).
Server-only deployments (`launcher.enabled=false`) can append lines to the server file and use
append-then-roll. The chart does not restart pods automatically on Secret changes. Default
deployment configuration keeps `MA_WORKER_LAUNCH_ENABLED=false`
(`server.workerLaunch.enabled=false`) and `launcher.enabled=false`; enabling the server plane alone
requires an external launcher client (and the chart's NOTES warns), while enabling the launcher
without the server plane is rejected at render time. The chart renders the launcher Deployment,
`runtide-launcher.toml` ConfigMap, credential Secret mount, `/healthz`/`/metrics` probes, work-root
volume, and NetworkPolicy; see [`helm.md`](helm.md) for every `launcher.*` value, the credential file
mount details, and the private HTTPS route required in production.

Launcher API route in production: `launcher.apiUrl` must be a reachable **private HTTPS
route/gateway** (VPN/private load balancer or private ingress controller) that forwards **only**
`/internal/launcher/**` to the server Service (port `server.service.port`). The chart does not create
this route, and the public Ingress must not route `/internal/launcher/**` (or `/metrics`); a 200 from
the public server `/healthz` does not prove launcher reachability or authentication. If the private
route runs in another namespace or on a non-443 port, admit it to the server port through
`networkPolicy.server.ingressFrom` and from launcher pods through
`networkPolicy.launcher.extraEgress`. Verify the route from the launcher/private network with the
mounted bearer credential against `/internal/launcher/snapshot?limit=1` (200 JSON expected); see
[`helm.md`](helm.md) for an nginx/second-Ingress example and verification commands. The chart
renders the launcher Deployment, `runtide-launcher.toml` ConfigMap, credential Secret mount,
`/healthz`/`/metrics` probes, work-root volume, and NetworkPolicy.

Work-root and provider volumes: the launcher work root (`/var/lib/runtide/launcher` by default) holds
only per-launch local metadata (`credential`, `provider.json`, `state.json`) and must be writable by
UID 10001; use a PVC for single-replica restart adoption or a per-replica volume for homogeneous
replicas (never a shared single-writer PVC). Provider resources themselves (container/Pod processes
and their state) live in the external runtime and are not stored in the database; `external-spec`
profiles that need a runtime socket, CLI binary, kubeconfig, image registry credentials, or pod
capabilities require operator-mounted volumes/sockets and `extraVolumes`/`extraVolumeMounts`.
`local-process` in production still requires an isolation `sandbox_provider` and the dedicated
execution-host/runtime assumptions described in ADR 0006/0009 and the design.

## First-run golden path

This path starts from an empty production deployment and ends with a completed session and durable
session results. Adapt resource names to your environment.

1. **Provision external dependencies and secrets.** Create the PostgreSQL 17 database and the three
   roles/grants from [`production-validation.md`](production-validation.md); create the
   S3-compatible bucket and credentials; create the Vault Transit key and token; register the OIDC
   application with the IdP and BFF; provision TLS ingress; build/mirror the pinned Runtide image
   and sandbox image; prepare the dedicated worker node pool with the pre-created
   `worker.workRoot` directory and Docker API socket; create the namespace and a Secret holding the
   required `MA_*` values (never put secrets in a values file).
2. **Render and install with migrations first.** Copy
   [`charts/runtide/values-production.example.yaml`](../charts/runtide/values-production.example.yaml),
   replace placeholders, and run `helm lint`/`helm template`. Run `ma-server migrate` before the
   server serves traffic: either set `migrations.enabled=true` for the chart's pre-upgrade hook
   Job (requires an externally managed Secret) or apply a manual Job with the same image,
   ConfigMap, and Secret. The migration uses `MA_DATABASE_MIGRATE_URL`; confirm the Job succeeds
   and capture its logs. Server `/readyz` remains `503` until the schema is current.
3. **Validate the target deployment.** Run
   `scripts/validate-production-deployment.sh --mode k8s ...` with server and worker probe URLs
   (loopback `http` is accepted only for `kubectl port-forward` tunnels; otherwise use `https`).
   The script checks profile settings, database roles/RLS/grants/migration checksums, server
   `/healthz`/`/readyz`/authenticated `/metrics`, optional worker `/healthz`/`/readyz`/`/metrics`,
   replicas, probes, PDBs, rollout strategy, and endpoints. Port-forward usage and acceptance
   evidence are in [`production-validation.md`](production-validation.md).
4. **Establish the first credential and Workspace.**
   - **OIDC/BFF path:** a human signs in through the BFF, which forwards the verified OIDC bearer.
     First OIDC login creates only a global user and identity mapping; it creates no Workspace,
     principal, membership, or viewer. Create a Workspace with `POST /v1/runtide/workspaces` (the
     caller becomes its human owner and the Workspace gets its canonical service principal), or
     select an existing Workspace through the BFF/session with the non-authorizing
     `x-runtide-workspace-id` selector (or the verified claim default). Workspace-selected data
     routes require active membership; `anthropic-workspace-id` is only an assertion. Invitations
     use `POST /v1/runtide/admin/invitations`, `/v1/runtide/invitations/lookup`, and
     `/v1/runtide/invitations/accept`.
   - **Operator/headless bootstrap path:** run
     `ma-server bootstrap --workspace-name '<name>' --admin` with the server image and
     environment. It creates or finds the Workspace and prints one workspace API key once; retain
     it securely. `--admin` gives that key the `workspace_admin` scope. For an existing Workspace
     with zero active human owners, follow the owner bootstrap and invitation procedure in
     [`upgrade.md`](upgrade.md#workspace-archive-and-owner-recovery); always verify the exact
     existing Workspace name before running bootstrap.
5. **Create the Environment, Agent, and worker credentials.** Using a Workspace credential (API
   key with `x-api-key` plus the `managed-agents-2026-04-01` beta header, or OIDC bearer plus
   Workspace selection), create a self-hosted Environment with `POST /v1/environments`
   (`{"name": "...", "config": {"type": "self_hosted"}}`) and an Agent with `POST /v1/agents`.
   Create the Environment service key with
   `POST /v1/runtide/admin/environments/{environment_id}/keys` (workspace-admin permission); the
   plaintext `ma_env_...` key is returned once. Put it in the Secret as
   `MA_WORKER_ENVIRONMENT_KEY`, set `worker.environmentId` to the `env_...` id, and roll the worker
   Deployment. Confirm the worker probe (`/healthz`, `/readyz`, `/metrics`) and worker logs show
   successful environment polling and claims. For model turns, configure the server's
   `MA_ANTHROPIC_API_KEY` (or `MA_MODEL_PROVIDERS_JSON` with its `api_key_env` Secret references).

   Optional worker auto-launch: create a separate **private HTTPS route/gateway** for
   `launcher.apiUrl` that forwards only `/internal/launcher/**` to the server Service (not the public
   Ingress; the chart does not create it; see [`helm.md`](helm.md) for an nginx/private-Ingress
   example), and ensure `networkPolicy.server.ingressFrom`/`networkPolicy.launcher.*` admit that
   route as needed. Add a plaintext `ma_lau_...` credential to the Secret as
   `MA_WORKER_LAUNCH_CREDENTIAL` (one line when the chart launcher is enabled; use separate
   server/launcher keys for zero-downtime rotation), set `server.workerLaunch.enabled=true`,
   `launcher.enabled=true`, and an explicit HTTPS `launcher.apiUrl` pointing at the private route,
   with a `launcher.profiles` set containing the server default profile; roll the server and
   launcher Deployments. Verify the private route with a bearer snapshot request
   (`/internal/launcher/snapshot?limit=1` → 200 JSON; 404 means path not routed, 401 credential
   mismatch), confirm the launcher `/healthz` and `/metrics`, and verify
   `GET /v1/runtide/environments/{environment_id}/worker-status` and a running
   `PUT .../worker-desired-state` transition through `requested` → `provisioning` → `online`.
6. **Create a Session and run a Turn with SSE.** Create a Session with `POST /v1/sessions`
   referencing the Agent and Environment. Open `GET /v1/sessions/{id}/events/stream` (use
   `?replay=1` or `Last-Event-ID` to resume from the durable log), then append a user turn with
   `POST /v1/sessions/{id}/events` (`user.message`). The server harness runs the agent loop and
   dispatches tool work on the Environment Work queue. A worker for that Environment claims the
   work over the official protocol, hydrates resources, executes bash/file tools in its sandbox,
   heartbeats, and streams results back. SSE carries canonical events and ephemeral previews; a
   reconnect or lag replays canonical events from `session_events`. Turn completion is observable
   as `session.status_idle` or `session.status_terminated` (and outcome evaluation spans when
   `user.define_outcome` is active). Run the repeatable acceptance smoke against this deployment
   with `MA_BASE_URL`, `MA_API_KEY`, `SMOKE_ENVIRONMENT_ID`, `SMOKE_MODEL`, and
   `SMOKE_REQUIRE_TOOL=true` via `scripts/smoke-default-stack.sh`; it checks probes, creates an
   Agent/Session, consumes the SSE stream with event-log fallback, and requires assistant output
   plus tool-use/tool-result evidence from the connected worker when tool execution is required.
7. **Exercise the sandbox and worker lifecycle.** Follow the container or Kubernetes Pod provider
   validation in [`production-sandbox-validation.md`](production-sandbox-validation.md) on the
   target node pool: the sandbox image must be pinned, CPU/memory/PID/disk limits enforced,
   read-only mounts and path confinement verified, egress denied or proxied with the ADR 0042
   firewall acknowledgement, and timeout/cancellation/cleanup verified. Chart worker identity
   defaults to the pod name so a restarted container reconciles its own stale sandbox
   containers/Pods; a fixed `worker.workerId` requires a non-surging upgrade strategy and is
   rejected when multiple live replicas could share it. Draining a worker returns `/readyz` `503`
   before exit and honors `terminationGracePeriodSeconds`.
8. **Verify artifacts and session results.** Upload file artifacts with `POST /v1/files`
   (multipart field `file`), skills with `POST /v1/skills`, and session resources with
   `POST /v1/sessions/{id}/resources`. File and skill content is stored in the configured S3 blob
   store; downloads verify the recorded digest, and storage failures leave no database record and
   return a typed error. Session events, outcome evaluations, usage ledger entries, and audit rows
   remain durable in PostgreSQL and are replayable through the events/SSE endpoints; memory
   write-back uses CAS preconditions. Confirm the session result/events and a downloaded artifact
   from the target deployment.
9. **Put backup, upgrade, and recovery procedures in service.** Configure backup sets, WAL/PITR,
   blob snapshots/versioning, and KMS key-material backup per [`backup-restore.md`](backup-restore.md)
   and [`deploy/backup/README.md`](../deploy/backup/README.md), and run a restore drill. Use
   [`upgrade.md`](upgrade.md) and `scripts/upgrade-runtide.sh` for zero-downtime upgrades and
   rollbacks, with the migration Job before Deployment rollouts. Record target evidence from
   [`production-validation.md`](production-validation.md) and the capacity/failure acceptance
   checks in [`capacity-and-failure.md`](capacity-and-failure.md). Workspace archiving is one-way
   (no unarchive or delete endpoint); see
   [`upgrade.md`](upgrade.md#workspace-archive-and-owner-recovery) for archive behavior, backup/PITR
   export or restore, and owner bootstrap recovery.

## Local development, Docker Compose, and Kubernetes boundary

| Boundary | What runs | Profile and providers | Production use |
| --- | --- | --- | --- |
| Local native development | Host `ma-server`/`ma-worker`, local or container PostgreSQL, optional MinIO | `MA_DEPLOYMENT_PROFILE=development`; local KMS/blob/subprocess sandbox; loopback HTTP; `make db-up`, `make migrate`, `make run-server`, `.env.example` | Development and tests only. |
| Repository Docker Compose | `postgres` and `minio` services plus `app` (`migrate`/`server`/credential init) and `worker` (`launcher`) profiles in [`docker-compose.yml`](../docker-compose.yml); direct manual worker remains under `worker-direct` | `development` profile, local KMS/blob, `MA_SANDBOX_PROVIDER=local`, loopback HTTP; quickstart enables worker auto-launch by default | Development only (ADR 0018). The repository compose file intentionally fails `validate-production-deployment.sh --mode compose`. |
| Operator-maintained production-like Compose | Operator-owned compose/production environment with external services | External PostgreSQL roles, Vault Transit, HTTPS S3, `https` worker URL, container/Kubernetes sandbox runtime | Supported combination only with target validation (`compose`/`env` modes plus sandbox validation); not shipped in the repository and not the recommended topology. |
| Kubernetes with `charts/runtide` | Server and worker Deployments, migration hook/Job, PDBs, NetworkPolicies, optional Ingress/HPA/monitors, and optional launcher Deployment/ConfigMap/work-root volume | `deploymentProfile: production`; external PostgreSQL 17, S3, Vault Transit, OIDC/BFF, TLS ingress; container sandbox recommended or Kubernetes Pod sandbox alternate; worker auto-launch disabled by default | Recommended production deployment. Chart render-time validation and binary startup guards reject unsafe combinations. |

This boundary does not remove the non-default providers: the Kubernetes Pod sandbox provider
remains a supported production alternate under the same `Sandbox` contract, operator-maintained
production-like Compose remains supported with validation, and local KMS/blob/subprocess sandbox
remain available in the development profile for local evaluation and tests.
