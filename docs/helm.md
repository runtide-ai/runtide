# Helm chart

`charts/runtide` deploys the Runtide control plane (`ma-server`) and reference environment worker
(`ma-worker`) to Kubernetes. The chart is the production-like deployment artifact described in
ADR 0018; it wires the environment variables read by the current binaries and does not bundle
Postgres, S3/blob storage, Vault Transit KMS, or an ingress controller. The recommended production
topology, supported/unsupported combinations, and first-run path are in
[`deployment-topology.md`](deployment-topology.md).

## Status and scope

- The chart defaults to `deploymentProfile: production`, with the server wired to Vault Transit
  KMS and S3 blobs and the worker wired to the container sandbox provider (recommended) or the
  Kubernetes Pod sandbox provider (supported alternate); production values must
  also enable the runtime socket and use a `hostPath` work root equal to `worker.workRoot`. The
  Kubernetes Pod sandbox provider is selected with `worker.sandbox.provider=kubernetes` and has its
  own values, RBAC, and volume/acknowledgement checks (ADR 0043). Render-time validation
  (`runtide.validateValues`) fails
  `helm template`/`install`/`upgrade` early when the production profile is combined with
  development-only KMS/blob/sandbox settings, an `http` worker URL, a non-`https` Vault/S3 endpoint,
  a non-`https` `server.publicBaseUrl`, `server.model.anthropicBaseUrl`, OIDC issuer/JWKS,
  OTLP endpoint, or `server.web.searchEndpoint` values,
  `server.autoMigrate=true`, a Docker container sandbox without
  `worker.runtimeSocket.enabled=true` and a `hostPath` work root matching `worker.workRoot`, an
  invalid Kubernetes sandbox provider combination (missing namespace/image/work volume, `proxied`
  egress, missing quota/NetworkPolicy acknowledgement, non-`https` API URL in production, or a
  work volume that does not match `worker.workRootVolume`), or an invalid
  `server.service.externalTrafficPolicy`.
- Server and worker Deployments default to `maxUnavailable: 0` rolling updates with PodDisruptionBudgets
  and HTTP probes; the worker exposes an optional probe/metrics listener on port 9090
  (`MA_WORKER_PROBE_ADDR`) that the chart enables by default, and the server adds a preStop sleep so
  load-balancer endpoints are removed before graceful drain. In the production profile the server Secret
  references for `MA_VAULT_TOKEN`, `MA_S3_ACCESS_KEY_ID`, `MA_S3_SECRET_ACCESS_KEY`, and
  `MA_DATABASE_BACKGROUND_URL` are required (`optional: false`) so missing secrets fail at pod start
  instead of reaching application startup.
- Optional HorizontalPodAutoscalers (`server.autoscaling`, `worker.autoscaling`) and Prometheus
  Operator `ServiceMonitor`/`PodMonitor` objects (`monitoring.serviceMonitor`,
  `monitoring.podMonitor`) are off by default; enabling autoscaling omits `spec.replicas` from the
  Deployment, and enabling a monitor renders the corresponding `monitoring.coreos.com/v1` CR
  without bundling or requiring the CRDs for a default install.
- Optional `migrations.enabled=true` renders a `pre-install,pre-upgrade` Helm hook Job that runs
  `ma-server migrate` with `MA_DATABASE_MIGRATE_URL` before Deployments roll (the default remains
  `false`; a manual pre-deploy Job is documented below).
- The chart wires the implemented production configuration: Vault KMS, S3 blobs, container or
  Kubernetes Pod sandbox, forced RLS with a separate background database role, retention, structured
  logs, metrics, quotas, and OIDC. Before serving production traffic, operators should run the
  target-cluster verification scripts in [`release-checklist.md`](release-checklist.md) (deployment
  validation, upgrade/rollback rehearsal, restore drill, and sandbox validation) against their own
  cluster topology.
- The default image includes `ma-server`, `ma-worker`, and `git` (for repository hydration) but no
  container runtime CLI. With the default `docker` runtime the container sandbox provider talks to
  the Docker API over a mounted
  socket (via `bollard`) and does not need a runtime CLI. The `podman` and absolute-path runtimes
  still invoke the configured CLI, so those deployments must provide it in the worker image. The
  chart can mount the socket with `worker.runtimeSocket.enabled=true`.
- OIDC settings are wired for `ma-server` (`server.oidc.*` -> `MA_OIDC_*`). Leave issuer, audience,
  and JWKS URI empty to keep OIDC disabled; when enabled, all three are required and partial
  configuration fails server startup. The configured issuer is normalized with ASCII-space trimming
  and trailing-`/` removal. OIDC bearer tokens resolve to a global user; first login creates no
  Workspace, principal, membership, or viewer. Workspace-selected routes use the non-authorizing
  `x-runtide-workspace-id` selector or the verified workspace claim default and require active
  membership; `anthropic-workspace-id` is only an assertion and mismatch returns
  `403 workspace_not_accessible`. OIDC role claims never grant Workspace roles.

## Prerequisites

- Kubernetes 1.27+ (chart `kubeVersion`).
- A release image from `Dockerfile` published to a registry reachable by the cluster, or built and
  loaded locally. Set `image.repository`, `image.tag` (or `image.digest`).
- PostgreSQL reachable from server pods, with migrations applied before serving.
- An S3-compatible bucket and credentials for `MA_BLOB_BACKEND=s3`.
- A HashiCorp Vault Transit key and token for `MA_KMS_PROVIDER=vault` (production profile).
- A sandbox runtime image for `MA_SANDBOX_CONTAINER_IMAGE` and a reachable Docker socket (or a
  worker runtime CLI plus socket for `podman`/absolute-path runtimes), or for
  `worker.sandbox.provider=kubernetes` an existing sandbox namespace, a sandbox image, a shared
  workspace volume (`pvc` or `hostPath`), and a cluster whose CNI enforces NetworkPolicy and whose
  kubelet/volume policy enforces per-Pod PID and disk quotas.
- An environment (`env_...`) and environment service key (`ma_env_...`) for the worker, created
  through the server admin API/CLI.
- An `https` public server URL (`server.publicBaseUrl` / `MA_SERVER_BASE_URL`) when enrollment links
  or other absolute URLs are needed, and optionally a separate `https` enrollment base URL
  (`server.enrollmentBaseUrl` / `MA_ENROLLMENT_BASE_URL`) when enrollment links use a different
  host; production requires `https`. The chart also wires `server.auth.rateLimitPerMinute` and
  `server.auth.maxConcurrent` into the server ConfigMap.

## Quick install

Create the Secret expected by the default `secrets.existingSecret` (`runtide-secrets`) with the
environment variable names as keys:

```sh
kubectl create namespace runtide
kubectl -n runtide create secret generic runtide-secrets \
  --from-literal=MA_DATABASE_URL='postgres://runtide_app:...@postgres:5432/runtide' \
  --from-literal=MA_DATABASE_BACKGROUND_URL='postgres://runtide_bg:...@postgres:5432/runtide' \
  --from-literal=MA_DATABASE_MIGRATE_URL='postgres://runtide_owner:...@postgres:5432/runtide' \
  --from-literal=MA_VAULT_TOKEN='...' \
  --from-literal=MA_S3_ACCESS_KEY_ID='...' \
  --from-literal=MA_S3_SECRET_ACCESS_KEY='...' \
  --from-literal=MA_ANTHROPIC_API_KEY='...' \
  --from-literal=MA_WORKER_ENVIRONMENT_KEY='ma_env_...'
```

Copy the production values example and replace its placeholder endpoints, image
coordinates, and `worker.environmentId` with your values (it passes render-time
validation but is a starting point, not a working deployment):

```sh
cp charts/runtide/values-production.example.yaml values-production.yaml
```

Then render and install:

```sh
helm lint charts/runtide --values values-production.yaml
helm template runtide charts/runtide --values values-production.yaml
helm upgrade --install runtide charts/runtide \
  --namespace runtide --values values-production.yaml
```

For the default Docker container sandbox, the values file must set
`worker.runtimeSocket.enabled=true` and `worker.workRootVolume.type=hostPath` with
`worker.workRootVolume.hostPath` equal to `worker.workRoot`; render-time validation rejects the
Docker runtime without the socket or any node-socket setup without a matching `hostPath`. The
example file sets these overrides. A `pvc` work root is only valid when the runtime daemon itself
sees the same claim at the same path, never with the node socket.

`secrets.create: true` renders the Secret directly from `secrets.values` instead of referencing an
existing Secret. The keys in `secrets.values` are the exact environment variable names; populate
the values required by your deployment profile.

## Pre-deploy migrations

The server does not auto-migrate in the production profile. Run `ma-server migrate` as a one-off
Job with the same image, ConfigMap, and Secret before rolling the Deployment. Set
`MA_DATABASE_MIGRATE_URL` in the Secret to a privileged schema-owner/BYPASSRLS role while
`MA_DATABASE_URL` is the non-owner, non-BYPASSRLS application role (`runtide_app` or an operator
role that is granted `EXECUTE` on the pre-context auth functions explicitly). Example:

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: runtide-migrate
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      serviceAccountName: runtide
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
      containers:
        - name: migrate
          image: <image>:<version>
          args: ["migrate"]
          envFrom:
            - configMapRef:
                name: runtide-server
          env:
            - name: MA_DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: runtide-secrets
                  key: MA_DATABASE_URL
            - name: MA_DATABASE_MIGRATE_URL
              valueFrom:
                secretKeyRef:
                  name: runtide-secrets
                  key: MA_DATABASE_MIGRATE_URL
            - name: MA_KMS_MASTER_KEY
              valueFrom:
                secretKeyRef:
                  name: runtide-secrets
                  key: MA_KMS_MASTER_KEY
                  optional: true
            - name: MA_VAULT_TOKEN
              valueFrom:
                secretKeyRef:
                  name: runtide-secrets
                  key: MA_VAULT_TOKEN
                  optional: true
            - name: MA_S3_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef:
                  name: runtide-secrets
                  key: MA_S3_ACCESS_KEY_ID
                  optional: true
            - name: MA_S3_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: runtide-secrets
                  key: MA_S3_SECRET_ACCESS_KEY
                  optional: true
```

Replace the names with the release fullname (for a release named `runtide`, the chart resources are
`runtide-server`, `runtide-worker`, `runtide-server` ConfigMap, and `runtide-secrets` Secret).
Wait for the Job to complete before rolling new pods; `/readyz` also fails until the schema is up
to date.

Alternatively, set `migrations.enabled=true` (for example `helm upgrade --install ... --set
migrations.enabled=true`, which `scripts/upgrade-runtide.sh` does by default). The chart renders a
`runtide-migrate` `batch/v1` Job annotated with `helm.sh/hook: pre-install,pre-upgrade` and
`pre-hook-creation` delete policy. It runs the release image with `args: ["migrate"]`, uses the
same server security contexts and scheduling values as the Deployment (`imagePullSecrets`,
`server.nodeSelector`, `server.tolerations`, and `server.affinity`), and reads
`MA_DATABASE_URL` and `MA_DATABASE_MIGRATE_URL` from the referenced Secret with
`secretKeyRef`; no database URL is rendered directly into the Job PodSpec. Because pre-install
hooks run before release resources exist, `migrations.enabled=true` requires an externally managed
Secret (`secrets.create=false`); render-time validation rejects the generated-secret mode. The
migration Job has its own egress NetworkPolicy allowing DNS and the configured Postgres database
CIDR/port; because pre-install hooks run before release resources, that policy constrains
migration hook runs after the first release when it already exists. The Job is not deleted on
success until its
`migrations.ttlSecondsAfterFinished` (default 3600s) or the next hook run, so capture its logs with
`kubectl -n <namespace> logs job/<fullname>-migrate` before cleanup. Helm waits for the hook before
rolling the Deployments. Migrations remain append-only; take a backup and validate the release
first (see [`production-validation.md`](production-validation.md) and [`upgrade.md`](upgrade.md)).

`ma-server migrate` applies pending migrations first and then, only when OIDC is configured,
compares distinct stored `user_identities.issuer` values with `MA_OIDC_ISSUER` after ASCII-space
trimming and trailing-`/` normalization. A mismatch fails the Job with
`OIDC issuer preflight failed`. Because migrations commit before preflight runs, migration 0054
may already be recorded when the Job fails; do not roll Deployments until the operator aligns
`MA_OIDC_ISSUER` or remediates the stored identities and re-runs the migrate Job. Migrations
`0054`, `0055`, and `0056` require the privileged schema-owner/BYPASSRLS migration role and fail
loudly under a non-bypass role. Migration `0056` reconciles mapped `kind='user'` principals created
by the retired OIDC JIT helper after 0054 into global users, identities, and memberships, then
drops `runtide_oidc_principal(text,text,text,text,text)` and all of its execute privileges. The
migration Job must finish before Deployments roll to the new server image; old server binaries
that still call the dropped JIT helper are unsupported across this cutover, and
`scripts/validate-production-deployment.sh` fails if the legacy helper still exists. Release the
matching client that supports the Workspace selector contract together with this server change
rather than deploying the cutover independently ahead of it. Archived Workspace gating applies to
human OIDC and Workspace API key data/admin routes (context and Workspace list remain readable for
active human members); the owner-only archive endpoint and archived worker/scheduler behavior are
implemented with no unarchive or delete endpoint.

## Values reference

`charts/runtide/values.yaml` holds the defaults and per-value comments;
`charts/runtide/values-production.example.yaml` is a copyable production overlay that annotates
the required production overrides.

### Common

| Value | Default | Env / effect |
| --- | --- | --- |
| `nameOverride`, `fullnameOverride` | `""` | Resource naming |
| `image.repository` | `runtide/runtide` | Image repository |
| `image.tag` | chart `appVersion` | Image tag; ignored when `image.digest` is set |
| `image.digest` | `""` | `repository@digest`; preferred for immutable deploys |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | Pod image pull secrets |
| `deploymentProfile` | `production` | `MA_DEPLOYMENT_PROFILE` for server and worker (`production` or `development`) |
| `serviceAccount.create` | `true` | Render a ServiceAccount |
| `serviceAccount.name` | `""` | Defaults to the release fullname when created |
| `serviceAccount.annotations` | `{}` | ServiceAccount annotations (for example IRSA/workload identity) |
| `serviceAccount.automountServiceAccountToken` | `false` | No Kubernetes API token in pods by default |
| `podAnnotations`, `podLabels` | `{}` | Applied to both Deployments |
| `server.podAnnotations`, `worker.podAnnotations` | `{}` | Component-specific pod annotations merged with `podAnnotations` |

### Server (`server.*`)

| Value | Default | Env / effect |
| --- | --- | --- |
| `replicaCount` | `2` | Server replicas when autoscaling is disabled |
| `autoscaling.enabled`, `minReplicas`, `maxReplicas` | `false`, `2`, `10` | Server `autoscaling/v2` HorizontalPodAutoscaler; the Deployment omits `spec.replicas` when enabled |
| `autoscaling.targetCPUUtilizationPercentage`, `targetMemoryUtilizationPercentage` | `70`, `""` | HPA utilization targets; at least one is required when enabled |
| `strategy` | `RollingUpdate` with `maxUnavailable: 0`, `maxSurge: 1` | Deployment rollout strategy; keep `maxUnavailable: 0` with at least two replicas for zero-downtime upgrades |
| `progressDeadlineSeconds` | `600` | Deployment progress deadline |
| `publicBaseUrl` | `https://runtide.example.internal` | `MA_SERVER_BASE_URL`; public base URL used for absolute server URLs such as user-profile enrollment links; must be `https` in production |
| `enrollmentBaseUrl` | `""` | Optional `MA_ENROLLMENT_BASE_URL`; public base URL for user-profile enrollment links, defaulting to `publicBaseUrl` when empty; must be `https` in production |
| `bindHost`, `port` | `0.0.0.0`, `8080` | `MA_BIND_ADDR`; container/service/probe port; IPv6 hosts are bracketed automatically |
| `autoMigrate` | `false` | `MA_AUTO_MIGRATE` |
| `auth.rateLimitPerMinute` | `600` | `MA_AUTH_RATE_LIMIT_PER_MINUTE`; pre-authentication request budget per TCP peer IP for `/v1/**` routes and public user-profile enrollment routes (`/healthz`, `/readyz`, `/metrics` exempt; see the L4/`externalTrafficPolicy` caveat in the pre-authentication rate limiting paragraph below; size for aggregate traffic behind ingress/SNAT) |
| `auth.maxConcurrent` | `128` | `MA_AUTH_MAX_CONCURRENT`; global concurrent authentication-attempt budget |
| `logFilter` | `info,ma_server=info` | `RUST_LOG` |
| `logFormat` | `json` | `MA_LOG_FORMAT` (`text` or `json`; sensitive structured-field names are redacted in both) |
| `retentionIntervalSeconds` | `300` | `MA_RETENTION_INTERVAL_SECONDS` |
| `observability.otelExporterOtlpEndpoint` | `""` | `MA_OTEL_EXPORTER_OTLP_ENDPOINT` (unset disables export) |
| `observability.otelServiceName` | `ma-server` | `MA_OTEL_SERVICE_NAME` |
| `observability.otelSampleRate` | `1.0` | `MA_OTEL_SAMPLE_RATE` (`0.0..=1.0`) |
| `database.maxConnections` | `10` | `MA_DATABASE_MAX_CONNECTIONS` |
| `database.lockConnections` | `4` | `MA_IDEMPOTENCY_LOCK_CONNECTIONS` |
| `database.acquireTimeoutMs` | `5000` | `MA_DATABASE_ACQUIRE_TIMEOUT_MS` |
| `database.statementTimeoutMs` | `120000` | `MA_DATABASE_STATEMENT_TIMEOUT_MS` |
| `database.idleInTransactionSessionTimeoutMs` | `300000` | `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` |
| `database.maxLifetimeMs` | `1800000` | `MA_DATABASE_MAX_LIFETIME_MS` |
| `request.maxBodyBytes` | `10485760` | `MA_MAX_BODY_BYTES` |
| `kms.provider` | `vault` | `MA_KMS_PROVIDER` (`vault` required in production; `local` development-only) |
| `kms.vault.address` | `https://vault.example.internal` | `MA_VAULT_ADDR`; must use `https` in production and rejects embedded credentials/query/fragment (default port 443 matches the HTTPS egress rule; add `networkPolicy.server.extraEgress` for other ports such as 8200) |
| `kms.vault.transitKey` | `runtide` | `MA_VAULT_TRANSIT_KEY` |
| `kms.vault.namespace` | `""` | `MA_VAULT_NAMESPACE` |
| `blob.backend` | `s3` | `MA_BLOB_BACKEND` (`s3` required in production; `local` development-only) |
| `blob.localDir` | `/app/data/blobs` | `MA_BLOB_DIR` |
| `blob.s3.endpoint` | `https://s3.example.internal` | `MA_S3_ENDPOINT`; must use `https` in production and rejects embedded credentials/query/fragment |
| `blob.s3.bucket` | `runtide` | `MA_S3_BUCKET` |
| `blob.s3.region` | `us-east-1` | `MA_S3_REGION` |
| `harness.concurrency` | `4` | `MA_HARNESS_CONCURRENCY` |
| `harness.leaseTtlSeconds` | `30` | `MA_HARNESS_LEASE_TTL_SECONDS` |
| `harness.maxModelAttempts` | `3` | `MA_HARNESS_MAX_MODEL_ATTEMPTS` |
| `harness.modelTimeoutSeconds` | `300` | `MA_HARNESS_MODEL_TIMEOUT_SECONDS` |
| `model.provider` | `anthropic` | `MA_MODEL_PROVIDER`; must name a profile in the effective provider set |
| `model.anthropicBaseUrl` | `https://api.anthropic.com` | `MA_ANTHROPIC_BASE_URL`; must use https in production and rejects embedded credentials/query/fragment |
| `mcpAllowedHosts` | `""` | `MA_MCP_ALLOWED_HOSTS` |
| `web.allowedHosts` | `""` | `MA_WEB_ALLOWED_HOSTS`; hostnames allowed to resolve non-global in production for server-side web tools |
| `web.timeoutSeconds` | `30` | `MA_WEB_TIMEOUT_SECONDS`; per-operation `web_fetch`/`web_search` timeout |
| `web.fetchMaxBytes` | `1048576` | `MA_WEB_FETCH_MAX_BYTES` |
| `web.fetchMaxRedirects` | `3` | `MA_WEB_FETCH_MAX_REDIRECTS` (`0-10`) |
| `web.searchEndpoint` | `""` | `MA_WEB_SEARCH_ENDPOINT` (Tavily-compatible; must use `https` in production; unset fails `web_search` closed); key via Secret key `MA_WEB_SEARCH_API_KEY` |
| `multiagent.maxConcurrentThreads` | `8` | `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` (`1-25`, ADR 0045) |
| `multiagent.maxThreadsPerSession` | `64` | `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` (`1-1000`, ADR 0045) |
| `oidc.issuer` | `""` | `MA_OIDC_ISSUER` (empty disables OIDC; rejects embedded credentials/query/fragment) |
| `oidc.audience` | `""` | `MA_OIDC_AUDIENCE` |
| `oidc.jwksUri` | `""` | `MA_OIDC_JWKS_URI` (required with issuer/audience when OIDC is enabled; rejects embedded credentials/query/fragment) |
| `oidc.workspaceClaim` | `workspace_id` | `MA_OIDC_WORKSPACE_CLAIM` |
| `oidc.rolesClaim` | `roles` | `MA_OIDC_ROLES_CLAIM` |
| `oidc.subjectClaim` | `sub` | `MA_OIDC_SUBJECT_CLAIM` |
| `extraEnv` | `[]` | Additional server container env entries (only documented variables are supported); use it to supply `MA_MODEL_PROVIDERS_JSON` (ADR 0057) and map any `api_key_env` variables (for example `MA_OPENAI_API_KEY`) from the Secret |
| `resources`, `topologySpreadConstraints`, `nodeSelector`, `tolerations`, `affinity` | see `values.yaml` | Scheduling and limits |
| `probes.*` | `/healthz`, `/readyz` | Startup/liveness use `/healthz`; readiness uses `/readyz` |
| `service.type`, `service.port`, `service.annotations`, `service.externalTrafficPolicy` | `ClusterIP`, `8080`, `{}`, `""` | Server Service; set `externalTrafficPolicy: Local` with `NodePort`/`LoadBalancer` to preserve client source IPs; see the L4 caveat in the pre-authentication rate limiting paragraph below |
| `podDisruptionBudget.enabled`, `minAvailable` | `true`, `1` | Server PDB; adjust if `replicaCount` is 1 |
| `podSecurityContext`, `securityContext` | non-root 10001, read-only rootfs, drop ALL | Pod/container security (also applied to the migration Job) |
| `terminationGracePeriodSeconds` | `30` | Server pod termination grace period (server drains in-flight requests within ~10s) |
| `preStopSleepSeconds` | `5` | `preStop` `/bin/sleep` seconds before SIGTERM so load-balancer endpoints drain first; set `0` to disable |
| `extraVolumes`, `extraVolumeMounts` | `[]` | Mount data volumes (for example local blob dir in development) |

Pre-authentication rate limiting (`server.auth.rateLimitPerMinute` /
`MA_AUTH_RATE_LIMIT_PER_MINUTE`, default `600`) keeps one in-memory token bucket per TCP peer IP
(`ConnectInfo`) per server replica for every `/v1/**` route and every public user-profile
enrollment route; `/healthz`, `/readyz`, and `/metrics` are exempt so probe checks never receive
`429`. The bucket key is only the TCP peer IP: `X-Forwarded-For` is ignored
and PROXY protocol headers are not parsed or accepted, so ingress header forwarding does not
change the bucket key. Only an L4 path that preserves the client source address gives each client
its own bucket. The chart renders `server.service.type`
(`charts/runtide/templates/service-server.yaml`, default `ClusterIP`) and templates
`server.service.externalTrafficPolicy` when the type is `LoadBalancer` or `NodePort`. Those types
default to `externalTrafficPolicy: Cluster` and SNATs unless the values set it to `Local`.
`externalTrafficPolicy` is only applied to `NodePort`/`LoadBalancer` Services; setting it on an L7
ingress controller's own Service does not change the peer IP `ma-server` sees. Alternatively use
another L4 path that preserves the client source address (the client TCP connection terminates at
the pod). Direct L4 traffic must also be admitted by `networkPolicy.server.ingressFrom`
(the default admits same-namespace worker pods and the `ingress-nginx` namespace), for example by
adding a selector or `ipBlock`; when `networkPolicy.enabled` is true (the default), the server
NetworkPolicy drops direct L4 traffic otherwise. On cloud load balancers using pod-target modes,
the node/pod firewall or security group must allow the preserved client source address. Otherwise
clients behind a Kubernetes Ingress/ClusterIP, load balancer, or SNAT gateway appear as the
ingress/controller peer IP and share one bucket per server replica.
Size the limit for the aggregate request rate of those clients as the primary control. Tracked
client buckets are bounded by the compile-time constant `MAX_TRACKED_CLIENTS=4096` (not
configurable via env or Helm values); at capacity the server first drops idle buckets that have
refilled to capacity, then evicts one least-depleted bucket, preserving actively throttled clients.

Server Secret keys referenced from the Secret (not ConfigMap): `MA_DATABASE_URL` (required),
`MA_DATABASE_BACKGROUND_URL` (required in production; privileged/BYPASSRLS role for background
workers), `MA_DATABASE_MIGRATE_URL` (privileged schema-owner/BYPASSRLS role for the migrate Job and
constraint validation), `MA_METRICS_TOKEN` (optional bearer token for `/metrics`),
`MA_KMS_MASTER_KEY` (optional for local
development), `MA_VAULT_TOKEN` (required in production), `MA_S3_ACCESS_KEY_ID` and
`MA_S3_SECRET_ACCESS_KEY` (required in production), `MA_ANTHROPIC_API_KEY` (optional),
`MA_WEB_SEARCH_API_KEY` (optional, for server-side `web_search`), plus any deployment-defined
provider `api_key_env` variable referenced from `MA_MODEL_PROVIDERS_JSON` (for example
`MA_OPENAI_API_KEY`, supplied through `server.extraEnv`). Non-secret
settings are rendered into the `<fullname>-server` ConfigMap. In the production profile the
Secret references for `MA_VAULT_TOKEN`, `MA_S3_ACCESS_KEY_ID`, `MA_S3_SECRET_ACCESS_KEY`, and
`MA_DATABASE_BACKGROUND_URL` are `optional: false`; in the development profile they remain
optional. Use a non-owner, non-BYPASSRLS PostgreSQL role for `MA_DATABASE_URL` so forced RLS
confines request queries; put a privileged role in `MA_DATABASE_BACKGROUND_URL` for outbox,
retention, maintenance, and recovery workers. The migration revokes `PUBLIC` execute on the
security-definer auth helpers and grants `EXECUTE` to the migration owner and to a role named
`runtide_app` when present; for a differently named application role, grant `EXECUTE` on
`runtide_authenticate_api_key(bytea)`, `runtide_authenticate_environment_key(bytea)`,
`runtide_authenticate_session_token(bytea)`,
`runtide_identity_resolve(text,text,text)`, `runtide_workspace_member_list()`,
`runtide_workspace_membership_list(text)`, and `runtide_invitation_lookup(bytea)` explicitly.
Migrations 0054/0055 also introduce global `users`/`user_identities` tables that have no direct
application-role or background-role DML grants, and workspace-owned
`workspace_memberships`/`workspace_invitations` tables that keep the normal DML grant pattern.
The application and background roles also need table/sequence privileges on the migrated schema
(see the role setup example in [`production-validation.md`](production-validation.md)).

### Worker (`worker.*`)

| Value | Default | Env / effect |
| --- | --- | --- |
| `replicaCount` | `2` | Worker replicas when autoscaling is disabled |
| `autoscaling.enabled`, `minReplicas`, `maxReplicas` | `false`, `2`, `10` | Worker `autoscaling/v2` HorizontalPodAutoscaler; the Deployment omits `spec.replicas` when enabled |
| `autoscaling.targetCPUUtilizationPercentage`, `targetMemoryUtilizationPercentage` | `70`, `""` | HPA utilization targets; at least one is required when enabled |
| `strategy` | `RollingUpdate` with `maxUnavailable: 0`, `maxSurge: 1` | Deployment rollout strategy; keep `maxUnavailable: 0` with at least two replicas. A fixed `workerId` requires a strategy that never runs two worker pods at once (`type: Recreate`, or `rollingUpdate.maxSurge: 0` with `maxUnavailable` at least 1); rendering fails otherwise |
| `progressDeadlineSeconds` | `600` | Deployment progress deadline |
| `serverUrl` | `https://runtide.example.internal` | `--base-url`; must be `https` in production |
| `environmentId` | `""` | `--environment-id`; set to the target `env_...` |
| `workerId` | `""` | `MA_WORKER_ID`; empty injects the pod name via the Downward API (unique live, stable across container restarts). A fixed value must be unique per worker and is rejected when more than one live replica could share it (`replicaCount=1` and autoscaling off or `maxReplicas=1`) or when `strategy` can surge a second live pod; use one release per worker or a StatefulSet with per-pod identity for multiple stable identities |
| `concurrency` | `2` | `MA_WORKER_CONCURRENCY`; each slot uses the same process worker identity with distinct claim labels |
| `streamConnectTimeoutSeconds` | `15` | `MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS` |
| `streamIdleTimeoutSeconds` | `60` | `MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS` |
| `probe.enabled` | `true` | Wire `MA_WORKER_PROBE_ADDR` and worker HTTP probes/metrics port; `false` leaves the listener unset (disabled) |
| `probe.bindHost`, `probe.port` | `0.0.0.0`, `9090` | `MA_WORKER_PROBE_ADDR`; container port `metrics` used by probes and `PodMonitor`; IPv6 hosts are bracketed automatically |
| `probe.startup.*` | enabled, 30 failures every 2s | Worker startup probe on `/healthz` |
| `probe.liveness.*`, `probe.readiness.*` | `/healthz`, `/readyz` | Worker liveness and readiness probes (same timings as the server probes) |
| `workRoot` | `/var/lib/runtide/work` | `--work-root`; container sandbox bind-mounts this path into runtime containers; the Kubernetes provider mounts each workdir beneath this root by `subPath` |
| `workRootVolume.type` | `emptyDir` | `emptyDir`, `hostPath`, or `pvc`; `hostPath` (equal to `workRoot`) is required when `worker.runtimeSocket.enabled=true` |
| `workRootVolume.hostPath`, `hostPathType` | `""`, `Directory` | Host path backing `workRoot` when `type=hostPath`; `runtimeSocket.enabled=true` requires `Directory` on a pre-created directory owned by worker UID/GID 10001 (`fsGroup` does not apply to hostPath) |
| `workRootVolume.claimName` | `""` | Existing PVC name when `type=pvc` (not compatible with the node runtime socket) |
| `logFilter` | `info,ma_worker=info` | `RUST_LOG` |
| `logFormat` | `json` | `MA_LOG_FORMAT` (`text` or `json`; sensitive structured-field names are redacted in both) |
| `sandbox.provider` | `container` | `MA_SANDBOX_PROVIDER` (`container` or `kubernetes` required in production; `local` development-only) |
| `sandbox.kubernetes.image` | `runtide/sandbox-runtime:0.1.0` | `MA_SANDBOX_KUBERNETES_IMAGE`; pin an explicit tag or digest in production |
| `sandbox.kubernetes.namespace` | `""` | `MA_SANDBOX_KUBERNETES_NAMESPACE`; existing namespace where sandbox Pods and per-Pod NetworkPolicies are created |
| `sandbox.kubernetes.apiUrl` | `https://kubernetes.default.svc` | `MA_SANDBOX_KUBERNETES_API_URL`; production requires `https` |
| `sandbox.kubernetes.tokenFile` | `/var/run/secrets/kubernetes.io/serviceaccount/token` | `MA_SANDBOX_KUBERNETES_TOKEN_FILE`; read per API request |
| `sandbox.kubernetes.caCertFile` | `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` | `MA_SANDBOX_KUBERNETES_CA_CERT_FILE`; CA bundle used to verify the API server |
| `sandbox.kubernetes.workVolumeType`, `workVolumeName` | `pvc`, `""` | `MA_SANDBOX_KUBERNETES_WORK_VOLUME` (`pvc:<claim>` or `hostPath:<path>`); `pvc` must match `workRootVolume.type=pvc` and `claimName`; `hostPath` must equal `workRoot` with `workRootVolume.type=hostPath`/`hostPathType=Directory` |
| `sandbox.kubernetes.quotaEnforcementAcknowledged` | `false` | `MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED`; must be `true` for the Kubernetes provider after enforcing per-Pod PID/disk quota and NetworkPolicy controls (ADR 0043) |
| `sandbox.kubernetes.rbac.create` | `true` | Render namespaced `Role`/`RoleBinding` for the worker ServiceAccount in the sandbox namespace (`pods`, `pods/exec`, `networkpolicies`) |
| `sandbox.container.egress` (shared) | `none` | For `sandbox.provider=kubernetes`, `none` is the only accepted value; `proxied` is rejected at render and startup |
| `sandbox.container.cpus`, `memoryMb`, `pidsLimit` (shared) | `1`, `512`, `256` | Resource limits shared by the container and Kubernetes providers; for Kubernetes, CPU/memory/disk render as Pod `resources.limits` and PID limit is enforced by the acknowledged cluster policy |
| `sandbox.container.image` | `runtide/sandbox-runtime:0.1.0` | `MA_SANDBOX_CONTAINER_IMAGE`; pin an explicit tag or digest in production |
| `sandbox.container.runtime` | `docker` | `MA_SANDBOX_CONTAINER_RUNTIME`; `docker` uses the Docker API socket, `podman` or an absolute path invokes that CLI |
| `sandbox.container.cpus` | `1` | `MA_SANDBOX_CONTAINER_CPUS` |
| `sandbox.container.memoryMb` | `512` | `MA_SANDBOX_CONTAINER_MEMORY_MB` |
| `sandbox.container.pidsLimit` | `256` | `MA_SANDBOX_CONTAINER_PIDS_LIMIT` |
| `sandbox.container.egress` | `none` | `MA_SANDBOX_CONTAINER_EGRESS` (`none` or `proxied`); `proxied` creates a per-session internal network with DNS pinned to `127.0.0.1` and a host-side credential-injecting HTTP(S) proxy, and requires the ADR 0042 host firewall acknowledgement |
| `sandbox.container.egressAllowlist` | `""` | `MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST`; comma-separated exact `host[:port]` entries for proxied egress (default port 443) |
| `sandbox.container.egressAllowHttp` | `false` | `MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP`; allows explicit plaintext HTTP proxying in development (render-time rejected in production) |
| `sandbox.container.egressDnsTimeoutSeconds`, `egressConnectTimeoutSeconds`, `egressRequestTimeoutSeconds` | `5`, `10`, `120` | Bounded proxy DNS, connect, and request timeouts (`MA_SANDBOX_CONTAINER_EGRESS_*_TIMEOUT_SECONDS`) |
| `sandbox.container.egressMaxConnections`, `egressMaxHeaderBytes`, `egressMaxRequestBytes`, `egressMaxResponseBytes` | `32`, `32768`, `16777216`, `67108864` | Bounded proxy concurrency and request/response sizes (`MA_SANDBOX_CONTAINER_EGRESS_MAX_*`) |
| `sandbox.container.egressCaValiditySeconds` | `86400` | Ephemeral per-session CA/leaf lifetime (`MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS`) |
| `sandbox.container.egressProxyPort` | `3128` | Fixed gateway listener port for proxied egress (`MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT`); the host firewall must permit only this port from sandbox subnets to the gateway (worker config requires `>= 1024`) |
| `sandbox.container.egressHostGatewayFirewallAcknowledged` | `false` | `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED`; must be `true` when `egress=proxied` after enforcing the ADR 0042 host/network firewall prerequisite. Helm rendering and worker startup fail closed otherwise. The flag records operator responsibility, not automated firewall enforcement. |
| `runtimeSocket.enabled` | `false` | Mount host runtime socket for container sandbox; required for `sandbox.provider=container` with `runtime=docker` |
| `runtimeSocket.path` | `/var/run/docker.sock` | Host path and container mount path; rendered as `DOCKER_HOST=unix://<path>` when `runtimeSocket.enabled=true` |
| `runtimeSocket.type` | `Socket` | hostPath type |
| `terminationGracePeriodSeconds` | `120` | Worker pod termination grace period (graceful drain and sandbox cleanup) |
| `podSecurityContext.supplementalGroups` | `[]` | Supplemental groups, for example the runtime socket group GID for `0660 root:docker` |
| `podDisruptionBudget.enabled`, `minAvailable` | `true`, `1` | Worker PDB; adjust if `replicaCount` is 1 |
| `topologySpreadConstraints` | `[]` | Worker pod topology spread constraints |
| `extraEnv`, `extraVolumes`, `extraVolumeMounts` | `[]` | Escape hatches |
| `resources`, scheduling fields, security contexts | see `values.yaml` | |

Migration hook values (`migrations.*`, top level):

| Value | Default | Effect |
| --- | --- | --- |
| `migrations.enabled` | `false` | Render the `pre-install,pre-upgrade` `ma-server migrate` hook Job |
| `migrations.backoffLimit` | `0` | Job retries (fail the hook on first migration error) |
| `migrations.activeDeadlineSeconds` | `900` | Job deadline |
| `migrations.ttlSecondsAfterFinished` | `3600` | Job cleanup delay after completion |
| `migrations.annotations` | `{}` | Additional Job annotations |
| `migrations.resources` | requests 100m/128Mi, limits 500m/512Mi | Migration container resources |

Worker Secret key: `MA_WORKER_ENVIRONMENT_KEY` (required). Worker non-secret settings are rendered
into the `<fullname>-worker` ConfigMap.

The worker exposes an optional lightweight HTTP/1.1 probe listener when `MA_WORKER_PROBE_ADDR` is
set (for example `0.0.0.0:9090`); the binary leaves it disabled when the variable is unset or empty,
which is the local-development default. `GET /healthz` returns `200` while the worker process is
running, `GET /readyz` returns `200` while running and `503` once shutdown is requested while the
worker drains, and `GET /metrics` returns Prometheus text including `runtide_worker_up`,
`runtide_worker_active`, `runtide_worker_concurrency`, and
`runtide_worker_info{worker_id,environment_id}`. A bind failure stops worker startup with an error
naming the address and `MA_WORKER_PROBE_ADDR`. The chart enables the listener by default
(`worker.probe.enabled=true`) and wires the `metrics` container port plus startup, liveness, and
readiness probes; set `worker.probe.enabled=false` when running without Kubernetes probes.
`scripts/validate-production-deployment.sh --worker-probe-url URL` checks `/healthz`, `/readyz`, and
`/metrics` on this listener when supplied and records a skip when the option is absent or
`--skip-http` is set; see [`production-validation.md`](production-validation.md).

#### Container sandbox in Kubernetes

`ma-worker` runs one persistent session container per claimed work item and reuses it across
`bash` tool calls with `--network none`, CPU/memory/PID limits, a runtime storage quota, read-only
mounts, process-tree-only timeout/cancellation cleanup, and bounded force-removal on completion,
stop, lease loss, idle reclamation, and shutdown. Containers are labeled
`runtide.managed`/`runtide.worker_id`/`runtide.work_id`/`runtide.claim_generation`; startup
reconciliation removes only this worker's stale containers and leaves foreign or unmanaged
containers untouched. Lifecycle defaults are 8 containers per worker, a 30-minute idle timeout, and
a 10-second cleanup timeout (`MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS`,
`MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS`,
`MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS`); `MA_SANDBOX_CONTAINER_DISK_MB` defaults to
1024. Set overrides through `worker.extraEnv` when needed.

Worker identity is the prerequisite for crash/OOMKill reconciliation: containers are labeled with
`runtide.worker_id` (`MA_WORKER_ID`, with `--worker-id` taking precedence) and another identity's
containers are never removed. When `worker.workerId` is empty, the chart injects the pod name via
the Downward API (`metadata.name`): it is unique among live pods and stable across container
restarts in the same pod, so a restarted container reconciles its own stale session containers.
The name changes when the pod is replaced or rescheduled, so containers left on a previously used
host/runtime are not removed by the new pod; use a fixed `worker.workerId` with a single live
replica (`worker.replicaCount=1` and autoscaling off or `maxReplicas=1`) or a StatefulSet with a
stable per-pod identity and a runtime socket bound to that node when node-local crash recovery is
required. The chart fails rendering when a fixed `worker.workerId` could be shared by multiple
live replicas; multiple Deployment replicas must either keep the pod-name default or run as
separate releases/StatefulSet pods with distinct identities.

A fixed `worker.workerId` also requires the worker Deployment upgrade strategy to never run the
new pod while the old pod is live. With the default `RollingUpdate` strategy (`maxSurge: 1`),
`helm upgrade` starts the new pod before terminating the old one, both pods share the same
`MA_WORKER_ID`, and the new pod's startup reconciliation removes the session containers the old
pod is still executing. Set `worker.strategy.type=Recreate` (clearing the default
`worker.strategy.rollingUpdate` fields, which Kubernetes only accepts with `RollingUpdate`), or
`worker.strategy.rollingUpdate.maxSurge=0` with `maxUnavailable` at least 1 so the old pod
terminates before the new pod starts (Kubernetes rejects `maxSurge: 0` together with
`maxUnavailable: 0`). The chart fails rendering when a fixed `worker.workerId` is combined with
any strategy that can surge, including the chart default.

The container create request also sets a runtime storage quota
(`MA_SANDBOX_CONTAINER_DISK_MB`, default 1024 MiB; `--storage-opt size=<n>m`). The Docker storage
driver must support per-container storage quota (for example overlay2 on XFS with project quotas);
containers are created fail-closed, so a runtime/storage driver that rejects `storage-opt` makes
sandbox creation fail instead of silently dropping the disk limit. Verify the target node storage
driver supports quota before relying on the container provider. The default `docker` runtime
uses the local Docker API over the runtime socket (via `bollard`); `podman` and absolute-path
runtimes shell out to that CLI. For the chart to run the container provider:

1. For `docker`, mount a runtime socket with `worker.runtimeSocket.enabled=true` and ensure UID
   10001 can access it. For `podman` or an absolute runtime path, also build a worker image (or
   sidecar-supplied toolbox) that includes the configured runtime CLI; the default `Dockerfile`
   runtime image is minimal (CA certificates and `git` only) and does not include one.
   Hosting a Docker daemon socket is a privileged host integration; evaluate the threat model and
   prefer a dedicated node pool or a sandbox runtime designed for multi-tenant scheduling. When the
   runtime daemon runs on the host (`worker.runtimeSocket.enabled=true`), the sandbox bind-mount
   path is resolved on the host: set `worker.workRootVolume.type=hostPath` with `hostPath` equal to
   `worker.workRoot`; an `emptyDir` or `pvc` path inside the pod is not the host daemon's path. The
   chart rejects `worker.runtimeSocket.enabled=true` without a matching `hostPath` and
   `hostPathType=Directory`. Pre-create the directory on every worker node owned by UID/GID 10001
   (for example `install -d -m 0700 -o 10001 -g 10001 /var/lib/runtide/work`); kubelet does not
   apply pod `fsGroup` ownership to `hostPath` volumes, so `DirectoryOrCreate` would leave a
   root-owned directory the worker cannot write.
2. `worker.sandbox.container.egress: none` is the default and blocks all container egress.
   Setting `worker.sandbox.container.egress: proxied` attaches each session container to a
   per-session internal Docker network (created and removed by the worker) with DNS pinned to
   `127.0.0.1` and a route to the worker-hosted HTTP(S) proxy listener bound on that network's
   gateway address at the fixed `egressProxyPort` (default `3128`). The container receives only
   `HTTPS_PROXY`/`https_proxy` (plus `HTTP_PROXY`/`http_proxy` only when the development-only
   `egressAllowHttp` opt-in is enabled) and the read-only public CA trust path through
   `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`,
   `CURL_CA_BUNDLE`, and `PIP_CERT` pointing at `/run/runtide/ca.pem`; the container root
   filesystem stays read-only, so the system trust store is not modified and clients that ignore
   these variables still fail TLS verification against the ephemeral CA (ADR 0051). The ephemeral
   CA private key and any Git credential resolved from the server credential endpoint stay in
   worker/proxy memory and are dropped when the container, claim, or proxy stops.
   The proxy runs as a separate worker-managed process with a cleared environment and no
   sandbox filesystem access; container/listener identity comes from the session network binding,
   never client headers. Populate `worker.sandbox.container.egressAllowlist` with exact
   `host[:port]` entries; hydrated `github_repository` HTTPS hosts are added with the resource's
   short-lived Git credential binding. Plaintext HTTP proxying (`egressAllowHttp`) is
   development-only and rejected in production. The container has no default internet route and
   no direct external path; the proxy rejects IP literals, non-allowlisted destinations,
   non-global DNS answers (including loopback, private, metadata, and IPv4-mapped addresses),
   SNI/Host mismatches, ambiguous paths, chunked trailers, and credential-unavailable requests.
   Docker internal networking still exposes the host bridge gateway, so proxied mode also
   requires the host/network firewall prerequisite in
   [`adr/0042-proxied-egress-host-firewall-prerequisite.md`](adr/0042-proxied-egress-host-firewall-prerequisite.md):
   block sandbox-subnet traffic to the host/gateway (and metadata/control-plane/Postgres/KMS)
   except TCP to `egressProxyPort`, then set
   `worker.sandbox.container.egressHostGatewayFirewallAcknowledged: true`. The chart refuses to
   render and the worker refuses to start without the acknowledgement; it records operator
   responsibility, not firewall enforcement. Run the ignored Docker acceptance gate on the target
   host/network policy; it probes a non-proxy host gateway port and a non-allowlisted host. The
   runtime must support `docker network create --internal` and report the network gateway address
   in `network inspect`; otherwise proxied admission/create fails closed.

Because of these requirements, the chart does not claim that container sandboxes work out of the
box on an arbitrary cluster; validate the worker/runtime integration on your topology before
relying on it.

#### Kubernetes Pod sandbox provider

Setting `worker.sandbox.provider=kubernetes` selects the Kubernetes Pod sandbox provider (ADR 0043)
instead of a host runtime socket. `ma-worker` creates one persistent Pod per claimed work item in
`worker.sandbox.kubernetes.namespace`, runs `bash` tool calls through the Kubernetes `pods/exec`
subresource, and uses the same claim labels, reuse, startup orphan reconciliation, idle reclamation,
per-worker cap, bounded removal, and fail-closed admission as the container provider. Built-in file
tools and sealed read-only mirrors stay host-side on the shared work volume; read-only mirrors are
mounted into the Pod read-only by `subPath` at their workspace paths.

- **Pod hardening.** Pods run as the worker workdir UID/GID with `runAsNonRoot`, `readOnlyRootFilesystem`,
  `allowPrivilegeEscalation: false`, all capabilities dropped, `seccompProfile: RuntimeDefault`,
  `automountServiceAccountToken: false`, `enableServiceLinks: false`, `restartPolicy: Never`, a
  fixed environment (no host environment), and a `sizeLimit`-bounded `/tmp` `emptyDir`. The
  workspace volume is mounted at `/workspace` with a `subPath` equal to that sandbox's workdir, so
  a Pod never sees another claim's workdir or mirrors.
- **Network and credentials.** The provider supports `none` egress only and creates a matching
  deny-all `NetworkPolicy` (`policyTypes: [Ingress, Egress]`, no rules) for every Pod, deleting the
  Pod and waiting for it to disappear before deleting the policy. The cluster CNI must enforce
  NetworkPolicy. `proxied` egress is rejected at render time and worker startup. No upstream
  credential, cluster token, or control-plane secret enters the Pod.
- **API access and RBAC.** The worker reads its ServiceAccount token per request from
  `sandbox.kubernetes.tokenFile`; the chart enables the ServiceAccount token mount for the worker
  Pod and (when `sandbox.kubernetes.rbac.create=true`) renders a `Role`/`RoleBinding` in the
  sandbox namespace limited to `pods`, `pods/exec`, and `networkpolicies`. The sandbox namespace
  must already exist before install/upgrade. The worker Deployment injects
  `MA_SANDBOX_KUBERNETES_NODE_NAME` from `spec.nodeName`.
- **Workspace volume.** Use `workVolumeType=pvc` with a `ReadWriteMany`-capable claim mounted in
  the worker at `worker.workRoot` and `workRootVolume.type=pvc`/`claimName` matching the sandbox
  volume, or `workVolumeType=hostPath` with `workRootVolume.type=hostPath`, `hostPath` equal to
  `worker.workRoot`, `hostPathType=Directory`, and the shared directory pre-created on every worker
  node owned by UID/GID 10001 (Pods are pinned to the worker node). An `emptyDir` work root is not
  usable with the Kubernetes provider; render-time validation rejects mismatched volume settings.
- **Quota and NetworkPolicy acknowledgement.** Kubernetes Pods do not carry a per-Pod PID field or
  a hard per-volume disk quota. Mirroring the ADR 0042 acknowledgement pattern,
  `worker.sandbox.kubernetes.quotaEnforcementAcknowledged=true` records that the deployment
  enforces per-Pod PID limits (for example kubelet `podPidsLimit`), volume/storage quota, and
  NetworkPolicy enforcement. The chart and worker fail closed without it; it is an operator
  declaration, not enforcement by the worker.
- **Validation.** Offline conformance tests cover the Kubernetes provider lifecycle, Pod/Policy
  hardening, exec framing, timeout/cancellation, and cleanup against a fake runtime and a local
  HTTP/WebSocket API double. The ignored manual gate
  `kubernetes_pod_sandbox_manual_target_runtime_gate` in `sandbox_conformance` must be run on the
  target cluster (namespace, RBAC, image, shared volume) to validate real Pod scheduling, exec,
  hardening, and cleanup; CNI NetworkPolicy denial and PID/disk quota enforcement remain separate
  target-topology checks recorded with the production validation evidence (see
  [`production-sandbox-validation.md`](production-sandbox-validation.md)).

### Autoscaling and monitoring

HorizontalPodAutoscaler and Prometheus Operator monitor settings are optional and disabled by
default. With values that satisfy `runtide.validateValues` (for example the production values
example), `helm lint` and `helm template` render without `monitoring.coreos.com` CRDs; enabling a
monitor requires those CRDs (for example a running Prometheus Operator) in the target cluster.

| Value | Default | Effect |
| --- | --- | --- |
| `server.autoscaling.enabled` | `false` | Render a `autoscaling/v2` HorizontalPodAutoscaler for the server Deployment and omit its `spec.replicas` |
| `server.autoscaling.minReplicas`, `maxReplicas` | `2`, `10` | HPA replica bounds; `minReplicas` must be at least 1 and `maxReplicas >= minReplicas` |
| `server.autoscaling.targetCPUUtilizationPercentage`, `targetMemoryUtilizationPercentage` | `70`, `""` | Resource utilization targets rendered as HPA metrics; at least one is required when enabled |
| `worker.autoscaling.*` | same as server | HPA for the worker Deployment; omits `worker` `spec.replicas` when enabled |
| `monitoring.serviceMonitor.enabled` | `false` | Render a `monitoring.coreos.com/v1` ServiceMonitor for the server Service (`port: http`, `path: /metrics`) |
| `monitoring.serviceMonitor.namespace` | `""` | Namespace for the ServiceMonitor; empty uses the release namespace |
| `monitoring.serviceMonitor.labels` | `{}` | Extra labels merged with the chart labels (for example `release: kube-prometheus-stack`) |
| `monitoring.serviceMonitor.interval`, `scrapeTimeout` | `30s`, `10s` | Scrape endpoint timing |
| `monitoring.serviceMonitor.namespaceSelector` | `{}` | Target namespace selector; empty renders `matchNames: [<release namespace>]` |
| `monitoring.serviceMonitor.bearerTokenSecret` | `{}` | Optional `name`/`key` secret reference for scraping `/metrics` when `MA_METRICS_TOKEN` is set |
| `monitoring.serviceMonitor.relabelings` | `[]` | Additional scrape relabelings |
| `monitoring.podMonitor.enabled` | `false` | Render a `monitoring.coreos.com/v1` PodMonitor for worker pods (`port: metrics`, `path: /metrics`); requires `worker.probe.enabled=true` |
| `monitoring.podMonitor.namespace`, `labels`, `interval`, `scrapeTimeout`, `namespaceSelector`, `relabelings` | see `values.yaml` | PodMonitor metadata and endpoint settings; default `namespaceSelector` matches the release namespace |

When autoscaling is enabled, render-time validation rejects `minReplicas < 1`,
`maxReplicas < minReplicas`, or both utilization targets empty. The HPA requires a working resource
metrics API (`metrics-server`). Keep `maxUnavailable: 0` and a PodDisruptionBudget sized for the
minimum replica count when running production workloads; the HPA does not scale below `minReplicas`
and does not coordinate with the migration hook.

For production scraping, add labels matching your Prometheus `serviceMonitorSelector` /
`podMonitorSelector` through `monitoring.*.labels`; when the Prometheus Operator watches a different
namespace, set `monitoring.*.namespaceSelector` and create the monitor in that namespace with
`monitoring.*.namespace`. `ServiceMonitor` scrapes the server on the shared `http` port, so
`MA_METRICS_TOKEN` (if configured) must be supplied through
`monitoring.serviceMonitor.bearerTokenSecret` (`name` and key `MA_METRICS_TOKEN`) or scraping
receives `401`. The worker probe `/metrics` endpoint is unauthenticated on the `metrics` port.

NetworkPolicy interaction: the worker policy denies ingress by default. When scraping or probing
worker pods across namespaces, set `networkPolicy.worker.probeIngressFrom` (for example a
`namespaceSelector` for the Prometheus namespace) to admit TCP traffic to `worker.probe.port`;
prometheus-operator `PodMonitor` scraping of worker pods requires this when NetworkPolicy
enforcement applies; the chart rejects `monitoring.podMonitor.enabled=true` with
`networkPolicy.enabled=true` when `probeIngressFrom` is empty. Server `/metrics` scraping arrives on the server port; with
`monitoring.serviceMonitor.enabled=true` and `networkPolicy.enabled=true`, set
`networkPolicy.server.metricsIngressFrom` (for example a `namespaceSelector` for the Prometheus
namespace). The chart rejects that combination when `metricsIngressFrom` is empty. Depending on
the CNI, kubelet probe traffic may also need an explicit ingress allowance; verify probes on the
target cluster.

### Secrets, ingress, and network policy

| Value | Default | Effect |
| --- | --- | --- |
| `secrets.create` | `false` | Render a Secret from `secrets.values` |
| `secrets.existingSecret` | `runtide-secrets` | Secret referenced by both Deployments when `create=false` |
| `secrets.values.MA_*` | empty strings | Secret values; keys are environment variable names |
| `ingress.enabled` | `false` | Render a `networking.k8s.io/v1` Ingress for the server Service |
| `ingress.className`, `annotations`, `hosts`, `tls` | see `values.yaml` | Ingress configuration |
| `networkPolicy.enabled` | `true` | Render server and worker NetworkPolicies |
| `networkPolicy.dns.namespaceSelector` | `kubernetes.io/metadata.name: kube-system` | DNS egress target (ports 53 UDP/TCP) |
| `networkPolicy.server.ingressFrom` | `ingress-nginx` namespace | Extra server ingress sources besides worker pods; required to admit direct L4 clients when `networkPolicy.enabled` is true (see the L4 caveat in the pre-authentication rate limiting paragraph under Server (`server.*`) above) |
| `networkPolicy.server.metricsIngressFrom` | `[]` | Raw ingress source rules admitted to the server HTTP/metrics port; required when `monitoring.serviceMonitor.enabled=true` and `networkPolicy.enabled=true` |
| `networkPolicy.server.databaseCidr`, `databasePort` | `0.0.0.0/0`, `5432` | Server Postgres egress; restrict to your database CIDR |
| `networkPolicy.server.externalHttpsCidr` | `0.0.0.0/0` | Server HTTPS egress (S3, Vault, model provider); restrict as needed |
| `networkPolicy.server.extraEgress` | `[]` | Raw egress rules appended to the server policy (for example Vault on 8200 or an internal S3 endpoint on a non-443 port) |
| `networkPolicy.worker.externalHttpsCidr` | `0.0.0.0/0` | Worker HTTPS egress (server via ingress, GitHub); restrict as needed |
| `networkPolicy.worker.probeIngressFrom` | `[]` | Raw ingress source rules admitted to the worker probe/metrics port when `worker.probe.enabled=true`; required when `monitoring.podMonitor.enabled=true` and `networkPolicy.enabled=true` |
| `networkPolicy.worker.extraEgress` | `[]` | Raw egress rules appended to the worker policy |

Worker pods deny all ingress by default (unless `networkPolicy.worker.probeIngressFrom` admits
sources on the probe port) and allow egress only to DNS, the server pods on the server port, and
HTTPS (plus `worker.extraEgress`). Server pods allow ingress on the server port from worker pods
and `ingressFrom`, and egress to DNS, Postgres (5432), and HTTPS (443) plus
`server.extraEgress`. The default Vault and S3 endpoints use HTTPS port 443; if Vault listens on
8200 or S3 on another port, add a matching `extraEgress` rule (for example `- to: [{ipBlock: {cidr:
10.0.0.0/8}}]` with `ports: [{protocol: TCP, port: 8200}]`). Tighten the default `0.0.0.0/0`
CIDRs for your network before production use.

## Production validation and upgrades

The repository includes operator scripts for the 1.0 acceptance gates:

- `scripts/validate-production-deployment.sh` checks production profile env/values, database role
  properties and forced RLS, migration state/checksums, `/healthz` and `/readyz`, optional worker
  probe endpoints (`--worker-probe-url`), and Kubernetes replica/probe/PDB/rollout/endpoint state.
  It supports `env`, `k8s`, and `compose` configuration sources.
- `scripts/upgrade-runtide.sh` runs a Helm upgrade/rollback with the migration hook enabled, a
  continuous canary probe during the rollout, rollout/readiness/migration-job verification, and
  evidence capture.
- [`production-validation.md`](production-validation.md) documents exact commands, role setup,
  multi-replica validation, zero-downtime upgrade/rollback acceptance evidence, and what still
  requires the target environment.

## Not wired by this chart

- Postgres, S3/MinIO, Vault, and ingress controller deployments. Use your platform's managed
  services or charts and point the values at them.
- `MA_BASE_URL`/`MA_API_KEY` (admin CLI client settings) are not server runtime settings; the chart
  wires the server public base URL via `server.publicBaseUrl` -> `MA_SERVER_BASE_URL`. Run admin CLI
  commands separately with your chosen base URL/key; admin CLI credentials never fall back to
  `ANTHROPIC_*`, and non-loopback `MA_BASE_URL` values must use `https`.
- `ANTHROPIC_API_KEY`/`ANTHROPIC_BASE_URL` fallback aliases. The chart sets the preferred
  `MA_ANTHROPIC_API_KEY`/`MA_ANTHROPIC_BASE_URL` variables.
- Dedicated Helm values for multi-provider profiles. `MA_MODEL_PROVIDERS_JSON` (ADR 0057) is not
  templated by the chart; supply it and its `api_key_env` secrets through `server.extraEnv`
  references to the Secret. The legacy `model.provider`/`model.anthropicBaseUrl` values remain
  wired for single-provider deployments.
- Multi-region or cross-cluster replication (ADR 0018 defines a single-region first target).
- Automatic migrations on server startup. Run `ma-server migrate` as a pre-deploy Job or set
  `migrations.enabled=true` for the pre-install/pre-upgrade hook Job (see above).
- Backup/PITR scheduling and restore automation. The chart does not template backup CronJobs
  because the runtime image does not ship `pg_dump`/WAL tooling; use the templates under
  `deploy/backup/` (see `deploy/backup/README.md`) or platform backup/snapshot facilities and the
  procedures in [`backup-restore.md`](backup-restore.md). The validation evidence must include an
  exercised restore drill on the target topology.
