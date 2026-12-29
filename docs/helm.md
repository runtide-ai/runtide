# Helm chart

`charts/runtide` deploys the Runtide control plane (`ma-server`), reference environment worker
(`ma-worker`), and the optional environment worker auto-launch reconciler (`ma-worker-launcher`) to
Kubernetes. The chart is the production-like deployment artifact described in ADR 0018; it wires
the environment variables read by the current binaries and does not bundle Postgres, S3/blob
storage, Vault Transit KMS, or an ingress controller. The recommended production topology,
supported/unsupported combinations, and first-run path are in
[`deployment-topology.md`](deployment-topology.md). The complete chart values reference is in
[`reference/helm-values.md`](reference/helm-values.md).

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
  work volume that does not match `worker.workRootVolume`), an invalid
  `server.service.externalTrafficPolicy`, invalid/non-numeric worker-launch and launcher
  caps/lease/timeout/probe/boolean values, a launcher enabled without the server plane, profiles,
  credential Secret, explicit production `launcher.apiUrl`, or production profile requirements, or
  an Ingress path that would expose `/internal/launcher/**` or `/metrics` (including normalized
  dot-segment paths).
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
- Environment worker auto-launch is opt-in and disabled by default (`server.workerLaunch.enabled=false`,
  `launcher.enabled=false`). When enabled, the server ConfigMap carries `MA_WORKER_LAUNCH_*`
  settings, the server mounts the launcher credential Secret as a read-only `0400` file (an init
  container copies it into an `emptyDir` so kubelet `fsGroup` group-read bits cannot violate the
  `0600`-or-stricter file check), and `deployment-launcher.yaml` renders the
  `ma-worker-launcher` Deployment with `runtide-launcher.toml` from `configmap-launcher.yaml`,
  its own probes on `MA_LAUNCHER_PROBE_ADDR`, work-root volume, and a restricted NetworkPolicy. The
  chart requires `server.workerLaunch.enabled=true` when `launcher.enabled=true`; every launcher
  replica is homogeneous and must carry the server's default profile.
- The chart wires the implemented production configuration: Vault KMS, S3 blobs, container or
  Kubernetes Pod sandbox, forced RLS with a separate background database role, retention, structured
  logs, metrics, quotas, optional worker auto-launch, and OIDC. Before serving production traffic, operators should run the
  target-cluster verification scripts in [`release-checklist.md`](release-checklist.md) (deployment
  validation, upgrade/rollback rehearsal, restore drill, and sandbox validation) against their own
  cluster topology.
- The default image includes `ma-server`, `ma-worker`, `ma-worker-launcher`, and `git` (for
  repository hydration) but no container runtime CLI. With the default `docker` runtime the
  container sandbox provider talks to the Docker API over a mounted socket (via `bollard`) and
  does not need a runtime CLI. The `podman` and absolute-path runtimes still invoke the configured
  CLI, so those deployments must provide it in the worker image. The chart can mount the socket
  with `worker.runtimeSocket.enabled=true`. Launcher `external-spec` profiles likewise invoke an
  operator-configured absolute runtime command; the default image has no `docker`/`kubectl` CLI, so
  use a custom image, an existing on-image path, or a mounted/extra volume binary.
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
- For the optional launcher: one plaintext launcher credential (`ma_lau_...`) in the Secret key
  referenced by `server.workerLaunch.credentialSecret`/`launcher.credentialSecret` (default
  `MA_WORKER_LAUNCH_CREDENTIAL`), a launcher API URL reachable over `https` (defaults to
  `server.publicBaseUrl`), and at least one `launcher.profiles` entry containing
  `server.workerLaunch.defaultProfile`.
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

For environment worker auto-launch, add the launcher credential under the Secret key consumed as a
file (default `MA_WORKER_LAUNCH_CREDENTIAL`). The chart mounts that key read-only and copies it to a
`0400` file; the server accepts plaintext `ma_lau_...` values or SHA-256 digests per line, while the
chart's launcher accepts exactly one plaintext `ma_lau_...` line (43 url-safe characters after the
prefix). The credential is never rendered into a ConfigMap; rotate it by updating the Secret and
rolling the server and launcher Deployments. The default Ingress values route only `/v1` and
`/user-profiles`; never route `/internal/launcher/**` through an ingress or edge (see the network
policy note below).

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

Every chart value, its default, and the environment variable or resource it controls are
documented in [`reference/helm-values.md`](reference/helm-values.md). That page covers common,
server, worker, migration hook, autoscaling/monitoring, worker auto-launch, launcher, secrets,
ingress, and NetworkPolicy values.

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
- Launcher provider runtimes and multi-replica launcher storage topology. The chart mounts
  `launcher.extraVolumes`/`extraVolumeMounts` and a single `workRootVolume`, but does not install
  container runtimes, host sockets, privileged tools, or per-replica PVCs/StatefulSets for
  `local-process`/`external-spec` profiles. Launcher HPA, PDB, and PodMonitor resources are not
  templated; multi-replica launchers must keep identical profiles and discoverable provider
  resources (for example `external-spec` `list_args`), and must not share a single-writer PVC.
- Private HTTPS route/gateway for `launcher.apiUrl` (`/internal/launcher/**` to the server Service).
  The chart does not create or template this route; it must be provided by a VPN/private listener
  or private ingress controller and must not be the public Ingress. See the production launcher
  route section above for an nginx/second-Ingress example and verification commands.
- Launcher-specific checks in `scripts/validate-production-deployment.sh`. The script validates
  the server and worker Deployments/probes; launcher probes, profiles, and rollout readiness are
  operator-run (for example `kubectl rollout status deployment/<fullname>-launcher` and the
  launcher `/healthz`/`/metrics` port) until those checks are added. The chart also does not
  generate `ma_lau_...` credentials; supply the Secret key(s), rotate with separate server/launcher
  keys for zero-downtime (or stop/rotate with the shared key), and roll both Deployments after
  rotation.
- Multi-region or cross-cluster replication (ADR 0018 defines a single-region first target).
- Automatic migrations on server startup. Run `ma-server migrate` as a pre-deploy Job or set
  `migrations.enabled=true` for the pre-install/pre-upgrade hook Job (see above).
- Backup/PITR scheduling and restore automation. The chart does not template backup CronJobs
  because the runtime image does not ship `pg_dump`/WAL tooling; use the templates under
  `deploy/backup/` (see `deploy/backup/README.md`) or platform backup/snapshot facilities and the
  procedures in [`backup-restore.md`](backup-restore.md). The validation evidence must include an
  exercised restore drill on the target topology.
