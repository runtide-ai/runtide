# Production deployment validation

This runbook guides operators through validating a Runtide deployment on their target Kubernetes or
Docker Compose infrastructure — covering role separation, Vault Transit KMS, S3 storage, sandbox
isolation, multi-replica rollouts, and zero-downtime upgrades/rollbacks. It complements
[`release-checklist.md`](release-checklist.md), [`helm.md`](helm.md), [`upgrade.md`](upgrade.md),
[`backup-restore.md`](backup-restore.md), [`deployment-topology.md`](deployment-topology.md), and
[`capacity-and-failure.md`](capacity-and-failure.md).

## CI coverage vs. operator target verification

Every pull request and release tag runs live PostgreSQL integration suites, real MinIO/S3 object
storage tests (`s3-integration`), real Docker API container sandbox verification via
`scripts/validate-sandbox.sh` (`container-sandbox-docker-api`), and official 7-language Anthropic
SDK and worker compatibility matrices.

Because each deployment uses its own Kubernetes cluster, PostgreSQL roles, Vault Transit engine,
S3 bucket policies, and network firewall rules, operators should run this runbook against their
target environment before serving production traffic.

Pre-flight syntax and manifest checks (runnable locally without cluster access):

```sh
bash -n scripts/validate-production-deployment.sh scripts/upgrade-runtide.sh
bash scripts/validate-production-deployment.sh --help >/dev/null
python3 -c 'import yaml; yaml.safe_load(open("charts/runtide/values.yaml"))'
docker compose -f docker-compose.yml config >/dev/null
# When Helm is installed:
helm lint charts/runtide --values values-production.yaml
helm template runtide charts/runtide --values values-production.yaml >/dev/null
# When a Kubernetes cluster is available (client-side validation of rendered manifests):
helm template runtide charts/runtide --values values-production.yaml | kubectl apply --dry-run=client -f -
```

Run the live validation and upgrade commands below against your target cluster and retain their
output reports alongside your deployment records.

## Target prerequisites

- Kubernetes 1.27+ with Helm 3, `kubectl`, `curl`, and `python3` on the operator host.
- A PostgreSQL 17 client (`psql`) or `PG_DOCKER_CONTAINER` pointing at a container that has
  `psql`, for database role/migration checks.
- A release image matching `Cargo.toml` version (prefer an immutable digest), an existing Secret
  (required when `migrations.enabled=true`) or `secrets.create` values for deployments without the
  migration hook, and external PostgreSQL, Vault Transit, S3-compatible storage, and a container
  sandbox runtime reachable from pods.
- For a production-like Compose target: the same external services plus a worker host that can
  mount the configured container runtime socket and run the container sandbox provider, or run
  the Kubernetes Pod sandbox provider with a sandbox namespace, shared work volume, and quota
  acknowledgement (ADR 0043). The
  repository `docker-compose.yml` `app`/`worker` profiles are development-only (ADR 0018); they are
  expected to fail production validation until replaced by an operator-maintained production-like
  deployment configuration.

## Required production profile settings

The binaries refuse unsafe production-profile combinations at startup and the chart also fails
rendering (`runtide.validateValues`) for equivalent invalid values.

| Component | Setting | Required production value |
| --- | --- | --- |
| Server | `MA_DEPLOYMENT_PROFILE` | `production` |
| Server | `MA_ISOLATION_PROFILE` | `workspace_shared` or the selected deployment profile (`owner_scoped` / `owner_scoped_strict`); startup compares it with the database marker and refuses a weaker profile without the explicit `--allow-isolation-profile-relaxation` flag |
| Server | `MA_AUTO_MIGRATE` | `false` (migrations run separately or via chart hook) |
| Server | `MA_KMS_PROVIDER` | `vault` |
| Server | `MA_VAULT_ADDR` | `https://...` Vault Transit address |
| Server | `MA_VAULT_TRANSIT_KEY`, `MA_VAULT_TOKEN` | non-empty |
| Server | `MA_BLOB_BACKEND` | `s3` |
| Server | `MA_S3_ENDPOINT` | `https://...` S3-compatible endpoint |
| Server | `MA_S3_BUCKET`, `MA_S3_REGION`, `MA_S3_ACCESS_KEY_ID`, `MA_S3_SECRET_ACCESS_KEY` | non-empty |
| Server | `MA_DATABASE_URL` | non-owner, non-`BYPASSRLS` application role |
| Server | `MA_DATABASE_BACKGROUND_URL` | distinct privileged (`BYPASSRLS`/superuser) background role |
| Server | `MA_DATABASE_MIGRATE_URL` | privileged schema-owner/`BYPASSRLS` migration role |
| Server | `MA_OIDC_ISSUER`/`AUDIENCE`/`JWKS_URI` | all empty (disabled) or all three set |
| Server | `MA_ANTHROPIC_BASE_URL` | `https://...` Anthropic-compatible gateway (default `https://api.anthropic.com`) |
| Server | `MA_METRICS_TOKEN` | recommended bearer token protecting `/metrics` |
| Worker | `MA_DEPLOYMENT_PROFILE` | `production` |
| Worker | `MA_SANDBOX_PROVIDER` | `container` or `kubernetes` |
| Worker | `MA_SANDBOX_CONTAINER_IMAGE` | pinned explicit tag or `@sha256:` digest (not `:latest`) |
| Worker | `MA_SANDBOX_CONTAINER_RUNTIME` | `docker`, `podman`, or absolute path; `docker` requires a mounted socket |
| Worker | `MA_SANDBOX_CONTAINER_EGRESS` | `none` or `proxied` (with `MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST`; plaintext HTTP rejected in production). `proxied` also requires a fixed `MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT` (`>= 1024`) and `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true` after enforcing the ADR 0042 host/network firewall prerequisite |
| Worker | `MA_SANDBOX_CONTAINER_CPUS`, `MEMORY_MB`, `PIDS_LIMIT` | positive limits |
| Worker (kubernetes provider) | `MA_SANDBOX_KUBERNETES_IMAGE`, `MA_SANDBOX_KUBERNETES_NAMESPACE`, `MA_SANDBOX_KUBERNETES_WORK_VOLUME` | image pinned, namespace set, shared `pvc:<claim>` or `hostPath:<path>` volume configured |
| Worker (kubernetes provider) | `MA_SANDBOX_KUBERNETES_API_URL` / `MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED` | `https://...` API URL; acknowledgement `true` after enforcing per-Pod PID/disk quota and NetworkPolicy controls (ADR 0043); `MA_SANDBOX_CONTAINER_EGRESS=none` only |
| Worker | `--base-url` / `worker.serverUrl` | `https://...` server URL |
| Worker | `--environment-id` / `worker.environmentId` | real `env_...` id (not `env_placeholder`) |
| Worker | `MA_WORKER_ENVIRONMENT_KEY` | non-empty environment service key |

## Pre-authentication rate limiting behind ingress or SNAT

The server's pre-auth limiter keys its token bucket by the TCP peer IP (`ConnectInfo`), not by
client-supplied headers such as `X-Forwarded-For`; PROXY protocol headers are not parsed or
accepted. Every `/v1/**` API route and the public user-profile enrollment routes consume a token,
while `/healthz`, `/readyz`, and `/metrics` are exempt so API bursts cannot cause probe 429s.
The default is `600` requests/minute per peer per server replica. Ingress header forwarding does
not change the bucket key because client-supplied headers are ignored. Only an L4 path that
preserves the client source address gives each client its own TCP peer. The Helm chart renders
`server.service.type` (default `ClusterIP`) and templates `server.service.externalTrafficPolicy`
for `LoadBalancer`/`NodePort` Services. Those types default to `externalTrafficPolicy: Cluster` and
SNATs unless the values set it to `Local`; the field is applied only to `NodePort`/`LoadBalancer`
Services. Alternatively use an L4 path that preserves the client source address (the client TCP
connection terminates at the pod). Setting `externalTrafficPolicy: Local` on an L7 ingress
controller's own Service does not change the peer IP `ma-server` sees. Direct L4 traffic
must also be admitted by `networkPolicy.server.ingressFrom` (the default admits same-namespace
worker pods and the `ingress-nginx` namespace), for example by adding a selector or `ipBlock`;
when `networkPolicy.enabled` is true (the default), the server NetworkPolicy drops direct L4
traffic otherwise. On cloud load balancers using pod-target modes, the node/pod firewall or
security group must allow the preserved client source address. Otherwise, clients behind
Kubernetes Ingress/ClusterIP, a load balancer, or SNAT appear as one peer IP and share that
bucket, so the default can throttle aggregate traffic.
Sizing `MA_AUTH_RATE_LIMIT_PER_MINUTE` / `server.auth.rateLimitPerMinute` for the aggregate client
request rate behind those hops is the primary control. Tracked client buckets are bounded by the
compile-time constant `MAX_TRACKED_CLIENTS=4096` (not configurable via env or Helm values); at
capacity the server drops idle buckets that have refilled to capacity, then evicts one
least-depleted bucket instead of clearing active throttling state. Record the chosen sizing in the
validation evidence.

## Database roles and grants

Run as a database administrator before applying migrations. Adjust names if you do not use the
documented `runtide_app` role; if the application role is named `runtide_app`, migration `0014`
grants it `EXECUTE` on the pre-context auth helpers automatically. For any other application role,
grant those functions explicitly after migration.

```sql
-- Example roles (use strong passwords from your secret store).
CREATE ROLE runtide_owner LOGIN PASSWORD '<owner-password>';
CREATE ROLE runtide_app LOGIN PASSWORD '<app-password>';
CREATE ROLE runtide_bg LOGIN PASSWORD '<bg-password>' BYPASSRLS;

ALTER DATABASE runtide OWNER TO runtide_owner;
REVOKE ALL ON DATABASE runtide FROM PUBLIC;
GRANT CONNECT ON DATABASE runtide TO runtide_app, runtide_bg;

ALTER SCHEMA public OWNER TO runtide_owner;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO runtide_app, runtide_bg;

-- Set default privileges before migrations run as runtide_owner.
ALTER DEFAULT PRIVILEGES FOR ROLE runtide_owner IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO runtide_app, runtide_bg;
ALTER DEFAULT PRIVILEGES FOR ROLE runtide_owner IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO runtide_app, runtide_bg;
```

After migrations run as `runtide_owner` (or `runtide_bg`/another privileged role), reconcile grants
for objects created before default privileges were set:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO runtide_app, runtide_bg;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO runtide_app, runtide_bg;

-- Migration 0054 revokes global identity table access; do not re-grant it here.
REVOKE ALL ON TABLE users, user_identities FROM runtide_app, runtide_bg;

-- Required when the application role is not named runtide_app:
GRANT EXECUTE ON FUNCTION runtide_authenticate_api_key(bytea) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_authenticate_environment_key(bytea) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_authenticate_session_token(bytea) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_identity_resolve(text,text,text) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_workspace_member_list() TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_workspace_membership_list(text) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_invitation_lookup(bytea) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_user_profile_enrollment_lookup(bytea) TO runtide_app;
GRANT EXECUTE ON FUNCTION runtide_user_profile_enrollment_complete(bytea,text) TO runtide_app;
```

The validation script checks the five pre-context auth/identity helpers
(`runtide_authenticate_api_key`, `runtide_authenticate_environment_key`,
`runtide_authenticate_session_token`, `runtide_identity_resolve`, and
`runtide_workspace_member_list`); the `0055` membership-list and invitation-lookup helpers and the
`0057` public enrollment lookup/completion helpers are also required for user-level, invitation,
and enrollment flows and must be granted when the application role is not named `runtide_app`.
Migration `0057`'s security-definer functions require the same privileged schema-owner/BYPASSRLS
migration role as `0054`-`0056`.

The application role must not be a superuser, must not have `BYPASSRLS`, and must not own public
tables. The background role must be distinct and have `BYPASSRLS` (or superuser). `FORCE ROW LEVEL
SECURITY` applies even to table owners, so a plain owner is not sufficient for background workers.
Keep `MA_DATABASE_MIGRATE_URL` privileged and distinct from the application URL; the server never
auto-migrates in production and the migration hook Job uses that URL.

Both application pools apply bounded connection timeouts: `MA_DATABASE_STATEMENT_TIMEOUT_MS`
(default `120000`) bounds one running statement, `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS`
(default `300000`) terminates transactions left idle between statements, and
`MA_DATABASE_MAX_LIFETIME_MS` (default `1800000`) recycles pooled sessions. Pool acquisition is
bounded separately by `MA_DATABASE_ACQUIRE_TIMEOUT_MS` (default `5000`). Keep the statement
timeout below the idle-in-transaction timeout and the idle-in-transaction timeout below the
connection lifetime; confirm the effective values on new connections with
`SHOW statement_timeout` and `SHOW idle_in_transaction_session_timeout` during target validation.
When routing through PgBouncer `transaction_pooler`, allow the startup `options` parameter so the
session timeouts reach PostgreSQL. The idle-in-transaction timeout must exceed the slowest
end-to-end idempotent write request because that request holds a transaction and
`pg_advisory_xact_lock` for its full handler lifetime; keep statement timeout above the
five-second idempotency lock wait, and account for the statement timeout when migrating long
backfills.

`ma-server migrate` applies pending migrations first and then, only when OIDC is configured,
compares distinct stored `user_identities.issuer` values with `MA_OIDC_ISSUER` after ASCII-space
trimming and trailing-`/` removal. A mismatch fails with `OIDC issuer preflight failed`. Because
migrations (including 0054) commit before preflight runs, 0054 may already be recorded when
preflight fails; keep the server stopped, align the configured issuer or stored identity rows,
and re-run `ma-server migrate` before rolling Deployments. Migrations `0054`, `0055`, and `0056`
require a privileged schema-owner/BYPASSRLS migration role and fail loudly under a non-bypass
role. Migration `0056` reconciles mapped `kind='user'` principals created by the legacy OIDC JIT
helper after 0054 into global users, identities, and memberships, then drops
`runtide_oidc_principal(text,text,text,text,text)` and revokes its execute privileges. Complete the
migration Job before replacing server binaries; old server binaries that call the dropped JIT
helper are unsupported, and old OIDC JIT provisioning mixed with the new membership schema is
unsupported. Deploy together with a matching client that supports the Workspace selector
contract, not independently ahead of that client. Validation also fails if
`runtide_oidc_principal` still exists. OIDC
bearer first login creates only a global user, workspace-selected routes require active membership
via the non-authorizing `x-runtide-workspace-id` selector or verified claim default, and
`anthropic-workspace-id` is an assertion only. Archived Workspaces deny human OIDC and Workspace
API key data/admin routes with `403 workspace_archived` while active human members retain read-only
context/workspace-list access; the owner-only archive endpoint and archived worker/scheduler behavior
are implemented with no unarchive or delete endpoint.

## Validate the target deployment

`scripts/validate-production-deployment.sh` prints and optionally writes a concise pass/fail
evidence report. It never prints secret values, database URLs, or authentication headers. Exit
status is 0 only when every executed check passes; skipped checks are reported explicitly. When
OIDC is configured and
`user_identities` exists, the script also verifies that the configured issuer matches the
migrated issuer set after ASCII-space and trailing-`/` normalization.

### Kubernetes / Helm target

```sh
bash scripts/validate-production-deployment.sh \
  --mode k8s \
  --k8s-namespace runtide \
  --k8s-release runtide \
  --server-url https://runtide.example.internal \
  --output evidence/validation-k8s-$(date -u +%Y%m%dT%H%M%SZ).txt
```

`--server-url` (and the `scripts/upgrade-runtide.sh` canary probe) calls `GET /healthz` and
`GET /readyz`. When the URL is the public ingress host, that ingress must route both `/healthz` and
`/readyz`; the chart's default public Ingress paths now include `/v1`, `/user-profiles`, `/healthz`,
and `/readyz` (not catch-all `/`) so these checks keep working without exposing `/metrics` or
`/internal/launcher/**`. If the custom Ingress does not route health endpoints or you do not want
them public, run the script/workflow against a `kubectl -n runtide port-forward svc/runtide 8080:8080`
loopback HTTP URL (`http://127.0.0.1:8080` is accepted for local port-forward tunnels) and record
that port-forward in the evidence. If worker auto-launch is enabled, also verify the production
private HTTPS route backing `launcher.apiUrl` (only `/internal/launcher/**` to the server Service;
not the public Ingress) with a bearer `/internal/launcher/snapshot?limit=1` request as described in
[`helm.md`](helm.md); a public `/healthz` 200 does not prove that route.

The script reads the chart-labeled Deployments, referenced ConfigMaps/Secrets, PDBs, Service
endpoints, and effective container env/args. It checks:

- production profile env for server and worker, Vault/S3/sandbox settings, secret presence, and
  distinct database role URLs;
- live database connections and role attributes (`rolsuper`, `rolbypassrls`, table ownership),
  forced RLS on all `workspace_id` tables, app-role `EXECUTE` on the five pre-context auth/identity
  helpers (`runtide_authenticate_api_key(bytea)`, `runtide_authenticate_environment_key(bytea)`,
  `runtide_authenticate_session_token(bytea)`, `runtide_identity_resolve(text,text,text)`, and
  `runtide_workspace_member_list()`), absence of the retired
  `runtide_oidc_principal(text,text,text,text,text)` JIT helper, app-role read access to
  `_sqlx_migrations`, and background/migration role privilege separation;
- applied migration count, success flags, order, and SHA-384 checksums against `migrations/*.sql`
  (use `--migrations-dir DIR` to validate a target against another checkout/release directory);
- `GET /healthz` (`200` + `{"status":"ok"}`), `GET /readyz` (`200` + `{"status":"ready"}`),
  authenticated `GET /metrics` when `MA_METRICS_TOKEN` is set, and a fail-closed exposure probe
  for `/metrics`: an anonymous `200` always fails, an authenticated token requires anonymous
  `401`/`403`, and a missing token passes only when anonymous access returns `401`/`403`/`404`
  (protected or not routed) instead of being recorded as a skip;
- a `GET /internal/launcher/snapshot?limit=1` exposure probe at the server URL: `403`/`404` is
  expected, while `200` or `401` fails because the internal launcher route must not be routed
  through the public edge;
- server/worker replicas (`>= 2`) and ready replicas, `RollingUpdate` with `maxUnavailable: 0`,
  server startup/liveness/readiness probes, server/worker termination grace periods, non-root
  read-only filesystems, disabled ServiceAccount token automount, server and worker PDBs, pinned
  images, and at least two ready server Service endpoints.
- worker container runtime socket wiring for the `docker` runtime (from rendered pod volumes);
- optional worker probe listener checks when `--worker-probe-url` is supplied: `GET /healthz`
  (`200` + body `ok`), `GET /readyz` (`200` + body `ready`), and `GET /metrics` (`200` + Prometheus
  text with `runtide_worker_up 1`).

Use `--skip-database` or `--skip-http` only for static validation and record the skip in the
evidence report. `--skip-http` skips both server and worker HTTP checks.

### Worker probe check (optional)

When `MA_WORKER_PROBE_ADDR` is enabled (the Helm chart enables worker probes by default), pass
`--worker-probe-url URL` to validate the worker probe listener. The script checks `GET /healthz`
(`200` with body `ok`), `GET /readyz` (`200` with body `ready`, failing on `503` during shutdown
drain), and `GET /metrics` (`200` with `runtide_worker_up 1`). The URL must use `https`, except
loopback `http` (`localhost`, `127.x.x.x`, or `[::1]`) is accepted for local port-forward tunnels;
non-loopback plaintext `http` fails. The listener is unauthenticated, so use a port-forward or a
network where ingress to that port is restricted. When the option is omitted the report records a
SKIP; when `--skip-http` is set the worker probe check is also skipped.

```sh
kubectl -n runtide port-forward deploy/runtide-worker 9090:9090
# In another shell:
bash scripts/validate-production-deployment.sh \
  --mode k8s --k8s-namespace runtide --k8s-release runtide \
  --server-url https://runtide.example.internal \
  --worker-probe-url http://127.0.0.1:9090 \
  --output evidence/validation-k8s-$(date -u +%Y%m%dT%H%M%SZ).txt
```

When the worker probe is not checked, observe worker readiness through pod status, logs, claim
activity, and restart counts.

### Compose target (development or operator-maintained production-like)

The repository compose file is development-only and intentionally fails production checks:

```sh
# Shows the expected development-profile failures.
bash scripts/validate-production-deployment.sh \
  --mode compose --compose-file docker-compose.yml --static
```

For a production-like Compose deployment maintained by the operator (with external Postgres
roles, Vault Transit, HTTPS S3, and container sandbox runtime socket), validate its rendered
configuration or a deployment env file:

```sh
# Validate rendered compose services (profiles are discovered and enabled).
bash scripts/validate-production-deployment.sh \
  --mode compose --compose-file docker-compose.production.yml \
  --server-url https://runtide.example.internal \
  --output evidence/validation-compose.txt

# Or validate an environment file plus live endpoint/DB checks.
bash scripts/validate-production-deployment.sh \
  --mode env --env-file production.env \
  --server-url https://runtide.example.internal \
  --worker-base-url https://runtide.example.internal \
  --worker-environment-id env_... \
  --output evidence/validation-env.txt
```

If local `psql` is unavailable, set `PG_DOCKER_CONTAINER=<container>` so the script can run
database queries via `docker exec`, matching the backup scripts.

### Multi-replica validation

After the script passes, verify replicas and disruption behavior on the target:

```sh
kubectl -n runtide get deploy,pods,pdb -l app.kubernetes.io/instance=runtide -o wide
kubectl -n runtide get endpoints -l app.kubernetes.io/instance=runtide
kubectl -n runtide get deploy runtide-server -o jsonpath='{.spec.strategy}{"\n"}'
kubectl -n runtide get pdb runtide-server runtide-worker -o yaml
```

Expected evidence:

- At least two server pods are Ready and the server Service has at least two ready endpoints;
  at least two worker pods are running with stable restart counts.
- Server rollout strategy is `RollingUpdate` with `maxUnavailable: 0`; server PDB `minAvailable`
  equals `1` (or the operator's documented value) and reports `disruptionsAllowed >= 1` while
  healthy. Worker PDB exists and protects voluntary evictions.
- Restarting one server pod (or a rollout restart with the canary probe) produces no `/healthz` or
  `/readyz` failures when `maxUnavailable: 0` and readiness probes are working. Sample both
  endpoints from the ingress/load balancer throughout the rollout.
- Stopping one worker pod while work is in flight does not lose work: the pod drains within
  `terminationGracePeriodSeconds` (120s), and expired leases are reclaimed by remaining workers
  according to heartbeat/lease settings. When the worker probe is enabled, `/readyz` returns `503`
  during drain while `/healthz` stays `200`. Check server audit/events or worker logs for the
  replacement worker claiming subsequent work and verify no duplicate completion.
- A voluntary disruption respects the PDB (`kubectl drain <node> --dry-run=server` or a staged
  node drain shows at least one server/worker replica remains available).

## Zero-downtime upgrade validation

Take a backup first (see [`backup-restore.md`](backup-restore.md)), record the current Helm revision
and image digests, and run the wrapper against a pinned image digest or tag:

```sh
MA_DATABASE_URL='postgres://<backup-role>:...@<host>:5432/runtide' \
bash scripts/upgrade-runtide.sh upgrade \
  --namespace runtide \
  --release runtide \
  --values values-production.yaml \
  --image-digest sha256:<target-digest> \
  --server-url https://runtide.example.internal \
  --backup-dir backups \
  --settle-seconds 15 \
  --evidence-dir evidence/upgrade-$(date -u +%Y%m%dT%H%M%SZ)
```

The script enables `migrations.enabled=true` so the chart's pre-install/pre-upgrade hook Job runs
`ma-server migrate` with `MA_DATABASE_MIGRATE_URL` before Deployments roll, continuously probes
`/healthz` and `/readyz` during the upgrade (default interval 1s, allowed failures `0`), waits for
server and worker rollouts, verifies the migration Job succeeded and captures its logs, checks
`readyReplicas >= 2` and at least two ready Service endpoints, and writes evidence. `--server-url`
must reach `/healthz` and `/readyz`: use the ingress host with those paths routed (the chart default
does) or a local `kubectl port-forward` loopback URL when public health endpoints are not exposed.

Acceptance evidence for the upgrade run:

- `summary.txt` records `result=PASS`, `before_revision`, `after_revision`, pre/post server and
  worker image digests, pre/post migration count/max version (when `psql` is available), migration
  Job name/succeeded, rollouts passed, and `probe_health_fail=0`, `probe_ready_fail=0`.
- `probe.txt` covers the full rollout and settle window; `probe_ok` is greater than zero.
- `commands.log`, `helm.log`, `rollout-server.log`, `rollout-worker.log`, and `migrations.log`
  exist; migration logs show success with no checksum/schema errors.
- After the upgrade, `scripts/validate-production-deployment.sh --mode k8s ...` passes again and
  the report is stored with the upgrade evidence.
- A known workspace API request/session event stream works and worker claim activity continues
  after the rollout.

### Rollback validation

Exercise rollback on the target (for a compatible append-only migration release) and record it:

```sh
bash scripts/upgrade-runtide.sh rollback \
  --namespace runtide \
  --release runtide \
  --server-url https://runtide.example.internal \
  --revision <previous-revision> \
  --evidence-dir evidence/rollback-$(date -u +%Y%m%dT%H%M%SZ)
```

Acceptance evidence: `summary.txt` reports `rollback_result=passed`, rollout checks pass, image
digests return to the previous release, `/healthz` and `/readyz` stay 200, and the canary probe
records zero failures. For an incompatible migration, stop server/worker and perform the full
database/blob restore procedure instead; do not reverse SQL or edit `_sqlx_migrations`.

## Backup, restore, and evidence record

The chart does not template backup CronJobs or PITR because the runtime image has no
`pg_dump`/WAL tooling. Repository templates for a backup image, backup-set CronJob, PITR basebackup
CronJob, and restore-drill CronJob are under `deploy/backup/` (see `deploy/backup/README.md`);
provision the referenced PostgreSQL roles, WAL archiving, blob snapshots/versioning, offsite copies,
monitoring, and separate KMS key-material backup on the target platform. Run
`scripts/restore-drill.sh` (or the deployed drill CronJob) against a production backup on a
separate target database and record the measured RPO/RTO and tombstone reconciliation in the
evidence set (see [`backup-restore.md`](backup-restore.md)).

Suggested evidence record attached to the release gate (do not commit secret values or private
network details):

| Field | Value |
| --- | --- |
| Release version / commit | |
| Image digest(s) | |
| Chart version / values revision | |
| Target cluster/context, namespace, release | |
| Operator / UTC timestamp | |
| Validation report path | |
| Multi-replica evidence (endpoints, PDB, pod drain/restart) | |
| Upgrade evidence directory (`summary.txt`, probe/rollout/migration logs) | |
| Rollback evidence directory / previous revision | |
| Backup/restore drill path and measured RPO/RTO | |
| Target-only sandbox/egress/resource-limit validation notes | |
| Result (PASS/FAIL) and waivers | |

## What requires your target environment

Local tests cannot verify environment-specific infrastructure; operators should exercise each of
the following on their target topology before serving production traffic:

- real Vault Transit key access and S3 bucket/credential behavior, plus TLS/network policy
  reachability from server pods;
- database role creation, forced RLS, auth-helper grants, migration checksums, and role separation
  against the target PostgreSQL cluster;
- container or Kubernetes Pod sandbox execution, resource limits, read-only mounts, and egress
  denial on the target nodes (`scripts/validate-sandbox.sh` and
  [`production-sandbox-validation.md`](production-sandbox-validation.md) provide the sandbox
  verification harness);
- multi-replica rollout/eviction behavior, zero-downtime upgrade and rollback under real load, and
  the backup/PITR restore drill;
- capacity and failure measurement on target hardware, PostgreSQL, model-provider limits, and
  worker sandbox topology as listed in [`capacity-and-failure.md`](capacity-and-failure.md);
- target-specific gateway/ingress configuration and any organization-required security review.
