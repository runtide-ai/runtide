# Release checklist

## Release status & operator pre-production checklist

`0.x` releases follow SemVer pre-1.0 rules while the upstream Anthropic
`managed-agents-2026-04-01` beta surface continues to evolve. The `production` deployment profile
guards in this build are implemented and satisfiable:
`ma-server` requires `MA_KMS_PROVIDER=vault` with Vault Transit settings, `MA_BLOB_BACKEND=s3`, a
separate privileged `MA_DATABASE_BACKGROUND_URL`, `MA_AUTO_MIGRATE=false`, and `https` for the
server public base URL (`MA_SERVER_BASE_URL`), OIDC issuer/JWKS, Vault, S3, and OTLP endpoints;
`ma-worker` requires `MA_SANDBOX_PROVIDER=container` with a sandbox image, an `https` server URL,
and a reachable runtime socket/CLI, or `MA_SANDBOX_PROVIDER=kubernetes` with a namespace, image,
shared work volume, https API URL, and quota/NetworkPolicy acknowledgement (ADR 0043); the local
KMS, local blob directory, and local subprocess sandbox remain development-only.

The implemented API surface covers 113 pinned operations across 14 resource groups (including
`dreams`, `tunnels`, `user_profiles`, and `complete`); only `v1/messages` (8 operations) remains
out of scope. Production hardening includes forced PostgreSQL
RLS with request workspace context and a separate background role; workspace-scoped OIDC/JWT
authentication with global users, workspace memberships, invitations, and current context; RBAC
principals/service accounts, audit-log queries, and owner-credential/owner-role safeguards;
retention/tombstone sweeps; transactional outbox processing; structured JSON/text logs
with redaction; Prometheus metrics and OTLP request spans; per-workspace limits/quotas and token
usage/cost accounting; backup-set, verification, restore, restore-drill (JSON report/RPO/RTO), WAL
archive/basebackup/PITR staging scripts and `deploy/backup/` templates; a multi-stage `Dockerfile`;
a local compose app profile; a hardened Helm chart (`charts/runtide`) with `maxUnavailable: 0`
rolling updates, PDBs, pre-upgrade migration hook Job, render-time production validation, public
base URL and auth rate-limit wiring; production deployment validation and zero-downtime
upgrade/rollback scripts; the production sandbox validation harness; Tier 2 official C#/Ruby/PHP
SDK smokes wired into `release-gate`; the scheduled/manual upstream drift workflow; internal
security-hardening fixes; SBOM/checksum/signing scripts; tag automation; and coverage ratchet
baselines.

### Operator pre-production verification

Because every deployment uses a different PostgreSQL, Vault, S3, container runtime, and Kubernetes
network topology, operators deploying into production should run and retain the bundled target
verification scripts against their own cluster before cutting over traffic:

- **Cluster & role verification**: run `scripts/validate-production-deployment.sh` against the
  target Compose/Kubernetes deployment with the non-owner, non-BYPASSRLS application database role,
  separate privileged background and migration roles, Vault Transit KMS, S3 blobs, and isolated
  sandbox runtime, including `--worker-probe-url` when the worker probe listener is enabled
  ([`production-validation.md`](production-validation.md),
  [`deployment-topology.md`](deployment-topology.md));
- **Default-stack session smoke**: run `scripts/smoke-default-stack.sh` against the target with an
  existing Environment and attached worker (`SMOKE_REQUIRE_TOOL=true`), a workspace API key, and a
  configured model provider; retain the pass summary and verify the resulting session events
  (artifact upload/download is covered in the deployment golden path) ([`deployment-topology.md`](deployment-topology.md),
  [`testing.md`](testing.md));
- **Upgrade & rollback rehearsal**: exercise multi-replica rollout, migration hook, and rollback
  using `scripts/upgrade-runtide.sh` with canary probing;
- **Backup & PITR restore drill**: verify scheduled backup sets, WAL archiving, blob/KMS backup,
  and run `scripts/restore-drill.sh` / `scripts/pitr-restore-drill.sh` to confirm RPO/RTO on the
  target topology ([`backup-restore.md`](backup-restore.md),
  [`deploy/backup/README.md`](../deploy/backup/README.md));
- **Sandbox isolation verification**: run `scripts/validate-sandbox.sh` on the target node pool /
  runtime to verify resource limits, read-only mounts, egress denial, path confinement, and
  process cleanup ([`production-sandbox-validation.md`](production-sandbox-validation.md));
- **Capacity and failure acceptance**: record target measurements for the gaps in
  [`capacity-and-failure.md`](capacity-and-failure.md) (real PostgreSQL/model-provider/worker
  sandbox load, failover, and restore behavior) alongside the validation evidence;
- **Regulated-environment compliance**: the repository includes an internal security review
  ([`security-review.md`](security-review.md)) and threat model
  ([`threat-model-sandbox-egress.md`](threat-model-sandbox-egress.md)); organizations with
  regulatory or internal audit policies (for example PCI, HIPAA, or SOC 2) should conduct their own
  independent security assessment on the deployed topology.

Tier 2 SDK smokes (`sdk-compat-tier2`) are wired into CI and `release-gate`; the scheduled/manual
upstream drift workflow monitors live upstream SDK and OpenAPI versions relative to `spec/pins.md`
(ADR 0032).

The Helm chart defaults wire the production profile values cleanly; operators should still verify
their target cluster's CNI NetworkPolicy enforcement, node runtime socket posture, and secrets
backend using the checklist above ([`helm.md`](helm.md)).

## Identity / workspace membership rollout gate

Complete and retain the following evidence before rolling identity/workspace membership into a
production environment. These checks are required for the release, not optional pre-flight items.

- **Migration order and legacy JIT retirement.** Apply migrations `0054`, `0055`, and `0056` in
  order with the privileged schema-owner/BYPASSRLS `MA_DATABASE_MIGRATE_URL` role, and verify
  `_sqlx_migrations` contains the full repository set with matching checksums. After `0056`,
  confirm `runtide_oidc_principal(text,text,text,text,text)` does not exist and the application
  role cannot call it or any earlier OIDC JIT provisioning path. The script's database checks
  (including legacy-JIT-absent and migration-0056 checks) must pass; it fails and records the error
  when the legacy helper or an unexpected schema is present. The migration-0056 check is covered by
  the full migration count, order, success, and SHA-384 checksum comparison. `--skip-database`
  skips the database checks required by this gate (`--static` is an alias for `--skip-database
  --skip-http`), so it is not acceptable as rollout evidence.
- **No mixed-version OIDC JIT deployment.** Old server binaries that call the legacy OIDC JIT
  helper are unsupported against the new membership schema, and old OIDC JIT provisioning mixed
  with new membership enforcement is unsupported. Stop old servers, complete the migration Job
  before rolling the new server image, and release the matching client that supports the
  Workspace selector contract in the same batch as the server cutover; do not deploy the server
  change independently ahead of that client. If an old server ran between `0054` and `0056` and
  left conflicting rows, use the migration error ids and `docs/upgrade.md` repair procedure before
  re-running `ma-server migrate`.
- **Privilege and RLS verification.** Verify global `users` and `user_identities` have no direct
  DML grant for the application or background roles; access is only through the narrow
  security-definer helpers (`runtide_authenticate_api_key(bytea)`,
  `runtide_authenticate_environment_key(bytea)`,
  `runtide_authenticate_session_token(bytea)`, `runtide_identity_resolve(text,text,text)`,
  `runtide_workspace_member_list()`, `runtide_workspace_membership_list(text)`, and
  `runtide_invitation_lookup(bytea)`). Confirm the legacy `runtide_oidc_principal` function is
  absent with no EXECUTE grant. Confirm `workspace_memberships` and `workspace_invitations` have
  enabled and forced RLS with application-role DML grants, the application role is non-owner and
  non-BYPASSRLS, and the migration/background roles remain distinct and privileged.
- **Real PostgreSQL test evidence.** Run the identity/workspace database suites against real
  PostgreSQL (not mocks or skipped suites): migration/fresh-schema and `0054`-`0056` backfill and
  reconciliation, global-table privilege/RLS/security-definer checks, owner-only archive endpoint
  audit/idempotence, archived access-gate and invitation precedence matrix, concurrent archive vs
  session/turn/work/member/role/invitation writes, worker poll `200 null` and in-flight claim
  settlement, archived scheduler skipping, invitation accept/removal/role behavior, invitation and
  member flows, and owner-role/credential guards. Use the commands and matrix in
  [`testing.md`](testing.md); suites must fail rather than skip when `MA_DATABASE_URL` is missing.
- **Backup, restore, and rollback evidence.** Take a backup covering PostgreSQL, blobs, and the
  key material needed to unwrap workspace DEKs before applying the cutover, and retain restore or
  restore-drill evidence for the same release commit (`docs/backup-restore.md`). Record whether the
  migration is compatible with application rollback; `0056` drops the legacy function, so rollback
  to an old server that calls it is unsupported and requires full database/blob restore with the
  previous image.
- **Real OIDC end-to-end acceptance.** Against the deployed server with a real OIDC issuer and the
  matching Workspace-selector client, verify: first login creates a global user only and creates
  no workspace, principal, membership, or viewer; Workspace list/create and switching using the
  non-authorizing `x-runtide-workspace-id` selector and claim/assertion checks work; invitation
  creation, lookup, and acceptance work; a member can be removed; non-members, removed members,
  and unknown Workspace selections are denied with `workspace_not_accessible`; missing selection
  returns `workspace_selection_required`; and human owner role/removal changes are rejected with
  `owner_role_immutable`. Retain the report without secrets or private identifiers.
- **Workspace archive acceptance.** Verify the owner-only `POST /v1/runtide/admin/workspaces/archive`
  route succeeds for an owner (human or owner-role Workspace API key), rejects admin/developer/viewer
  with `403`, writes exactly one `workspace.archive` audit record, and returns `403 workspace_archived`
  on repeat without altering `archived_at`. Verify archived human/API-key data and admin routes,
  invitation lookup/accept precedence (`workspace_archived` after expired/revoked/used), read-only
  Workspace list/context exceptions, environment-key poll HTTP `200` JSON `null` without long-poll,
  in-flight ack/heartbeat/stop/session-token settlement, denied new sessions/turns/work/scheduler
  runs, and continued settlement/reaper/outbox/audit/retention behavior. Confirm no unarchive or
  delete endpoint exists and document operator export/backup-PITR recovery; operator owner recovery
  uses `ma-server bootstrap --workspace-name '<exact existing Workspace name>' --admin` after
  verifying the exact name, and while zero active human owners exist uses the owner bootstrap
  invitation (see [`upgrade.md`](upgrade.md#workspace-archive-and-owner-recovery)). Retain the report
  without secrets or private identifiers.
- **Explicitly deferred.** This release does not deliver Organization management, SAML/SCIM, or
  owner transfer. Do not represent these as delivered in release notes or operator evidence.

## Pull request gates

Before pushing, run `make local-ci` (`scripts/local-ci.sh`) with `MA_DATABASE_URL`,
`cargo-llvm-cov`, `cargo-deny`, and a reachable Docker daemon. This runs the locally reproducible
CI matrix, including database mode, the full feature/test matrix, and coverage ratchet; see
[`testing.md`](testing.md#local-ci-equivalent-gate). `--skip-docker` is only for draft iteration and
cannot replace remote CI. A full run on a clean worktree records the HEAD for the pre-push hook so
repeated pushes of the same commit do not rerun `make check`; any new commit falls back to the normal
hook.

Pull requests run the full CI matrix plus these gates in `.github/workflows/ci.yml`:

- `repo-checks` checks commit subjects in the pull request range with
  `scripts/check-conventional-commits.py`. Subjects are crate-scoped imperative messages of the
  form `<scope>: <description>` (for example `ma-server: add readiness probe`). Allowed scopes are
  the workspace crates in `Cargo.toml` plus `docs`, `ci`, `test`, `deploy`, `charts`, `scripts`,
  and `repo`; comma-separated scopes are accepted, and merge commits with multiple parents are
  skipped.
- `build-server` compiles `ma-server` once and uploads the debug binary as a workflow artifact.
  `sdk-compat-typescript`, `sdk-compat-clients`, `sdk-compat-tier2`, and `official-worker-compat`
  download that binary instead of building the server themselves.
- `container-sandbox-docker-api` runs the full `scripts/validate-sandbox.sh` harness against
  `debian:bookworm-slim` with Docker, covering resource limits, read-only mounts, egress denial,
  path confinement, timeout/cancellation process cleanup, and cleanup ownership.
- `docker-build` builds the repository `Dockerfile`, verifies the runtime image has `git` 2.37 or
  newer, and scans the image with Trivy `v0.77.0` (pinned via
  `aquasecurity/trivy-action@v0.36.0`). The gate fails on `HIGH` or `CRITICAL` vulnerabilities in
  OS packages and libraries that have a fixed version (`ignore-unfixed: true`); unfixed findings are
  ignored so an unpatched base-image advisory does not block unrelated pull requests.

## Automated tag gate

The `v*` tag CI pipeline (`.github/workflows/ci.yml`) preserves every merge gate and adds release
automation:

- `release-check` verifies the tag matches `[workspace.package].version` in `Cargo.toml` and that
  the required release documents exist (`SECURITY.md`, `CHANGELOG.md`, `LICENSE`, `README.md`,
  `docs/compatibility.md`, `docs/architecture.md`, `docs/release-checklist.md`, `docs/upgrade.md`,
  `docs/versioning.md`, `docs/helm.md`, `charts/runtide/Chart.yaml`).
- `release-gate` requires every CI job: repository checks (license headers, env documentation,
  documentation drift, pinned OpenAPI surface, pinned SDK/CLI/image consistency, test hygiene,
  dependency hygiene, complexity ratchet, Helm lint/render), `build-server`, formatting, clippy,
  full database test suite, rustdoc, cargo-deny, coverage (flat 80% line gate plus per-crate
  ratchet), secrets scan, the Tier 1 official SDK matrix (TypeScript, Python, Go, Java), the Tier 2
  official SDK matrix (`sdk-compat-tier2`: C#, Ruby, PHP), the Tier 1 official worker matrix
  (Python/TypeScript/Go `EnvironmentWorker` and `ant` CLI), the real MinIO/S3 integration test, the
  container sandbox Docker API validation harness (ADR 0032), and `docker-build` (Dockerfile build,
  runtime git version check, and Trivy HIGH/CRITICAL scan). The scheduled upstream drift workflow
  runs separately on its weekly schedule and manual dispatch, reporting SDK/CLI drift and
  configured OpenAPI digest drift; it records the OpenAPI check as skipped when
  `RUNTIDE_UPSTREAM_OPENAPI_URL` is unconfigured and fails on configured unreachable sources or
  reported drift.
- `release-binaries` (`.github/workflows/release-binaries.yml`) runs after `release-gate` on a `v*`
  tag (and supports manual `workflow_dispatch` for an existing release tag) to compile stripped
  `ma-server` and `ma-worker` release archives for `linux-x86_64`, `linux-aarch64`, `darwin-arm64`,
  and `darwin-x86_64` (`runtide-<tag>-<target>.tar.gz`), plus `ma-server.exe` for `windows-x86_64`
  (`runtide-<tag>-windows-x86_64.zip`; `ma-worker` requires Unix sandbox primitives and runs on
  Linux/macOS or inside containers). Manual `attach` runs share the repository-wide
  `release-assets-<tag>` concurrency group with `release-publish`, reconcile every existing
  non-signature release asset into `dist/` before regenerating `SHA256SUMS`, and verify the
  uploaded manifest matches the assembled manifest and lists every release asset; run a manual
  attach after the tag release has been published for a complete asset set.
- `release-publish` runs only after `release-gate` and `release-binaries` succeed on a `v*` tag,
  serialized with manual binary-attachment runs through the `release-assets-<tag>` concurrency
  group:
  1. validates the tag again and generates `dist/sbom.cdx.json` with
     `scripts/generate-sbom.py` (CycloneDX 1.5 from `Cargo.lock`, no network) and `dist/NOTICE`
     with `scripts/generate-notice.py` (deterministic third-party license summary from locked
     `cargo metadata`; no network beyond cargo metadata);
  2. copies `CHANGELOG.md` and `spec/pins.md` into the release assets; `0.x` versions get release
     notes prefixed with the pre-1.0 compatibility notice, while stable (`1.0`+) versions use the
     changelog without the pre-1.0 label;
  3. builds the multi-stage image with OCI labels, scans that exact image with Trivy `v0.77.0`
     (same `HIGH`/`CRITICAL`, `ignore-unfixed: true` gate as `docker-build`) before any push, and
     only then pushes `ghcr.io/<repository>:<tag>` and `ghcr.io/<repository>:sha-<commit>`,
     recording the digest in `dist/image-digest.txt`; a failing scan blocks both the push and the
     GitHub release;
  4. downloads the multi-platform `runtide-<tag>-<target>.tar.gz` and `.zip` archives into `dist/`,
     generates `dist/SHA256SUMS`, and conditionally signs artifacts/image with repository secrets
     (see "Release signing" below); when image signing is configured it also attaches
     `dist/sbom.cdx.json` to the pushed image digest with `cosign attest --type cyclonedx`;
  5. creates or updates a GitHub release and uploads `dist/*`; `0.x` and prerelease versions pass
     `--prerelease`, while stable releases are published as normal releases, and the uploaded
     `SHA256SUMS` is verified against the local manifest and the release asset list.

## Release signing

Signing is conditional on repository secrets and never silently pretends to have signed:

| Secret | Effect |
| --- | --- |
| `COSIGN_PRIVATE_KEY` (+ optional `COSIGN_PASSWORD`) | Installs pinned cosign in CI, signs each file with `cosign sign-blob`, and signs the pushed image digest with `cosign sign --key` plus a CycloneDX SBOM attestation from `dist/sbom.cdx.json`. |
| `SIGN_KEYLESS=true` | Uses cosign keyless OIDC signing (`id-token: write`); files get `.sig` + `.pem`, image is signed and SBOM-attested by digest. |
| `GPG_PRIVATE_KEY` (+ optional `GPG_KEY_ID`) | Imports the key and creates armored detached `.asc` signatures for release artifacts. If `GPG_KEY_ID` is empty the CI step derives it from the imported secret key. |

`scripts/release-sign.sh` always writes `SHA256SUMS`. If no signer env var is configured it prints
`signing skipped: ...` and exits 0; with `--require-signing` or `REQUIRE_SIGNING=true` it exits 1.
If a signer is configured but the tool/key is missing or signing produces no signature, it exits 1
so the workflow fails. Locally:

```sh
python3 scripts/generate-sbom.py --output dist/sbom.cdx.json
python3 scripts/generate-notice.py --output dist/NOTICE
bash scripts/release-sign.sh --output-dir dist dist/sbom.cdx.json dist/NOTICE
REQUIRE_SIGNING=true COSIGN_KEY=/path/to/cosign.key \
  bash scripts/release-sign.sh --output-dir dist dist/sbom.cdx.json dist/NOTICE
```

## Coverage ratchet

`coverage-thresholds.json` stores per-crate line coverage baselines, minimum percentages,
time-bounded line waivers, and critical-file floors. `scripts/check-coverage-thresholds.py`
enforces them from a `cargo-llvm-cov` JSON report. CI's `coverage` job (database mode) and
`make coverage` when `MA_DATABASE_URL` is set run both the existing flat 80% gate and the
per-crate ratchet. Offline `make coverage` without `MA_DATABASE_URL` keeps the existing flat 80%
unit/conformance gate because per-crate baselines are calibrated on the full database suite.

Update the ratchet only after an intentional coverage improvement:

```sh
export MA_DATABASE_URL=postgres://runtide:runtide@localhost:5432/runtide
make migrate
cargo llvm-cov --locked --workspace --all-features \
  --json --summary-only --output-path target/coverage.json \
  --ignore-filename-regex 'crates/.*/src/main\.rs'
python3 scripts/check-coverage-thresholds.py target/coverage.json --update
```

`--update` records the measured baseline and raises each threshold to the floor of
`measured - 0.5` percentage points; it never lowers an existing threshold and has no lower override.
A known shortfall is represented by a `waivers` entry with `owner`, `reason`, `expires_on`, and
`max_lines_below_threshold`; expired waivers fail. `critical_files` floors cover security-sensitive
files and have no waiver. `measurement` records the tool, command, and database mode behind the
report. Review diffs in `coverage-thresholds.json`; new workspace crates must be added to the
report/config before CI passes.

Inline `#[cfg(test)]` code in production source files is grandfathered in
`scripts/inline-test-baseline.json`; `scripts/check-test-hygiene.sh` runs
`scripts/check-inline-tests.py` so new tests go in `tests.rs` or `crates/*/tests/` instead of
inflating source-file coverage.

## Operator steps before publishing

The release workflow automates image build/push, SBOM, NOTICE, checksums, conditional signing, and
GitHub release upload once `release-gate` passes. The release operator still must:

1. Confirm the release notes and artifacts accurately label pre-1.0 `0.x` versions as development
   previews and `0.x`/prerelease versions as pre-releases, the remaining target evidence and
   external-security-review blockers above are accurate, and no production support claim is made.
   Stable (`1.0`+) releases must have all target evidence, external review, and production gates
   recorded before publishing.
   Confirm `dist/NOTICE` lists the third-party crates from the release `Cargo.lock` with their
   license expressions; if `cargo-deny` or license metadata changed, review the generated NOTICE
   before publishing.
2. Create and verify the signed source tag `v<version>` at the green commit on the default branch.
   Watch the `v*` pipeline through `release-gate` and `release-publish`. Review the latest
   `upstream-drift` workflow report; the job exits non-zero while any Tier 1 or Tier 2 SDK drift,
   `ant` CLI drift, configured OpenAPI digest drift, or configured-but-unreachable upstream source
   is present, and records the OpenAPI check as skipped when `RUNTIDE_UPSTREAM_OPENAPI_URL` is
   unconfigured. Do not describe pins as current when drift is reported; triage the report and
   update pins with `spec/pins.md`/compat manifests in a separate PR rather than silently ignoring
   drift.
3. Verify the published image digest (`image-digest.txt`) and image signature when `COSIGN_*` is
   configured (`cosign verify --certificate-identity ...` for keyless or
   `cosign verify --key ...`); confirm the digest matches the release notes.
4. Download `SHA256SUMS`, `sbom.cdx.json`, `NOTICE`, `pins.md`, and `CHANGELOG.md` from the
   release; run `sha256sum -c SHA256SUMS` (or `shasum -a 256 -c SHA256SUMS`) in the download
   directory and verify any `.sig`/`.asc` signatures with `cosign verify-blob` / `gpg --verify`.
5. Confirm `0.x`/prerelease releases are marked pre-release and stable releases are not, and
   attach/retain the SBOM, NOTICE, checksums, signatures, `CHANGELOG.md`, tested compatibility
   versions from `spec/pins.md` (Tier 1 and Tier 2 SDKs, worker helpers, and `ant` CLI), the target
   evidence reports (validation, upgrade/rollback, restore drill, sandbox validation), the external
   security-review record when available, and the image digest. If signing was skipped because
   secrets were absent, record that explicitly rather than claiming a signed release.
6. Confirm `SECURITY.md` disclosure channel and supported-version statement are current, and
   record the status of the internal security review in [`security-review.md`](security-review.md)
   (an external third-party review remains a 1.0 blocker until recorded).
7. Confirm the `v*` pipeline is green through `release-gate` and `release-publish`.

## Chart and upgrade documentation

- [`deployment-topology.md`](deployment-topology.md) — recommended production topology, supported
  and unsupported combinations, component responsibilities, and first-run path.
- [`capacity-and-failure.md`](capacity-and-failure.md) — capacity and failure acceptance matrix,
  evidence classes, and target measurement checklist.
- [`helm.md`](helm.md) — Helm chart prerequisites, values, migrations, sandbox runtime wiring, and
  network policy defaults.
- [`upgrade.md`](upgrade.md) — pre-upgrade checks, migrations, rollout, rollback, and
  configuration/key-material caveats, including the `scripts/upgrade-runtide.sh` wrapper.
- [`production-validation.md`](production-validation.md) — target deployment validation, database
  roles, multi-replica evidence, and zero-downtime upgrade/rollback acceptance.
- [`production-sandbox-validation.md`](production-sandbox-validation.md) — production container
  sandbox validation harness, prerequisites, and evidence table.
- [`backup-restore.md`](backup-restore.md) — backup sets, WAL/PITR, restore, restore drills, and
  target evidence requirements.
- [`security-review.md`](security-review.md) — internal security review findings/fixes and the
  remaining external review requirement.
- [`versioning.md`](versioning.md) — semantic versioning, deprecation policy, and release artifacts.
