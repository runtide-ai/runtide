# Testing

This document describes the test strategy enforced locally and in CI.

## Layers

| Layer | Location | Requirements |
|---|---|---|
| Unit | `#[cfg(test)]` next to code | Hermetic: no database, no network, no wall-clock sleeps. Runs via `cargo test --lib --bins`. |
| Offline integration | `crates/ma-api/tests/contract.rs`, `crates/ma-worker/tests/sandbox_conformance.rs` | Hermetic: no database or network. Contract fixtures and the public sandbox isolation-provider conformance suite; run by `make test` when `MA_DATABASE_URL` is unset. |
| Integration (database) | `crates/*/tests/*.rs` | Requires Postgres through `MA_DATABASE_URL`. `DATABASE_URL` is defined by `.env.example` and CI for future `#[sqlx::test]` adoption; current suites read `MA_DATABASE_URL` directly. |
| Compatibility | `compat/{typescript,python,go,java,csharp,ruby,php}`, `compat/worker`, `scripts/check-spec-surface.py`, `scripts/check-pins.py`, `scripts/check-upstream-drift.py` | Pinned Tier 1 official TypeScript, Python, Go, and Java SDK smokes, Tier 2 official C#, Ruby, and PHP SDK smokes, and official Python/TypeScript/Go `EnvironmentWorker` and `ant` CLI worker smokes against a live local server with a local mock Anthropic Messages provider (the official-worker matrix enables `--probe-unknown-tools` so each worker receives unknown `delegate_to_agent`/`web_search` tool-use events before `bash`); pinned OpenAPI digest/route surface, SDK/CLI/image pin consistency, and the scheduled upstream SDK/CLI/OpenAPI drift report. |

## Local CI-equivalent gate

`make local-ci` (`scripts/local-ci.sh`) is the pre-push gate that runs the locally reproducible CI
matrix in one command. It requires a dedicated PostgreSQL database through `MA_DATABASE_URL`,
`cargo-llvm-cov`, `cargo-deny`, and—for a full run—a reachable Docker daemon. The script
re-executes under a controlled environment containing only the required variables, so local
development settings such as `MA_DEPLOYMENT_PROFILE`, `MA_KMS_PROVIDER`, or cached worker keys
cannot change CI-equivalent results. It also checks free disk space before starting; clean
`target/llvm-cov-target` when coverage runs are short on disk.

The full gate runs:

- formatting, workspace clippy, complexity lint, and both `ma-harness` no-default-features clippy
  configurations;
- rustdoc, license, env documentation, pinned OpenAPI/pins, doc drift, test/dependency hygiene,
  and complexity ratchet checks;
- `cargo deny --offline check bans licenses sources`;
- migration verification, the full workspace all-targets/all-features test suite, and both
  `ma-harness` no-default-features test targets;
- database-mode `cargo llvm-cov` with the global 80% line gate and
  `coverage-thresholds.json` ratchet;
- Docker sandbox validation against `debian:bookworm-slim`.

`bash scripts/local-ci.sh --dry-run` checks prerequisites and prints the command sequence without
executing it. `--skip-docker` is for draft or PR iteration where remote CI covers Docker; it does
not write the pre-push marker. A successful full run on a clean worktree writes a marker for the
current HEAD that `.githooks/pre-push` reuses instead of repeating `make check` for each push. Any
new commit or dirty worktree falls back to the normal hook. Jobs that depend on GitHub-hosted
services or additional toolchains (Helm, SDK/worker compatibility smokes, MinIO/S3 integration,
container image build/scan, and secrets scan) still require PR CI before merge.

## Database tests

- CI supplies `DATABASE_URL` and `MA_DATABASE_URL` pointing at the service Postgres database and
  runs `cargo run -p ma-server -- migrate` before the test suites. Local runs use `make db-up`,
  copy `.env.example` to `.env`, and export its variables. The current integration suites read
  `MA_DATABASE_URL`; `DATABASE_URL` is kept for `#[sqlx::test]` adoption and is not required by
  any current test.
- Every database integration suite requires `MA_DATABASE_URL` and fails with an explicit message
  when it is missing; nothing is silently skipped. Each test bootstraps one or more fresh
  workspace IDs via `Store::bootstrap_workspace` (or unique workspace rows) and filters by those
  IDs, so tests do not depend on rows from another test or on execution order.
- `crates/ma-store/tests/workspace_fk.rs` includes `fresh_database_applies_all_migrations`, which
  creates a temporary database (`CREATE DATABASE`) on the `MA_DATABASE_URL` server, connects to
  it, applies all migrations, asserts `Store::schema_up_to_date()`, and drops it with
  `DROP DATABASE ... WITH (FORCE)`. The local and CI `runtide` role owns the database and has
  `CREATEDB`; the test fails if the server role cannot create databases.
- `#[sqlx::test]` is not currently used. If adopted, it connects with `DATABASE_URL`, creates a
  fresh database per test, applies `migrations/`, and drops it; it fails with
  `DATABASE_URL must be set` when the variable is absent and is never silently skipped. The
  connectivity test (`crates/ma-store/tests/postgres.rs`) separately requires `MA_DATABASE_URL`
  and fails when it is missing.
- `make test` runs unit targets, the API contract suite, and the offline sandbox conformance
  suite when `MA_DATABASE_URL` is unset (printing a notice). `make coverage` measures unit targets
  plus the sandbox conformance suite in that mode. CI always sets both database variables and
  therefore runs the full workspace suite, including `sandbox_conformance`; developers who want
  the full suite locally must start Postgres and export the URLs.
- Tests never assume migrations were applied by a running server. Integration setups call
  `Store::migrate()` explicitly; `fresh_database_applies_all_migrations` verifies a fresh database
  reaches the latest schema. `ma-server migrate` is the production migration entrypoint and is
  exercised by a dedicated CI step. `ma-server validate-constraints` validates legacy `NOT VALID`
  foreign keys after backfill.
- `crates/ma-server/tests/maintenance.rs` verifies that expired `idempotency_keys` rows are pruned
  in bounded batches while live rows remain.
- `crates/ma-store/tests/operations/retention_sweep.rs`,
  `operations/work_retention.rs`, `operations/work_retention_plan.rs`, and
  `operations/work_retention_rls.rs` cover bounded session/audit retention and
  queue-helper/terminal-work retention against real PostgreSQL (threshold edges, non-terminal
  state preservation, oldest-first batch limits, idempotent repeats, per-workspace policy
  overrides, index/EXPLAIN plan checks, and forced-RLS workspace scope);
  `crates/ma-server/tests/retention_lifecycle.rs` covers the HTTP lifecycle.

## Identity and workspace test gates

Identity, workspace membership, invitations, and current-context behavior use the existing layers
above without a separate harness. Every database suite below requires a real PostgreSQL database
through `MA_DATABASE_URL` and fails with an explicit message when it is missing; none is skipped.

| Gate | Command | Requirements and purpose |
| --- | --- | --- |
| Offline unit and contract | `cargo test --workspace --lib --bins --all-features`, `cargo test -p ma-api --test contract --all-features`, `cargo test -p ma-worker --test sandbox_conformance --all-features` (`make test` with `MA_DATABASE_URL` unset) | No database or network; identity normalization, domain identity rules, route/header contracts, and deterministic request validation. |
| Offline lint, docs, and hygiene | `cargo fmt --all -- --check`; `cargo clippy --workspace --all-targets --all-features -- -D warnings`; `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features`; `bash scripts/check-doc-drift.sh`; `bash scripts/check-test-hygiene.sh`; `bash scripts/check-license-headers.sh`; `bash scripts/check-env-example.sh`; `python3 scripts/check-dependency-hygiene.py` | No database or network; formatting, lints, rustdoc, documentation drift, test placement, headers, documented environment variables, and dependency hygiene. `make check` bundles these with the local test mode. |
| Tenancy foundation | `cargo test -p ma-store --test tenancy_foundation` | Real PostgreSQL; migration `0054`-`0056` schema/backfill/reconciliation, first-login identity resolution creating only a global user (no workspace/principal), old-JIT-absent and `0056` cutover checks, global-table privilege boundary, forced RLS on workspace-owned tables, membership/invitation/owner guards, security-definer grants, and failure/rollback paths. |
| Identity RBAC and admin flows | `cargo test -p ma-server --test identity_rbac` | Real PostgreSQL; OIDC/human identity behavior, Workspace selection and membership enforcement, owner-only archive endpoint audit/idempotence and archived access-gate/invitation precedence matrix, deterministic archive vs new-session/turn/work/member-role-invitation write races, invitation/member/admin routes (including invitation idempotency rejection), owner-role immutability, scope/capability checks, audit behavior, and rate/idempotency contract for identity routes. |
| Archived worker and scheduler behavior | `cargo test -p ma-server --test work_queue_credentials`; `cargo test -p ma-server --test deployments` | Real PostgreSQL; archived environment-key poll HTTP `200` JSON `null` without long-poll, in-flight ack/heartbeat/stop/session-token tool results, denied new work/harness claims, and skipped scheduled deployment runs with continued pending-run sweep. |
| OIDC identity scope | `cargo test -p ma-store --test oidc_identity_scope` | Real PostgreSQL; migration `0021` workspace-scoped legacy OIDC lookup isolation and existing-mapping retention. |
| Extended resources secret issuance | `cargo test -p ma-server --test extended_resources secret_issuance` | Real PostgreSQL; secret-issuance idempotency rejection and behavior for tunnel token reveal/rotate, user-profile enrollment URLs, and environment-key issuance routes. |
| User-profile enrollment consumption | `cargo test -p ma-server --test extended_resources user_profile_enrollment` | Real PostgreSQL; public GET/POST enrollment consumption without API credentials, no-store headers and pre-auth limiting, uniform `404 not_found_error` for malformed/unknown/expired/archived/consumed tokens, atomic concurrent completion, completion audit rows, and unchanged profile/trust grants. |
| Dream executor | `cargo test -p ma-server --test extended_resources dream` | Real PostgreSQL; scripted provider routes verify pending→running→completed with a new `/dream.md` output memory store, audit and usage ledger rows, bounded memory-store/session inputs and truncation, missing/archived input failures, empty/oversized output failures, provider retry exhaustion, workspace budget short-circuit, lease renewal/reclaim/exhaustion and stale-generation fencing, cancel and workspace-archive races without orphan output, and workspace isolation. |

The `tenancy_foundation` suite includes the migration, role/grant, RLS, concurrency, invitation,
membership, owner-guard, old-JIT-absent, and `0056` cutover coverage listed in
[`release-checklist.md`](release-checklist.md); `identity_rbac` covers the archive endpoint,
archived access matrix, and deterministic archive/write races; `work_queue_credentials` and
`deployments` cover archived worker polling/in-flight settlement and scheduler skipping; and
`oidc_identity_scope` covers the legacy migration `0021` workspace-scoped OIDC mapping isolation.
Keep the migration and role tests on real PostgreSQL; unit mocks are not evidence for RLS,
SECURITY DEFINER grants, or concurrent locking.
Record fresh-schema and upgrade/backfill results, the `0054`-`0056` migration order/checksum
output, and backup/restore or restore-drill evidence for the release commit; see
[Database tests](#database-tests), [Production validation, backup, and sandbox commands](#production-validation-backup-and-sandbox-commands),
and [`backup-restore.md`](backup-restore.md).

## Determinism

- Tests must not use fixed sleeps to order concurrent operations; use channels, barriers, or
  direct database timestamp backdating. Asynchronous convergence checks poll an observable
  condition with a bounded deadline instead of sleeping a fixed delay.
- Store time-dependent behavior currently uses UTC now; injectable clocks remain a planned hardening
  item.
- Unit tests and the offline contract/conformance suites must pass without a database or network.
  Network-dependent tests belong to the compatibility suite and run only in the dedicated CI jobs.

## Test contract standard

Tests assert observable behavior and durable contracts rather than implementation shape.

- **Regression tests fail before the fix.** A bug fix includes a test that exercises the reported
  user-visible sequence and fails against the pre-fix implementation. A test that only exercises a
  helper or a newly introduced branch is insufficient evidence for the contract.
- **State machines test boundaries, not just transitions.** Session lifecycle tests cover active
  turn interrupts, normal-idle interrupts, `idle(requires_action)` interrupts, a turn immediately
  following an interrupt, and turn sequence watermarks. Assertions cover both the canonical event
  sequence and the resulting session/run state.
- **External protocols use upstream fixtures.** ACP, MCP, and Anthropic-compatible protocol tests
  include redacted fixtures captured from real upstream agents or SDKs. Fixtures cover normal
  results, optional extensions and unknown fields, malformed frames, and upstream error responses.
  Fields that affect billing, permissions, or audit records get a path test from decoding through
  the adapter/driver to the persisted session or usage ledger.
- **Error tests assert endpoint semantics.** The same upstream status code can have different
  meaning per route. Error tests assert HTTP status, `error.type`, `error.message`, and absence of
  secrets or internal endpoints; list routes, single-resource routes, and mutation routes each
  cover their relevant upstream failure classes.
- **Mocks state their fidelity.** Hermetic mocks isolate dependencies and are not evidence of
  upstream protocol compatibility. Protocol compatibility tests use recorded upstream fixtures, and
  a mock does not encode only the fields the current parser happens to accept.
- **Flows are tested at the narrowest complete layer.** Pure parsing and mapping belong in unit
  tests, transport and driver behavior in adapter tests, and lifecycle, transaction, concurrency,
  and persistence behavior in database integration tests. Authentication, billing, permissions,
  SSE framing, and interrupts include at least one end-to-end test where the control plane,
  persistence, and HTTP/SSE surfaces meet.
- **Compaction and usage-anchor regressions are covered at unit and DB layers.** Unit suites
  (`crates/ma-harness/src/tests/budget.rs`, `compaction_anchor.rs`, `context_compaction.rs`) cover
  unchanged-manifest anchor reuse, memory-store/skill/MCP tool-count/same-count schema
  invalidation, checkpoint-boundary anchor rebaselining, outcome/delegated-task transcript
  serialization with boundary-tag escaping, active-outcome and child-task re-injection across
  checkpoints, safe boundaries starting at outcomes, and revision feedback after evaluation.
  Database suites (`crates/ma-server/tests/harness_incremental.rs`) cover persisted attempt
  manifests, checkpoints, and outcome evaluation against real Postgres.
- **Tool-input error diagnostics stay bounded.** Tests assert malformed tool arguments keep the
  tool name and a parser summary, never echo raw provider arguments into error text, canonical
  `agent.tool_result` payloads, or later model requests, and stay within the 2 KiB error-text
  budget; see `crates/ma-harness/src/tests/truncation.rs`,
  `crates/ma-harness/src/tests/native_streaming.rs`, and
  `crates/ma-server/tests/harness_turns.rs`.
- **Harness wake compensation is fault-injected.** `crates/ma-server/tests/harness_recovery_faults/wake_suite.rs`
  runs PostgreSQL trigger faults against a fresh temporary database: a child-run wake that fails
  once and succeeds on retry, a persistent child wake failure that must leave the parent run
  reclaimable instead of parked, a failed second-row wake in a three-row stopping reaper batch that
  must not skip the third row or roll back finalized work, and a failed post-commit stop wake that
  still returns the committed stopped row. The same suite verifies the compensation sweep wakes
  expired `waiting_worker`, terminal-child `waiting_thread`, and custom-result parks
  (`waiting_custom_tool`/`waiting_confirmation`) whose canonical result exists, never wakes a live worker heartbeat, keeps `idle` `requires_action`
  children parked, respects per-workspace batch caps while eventually waking every eligible run,
  gates the custom-result branch away from `waiting_worker`, isolates a failing workspace from the
  remaining workspaces (multi-workspace `wake_isolation` case), and stays idempotent when repeated.
- **Outcome recovery and failed attempt usage (ADR 0063).** Real-PostgreSQL tests cover lease loss
  during outcome evaluation re-entering evaluation to a normal verdict, explicit pending interrupts
  closing a lost cycle as terminal `interrupted`, multiple orphan starts resolving once under
  lease fencing, and failed, timed-out, interrupted, child-aborted, and judge-retry attempts
  committing accumulated usage once to attempts, spans, session usage, and ledger; see
  `crates/ma-server/tests/harness_incremental/outcomes_reevaluation.rs`,
  `crates/ma-server/tests/harness_incremental/outcomes_recovery.rs`,
  `crates/ma-server/tests/harness_incremental/attempt_usage.rs`, and
  `crates/ma-harness/src/tests/native_failures.rs`.
- **Test code follows repository hygiene.** New tests use existing suites and shared helpers,
  remain deterministic without fixed sleeps, avoid tautological assertions and implementation-only
  defaults, and live in `crates/*/tests/` or dedicated test modules rather than growing grandfathered
  inline `#[cfg(test)]` blocks.

## Compatibility

- `bash scripts/check-doc-drift.sh`, `bash scripts/check-license-headers.sh`,
  `bash scripts/check-env-example.sh`, `bash scripts/check-test-hygiene.sh`, and
  `python3 scripts/check-dependency-hygiene.py` run in the `repo-checks` CI job. They verify that
  current-state docs avoid superseded phrases, source files carry license headers, every `MA_*` and
  `ANTHROPIC_*` literal, `const ENV_...` variable name, and direct `std::env::var("...")` literal
  read by Rust code is documented in `.env.example`, test placement rules hold, and dependency
  hygiene checks pass.
- `python3 scripts/check-spec-surface.py` verifies the pinned OpenAPI digest and that the router
  exposes exactly the pinned operations for each implemented resource group (113 operations across
  14 groups; only `v1/messages` remains out of scope).
- `python3 scripts/check-pins.py` verifies the pinned Tier 1 and Tier 2 SDK versions in
  `spec/pins.md` against the manifests and lockfiles under `compat/`, the `ant` CLI version against
  `compat/worker/ant` and CI, the pinned MinIO image digest against `docker-compose.yml` and CI,
  and that CI references `compat/{csharp,ruby,php}`, defines `sdk-compat-tier2`, and wires it into
  `release-gate`. `make spec-check` runs `check-spec-surface.py` and `check-pins.py`; CI runs them
  in `repo-checks`.
- The Tier 1 official client SDK smokes under `compat/typescript`, `compat/python`, `compat/go`,
  and `compat/java` run against a live local server with `RUNTIDE_BASE_URL` and `RUNTIDE_API_KEY`.
  CI runs them in the `sdk-compat-typescript` job and the `sdk-compat-clients` Python/Go/Java
  matrix with a disposable Postgres service; the smokes cover error envelopes, idempotency,
  resource CRUD, file upload/download, memory CRUD/versions, skills, vaults, sessions/events/SSE/
  threads/resources.
- The Tier 2 official client SDK smokes under `compat/csharp` (`Anthropic` 13.22.0),
  `compat/ruby` (`anthropic` 2.22.0), and `compat/php` (`anthropic-ai/sdk` 1.22.0) run in the
  `sdk-compat-tier2` CI matrix with a disposable Postgres service. `release-gate` requires the
  matrix on every `v*` tag (ADR 0032), so Tier 2 is part of the pre-1.0 merge and release gate.
- The Tier 1 worker matrix (`compat/worker`) runs the official Python, TypeScript, and Go
  `EnvironmentWorker` helpers plus the official `ant beta:worker poll` CLI against a local
  deterministic mock Anthropic Messages provider in the `official-worker-compat` CI matrix. It
  needs no real Anthropic account or API key.
- The upstream drift workflow (`.github/workflows/upstream-drift.yml`) runs weekly on
  `17 6 * * 1` and on manual `workflow_dispatch`. It runs
  `python3 scripts/check-upstream-drift.py`, comparing every pinned official SDK against live npm,
  PyPI, Go proxy, Maven, NuGet, RubyGems, and Packagist metadata, comparing the pinned
  `anthropic-cli` (`ant`) against the latest `anthropics/anthropic-cli` GitHub release (URL
  overridable via `RUNTIDE_UPSTREAM_ANTHROPIC_CLI_URL`), and—when `RUNTIDE_UPSTREAM_OPENAPI_URL`
  is configured (optional bearer token `RUNTIDE_UPSTREAM_OPENAPI_TOKEN`)—comparing the pinned
  OpenAPI SHA-256 against that URL. When `RUNTIDE_UPSTREAM_OPENAPI_URL` is unset, the workflow runs
  the script with `--skip-openapi`, so SDK/CLI drift is still checked and the OpenAPI check is
  recorded as skipped instead of failing. A configured but unreachable OpenAPI URL, an unreachable
  SDK/CLI source, missing pins, or reported drift exits non-zero; the report is published to the
  job summary either way. Running the script directly without `--skip-openapi` and without
  `RUNTIDE_UPSTREAM_OPENAPI_URL` remains fail-closed and reports the OpenAPI check as failed. Check
  the latest `upstream-drift` workflow run/job summary and `spec/pins.md` for current drift status;
  do not describe pinned versions as current without that check. Triage means reviewing the report
  and updating pins in `spec/pins.md`/compat manifests separately, not ignoring failures.
- `python3 scripts/check-upstream-drift.py --skip-openapi` is also available for local SDK-only
  runs; the scheduled/manual workflow uses it automatically when `RUNTIDE_UPSTREAM_OPENAPI_URL` is
  unset.

## Release checks

- Pushing a `v*` tag runs the full CI workflow. The `release-check` job verifies that the tag equals
  `v<version>` for the `[workspace.package]` version in `Cargo.toml` and that the required release
  files (`SECURITY.md`, `CHANGELOG.md`, `LICENSE`, `README.md`, `docs/compatibility.md`,
  `docs/architecture.md`, `docs/release-checklist.md`, `docs/upgrade.md`, `docs/versioning.md`,
  `docs/helm.md`, `charts/runtide/Chart.yaml`) exist and are non-empty.
- The `release-gate` job runs only for `v*` tag pushes and requires every CI job plus
  `release-check`, so a tag is green only when all repository, formatting, lint, test, docs,
  dependency-policy, coverage, secrets, Tier 1 SDK, Tier 2 SDK (`sdk-compat-tier2`), Tier 1 worker,
  S3 integration, and container-sandbox Docker API jobs pass. The scheduled upstream drift workflow
  is a separate scheduled/manual report, not a `release-gate` dependency.
- `release-publish` marks `0.x`/prerelease versions as GitHub pre-releases while `1.0`+ releases
  receive normal changelog release notes without a pre-release flag. Operators deploying into
  production should run the bundled target-topology verification scripts in
  [`release-checklist.md`](release-checklist.md).

## Production validation, backup, and sandbox commands

These scripts validate live cluster behavior when run against a target environment; without a
cluster they perform local syntax, configuration, and prerequisite checks.

| Area | Command | Checks / target requirement |
| --- | --- | --- |
| Production deployment | `bash scripts/validate-production-deployment.sh --mode k8s --k8s-namespace NS --k8s-release RELEASE --server-url https://... --worker-probe-url http://127.0.0.1:9090 --output FILE` (also `env`/`compose` modes; loopback `http` is for port-forward tunnels, otherwise `https`) | Production profile env/values, database role properties and forced RLS, migration checksums, `/healthz`/`/readyz`/authenticated metrics, optional worker probe `/healthz`/`/readyz`/`/metrics`, replicas, probes, PDBs, rollout strategy, and endpoints; target cluster/DB/Vault/S3/runtime required for live checks. |
| Default-stack session smoke | `MA_API_KEY=... MA_BASE_URL=https://... SMOKE_ENVIRONMENT_ID=env_... SMOKE_REQUIRE_TOOL=true make smoke-default-stack` | Creates an Agent/Session, consumes SSE with event-log fallback, waits for terminal session status, and requires assistant output plus worker tool result evidence when `SMOKE_REQUIRE_TOOL=true`; creates resources and requires a configured model provider/worker. |
| ACP harness smoke | `MA_API_KEY=... ACP_HARNESS_ID=... ACP_COMMAND=/abs/path make smoke-acp` | Verifies a registered Zed ACP v1 `server_loop` harness, creates an Agent/Session, checks prompt output, mid-turn `user.interrupt`, event stream, and residual child-process cleanup; requires a running server configured with the external ACP command. |
| Zero-downtime upgrade/rollback | `bash scripts/upgrade-runtide.sh upgrade --namespace NS --release RELEASE --values FILE --image-digest sha256:... --server-url https://... --evidence-dir DIR` and `... rollback` | Enables the Helm migration hook, continuously probes health/readiness, waits for rollouts, verifies the migration Job, and writes evidence files; target Kubernetes/Helm cluster required. |
| Container sandbox | `bash scripts/validate-sandbox.sh --image <ref> --evidence-out FILE` | Runs the ignored `production_sandbox_validation` harness against the configured container runtime/image for limits, read-only mounts, egress denial, path confinement, timeout/cancel cleanup, and cleanup ownership; target runtime required. The local sandbox is never selected. |
| Backup set and PITR | `scripts/backup-set.sh`, `scripts/verify-backup-set.sh`, `scripts/pitr-archive.sh`, `scripts/pitr-basebackup.sh`, `scripts/pitr-restore.sh` | Complete backup sets with manifest/checksums/blob/KMS reference, WAL archiving helper, verified base backups, and PITR staging; `deploy/backup/` provides Kubernetes CronJob/PVC/ConfigMap templates. |
| Restore/drill | `scripts/restore-postgres.sh`, `scripts/restore-drill.sh --backup-set DIR --report FILE` | Empty-target restore with tombstone reconciliation and a temporary-database drill that writes a `runtide.restore-drill.v1` JSON report with measured timing and RPO/RTO notes; target implementation of scheduling, offsite copy, WAL archive, and blob/KMS recovery remains operator evidence. |

`make smoke-default-stack` and `make smoke-acp` are post-deploy acceptance smokes, not part of
`local-ci` or default pull-request CI: they require a running configured server, model provider,
and (for ACP) an external harness process. Use them after deployment or quickstart; `local-ci`
continues to cover repository checks, full tests, migrations, and coverage without external
harness binaries.

Capacity and failure evidence classes — release-build measurements, functional test coverage, and
target-hardware/sandbox measurement gaps — are summarized in
[`capacity-and-failure.md`](capacity-and-failure.md).

## Security gates

- `scripts/check-dependency-hygiene.py` (called from `repo-checks`), `cargo deny` (CI `deny`),
  and the `secrets` job (`gitleaks`) enforce dependency, license, advisory, and secret-scanning
  gates.
- `scripts/check-doc-drift.sh`, `scripts/check-license-headers.sh`, and
  `scripts/check-env-example.sh` share the `repo-checks` job with spec/pin checks.
- Security-hardening unit and integration coverage includes production HTTPS/config validation
  (`crates/ma-server/src/config/tests.rs`), request auth/header/rate-limit/JWKS behavior
  (`crates/ma-server/src/middleware/tests.rs`), RBAC/owner-revocation and OIDC workspace scoping
  (`crates/ma-server/tests/identity_rbac.rs`, `crates/ma-store/tests/oidc_identity_scope.rs`),
  S3 endpoint scheme policy (`crates/ma-store/tests/blob_http_policy.rs`), OAuth refresh/validation
  egress and RLS heartbeat (`crates/ma-server/tests/mcp_oauth_validate.rs`), shared IP classification
  (`crates/ma-domain/tests/ip_global.rs`, `crates/ma-worker/src/resources/git/tests.rs`), and
  container read-only mirror isolation (`crates/ma-worker/src/sandbox/container/tests.rs`). See
  [`security-review.md`](security-review.md) and ADR 0031.

## Worker compatibility

`compat/worker` runs official `EnvironmentWorker` helpers (Python, TypeScript, Go) and the official
`ant beta:worker poll` CLI against the local server. A local deterministic mock Anthropic Messages
provider (`compat/worker/mock_provider.py`) streams a `bash` tool call followed by a final text reply,
so no real Anthropic account or model API key is needed. Each smoke verifies host tool execution, the
session tool-result event, and the final agent message. CI runs the `official-worker-compat` matrix.

## S3 integration

`docker compose up -d minio minio-init` starts local MinIO at the digest pinned in
`spec/pins.md` with the `runtide` bucket. Run the opt-in S3 integration test with `MA_S3_ENDPOINT`,
`MA_S3_BUCKET`, `MA_S3_REGION`, `MA_S3_ACCESS_KEY_ID`, and `MA_S3_SECRET_ACCESS_KEY` set (see
`cargo test -p ma-store --test s3 -- --ignored`). The CI `s3-integration` job runs the same test
against the pinned MinIO service.

## Coverage

`make coverage` enforces at least 80% line coverage across the workspace, excluding binary entry
points. Offline mode measures library unit tests plus the sandbox conformance integration suite;
with `MA_DATABASE_URL` set it runs the full workspace targets. New executable code ships with
tests that would fail without it. CI and database-mode `make coverage` enforce the per-crate ratchet baselines in
`coverage-thresholds.json`.

Per-crate thresholds are exact line counts rounded up; there is no global percentage tolerance.
A known shortfall needs an explicit entry under `waivers` with `owner`, `reason`, `expires_on`, and
`max_lines_below_threshold`; expired waivers fail the check. Security-critical files also carry
strict floors under `critical_files`. `measurement` records the cargo-llvm-cov command and database
mode used to produce the report. `scripts/check-coverage-thresholds.py --update` raises thresholds
from `measured - 0.5` points and never lowers one.

Inline `#[cfg(test)]` coverage in production source files is grandfathered by
`scripts/inline-test-baseline.json`; `scripts/check-inline-tests.py` fails when any grandfathered
file grows or a new inline test block appears. Put new unit tests in `tests.rs` modules or
integration tests under `crates/*/tests/`; move old inline tests out to reduce the baseline.

## Backup and restore

`scripts/backup-lib.sh`, `scripts/backup-postgres.sh`, `scripts/backup-set.sh`,
`scripts/verify-backup-set.sh`, `scripts/restore-postgres.sh`, `scripts/restore-drill.sh`,
`scripts/pitr-archive.sh`, `scripts/pitr-basebackup.sh`, and `scripts/pitr-restore.sh` provide
dump/checksum, complete backup sets with manifest/blob/KMS references, empty-target restore with
tombstone reconciliation, a temporary-database restore drill writing a JSON RPO/RTO report, WAL
archiving, verified base backups, and PITR staging. Kubernetes templates live under `deploy/backup/`.
See [`backup-restore.md`](backup-restore.md). Target-topology scheduling, WAL archive offsite copy,
blob-store and KMS-material backups, and an exercised PITR/restore drill with retained report and
measured RPO/RTO remain deployment-operator evidence, not implemented target infrastructure.
