# Repository Guidelines

Runtide is a Rust implementation of the Claude Managed Agents API: a self-hosted control plane,
durable event log, and environment work queue. Agents and sessions are protocol-compatible with the
official Anthropic SDKs; execution runs in external workers.

This file is for coding agents and contributors. `CLAUDE.md` is a symlink to `AGENTS.md`; edit
`AGENTS.md`, never `CLAUDE.md`.

## Repo map

| Path                      | What it is                                                                                         |
| ------------------------- | -------------------------------------------------------------------------------------------------- |
| `crates/ma-tls/`          | Shared rustls client configuration.                                                               |
| `crates/ma-probe/`        | Shared HTTP/1.1 probe/metrics listener server used by the worker and launcher.                    |
| `crates/ma-api/`          | Wire types: error envelope, identifiers, list envelopes. No I/O, no async.                         |
| `crates/ma-domain/`       | Pure domain state machines (session status, work state, identity types). No I/O.                  |
| `crates/ma-harness/`      | Provider-neutral model and stream types, event/context projection, retry, policy, MCP client.     |
| `crates/ma-provider/`     | Model provider adapter and routing; the only crate that depends on `opencode-ai`.                  |
| `crates/ma-store/`| Postgres pool, RLS scoping, migrations under `migrations/`, and persistence modules. |
| `crates/ma-runtime/`| Runtime primitives without `axum`: config, harness, isolation, metrics, fan-out, maintenance operations. |
| `crates/ma-http/`| Axum router, resource handlers, and request-pipeline middleware. |
| `crates/ma-admin/`| Administrative CLI commands, config-check/doctor entry points, and startup parsing. |
| `crates/ma-server/`| Composition root and server binary (`main`, `serve`, assembly). |
| `crates/ma-worker/`       | Reference environment worker: polling, SSE, resource hydration, and sandbox providers.             |
| `crates/ma-worker-launcher/` | Environment worker auto-launch reconciler: profiles, providers, work root, reaper, probes.      |
| `docs/`                   | Reference docs describing current behavior.                                                        |
| `docs/adr/`               | Architecture Decision Records for contracts, schemas, auth, execution.                            |
| `docs/roadmap.md`         | The only forward-looking document: planned work and its acceptance bar.                            |
| `scripts/`                | Repository checks, release helpers, and operational scripts run locally and in CI.                |

Dependency direction: `ma-tls`, `ma-api`, `ma-domain`, and `ma-probe` are leaves; `ma-harness`
depends on `ma-api`, `ma-domain`, `ma-tls`, and `rmcp`; `ma-provider` depends on `ma-harness`;
`ma-store` depends on `ma-domain` and `ma-tls`; `ma-runtime` depends on `ma-api`, `ma-domain`,
`ma-store`, `ma-harness`, `ma-provider`, and `ma-tls` (no production `axum`); `ma-http` depends on
`ma-runtime`, `ma-api`, `ma-domain`, `ma-store`, `ma-harness`, and `ma-provider`; `ma-admin` depends
on `ma-runtime`, `ma-api`, `ma-domain`, `ma-store`, and `ma-tls`; `ma-server` composes
`ma-runtime`, `ma-http`, and `ma-admin`; `ma-worker` depends on `ma-api`,
`ma-domain`, `ma-tls`, and `ma-probe` plus transport/OS crates; `ma-worker-launcher` depends on
`ma-api`, `ma-domain`, `ma-tls`, and `ma-probe` plus transport/OS crates and does not depend on
`ma-server`, `ma-store`, `ma-worker`, or provider crates. Never add a dependency that points back
toward `ma-server` or `ma-worker`. Keep `opencode-ai` confined to `ma-provider` behind the ACL
described in ADR 0035.

## Commands

```bash
make check        # fmt-check + lint + test + doc + license + env + spec + hygiene checks
make local-ci     # full local CI gate (Postgres, feature clippy, tests, coverage, Docker)
make fmt          # rewrite formatting
make lint         # cargo clippy (--all-targets -D warnings + prod complexity limits)
make test         # full test suite; offline subset when MA_DATABASE_URL is unset
make doc          # rustdoc with warnings denied
make deny         # cargo-deny: advisories, bans, licenses, sources
make coverage     # cargo-llvm-cov line gate (>= 80%)
make spec-check   # pinned OpenAPI surface, SDK/CLI/image pins
make hygiene-check # doc drift, test hygiene, dependency boundaries, complexity ratchet
make hooks        # git config core.hooksPath .githooks
make db-up        # local Postgres via docker compose
make run-server   # run ma-server (requires MA_DATABASE_URL)
```

## Hard rules

1. **Docs describe what exists; `docs/roadmap.md` describes what does not.**
   Every sentence in `README.md` and `docs/` (except `roadmap.md`, ADRs, and sections explicitly
   labeled "Planned contract") states current behavior in the present tense. Anything not built,
   deferred, or promised belongs in `docs/roadmap.md` or an ADR. A change in behavior updates the
   owning doc in the same commit.

2. **Anthropic compatibility is a wire contract.** Request/response shapes, the error envelope
   (`{"type":"error","error":{"type":...,"message":...}}`), `data` + `next_page` pagination, SSE
   framing, and the `managed-agents-2026-04-01` beta header follow
   <https://platform.claude.com/docs/en/api/http/beta/agents>. Do not invent fields or change
   shapes without a compatibility note in `docs/compatibility.md`.

3. **No panics, no `unsafe` in production code.** Workspace lints deny `unsafe_code`,
   `clippy::unwrap_used`, `clippy::expect_used`, `clippy::panic`, `clippy::todo`,
   `clippy::unimplemented`, and direct stdout/stderr printing. Tests opt out explicitly with a
   crate-level `#![cfg_attr(test, allow(...))]`. Use `tracing` for diagnostics.

4. **Typed errors at every library boundary.** Libraries return `thiserror` enums; binaries may use
   `anyhow` only at the top level. Validate untrusted input at the HTTP boundary before it reaches
   storage. Never leak credentials or raw database URLs in error messages or logs. Internal error
   details are logged via `tracing` for operators (with secrets redacted) and never returned to
   callers.

5. **Async discipline.** No blocking I/O inside async tasks. Use tokio primitives, not
   `std::thread::sleep`. Hold database transactions across `.await` only where atomicity requires
   it, and never hold a `MutexGuard` across `.await` (denied by lint).

6. **Configuration goes through typed config modules.** Production code reads `std::env::var`
   only in `ma-server::config`, the `ma-worker` config/CLI boundary, and
   `ma-worker-launcher::config` (`env_lookup`); tests may read their required test variables with
   a file-level `clippy::disallowed_methods` allow. Every env variable read by code must be
   documented in `.env.example` (`scripts/check-env-example.sh` enforces this).

7. **Never commit secrets.** `.env` is gitignored. Test fixtures use synthetic values and are
   allowlisted narrowly in `.gitleaks.toml` with a reason.

8. **Validate before review.** Run `make check`; run `make deny` when dependencies change; run
   `make coverage` when adding executable code paths. CI (`.github/workflows/ci.yml`) is the merge
   gate: PR fast tier runs `repo-checks`, `build-server`, `fmt`, `clippy`, `docs`, `deny`,
   `secrets`, and no-database `test-unit`; nightly/main/tag full tier runs
   `sdk-compat-typescript`, `sdk-compat-clients`, `sdk-compat-tier2`, `official-worker-compat`,
   `s3-integration`, `container-sandbox-docker-api`, `docker-build`, Postgres `test`, and
   `coverage`; tag-only `release-check` runs before `release-gate`.

9. **Commits are imperative and scope-prefixed.** Subjects take the form
   `<scope>: <description>`, where `<scope>` is a workspace crate (`ma-server: add readiness
   probe`) or one of the repository scopes `docs`, `ci`, `test`, `deploy`, `charts`, `scripts`,
   and `repo`; comma-separated scopes are accepted for cross-crate changes.
   `scripts/check-conventional-commits.py` enforces this in the `repo-checks` job. Bodies
   explain why and call out follow-ups. Never write internal hostnames, private repository names,
   customer names, personal paths, credentials, or AI session links into files or commit messages.

10. **Schema and contract changes travel together.** A change to `migrations/` or a wire type updates
    the owning code, tests, and docs in the same commit. Migrations are append-only once committed.

11. **Execution model is fixed by ADR 0001.** The server runs the agent loop and dispatches tool
    calls; environment workers execute tools and hydrate session resources over the official
    Environment Work protocol. Do not move the agent loop into the worker, add a custom tunnel, or
    put deployment-only settings into public API shapes without a superseding ADR.

12. **Cross-cutting decisions need an ADR.** A change to the wire contract, the worker protocol, the
    database schema, authentication or fencing, execution placement, crate boundaries, or a
    security-relevant dependency starts with an ADR under `docs/adr/`. Accepted ADRs are immutable;
    supersede them with a new ADR.

13. **Workspace isolation is mandatory.** Every workspace-owned table carries `workspace_id` and
    every query filters by the authenticated workspace; cross-workspace access returns
    `404 not_found_error`. New tables and routes need an isolation test.

14. **Secrets and sandboxes follow ADR 0003/0005/0006/0009.** Vault credentials are encrypted with
    the workspace envelope helper and KMS trait; bearer credentials (workspace API keys,
    environment keys, session tokens) are stored as hashes and shown in plaintext only once at
    issuance. Plaintext secrets are never logged, emitted in events, or placed in sandbox files.
    The local subprocess sandbox is for development and tests only; production requires an
    isolation provider and is refused otherwise.

15. **Complexity and maintainability ratchets are enforced in CI.**
    - New production `.rs` files must stay at or under 500 lines and new test `.rs` files at or
      under 800 lines; grandfathered files in `scripts/complexity-baseline.json` may shrink but
      never grow (`scripts/check-complexity-ratchet.py`).
    - Production functions must satisfy `clippy::too_many_lines` (<= 150) and
      `clippy::cognitive_complexity` (<= 25); new process-global `OnceLock`/`LazyLock` singletons
      are denied by `clippy::disallowed_types`. Existing exceptions are ratcheted and must not grow.
    - Controlled external dependencies (`opencode-ai`, `sqlx`, `rmcp`, `bollard`, `axum`) and
      workspace crate edges stay within the fail-closed matrix in
      `scripts/check-dependency-hygiene.py`.
    - Follow the Rule of Three: once a test mock, SQL fragment, or helper reaches a third copy,
      extract it into a shared module instead of duplicating it. Add new integration tests to
      existing suites rather than adding new top-level `crates/*/tests/*.rs` binaries.

16. **Development-phase compatibility rule.** During active development, new commits default to
    **no backward compatibility for previous code or implementations**: replace obsolete code
    directly instead of adding shims, aliases, dual runtimes, rollout flags, deprecated fallbacks,
    or legacy adapters, unless the user explicitly requests compatibility. Delete obsolete code
    and update every caller, test, and owning document in the same change. Rule 2's Anthropic
    compatibility contract is a current external wire contract, not an exception for preserving
    legacy internal code.

## Testing standards

- Unit tests live next to the code (`#[cfg(test)] mod tests`); integration tests live under
  `crates/<crate>/tests/`.
- Tests must be deterministic and isolated. Never synchronize with `sleep`; drive time and
  concurrency through explicit channels or injected clocks.
- Every behavior change adds or updates a test that would fail without the change. Prefer asserting
  observable contracts (HTTP status, JSON envelope, state transitions) over implementation details.
- Database tests follow [`docs/testing.md`](docs/testing.md): new tests use a freshly bootstrapped
  unique workspace per test; `#[sqlx::test]` is not currently used and `DATABASE_URL` is reserved
  for its future adoption. The connectivity test requires `MA_DATABASE_URL`. Database tests fail
  rather than skip when the variable is missing; `make test` runs the unit, contract, and
  sandbox-conformance targets when `MA_DATABASE_URL` is unset, and CI always sets both variables.
- Unit suites pass offline and without a database.
