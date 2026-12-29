# ADR 0073: `ma-server` crate split into runtime, HTTP, and admin crates

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [AGENTS.md](../../AGENTS.md) rule 12, [ADR 0001](0001-official-worker-compatibility.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0062](0062-minimal-dream-executor.md), [ADR 0067](0067-environment-worker-auto-launch.md), [`docs/design/server-runtime-split.md`](../design/server-runtime-split.md)
- **Amended by**: [ADR 0075](0075-runtime-owned-configuration-and-diagnostics.md) (configuration, wiring, state, and shared diagnostics ownership)
- **Implementation note**: Phase 2 landed: all three crates exist. `ma-runtime` owns config, wiring, state, doctor diagnostics, harness, dream executor, MCP OAuth, metrics, logging/observability, isolation/fence monitoring, render, session fan-out, deployments/scheduler, and worker presence sweep core; its production dependency graph contains no `axum` (`axum`/`sqlx` are dev-only for existing runtime tests). `ma-http` owns authz, router, handlers, middleware, error/extract, and launcher operations; `ma-admin` owns CLI commands and startup parsing; `ma-server` is the composition root (`main`, `serve`, `serve_runtime`) plus the metric-recording presence-sweep wrapper, and re-exports shared modules for existing consumers/tests. Dependency-hygiene, complexity, inline-test, coverage, and `AGENTS.md` maps are updated; `cargo tree -p ma-runtime` shows no `axum`.
- **Timing data (2026-12-28, warm incremental, macOS arm64, debug profile)**: before split (`f505150`) touching `ma-server/src/router.rs` → `cargo check -p ma-server` 3.96 s, touching `harness/mod.rs` → 3.59 s, touching `lib.rs` → `cargo test -p ma-server --lib --no-run` 18.08 s, lib tests 325 passed in 5.09 s. After split (`6b19875`) touching `ma-http/src/router.rs` → `cargo check -p ma-http` 1.90 s, touching `ma-runtime/src/harness/mod.rs` → `cargo check -p ma-runtime` 1.78 s, touching `ma-server/src/lib.rs` → `cargo check -p ma-server` 4.78 s; incremental lib test builds: `ma-runtime` 7.60 s, `ma-http` 20.38 s, `ma-admin` 7.25 s; lib test execution: `ma-runtime` 288 passed in 1.03 s, `ma-http` 77 passed in 5.05 s, `ma-admin` 9 passed in 0.01 s. HTTP test compilation itself remained ~20 s (handlers are cohesive), while runtime and admin crates now rebuild independently of HTTP changes.

## Context

`ma-server` currently owns four unrelated responsibilities in one crate: HTTP routing and
middleware, server-side harness dispatch and recovery, MCP/web/outcome/dream background runtimes,
and admin CLI/doctor/bootstrap. `ma-server` is the largest crate in the workspace and its test
surface dominates incremental link and CI time. A crate boundary also matters for dependency
discipline: `axum` is currently reachable by every runtime module even though scheduler, lease,
fencing, and background-task logic do not serve HTTP.

The repository already enforces crate dependency direction and controlled dependencies in
`scripts/check-dependency-hygiene.py`. Moving runtime code out of `ma-server` without a decision
would either violate that fail-closed matrix or invent a second convention. Background tasks are
supervised inside `serve_runtime`, but their mutual-exclusion evidence (row lock, lease key, or
single-writer assumption) is not stated in one place, which makes a split unsafe to review.

## Decision

Split `ma-server` along its existing seams into four crates, with no wire, schema, or behavior
change:

- **`ma-runtime`**: server-side execution and background runtimes. Owns the harness dispatcher and
  `harness/*`, MCP runtime, web runtime, outcome evaluation, subagents, dream executor, fence
  monitor, deployment scheduler worker, worker-launch presence sweep, and maintenance loops. It
  depends on `ma-api`, `ma-domain`, `ma-store`, `ma-harness`, `ma-provider`, and `ma-tls`; it
  **must not** depend on `axum`.
- **`ma-http`**: axum router, handlers, middleware, rendering, SSE, and HTTP probes. It depends on
  `ma-store` and `ma-runtime` (plus the same wire/domain/harness crates as needed), and exposes
  router construction to the composition crate.
- **`ma-admin`**: CLI subcommands (`migrate`, `validate-constraints`, `replay-tombstones`,
  `bootstrap`, `api-key`, `env-key`, `workspace`, `doctor`, `config`), reusing `ma-store` and
  `ma-server` configuration without importing HTTP handlers.
- **`ma-server`**: composition root only: typed configuration, wiring, startup/assembly, and the
  `main` binary. It selects adapters and starts `ma-runtime` tasks and the `ma-http` server.

Dependency direction is one-way: `ma-http` and `ma-admin` depend on `ma-runtime`/`ma-store`;
`ma-runtime` never depends on `ma-http` or `ma-server`. `scripts/check-dependency-hygiene.py`
is updated in the same change that creates each crate, and `cargo check -p ma-runtime` must not
compile `axum`.

Every background task owned by the split is recorded in
[`docs/design/server-runtime-split.md`](../design/server-runtime-split.md) with its cadence,
writes, mutual-exclusion mechanism (lease key, row lock, or explicitly multi-replica idempotent
work), and enable/disable switch. Cross-module transactions are collapsed into explicit `ma-store`
operations before moving code; modules do not open sibling transactions.

## Consequences

- **Easier**: HTTP changes no longer recompile runtime tests; `axum` and handler types are
  unavailable to scheduler/lease code by construction; dependency hygiene can enforce the split.
- **Harder**: crate extraction requires moving modules and updating visibility, test binaries,
  the dependency-hygiene matrix, and `AGENTS.md`'s repo map in lockstep. The composition crate must
  remain thin so the split does not recreate a god crate.
- **Unchanged**: public HTTP routes, error envelopes, DB schema, lease/fencing semantics, and
  runtime behavior. Existing integration tests move with the crate that owns their endpoint.
- **Out of scope**: splitting files under the 500-line ratchet, changing `ma-store` module
  structure, adding a second event bus, or moving the agent loop into workers (ADR 0001).

## Rejected alternatives

- **Keep one crate and only reorganize directories**: does not remove `axum` from runtime
  dependencies or let CI compile/test runtime code independently.
- **Split by resource group (one crate per endpoint family)**: multiplies crate boilerplate,
  registry edges, and test binaries without isolating the runtime/HTTP boundary.
- **Move background tasks to a separate process or queue**: changes the execution model and
  lease/transaction semantics; out of scope for a structural refactor.

## Acceptance

- `cargo check -p ma-runtime` succeeds without `axum` in its dependency graph.
- `scripts/check-dependency-hygiene.py` encodes the new crate edges and passes.
- Each background task in `serve_runtime` has a row in the design inventory and its owning crate.
- Before/after incremental compile and test timings are recorded in the implementation note.
