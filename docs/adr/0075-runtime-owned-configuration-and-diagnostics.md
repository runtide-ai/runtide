# ADR 0075: Runtime-owned configuration, wiring, state, and shared diagnostics

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0073](0073-server-runtime-http-admin-crate-split.md), [ADR 0074](0074-native-harness-primary-acp-compat-and-legacy-coordinator-removal.md), [`docs/design/server-runtime-split.md`](../design/server-runtime-split.md)
- **Amends**: [ADR 0073](0073-server-runtime-http-admin-crate-split.md) (clarifies the crate ownership of typed configuration, wiring, state, and doctor diagnostics after the dependency split; the runtime/HTTP/admin boundary and `axum`-free runtime rule are unchanged)

## Context

ADR 0073 named `ma-server` as the owner of typed configuration and wiring while also requiring
`ma-runtime` to own harness, background runtimes, and lease/fencing logic. In implementation,
those responsibilities form one strongly connected component:

- `config/` owns typed settings and `config check` rows, and its tests exercise `doctor` and
  `wiring`;
- `wiring.rs` constructs `AppState` from configuration, secrets, KMS/blob adapters, models, and
  runtime registries;
- `state.rs` is consumed by the HTTP router, runtime dispatchers, and admin diagnostics;
- `doctor` diagnostics validate configuration, wiring, and database readiness and are invoked by
  both `config` tests and the `ma-admin` CLI.

Keeping those modules in `ma-server` would make `ma-runtime`, `ma-http`, and `ma-admin` depend on
the composition crate, creating a package cycle or duplicating configuration types. The split
therefore places these shared modules in `ma-runtime` and keeps `ma-server` as the composition
root.

## Decision

Record the actual ownership as the accepted contract:

- **`ma-runtime`** owns typed configuration (`config/`, `runtime_settings/`), `wiring.rs`,
  `state.rs`, shared `doctor` diagnostics, logging/observability, and runtime modules. Its
  production dependency graph must not contain `axum`; its dependencies are limited to the wire,
  domain, store, harness, provider, and TLS crates plus workspace utilities.
- **`ma-admin`** owns CLI commands, bootstrap/migrate/replay entry points, admin HTTP client
  commands, and startup argument parsing. It depends on `ma-runtime` for configuration, wiring, and
  diagnostics; `doctor` command implementation is a `ma-admin` CLI wrapper over the shared
  `ma_runtime::doctor` diagnostics.
- **`ma-http`** owns the Axum router, handlers, middleware, error envelope/extraction, authz, and
  launcher operations. It depends on `ma-runtime` and re-exports runtime modules needed by its
  request pipeline.
- **`ma-server`** owns only composition (`main`, `serve`, `serve_runtime` assembly) and the
  metric-recording presence-sweep wrapper. Its root re-exports exist so existing integration tests
  and the binary can consume the split crates; they are composition exports, not duplicate
  implementations.
- Moving configuration, wiring, or diagnostics to another crate requires a new ADR because it
  changes this dependency cycle boundary and the `scripts/check-dependency-hygiene.py` matrix.

## Consequences

- **Easier**: `ma-runtime`, `ma-http`, and `ma-admin` can compile and test without depending on
  `ma-server`; configuration and diagnostics are shared by runtime behavior, HTTP context, and the
  admin CLI without cyclic crate edges.
- **Harder**: configuration and diagnostics are no longer physically located in the composition
  crate, so contributors must follow the ownership table in
  [`docs/design/server-runtime-split.md`](../design/server-runtime-split.md) rather than the
  original ADR 0073 bullet layout.
- **Unchanged**: HTTP routes, error envelopes, database schema, lease/fencing semantics, and
  `ma-runtime`'s `axum`-free production graph.

## Acceptance

- `scripts/check-dependency-hygiene.py` rejects any production `axum` edge from `ma-runtime` and
  any dependency direction that bypasses `ma-runtime` toward `ma-http`/`ma-server`.
- `cargo tree -p ma-runtime --edges normal` contains no `axum`.
- `AGENTS.md` and `docs/design/server-runtime-split.md` list the same ownership boundaries.
