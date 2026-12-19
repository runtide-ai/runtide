# ADR 0028: Shared crypto-provider initialization crate

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0005](0005-storage-secrets-and-migrations.md)

## Context

The workspace builds `rustls` with the `ring` provider but not its process-wide default feature.
`ma-store`, `ma-harness`, `ma-server`, and `ma-worker` each carried a nearly identical
`ensure_crypto_provider` helper using a local `Once` and calling `install_default`. Duplicating
security initialization across crates made crate boundaries and provider-selection behavior
inconsistent, and a new crate or test could silently install a different provider or omit
initialization.

## Decision

- Add a leaf workspace crate `ma-tls` whose only responsibility is
  `ensure_crypto_provider()`: one process-wide `Once`, installing rustls' `ring` provider.
- `ma-store`, `ma-harness`, `ma-server`, and `ma-worker` depend on `ma-tls` and call the shared
  helper instead of defining local copies. `ma-tls` depends only on `rustls`; `ma-api` and
  `ma-domain` remain dependency-free leaves.
- The dependency hygiene gate enforces that `install_default(` occurs only in
  `crates/ma-tls/src` and that workspace crate dependency direction stays within the architecture
  rules.
- `ma-provider` keeps its explicit `rustls::ClientConfig` construction using the ring provider
  (it needs the provider object, not process-default installation) and does not depend on `ma-tls`.

## Consequences

- Provider initialization is consistent across all runtime crates and easier to audit; adding a
  new runtime crate has one obvious helper to depend on.
- The workspace adds one small leaf crate and its coverage configuration; unrelated crates do not
  gain a new transitive runtime dependency beyond `rustls`.
- Crate-boundary changes require this ADR and must update `docs/architecture.md`.

## Rejected alternatives

- **Keep per-crate `Once` helpers.** Accepts repeated security-sensitive initialization and allows
  drift in provider selection or error handling.
- **Put the helper in `ma-api` or `ma-domain`.** Those crates are pure wire/domain leaves and must
  not gain TLS/runtime dependencies.
- **Enable rustls' process-wide default feature.** Provider selection would depend on feature
  unification across crates and could silently change when dependencies change.
