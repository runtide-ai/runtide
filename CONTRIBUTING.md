# Contributing

Read [`AGENTS.md`](AGENTS.md) first; it holds the engineering rules and hard constraints.

## Setup

1. Install Rust 1.100.1 (`rustup` reads `rust-toolchain.toml` automatically).
2. Install the repository hooks: `make hooks`.
3. Optionally install tooling used by extra gates: `cargo install cargo-deny cargo-llvm-cov`.
4. Start local Postgres: `make db-up`. Copy `.env.example` to `.env` and export its variables.

## Validation

Before sending a change, run:

```bash
make check    # formatting, clippy, tests, rustdoc, license headers, env docs
make deny     # when dependencies changed
make coverage # when executable paths changed
```

CI runs the same commands plus secret scanning.

## Commits and pull requests

- Commit subjects are imperative and scope-prefixed, taking the form `<scope>: <description>`, e.g.
  `ma-store: add idempotency query` or `docs: document readiness probe`. The scope is a workspace
  crate or one of the repository scopes `docs`, `ci`, `test`, `deploy`, `charts`, `scripts`, and
  `repo`; comma-separated scopes are accepted for cross-crate changes.
- Keep each pull request to one logical change and fill in the template.
- Update `docs/` in the same change when behavior or a contract changes. Anything deferred belongs in
  `docs/roadmap.md`.
