# Versioning and deprecation policy

Runtide follows [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html) for releases and
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) for `CHANGELOG.md`.

## Version source and release tags

- The authoritative version is `[workspace.package].version` in `Cargo.toml`. Every workspace crate
  inherits it.
- Release tags are `v<version>` (for example `v0.1.0`) and must point at the commit whose
  `Cargo.toml` version matches the tag. The `release-check` CI job enforces this.
- The Helm chart `version` and `appVersion` in `charts/runtide/Chart.yaml` track the release; the
  chart image tag defaults to `appVersion` when `image.tag` is empty.
- `spec/pins.md` records the externally tested OpenAPI snapshot, SDK, worker CLI, and image pins
  attached to a release.

## Semantic version meanings

| Change | Pre-1.0 (`0.y.z`) | 1.0 and later |
| --- | --- | --- |
| Additive API/wire fields, resources, CLI flags, env vars, chart values | MINOR (`0.y+1.0`) | MINOR |
| Backward-compatible fixes and documentation | PATCH (`0.y.z+1`) | PATCH |
| Breaking API/wire behavior, env var removal, config semantics, storage incompatibility requiring manual action | MINOR with an upgrade guide and `CHANGELOG` breaking-change entry | MAJOR |
| Internal refactors, dependency updates, test/CI changes with no observable behavior change | PATCH or unreleased | PATCH or unreleased |

Pre-1.0 releases are development previews. Breaking changes can land in a pre-1.0 MINOR release,
but every breaking change must be called out in `CHANGELOG.md` with migration steps in
[`upgrade.md`](upgrade.md). PATCH releases do not intentionally break wire compatibility, stored
data compatibility, CLI flags, environment variables, or chart values.

The wire contract and beta-header behavior follow [`compatibility.md`](compatibility.md) and the
accepted ADRs. A deliberate compatibility delta is documented there rather than implied by a
version bump.

## What counts as a public compatibility surface

- HTTP routes, request/response shapes, error envelopes, SSE frames, pagination, headers, and
  authentication behavior covered by the pinned OpenAPI snapshot and compatibility matrix.
- Documented `ma-server` and `ma-worker` CLI subcommands/flags, environment variables documented
  in `.env.example`, and log/readiness behavior described in docs.
- Postgres schema and stored ciphertext format as consumed by the migration chain and backup/restore
  runbook.
- Helm chart values documented in [`helm.md`](helm.md) and the container image contract (entrypoint,
  exposed port, non-root runtime user).
- Rust crate APIs are internal unless a crate is explicitly published as a library; current
  workspace crates are `publish = false`.

### Removal schedule for legacy coordinator rows

`multiagent.type = "coordinator"` is rejected on create/update since ADR 0072. The `0.3.0`
release removes the read-only legacy projection: migration `0080_legacy_coordinator_cleanup.sql`
rewrites stored coordinator rows to `multiagent_20261001` with `subagents`, `workflows`, and
`advisor` disabled, with migration steps in [`upgrade.md`](upgrade.md) (ADR 0074). No legacy
coordinator decode branch remains.

## Deprecation policy

- Public wire features, CLI flags, environment variables, and chart values that are being removed
  or given incompatible semantics are deprecated in a release and removed no earlier than the next
  MINOR after 1.0 (or a later pre-1.0 MINOR with an upgrade guide).
- A deprecation is recorded in `CHANGELOG.md` under `Deprecated`, names the replacement, and keeps
  the old behavior working for the deprecation window. Deprecations are announced at least one
  minor release ahead.
- Security fixes or unsafe defaults may require faster removal. Such changes are called out as
  security/breaking entries in `CHANGELOG.md` with migration steps in [`upgrade.md`](upgrade.md).
- Deprecated surfaces are removed only when the changelog and upgrade guide both list the removal
  and the replacement.

## Database and configuration evolution

- Migrations are append-only once committed. Schema changes use expand/backfill/contract so an
  older binary can survive a rolling deploy window where possible; a migration that requires a
  stop-the-world cutover is documented in [`upgrade.md`](upgrade.md).
- `ma-server migrate` is the migration entrypoint. `MA_AUTO_MIGRATE` stays `false` outside local
  development, and `/readyz` fails while the schema is behind or checksum-mismatched.
- Configuration is read through typed config modules. Every environment variable read by code is
  documented in `.env.example` and checked in CI. Omission of an optional variable keeps its
  documented default; invalid or partially configured groups (for example OIDC) fail startup with
  an explicit error rather than being ignored.

## Release artifacts

- Container images are built from the multi-stage `Dockerfile`, include `ma-server`, `ma-worker`,
  and `ma-worker-launcher`, run as non-root UID/GID `10001`, and expose port `8080`.
- Release automation generates a CycloneDX SBOM from `Cargo.lock`, writes `SHA256SUMS`, and signs
  artifacts/images when repository signing secrets are configured. See
  [`release-checklist.md`](release-checklist.md).
- `0.x` and prerelease tags are published as GitHub pre-releases, while `1.0`+ releases use normal
  notes and no pre-release flag.
- Operators deploying into production should verify their target cluster configuration and backup
  posture using the checklist in [`release-checklist.md`](release-checklist.md).
