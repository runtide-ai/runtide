# Pinned upstream contract

| Item | Version / digest |
| --- | --- |
| Anthropic OpenAPI snapshot | `spec/anthropic/openapi.json` |
| Anthropic OpenAPI SHA-256 | `a97790bd7f185213830f19daf7392c9c1390be8811d507417398a0bf519e20f5` |
| Upstream source | Anthropic beta Managed Agents OpenAPI published by Stainless |
| `@anthropic-ai/sdk` (TypeScript) | `1.21.0` |
| `anthropic` (Python) | `0.125.0` |
| `anthropic-sdk-go` (Go) | `v1.84.0` |
| `anthropic-java` (Java) | `3.22.0` |
| `Anthropic` (C#) | `13.22.0` |
| `anthropic` (Ruby) | `2.22.0` |
| `anthropic-ai/sdk` (PHP) | `1.22.0` |
| `anthropic-cli` (`ant`) | `v2.20.0` |
| MinIO image | `bitnamilegacy/minio:latest@sha256:451fe6858cb770cc9d0e77ba811ce287420f781c7c1b806a386f6896471a349c` |

The snapshot is immutable. Updating the snapshot requires a PR that also updates this file,
fixtures, and any compatibility decisions. `python3 scripts/check-pins.py` (run in
`make spec-check` and CI `repo-checks`) verifies that the pinned Tier 1 and Tier 2 SDKs, `ant` CLI,
and MinIO image values match the manifests and workflow references under `compat/`,
`docker-compose.yml`, and `.github/workflows/ci.yml`; updating a pin requires updating this file
and the manifests together.

Tier 2 C# (NuGet `Anthropic`), Ruby (RubyGems `anthropic`), and PHP (Packagist
`anthropic-ai/sdk`) SDK smokes run in CI `sdk-compat-tier2` and are required by `release-gate`.
The scheduled and manually dispatchable `.github/workflows/upstream-drift.yml` job runs
`python3 scripts/check-upstream-drift.py` to compare the published official SDK releases and the
latest `anthropic-cli` (`ant`) GitHub release against these pins and the upstream OpenAPI digest
against `Anthropic OpenAPI SHA-256`. Anthropic does not
publish the Managed Agents OpenAPI at a stable public URL: set `RUNTIDE_UPSTREAM_OPENAPI_URL` (and
optional bearer token `RUNTIDE_UPSTREAM_OPENAPI_TOKEN`) to the upstream snapshot URL, for example in
repository variables. When the URL is unset, the scheduled workflow runs the SDK registry check with
`--skip-openapi` and records OpenAPI as skipped; a configured OpenAPI URL or SDK registry that cannot
be fetched still fails the job.

Fixtures under `spec/fixtures/` are hand-reviewed request and response samples used by the
contract tests in `crates/ma-api/tests/contract.rs`.
