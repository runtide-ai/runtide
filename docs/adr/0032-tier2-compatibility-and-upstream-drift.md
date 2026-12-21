# ADR 0032: Tier 2 compatibility, upstream drift, and release labeling

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0007](0007-compatibility-acceptance-and-release.md), [ADR 0009](0009-provisioning-and-clarifications.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0029](0029-deployments-and-models-api.md), [ADR 0031](0031-security-hardening-for-1.0.md)
- **Supersedes**: [ADR 0014](0014-pre-1.0-release-policy.md) clauses 2 and 3 and their deferral consequences (Tier 2 SDK smokes and scheduled upstream drift)
- **Amended by**: [ADR 0052](0052-upstream-drift-fallback-and-release-automation.md) (scheduled workflow uses `--skip-openapi` when `RUNTIDE_UPSTREAM_OPENAPI_URL` is unset; live drift status is reported by the workflow run)

## Context

ADR 0014 deferred Tier 2 official SDK smokes (C#, Ruby, PHP) and the scheduled upstream spec/SDK
drift job before 1.0 because neither existed in the repository. Both are now implemented:

- `compat/csharp`, `compat/ruby`, and `compat/php` contain official SDK smokes pinned in
  `spec/pins.md` to `Anthropic` 13.22.0, `anthropic` 2.22.0, and `anthropic-ai/sdk` 1.22.0.
- `.github/workflows/ci.yml` runs the `sdk-compat-tier2` matrix and `release-gate` requires it.
- `scripts/check-pins.py` verifies the Tier 2 pins against manifests and verifies the CI matrix and
  `release-gate` wiring.
- `.github/workflows/upstream-drift.yml` and `scripts/check-upstream-drift.py` run on a schedule and
  manual dispatch, compare pinned SDKs with live registries, and compare the pinned OpenAPI SHA-256
  with a configured upstream URL.
- `release-publish` labels `0.x` release notes as a development preview and marks `0.x`/prerelease
  versions as pre-releases. That labeling must remain version-scoped, while stable releases need
  normal notes and normal release status.

## Decision

1. **Tier 2 SDKs are required merge and release gates.** Every pull request and `v*` tag requires
   the `sdk-compat-tier2` CI matrix for C#, Ruby, and PHP alongside the Tier 1 client SDK and
   official worker matrices. `release-gate` lists `sdk-compat-tier2` in `needs`, so a tag cannot
   pass without it. Pins are `Anthropic` 13.22.0 (NuGet), `anthropic` 2.22.0 (RubyGems), and
   `anthropic-ai/sdk` 1.22.0 (Packagist), recorded in `spec/pins.md` and enforced by
   `scripts/check-pins.py`.
2. **Pin verification covers Tier 1, Tier 2, `ant`, MinIO, and CI wiring.** `scripts/check-pins.py`
   verifies all pinned SDK versions against `compat/` manifests/lockfiles, the `ant` CLI version
   against `compat/worker/ant` and CI, the MinIO digest against `docker-compose.yml` and CI, and
   that CI references `compat/{csharp,ruby,php}`, defines `sdk-compat-tier2`, and requires it from
   `release-gate`.
3. **Scheduled upstream drift is implemented and fail-closed.** `.github/workflows/upstream-drift.yml`
   runs weekly (`17 6 * * 1`) and on `workflow_dispatch`, executing
   `python3 scripts/check-upstream-drift.py` and publishing its report to the job summary. The
   script compares every pinned official SDK with live npm/PyPI/Go proxy/Maven/NuGet/RubyGems/
   Packagist metadata and compares the pinned OpenAPI SHA-256 with the URL in
   `RUNTIDE_UPSTREAM_OPENAPI_URL` (optional bearer token `RUNTIDE_UPSTREAM_OPENAPI_TOKEN`). A
   configured source that cannot be fetched, or an unset OpenAPI URL, fails the run instead of
   silently passing, and any reported drift also exits non-zero; `--skip-openapi` is for explicit
   local SDK-only runs and is not used in CI. Registry URL overrides (`RUNTIDE_UPSTREAM_*_URL`)
   support mirrors and offline tests.
4. **Drift reporting is not a claim that pins are current.** The live drift report currently shows
   upstream Tier 1 version drift for TypeScript, Python, and Java. Documentation and release notes
   must not describe pinned versions as current; updating pins is a separate repository change that
   updates `spec/pins.md`, compat manifests/lockfiles, fixtures, and compatibility notes.
5. **Release labeling distinguishes pre-1.0/prerelease from stable.** `release-publish` prefixes
   release notes with the development-preview warning for versions matching `0.*` and passes
   `--prerelease` for versions matching `0.*` or containing a prerelease suffix. Stable versions
   (`1.0`+) use the changelog as release notes without the pre-1.0 label and are published as
   normal releases. This labeling does not override the production-acceptance blockers in
   `docs/release-checklist.md`: pre-1.0 artifacts remain development previews until target
   deployment/upgrade/restore/sandbox evidence and an external security review are recorded.

## Consequences

- ADR 0014 clauses 2 and 3 are superseded; its clauses 1 and 4 and its Tier 1 gate requirement
  remain in force. This ADR does not edit the accepted body of ADR 0014.
- `docs/compatibility.md`, `docs/testing.md`, `docs/release-checklist.md`, `README.md`, and
  `docs/roadmap.md` describe Tier 2 and upstream drift as present CI gates/workflows rather than
  deferred items.
- A `v*` tag cannot pass without C#, Ruby, and PHP smokes; the weekly drift workflow surfaces
  upstream changes without automatically changing pins.
- The external OpenAPI drift check requires repository configuration (`RUNTIDE_UPSTREAM_OPENAPI_URL`)
  because Anthropic does not publish the Managed Agents OpenAPI at a stable public URL; missing
  configuration fails the workflow by design.

## Rejected alternatives

- **Keep the ADR 0014 deferral after implementing the gates.** Rejected: documentation and release
  policy would contradict the workflow that actually gates releases.
- **Make the drift job warning-only.** Rejected: missing or unreachable upstream sources would look
  like "no drift"; failing closed makes configuration and network failures visible.
- **Let drift automatically update pins.** Rejected: pin updates can change wire expectations and
  must update fixtures, compatibility notes, and tests deliberately.
- **Label all releases as pre-1.0 development previews.** Rejected: stable releases need normal
  release notes; development-preview/prerelease labeling is version-scoped while production
  readiness remains governed by the recorded acceptance evidence.
