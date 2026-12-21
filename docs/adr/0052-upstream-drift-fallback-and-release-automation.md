# ADR 0052: Upstream drift fallback and release automation

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0032](0032-tier2-compatibility-and-upstream-drift.md)
- **Amends**: [ADR 0014](0014-pre-1.0-release-policy.md) clause 5 (release automation), [ADR 0032](0032-tier2-compatibility-and-upstream-drift.md) clause 3 (scheduled upstream drift fallback)

## Context

ADR 0014 recorded external signing, container image publication, and SBOM publication as manual
operator checklist items, and ADR 0032 stated that the scheduled upstream drift workflow fails
when `RUNTIDE_UPSTREAM_OPENAPI_URL` is unset and does not use `--skip-openapi` in CI.
The repository now automates both: the weekly drift workflow has an explicit SDK-only fallback when
the OpenAPI source is not configured, and the tagged release workflow generates the SBOM, builds
and publishes the container image, writes checksums, and runs signing when repository secrets are
configured; the manually dispatched binary attach workflow refreshes release checksums and
signatures for existing assets. This ADR records the implemented behavior so the release and drift
policies describe what actually runs.

## Decision

1. **Scheduled drift workflow uses a recorded OpenAPI skip fallback.** In
   `.github/workflows/upstream-drift.yml`, when `RUNTIDE_UPSTREAM_OPENAPI_URL` is unset the
   workflow invokes `scripts/check-upstream-drift.py --skip-openapi`. The script still runs all
   pinned official SDK and CLI checks and records the Anthropic OpenAPI snapshot check as
   `SKIPPED`; the weekly workflow succeeds if those checks pass instead of failing solely because
   the optional upstream URL is unconfigured. Running `scripts/check-upstream-drift.py` directly
   without `--skip-openapi` remains fail-closed when the URL is unset. When the URL is configured
   but unreachable, or when any SDK or OpenAPI drift is detected, the script still exits non-zero
   and fails the workflow.
2. **Tagged releases automate artifacts, image publication, and conditional signing.** On `v*` tag
   pushes, `.github/workflows/ci.yml` runs `release-gate`, `release-binaries`, and then
   `release-publish`. `release-binaries` builds the per-target binary archives and uploads them as
   workflow artifacts; its `attach` job runs only on `workflow_dispatch`, where it downloads the
   existing release assets, regenerates `SHA256SUMS`, conditionally signs with cosign/GPG, and
   uploads the results to the existing release. `release-publish` downloads those binary
   artifacts, verifies the tag against `Cargo.toml`, generates the CycloneDX SBOM
   (`dist/sbom.cdx.json`), `NOTICE`, changelog, and pins metadata, builds and pushes the container
   image with tag and commit-SHA tags while recording its digest, writes `SHA256SUMS` and
   conditionally signs the release artifacts (`dist/*`) and image digest through
   `scripts/release-sign.sh` and `cosign` when the corresponding repository secrets
   (`COSIGN_PRIVATE_KEY`, `COSIGN_PASSWORD`, `SIGN_KEYLESS`, `GPG_PRIVATE_KEY`, `GPG_KEY_ID`) are
   configured, and publishes the GitHub release. Unconfigured signing is recorded as skipped rather
   than claimed as signed.
3. **Operator configuration stays manual.** Provisioning repository secrets for signing and
   setting `RUNTIDE_UPSTREAM_OPENAPI_URL` (plus `RUNTIDE_UPSTREAM_OPENAPI_TOKEN` when required)
   remain manual operator steps; CI does not create keys or enable signing on its own. Release
   verification still checks the published image digest, SBOM, checksums, and any signatures per
   `docs/release-checklist.md`.

## Consequences

- The weekly upstream drift workflow stays green on SDK checks when the optional live OpenAPI URL
  is absent, while the OpenAPI omission is visible as `SKIPPED` in the job summary instead of
  silently passing.
- A configured but broken upstream source or actual drift still fails the scheduled workflow.
- Tagged releases produce SBOMs, images, checksums, and optional cosign/GPG signatures without a
  manual publication step; unsigned releases remain explicitly unsigned until signing secrets are
  configured. Manually dispatching `release-binaries` reattaches rebuilt platform archives and
  refreshes checksums/signatures on an existing release.
- Accepted ADR 0032 clause 3 and ADR 0014 clause 5 bodies remain unchanged and are linked here
  through `Amended by` metadata.

## Rejected alternatives

- **Fail the weekly workflow whenever the OpenAPI URL is unset.** Keeps the workflow failing every
  week before operators configure the optional URL, while SDK drift still gets checked.
- **Default `--skip-openapi` inside the script.** Hides a missing OpenAPI source during direct
  runs; the explicit flag keeps the script fail-closed by default.
- **Treat unconfigured signing as verified.** Misrepresents unsigned artifacts; skipping with an
  explicit message keeps the release state honest until secrets are provisioned.
- **Automate signing-key provisioning in CI.** Expands CI access to key material and removes the
  operator decision; keys stay manual repository configuration.
