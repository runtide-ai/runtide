# ADR 0007: Compatibility acceptance matrix and release policy

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0002](0002-wire-contract-and-conventions.md)
- **Amended by**: [ADR 0010](0010-credential-dispatch-and-idempotency.md) (compatibility jobs land with the phase that introduces the surface), [ADR 0014](0014-pre-1.0-release-policy.md) (Tier 2 SDK smokes and scheduled upstream drift deferred before 1.0), [ADR 0032](0032-tier2-compatibility-and-upstream-drift.md) (Tier 2 SDK smokes implemented and required by the release gate; scheduled upstream drift implemented as a weekly/manual workflow)

## Context

The product targets industry-wide adoption. Compatibility claims must be backed by executable
acceptance tests against official clients and workers, not by prose. Releases need predictable
versioning, upgrade paths, and a security disclosure process.

## Decision

### Compatibility acceptance matrix

- Pinned spec and SDK versions live in `spec/pins.md`; the pinned Anthropic OpenAPI snapshot is
  stored under `spec/anthropic/`.
- **Tier 1, required on every pull request and release**: official SDKs for Python, TypeScript,
  Go, and Java exercise the core client flows (resources CRUD, session create/events/SSE,
  idempotent retries, error envelopes, file upload/download) against a local server.
- **Tier 1 worker acceptance**: unmodified official Python, TypeScript, and Go
  `EnvironmentWorker` helpers, plus the official `ant` CLI, claim work and execute tools against
  the local server.
- Tier 2, required before each release: official C#, Ruby, and PHP SDKs run the core contract
  smoke suite. Any other officially maintained SDK joins Tier 2 when added to `spec/pins.md`.
- Jobs are introduced with the milestone that first serves the surface (client SDK gates with the
  control-plane resources, worker matrix gates with the work queue, per ADR 0010); once introduced, they are required on every PR and release.
- A scheduled job diffs upstream spec/SDK changes and reports drift; failures are triaged into
  code changes or recorded deltas in `docs/compatibility.md`.

### Strictness and deltas

- Managed Agents endpoints require the `managed-agents-2026-04-01` beta header.
- Unsupported execution-affecting configuration is rejected with `400`, never ignored.
- Every deliberate difference from Anthropic's published behavior is listed in
  `docs/compatibility.md` with rationale. No delta is implicit.

### Release and security policy

- Semantic versioning. Pre-1.0 releases may change internals; 1.0 is gated on the release gates in
  `docs/roadmap.md`.
- `CHANGELOG.md` follows Keep a Changelog; breaking changes include an upgrade guide. Deprecations
  are announced at least one minor release ahead with the replacement documented.
- Supported versions (Postgres, Rust toolchain, Kubernetes) are published per release.
- `SECURITY.md` defines private disclosure; releases publish an SBOM, signed source tags, and
  signed container images. Dependency advisories are checked in CI by cargo-deny.

### Surface evolution

- After the core surface, extend to the remaining Managed Agents resources in roadmap order
  (`models`, `deployments`/`deployment_runs`, `dreams`, `tunnels`, `user_profiles`).
- The stateless `/v1/messages` API remains out of scope. OpenAI Agents API compatibility is a
  separate product decision requiring its own ADR; it does not ship as part of Managed Agents
  compatibility.

## Consequences

- CI gains SDK matrix jobs; each failure is a real compatibility bug, not a test tolerance to
  loosen silently.
- Every release runs the Tier 2 and worker matrix and records the pinned versions tested.
- Compatibility docs and conformance register are part of release notes.

## Rejected alternatives

- **Testing only Python/TypeScript.** Cheap, but cannot support an industry-wide compatibility
  claim.
- **Testing only our own client.** Proves nothing about external compatibility.
- **Shipping 1.0 without deprecation/security/upgrade policy.** Invites avoidable breaking upgrades
  and security mishandling.
