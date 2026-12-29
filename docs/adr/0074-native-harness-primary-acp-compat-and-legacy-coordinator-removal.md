# ADR 0074: `native@1` as primary harness, ACP compatibility boundary, and legacy coordinator removal

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0037](0037-standard-zed-acp-v1-driver.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [ADR 0072](0072-multiagent-20261001-and-inline-subagents.md), [`docs/compatibility.md`](../compatibility.md), [`docs/versioning.md`](../versioning.md)

## Context

Runtide runs two Lane A harness paths: the built-in `native@1` driver and external Zed ACP
drivers configured through `MA_ACP_HARNESSES_JSON`. Platform features—multiagent subagents,
server-side web tools, outcome evaluation, MCP tools/exposure, compaction, steering, dreaming,
deployments—have been implemented only in `native@1`; ACP configuration already rejects
capabilities it does not support. Without an explicit split, every platform feature appears to
carry two implementation costs and users cannot tell which driver supports what.

Separately, legacy `multiagent.type = "coordinator"` rows are still readable as historical
immutable agent versions/session snapshots while create/update reject them and execution fails
closed (ADR 0072). Rule 16 of the repository asks for direct replacement during active
development, so a permanent read-only legacy path needs an explicit removal version and no new
compatibility branches.

## Decision

### 1. `native@1` is the primary harness

- New server-side platform capabilities (worker tool dispatch, custom tools, confirmation,
  MCP tools/exposure, multiagent/subagents, compaction, steering, outcome evaluation, web tools,
  dreaming, deployments) land only in `native@1` unless a future ADR explicitly extends the
  compatibility boundary.
- External ACP drivers are a **compatibility layer for third-party agent runtimes**, advertising
  only `server_loop=true` and optional `interrupt=true`. All other capabilities are rejected at
  configuration time (`400 invalid_request_error`) rather than silently accepted or ignored.
- ACP drivers receive no new Runtide platform features, no `HarnessHost` extensions beyond the
  existing Lane A contract, and no driver-specific HTTP routes. Their supported/unsupported
  capability matrix is maintained in [`docs/compatibility.md`](../compatibility.md#harness-execution-tiers).
- Existing ACP driver configuration (`MA_ACP_HARNESSES_JSON`), registration, and the `native@1`
  built-in descriptor remain wire-compatible.

### 2. Legacy `coordinator` rows are removed in `0.3.0`

- Until `0.3.0`, historical `agent_versions.config` and `sessions.agent_snapshot` rows carrying
  `multiagent.type = "coordinator"` remain readable read-only so audit/history endpoints return
  stored versions unchanged. Session creation and harness execution admission continue to fail
  closed. **No new read-only compatibility branch may be added.**
- The `0.3.0` release removes that read-only path: a cleanup migration/script rewrites or removes
  stored legacy coordinator rows per the upgrade guide, and the legacy decode/validation branches
  are deleted. `CHANGELOG.md`, `docs/upgrade.md`, and `docs/compatibility.md` record the removal
  and migration steps in the release that performs it.
- This removal is a pre-1.0 breaking change handled under `docs/versioning.md`'s pre-1.0 MINOR
  policy.

## Consequences

- **Easier**: one primary harness carries platform features; ACP scope is a fixed compatibility
  contract; documentation and tests can assert unsupported ACP capabilities fail closed.
- **Harder**: users needing Runtide platform features must use `native@1`; ACP support remains
  limited to external harness turn execution. Legacy coordinator deployments must migrate before
  `0.3.0`.
- **Out of scope**: implementing Lane B in-sandbox CLI harnesses, adding new ACP capabilities, or
  changing `/v1/agents` wire shapes.

## Rejected alternatives

- **Bring ACP to feature parity for every platform capability**: duplicates the platform surface
  and expands the compatibility contract beyond a turn bridge.
- **Keep legacy coordinator read-only indefinitely**: contradicts direct replacement and keeps
  dead schema paths in every future decode/validation review.
- **Silently rewrite historical stored versions in place now**: mutates immutable agent/session
  history outside the documented `0.3.0` cleanup window.
