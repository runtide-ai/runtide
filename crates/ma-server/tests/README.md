# ma-server integration tests

Top-level test files are named by API area or runtime domain rather than
delivery phase. Database-backed suites read `MA_DATABASE_URL`; the fault suites
that need isolated state create fresh temporary databases through
`tests/support/db.rs`.

## API area and runtime mapping

| Area | Test file |
| --- | --- |
| Agents, environments, files, memory stores, skills, vaults | `api_resources.rs` |
| Sessions, events, threads, session resources, SSE | `sessions_events.rs` |
| Work queue, credentials, admin endpoints | `work_queue_credentials.rs` |
| Harness turns, model loop, tool calls | `harness_turns.rs` |
| Worker tools (bash/empty/ask/replay/deterministic results), hydration, memory, git credentials, recovery, MCP | `worker_runtime/` (`main.rs` plus `support.rs`, `tools.rs`, `hydration.rs`, `memory.rs`, `git.rs`, `recovery.rs`, `mcp.rs`) |
| MCP runtime | `mcp_runtime.rs` |
| Resource policy (mount validation, GitHub URL policy) | `resource_policy.rs` |
| Identity, organization/principal/RBAC, audit-log access, OIDC, RLS | `identity_rbac.rs` |
| Retention and outbox lifecycle (deletion tombstones, retention deletion) | `retention_lifecycle.rs` |
| Limits, rate limits, quotas, model prices, usage/cost, metrics | `operations_limits.rs` |

## Additional suites

| Area | Test file |
| --- | --- |
| Incremental harness history and attempt caching | `harness_incremental.rs` |
| Maintenance task checks | `maintenance.rs` |
| Readiness against a real database | `readyz.rs` |
| Session-token work control and graceful SSE shutdown | `server_lifecycle.rs` |
| Multi-replica SSE fan-out, reconnect/resume, and subscribers | `performance_scaling.rs` |
| SSE claim-fence revocation and reconnect boundaries | `sse_fence_boundary.rs` |
| SSE/outbox interleaving, concurrent appends and outbox faults | `sse_outbox_interleaving.rs` |
| Work-queue hot-path regressions (token fencing, claim rotation, heartbeat/stop/ack) | `work_queue_hotpath.rs` |

## Fault and concurrency suites

| Fault / concurrency domain | Test file |
| --- | --- |
| Harness crash recovery and injected commit faults | `harness_recovery_faults.rs` |
| Harness concurrency and fault-injection stress | `stress.rs` |
| Session-token claim-fence faults, fence-monitor liveness, and stop/heartbeat races | `work_fence_faults.rs` |
| Outbox delivery faults and concurrent subscriber replay | `sse_outbox_interleaving.rs` |
| SSE fence boundary behavior under revocation and reconnect | `sse_fence_boundary.rs` |
