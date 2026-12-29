# Performance and capacity tuning

Runtide keeps concurrency limits explicit and configurable so deployment sizing is driven by
Postgres, CPU, memory, model-provider limits, and worker sandboxes rather than fixed constants.
Release-build benchmark results with environment details, raw data, and limitations are recorded
in [`benchmarks.md`](benchmarks.md); the capacity and failure acceptance matrix, including what
still requires target-hardware measurement, is in [`capacity-and-failure.md`](capacity-and-failure.md).

## Server and Postgres connection pools

| Setting | Default | Effect |
| --- | --- | --- |
| `MA_DATABASE_MAX_CONNECTIONS` | `10` | Primary pool shared by HTTP handlers, harness commits, and event reads/writes |
| `MA_DATABASE_BACKGROUND_MAX_CONNECTIONS` | `MA_DATABASE_MAX_CONNECTIONS` | Optional independent size for the background worker pool (harness commits, reapers, outbox); falls back to `MA_DATABASE_MAX_CONNECTIONS` when unset |
| `MA_IDEMPOTENCY_LOCK_CONNECTIONS` | `4` | Separate pool for idempotency advisory locks |
| `MA_DATABASE_ACQUIRE_TIMEOUT_MS` | `5000` | How long one operation waits for a pooled connection |
| `MA_DATABASE_STATEMENT_TIMEOUT_MS` | `120000` | Per-statement Postgres timeout for primary and lock pools (`1..=3600000`); bounds one running SQL statement |
| `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` | `300000` | Idle-in-transaction session timeout for primary and lock pools (`1..=3600000`); terminates a transaction left idle between statements |
| `MA_DATABASE_MAX_LIFETIME_MS` | `1800000` | Maximum lifetime of pooled Postgres connections on both pools (`1..=86400000`); sessions are recycled after this lifetime |
| `MA_DATABASE_POOL_MODE` | `direct` | `direct` for direct Postgres connections or `transaction_pooler` for PgBouncer transaction pooling (ADR 0034) |
| `MA_DATABASE_LISTEN_URL` | primary/background URL | Direct Postgres URL for `LISTEN`/`NOTIFY` connections; required in `transaction_pooler` mode |
| `MA_DEK_CACHE_TTL_SECONDS` | `120` | Bounded zeroizing DEK cache TTL in seconds (`0` disables caching, values above `86400` clamp to `86400`; avoids per-request KMS roundtrips, ADR 0033) |

The database timeouts nest by scope: waiting for a pooled connection is bounded by
`MA_DATABASE_ACQUIRE_TIMEOUT_MS`; once a connection is held, `MA_DATABASE_STATEMENT_TIMEOUT_MS`
bounds one running SQL statement; `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` terminates
a session whose transaction is left idle between statements (the default keeps it above the
statement timeout); and `MA_DATABASE_MAX_LIFETIME_MS` recycles pooled sessions (above both
statement and idle-in-transaction defaults) so long-lived sessions cannot accumulate server-side
state forever. The primary and advisory-lock pools receive identical statement and
idle-in-transaction timeouts through PostgreSQL startup `options` on every new connection and the
same sqlx pool `max_lifetime`; `transaction_pooler` deployments must pass or apply startup
`options` through the pooler for these session defaults to reach PostgreSQL. Timeout failures
surface as database errors (for example SQLSTATE `57014` for cancellation) rather than successful
responses. Idempotency middleware no longer holds a lock-pool transaction while the handler runs:
claim, lease-renewal, finalize, and release transactions are short, so the idle-in-transaction
timeout only has to cover short record operations. Keep the statement timeout above the hardcoded
five-second idempotency `lock_timeout`, otherwise lock waits surface as statement cancellation
(`57014`) instead of the intended conflict response. In-progress markers renew their 60-second
lease every 15 seconds while the handler runs; an abandoned claim expires with its lease instead of
holding a connection. Migration files execute as one simple query each under the
migration role's statement timeout; long backfills should be split into bounded statements or
`-- no-transaction` files with an explicitly validated migration timeout.

Per server replica, the process opens two `Store` handles (primary request pool and background
worker pool). The background store's advisory-lock pool is lazy and unused, so in `direct` mode
budget `MA_DATABASE_MAX_CONNECTIONS + MA_DATABASE_BACKGROUND_MAX_CONNECTIONS + MA_IDEMPOTENCY_LOCK_CONNECTIONS + 2`
(where `MA_DATABASE_BACKGROUND_MAX_CONNECTIONS` defaults to `MA_DATABASE_MAX_CONNECTIONS`, and the
`+ 2` accounts for the two `LISTEN` connections: primary SSE fan-out and background harness wakeup)
Postgres connections per replica.
Across replicas, the total connection count must fit within Postgres `max_connections` or route
`MA_DATABASE_URL` and `MA_DATABASE_BACKGROUND_URL` through PgBouncer in transaction pooling mode
with `MA_DATABASE_POOL_MODE=transaction_pooler` and a direct `MA_DATABASE_LISTEN_URL` (using only
two direct Postgres connections per replica for `LISTEN`/`NOTIFY`). Keep the lock pool separate so
idempotent retries cannot starve normal request queries.

## Harness concurrency

`MA_HARNESS_CONCURRENCY` (default `4`) bounds concurrent harness run tasks per server replica; the
server runs one dispatcher task holding a semaphore of that size instead of that many competing
claim loops. The dispatcher wakes on workspace notifications (or a 5-second fallback poll, 250 ms
when notifications are unavailable), waits when no permit is free, claims up to
`MA_HARNESS_CLAIM_BATCH_SIZE` (default `32`, range `1..=256`) runnable runs
per `FOR UPDATE SKIP LOCKED` store batch while capacity remains, and returns unused permits
immediately. Unscoped batches interleave eligible workspaces round-robin (oldest-first within
each workspace, matching the partial claim indexes), so one workspace backlog cannot fill a
batch; workspace-scoped batches stay oldest-first. Raise `MA_HARNESS_CONCURRENCY` together with
`MA_DATABASE_BACKGROUND_MAX_CONNECTIONS` (or `MA_DATABASE_MAX_CONNECTIONS` when unset) and
model-provider rate limits: each in-flight run ultimately renews leases and commits through the
background pool, while HTTP request traffic stays isolated on the primary pool. The server logs
its effective harness concurrency, claim batch size, primary and background pool sizes, and a
warning when concurrency exceeds the background pool size. For thousands of concurrent streams also raise
`ulimit -n` well above the stream count (the benchmark helper checks and warns).

Harness streaming interrupt checks are event-driven: each active run registers a session
subscription with the process interrupt hub, notification payloads mark the matching session dirty,
broadcast lag marks every active session dirty, and observed listener readiness transitions
(best-effort on reconnect; bounded by the 5-second fallback because the watch channel can coalesce
rapid transitions) invalidate active sessions. Multiple concurrent runs for one session (for
example primary and child threads) keep independent subscriptions; notifications and reconnects
fan out to all of them, and the RAII subscription unregisters only its own entry on every exit
path. While notifications are healthy, the fast path is an atomic dirty/fallback check with no
database query; otherwise the streaming loop's existing 250 ms tick queries
`has_unhandled_interrupt`, bounded by a 5-second fallback query. Notification only decides whether
the next 250 ms tick queries Postgres, so interrupt latency remains roughly 125 ms average and
250 ms worst case (not a sub-5 ms notification wake). When the notification listener is not ready
or reconnecting, checks safely fall back to direct queries. MCP discovery, MCP tool waits, and
web tool waits share the same process interrupt hub subscription inside `run_with_lease`, recording
into the same interrupt metrics counters and falling back to periodic database checks only when the
session is marked dirty, the 5-second fallback window elapses, or notifications are unavailable. The harness run's canonical event history is cached once as
`StoredEvent` entries (no parallel `SessionEventRow` copy); each thread's filtered view is tracked
incrementally and shared with the driver as an immutable snapshot that stays shared across
appends belonging to other threads. The harness runtime publishes ephemeral preview frames through the request
store handle so local SSE subscribers receive streaming deltas while durable writes stay on the
background pool.

Metrics `runtide_harness_interrupt_checks_total` and
`runtide_harness_interrupt_db_checks_total` expose the fast-path share and database query rate;
`runtide_db_pool_connections{pool="primary|lock",state="size|idle|max"}` exposes request/lock pool
utilization and `runtide_db_pool_acquire_wait_seconds` histograms the time spent waiting to
acquire a connection from each pool. A harness scheduler tries to claim work first and only runs
expired-work recovery when no run is currently claimable.

## Worker concurrency

| Setting | Default | Effect |
| --- | --- | --- |
| `MA_WORKER_CONCURRENCY` | `1` | Number of independent claim/run loops inside one `ma-worker` process |
| `--concurrency <n>` | env value | CLI override for the same setting |

Each slot claims its own work item, creates its own sandbox through the configured
`SandboxFactory`, runs its own heartbeat, and cleans up independently. With concurrency greater
than one, slot worker ids are `<worker_id>-<slot>` so claims and fences remain distinct. Scale this
with available CPU/memory and per-work sandbox cost; alternatively run one worker process per work
for process-level isolation.

## SSE fan-out and previews

- Each server keeps one shared per-session canonical fan-out channel while that session has SSE
  subscribers. Local post-commit event appends and harness commits push contiguous frames directly
  into the active local session channel without an extra database query; cross-replica commits,
  sequence gaps, lag, and reconnects wake the shared per-session pump (`list_session_events_after`)
  so one query and one frame serialization per canonical event feed all local subscribers.
- Session streams subscribe before the response is returned, avoiding lost preview frames.
- Subscribers replay from `session_events` on initial connect, reconnect, broadcast lag, or a
  sequence gap; fan-out never becomes the durable source of truth.
- Concurrent `user.message`/event appends insert canonical rows and outbox rows in batched
  statements per transaction, preserving the session row lock, sequence assignment, and dedupe.
- `event_start`/`event_delta` preview frames are local to the publishing server and lossy, routed
  by `(workspace_id, session_id)`, and serialized once into shared immutable bytes per published
  frame. Preview publication does not write to Postgres or call `pg_notify`; a subscriber on
  another replica gets the final content from canonical events. See ADR 0020.
- In `MA_DATABASE_POOL_MODE=direct`, RLS workspace context is applied on every primary-pool
  connection checkout (and after connect); the connection is not reset on release, avoiding one
  extra DB roundtrip per non-transaction query, and the background BYPASSRLS pool and idempotency
  lock pool do not install session-scoped RLS hooks. In `MA_DATABASE_POOL_MODE=transaction_pooler`,
  no session-scoped `set_config(..., false)` hooks are installed; every workspace-scoped query runs
  under transaction-local `set_config('app.workspace_id', ..., true)` and disables prepared-statement
  caches (`statement_cache_capacity(0)`) so PgBouncer can safely multiplex backend connections.
- While the shared session fanout subscription is healthy, SSE connections do not run periodic
  per-connection catch-up queries; they replay on initial connect, fanout lag, sequence gap, or
  receiver closure. Per-connection 500 ms fallback is used only when fanout subscription is
  unavailable. Keepalive frames are sent after 15 seconds of idle.
- Session-token streams share one bounded cross-workspace fence liveness batch per second in the
  fanout layer; roles subject to forced workspace RLS fall back to per-workspace scoped checks.
  API-key streams do not run fence queries. Lease/revocation semantics remain 1 second.
- Canonical frames remain replayable from `session_events` after reconnect or lag; preview frames
  are ephemeral and may be dropped for slow subscribers.

## Harness notifications and recovery

Session event notifications carry `{workspace_id, session_id, max_seq}` (when the commit's
highest sequence is known) and feed both the routed harness workspace queue and the SSE fan-out
listener (which skips waking a session's DB pump when local post-commit push has already published
through `max_seq`).
The single dispatcher receives wakes and claims a batch rather than every slot waking on every
session change; batched claims default to 32 runs (`MA_HARNESS_CLAIM_BATCH_SIZE`, capped at 256)
to avoid one replica draining a shared queue and interleave workspaces round-robin so one
workspace backlog cannot fill a batch.
Expired-worker recovery runs in a bounded reaper task every 5 seconds rather than from every empty
claim; the notification-listener readiness watch marks active interrupt subscriptions dirty on an
observed reconnect transition, and the dispatcher fallback poll remains a safety net when
notifications are down.

A claimed harness run loads canonical events and attempts once and fetches only newer rows on
subsequent model/tool rounds, avoiding full-history reloads for long sessions. Open tool-call
queries select only open schema states (`pending_confirmation`, `dispatched`,
`waiting_custom_result`). Canonical event appends combine thread/sequence lookup, dedupe checks,
and session/notification updates; outbox delivery marks a claimed batch in one transaction.

Worker work-queue fencing checks take a shared row lock on `environment_work` while checking the
claim generation, token revocation, and session status in one joined query. Poll/claim, heartbeat,
stop, ack, and session-work creation collapse related checks/updates into bounded statements;
repeated polls reuse the worker row's existing `last_polled_at` for five seconds instead of
rewriting it on every request. Migration 0017 adds partial indexes for the claim ordering,
stopping cleanup, and open session-work guards. See ADR 0021.

Expired `stopping` work is finalized by the server's background maintenance reaper running on the
privileged background pool every 5 seconds in bounded batches. The reaper discovers candidate
workspaces on the maintenance pool, applies each workspace update in a workspace-scoped transaction
(skipping archived environments), and wakes affected harness sessions after commit. Work read and
write endpoints no longer run the cleanup at request entry; they only verify that the environment
exists and is active (`404` otherwise). Expired `stopping` rows do not block subsequent work
creation, polling, or session/resource mutations before the reaper runs; readers observe the stored
`stopping` state until the reaper settles it within the reaper cadence. Once finalized, a worker
session token no longer authorizes that claim, so post-reaper session-token heartbeat/stop requests
return `412` while environment-scoped work reads report `stopped`. See ADR 0038.

Workspace-limit reads (`get_workspace_limits`, rate-limit checks, monthly token budget status, and
session quota checks) use a bounded per-`Store` TTL cache (default 5 seconds, 1024 entries,
`StoreConfig::workspace_limits_cache_ttl`, `Duration::ZERO` disables). Local
`set_workspace_limits` writes invalidate the workspace entry immediately; updates from other
replicas become visible within the TTL, which is the consistency boundary (no cross-replica
`LISTEN/NOTIFY` invalidation). `create_session` still reads `max_active_sessions` with `FOR UPDATE`
inside its transaction to serialize quota checks. See ADR 0038.

## Store indexes, cursors, and constraints

Migrations `0024`-`0034` add the audited missing indexes with `CREATE INDEX CONCURRENTLY` in
separate single-statement `-- no-transaction` migration files (sqlx executes a no-transaction
migration as one simple query, and PostgreSQL rejects concurrent index operations in a
multi-statement implicit transaction). `0035`-`0042` drop redundant/dead indexes (`files_workspace_idx`,
`memories_store_idx`, `principal_roles_principal_workspace_idx`,
`user_profiles_workspace_created_asc_idx`, `tunnels_workspace_domain_key`,
`session_events_thread_idx`, `workspace_rate_windows_start_idx`, and the replaced
`deletion_tombstones_pending_idx`). Migrations `0043`-`0046` drop the 20 legacy single-column
foreign keys covered by the composite `(workspace_id, parent_id)` foreign keys, batched by table
group to bound the brief `ACCESS EXCLUSIVE` lock window. List pagination uses the shared
`(created_at, id) < ($1, $2)` / `>` tuple-comparison cursor helper for deployments, runs, tunnels,
certificates, dreams, and user profiles. See ADR 0038.

## Baseline benchmark

Use the standard-library load generator against a running stack (for a realistic control-plane
measurement, disable or isolate real model calls):

```sh
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:8080 --api-key "$MA_BENCH_API_KEY" \
  --mode append --append-event user.interrupt \
  --sessions 8 --events-per-session 100 --batch 4 --concurrency 8

python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:8080 --api-key "$MA_BENCH_API_KEY" \
  --mode sse --sessions 8 --subscribers 4 --events-per-session 50

# Optional: subscribe on one replica and append through another.
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:8080 --append-base-url http://127.0.0.1:8081 \
  --api-key "$MA_BENCH_API_KEY" --mode sse --sessions 8 --subscribers 4 \
  --events-per-session 50

python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:8080 --api-key "$MA_BENCH_API_KEY" \
  --mode turn --sessions 8 --concurrency 8
```

`append` measures event append throughput and request latency; it defaults to `user.message`
events (which exercise the harness wake path), while `--append-event user.interrupt` isolates the
canonical append path without starting model turns. `sse` measures canonical fan-out delivery
latency across multiple subscribers per session; `turn` measures a full harness turn with the
configured model provider and requires a provider capable of serving the agent model. `turn` opens
one `GET /v1/sessions/{session_id}/events/stream` subscription per session before appending the
message and stops timing when the `session.status_idle` or `session.status_terminated` status event
arrives on that stream, so it issues no session-status polling.
The script prints p50/p95/p99/max, throughput, `client_cpu_seconds`, and `client_cpu_percent` as
JSON. Unless `--no-cleanup` is given, the JSON also includes a `cleanup` object with `attempted`,
`failed`, and `errors` entries (`type`, optional HTTP `status`, and `count`) so session deletion
failures are reported instead of discarded; cleanup failures do not change load-phase metrics.
Use `--processes N` to run independent keep-alive load-generator processes when one client
process would otherwise become the bottleneck. Pass `--scrape-metrics` (and optional
`--metrics-token`) to capture before/after `/metrics` counter deltas and computed
`fanout_queries_per_frame` and `interrupt_db_check_ratio` directly in the JSON output; pass
`--pg-stat-statements` (with `--database-url` or `MA_DATABASE_URL`) to capture top-SQL deltas from
PostgreSQL `pg_stat_statements` via `psql` when the extension is installed (degrading gracefully
when unavailable). Record the server build, replica count, Postgres pool settings, and `/metrics`
counters with every result.

Capacity and bottleneck metrics exposed by `ma-server` (in addition to HTTP/SSE and fan-out
counters):

- `runtide_events_appended_total`, `runtide_event_append_duration_seconds`
- `runtide_harness_runs_total`, `runtide_harness_run_duration_seconds`,
  `runtide_harness_runs_active`
- `runtide_worker_polls_total`, `runtide_worker_poll_duration_seconds`,
  `runtide_worker_heartbeats_total`, `runtide_worker_heartbeat_duration_seconds`
- `runtide_db_pool_connections{pool="primary|lock",state="size|idle|max"}`
- `runtide_db_pool_acquire_wait_seconds{pool="primary|lock"}` (histogram; observed acquire waits)

Cross-replica canonical SSE delivery and `Last-Event-ID` replay are covered by
`crates/ma-server/tests/performance_scaling.rs`.

Local development sanity snapshot (debug build, one server replica, local Postgres in Docker;
not a capacity claim):

| Mode | Load | Throughput | Latency p50 / p95 / p99 |
| --- | --- | --- | --- |
| append | 4 sessions × 20 batches × 4 events, concurrency 4 | 1176 events/s | 8.5 / 51.0 / 71.4 ms |
| sse | 2 sessions × 4 subscribers × 10 events | 726 deliveries/s | 1.1 / 1.5 / 2.0 ms |

The SSE run serialized 20 canonical frames for 80 subscriber deliveries and issued 22 shared
fan-out queries (including initial empty pump checks before the idle interval was deferred).

Two-replica smoke: subscribers connected to replica A and appends sent through replica B still
delivered all 80 canonical frames; replica A recorded 20 fan-out queries and 20 serialized frames
while replica B recorded zero fan-out work.

## Concurrent harness benchmark

`scripts/bench-harness-concurrency.sh` measures simultaneous harness turns against a cheap local
mock Anthropic stream. Start a release `ma-server` pointed at the mock port, with a database pool
and auth limits sized for the run:

```sh
ulimit -n 65536
MA_DEPLOYMENT_PROFILE=development MA_AUTO_MIGRATE=true \
MA_DATABASE_URL="$MA_DATABASE_URL" \
MA_KMS_PROVIDER=local MA_KMS_MASTER_KEY=local-dev-only-master-key \
MA_BLOB_BACKEND=local MA_BLOB_DIR=/tmp/runtide-bench-blobs \
MA_ANTHROPIC_BASE_URL=http://127.0.0.1:18080 MA_ANTHROPIC_API_KEY=mock-key \
MA_HARNESS_CONCURRENCY=5000 MA_DATABASE_MAX_CONNECTIONS=32 \
MA_AUTH_RATE_LIMIT_PER_MINUTE=1000000 MA_AUTH_MAX_CONCURRENT=6000 \
./target/release/ma-server &
# Then bootstrap a workspace and run (with the server pid from above):
MA_BENCH_API_KEY=<key> MA_BENCH_SESSIONS="100 1000 5000" \
MA_BENCH_SERVER_PID=<server pid> scripts/bench-harness-concurrency.sh
```

The helper starts `scripts/bench-harness-concurrency.py mock` (3–5 second chunked SSE text
stream), subscribes one SSE stream per session before triggering all turns, and reports first-token
and completion p50/p99, errors, peak server RSS and FD count (when a pid is supplied), and the
interrupt check versus database query counters from `/metrics`. It runs the listed scales in order;
do not skip intermediate scales when probing higher concurrency. Acceptance for a 5,000-session run
is zero lease loss/unexpected errors, an observed `has_unhandled_interrupt` query rate at least 90%
below the old 250 ms-per-session polling rate (equivalently an interrupt database query ratio at or
below 10%), and no regression past the recorded RSS/P99 ceiling. 10,000+ concurrency is reported
only as a measured result and bottleneck note, not a guaranteed target.

Measured local baseline (release build; Apple macOS arm64, 8 CPU, 16 GB RAM;
PostgreSQL 17.12 local with `max_connections=100`, `shared_buffers=128MB`; `ulimit -n=1048576`;
one server replica with `MA_HARNESS_CONCURRENCY=5000`, `MA_DATABASE_MAX_CONNECTIONS=32`,
`MA_HARNESS_LEASE_TTL_SECONDS=60`; mock stream 4.0 s in 8 chunks; no real provider calls):

| Concurrent turns | Succeeded / errors | First token p50 / p99 | Completion p50 / p99 | Peak RSS | Peak FDs | Interrupt checks/s | DB interrupt queries/s | DB/check ratio |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 100 / 0 | 645 / 665 ms | 4.16 / 4.18 s | 67 MB | 282 | 407 | 23.9 | 5.9% |
| 1,000 | 1,000 / 0 | 1.36 / 1.69 s | 4.87 / 5.22 s | 416 MB | 2,082 | 3,249 | 191 | 5.9% |
| 5,000 | 5,000 / 0 | 10.0 / 10.9 s | 12.3 / 14.7 s | 1.85 GB | 10,010 | 7,115 | 506 | 7.1% |

At 5,000 concurrent turns all turns completed with zero HTTP/SSE errors and zero lease loss
observed; the interrupt database query rate fell 92.9% relative to the same 250 ms check rate
(506 versus 7,115 queries/s, i.e. a 7.1% query ratio, under the 10% acceptance bar; the theoretical
unconditional 250 ms polling baseline at 5,000 streaming sessions is 20,000 QPS, and 40,000 QPS at
10,000 sessions). Both primary and background pools are sized at 32 connections; no acquire
timeout or pool error appeared, and `/metrics` reported 32/32 pool connections in use at the end
of each scale. The first-token and completion latency growth at 1,000/5,000 shows a local
CPU/mock-server saturation bottleneck (5,000 chunked mock streams plus 10,000 server-side
connections on 8 cores), not a correctness or lease failure; 10,000–30,000 concurrency was not
measured and is not claimed. The baseline run predates the
`runtide_db_pool_acquire_wait_seconds` histogram, so pool sizing and absence of acquire errors are
the recorded pool evidence for that run. Benchmark caveats: RSS/FD are sampled
every 0.5 s (peaks could be missed, and `lsof` line counts include non-socket descriptors), turn
triggers release from one event so start instants can skew with event-loop wake-up, and `/metrics`
requires `MA_METRICS_TOKEN` or `--metrics-token` when the endpoint is token-protected.

## Event-log scale and retention plan

`session_events` keeps `(session_id, seq)` as the primary sequence invariant. Migration 0016 adds
`session_events_workspace_session_seq_idx` and
`session_events_workspace_session_thread_seq_idx` so RLS-scoped replay uses an index scan on
`(workspace_id, session_id, seq)` (and the thread-filtered variant) instead of filtering after a
session scan. `EXPLAIN` on the replay query selects
`Index Scan using session_events_workspace_session_seq_idx` with the workspace/session/seq
conditions. Canonical events and outbox rows are inserted in one batched statement per commit
transaction.

Retention continues to delete rows by workspace/session through the existing retention worker and
deletion tombstones. Before very large event tables become the bottleneck, measure append/replay
p99 against the target table size and plan time/workspace partitioning plus per-partition retention
as an additive migration; canonical `seq` and public event IDs remain unchanged across any
partitioning change.

`scripts/events-scale-benchmark.py` is the reproducible harness for those measurements against a
bootstrapped Workspace: `seed` loads a synthetic agent/environment/sessions/events workload,
`replay` measures paginated `GET /v1/sessions/{id}/events` latency and optional `replay=1` SSE
streaming, and `explain` captures `EXPLAIN (ANALYZE, BUFFERS)` for the replay, max-seq, and
representative append-insert statements. `runtide_db_pool_acquire_wait_seconds` is emitted per pool
so the same run shows whether acquire wait contributes to latency.

[ADR 0041](adr/0041-partition-session-events-and-usage-ledger.md) fixes the partition design:
`session_events` is hash-partitioned by `session_id` and `usage_ledger` by `workspace_id` (16
partitions each initially), with `usage_ledger` moving to `PRIMARY KEY (id, workspace_id)` and
`UNIQUE (workspace_id, attempt_id)` when implemented. Production tables are **not** partitioned
yet; the design and rollback plan are validated locally by
`python3 scripts/partition-dryrun.py` (requires `MA_DATABASE_URL` or `--admin-url`), which uses an
isolated temporary database, verifies schema compatibility, RLS, foreign keys, query plans,
backup/restore, and rollback, and writes a JSON evidence report (`runtide.partition-dryrun.v1`).
The production partition migration and S3 cold archive remain planned work behind the scale and cost gates.

## Sizing method

Capacity should be measured, not assumed:

1. Size Postgres connections first, since every API/SSE/harness operation eventually touches it.
2. Size worker slots from the number of concurrent tool executions and sandbox resources your
   machine/container host can sustain.
3. Size harness concurrency from model/MCP concurrency limits and memory for in-flight streams.
4. Load-test event append, SSE replay/fan-out, worker claim/heartbeat contention, and harness
   concurrency separately. A single synthetic request rate hides which subsystem saturates first.
5. Record target measurements against [`capacity-and-failure.md`](capacity-and-failure.md) instead
   of treating the release benchmark or a single load run as a capacity guarantee.
