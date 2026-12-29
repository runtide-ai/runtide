# Release benchmarks

This page records reproducible release-build measurements of Runtide's control-plane hot paths,
SSE fan-out, reconnect/replay, and concurrent harness sessions, together with the raw tool output
and `/metrics` snapshots that produced each table. All numbers are single-run local measurements
on the environment below; they are not deployment capacity guarantees. The capacity and failure
acceptance matrix that separates these measurements from functional test coverage and target-only
measurement is in [`capacity-and-failure.md`](capacity-and-failure.md).

Raw outputs live in [`docs/benchmarks/data/`](benchmarks/data/). Each result file is the direct JSON stdout of
the benchmark script, the sampler summary JSON, or a before/after `/metrics` snapshot.

## Environment and build

- Measured on the initial `v0.1.0` release build (server code unmodified for this measurement).
- Hardware: Apple M3 (arm64), 8 CPU cores, 16 GiB RAM; `ulimit -n=1048576`.
- OS: macOS 27.2.1 (Darwin 27.2.0).
- PostgreSQL: 17.12 (Homebrew) on local TCP `127.0.0.1:5432`, isolated database
  `runtide_b4_bench` created for the runs, migrated with `ma-server migrate`, and dropped after
  the runs. Relevant settings from `pg_settings`:

| Setting | Value |
| --- | --- |
| `max_connections` | `100` |
| `shared_buffers` | `128MB` (`16384` × 8 KiB) |
| `effective_cache_size` | `4GB` (`524288` pages) |
| `work_mem` | `4MB` |
| `maintenance_work_mem` | `64MB` |
| `fsync` / `synchronous_commit` | `on` / `on` |
| `wal_level` / `max_wal_size` | `replica` / `1GB` |
| `random_page_cost` | `4` |

- Docker CLI is present but the Docker daemon was unavailable (`docker info` failed), so these
  runs use local PostgreSQL processes and local `ma-server` processes only.
- Build: release profile with `cargo build --release -p ma-server` (2m 44s from a cold release
  cache using a shared `CARGO_TARGET_DIR`); the measured binary is `target/release/ma-server`.
- Development profile with local KMS (`MA_KMS_PROVIDER=local`), local blob directory, loopback
  HTTP, and no real model-provider calls. All servers in a run used the same isolated benchmark
  database. Auth throttling was raised (`MA_AUTH_RATE_LIMIT_PER_MINUTE=1000000`,
  `MA_AUTH_MAX_CONCURRENT=6000`) so fixture setup and concurrent requests were not throttled.
- HTTP benchmark replicas (`127.0.0.1:18090`, and `127.0.0.1:18091` for cross-replica SSE) used
  `MA_DATABASE_MAX_CONNECTIONS=10` and default `MA_HARNESS_CONCURRENCY=4`,
  `MA_HARNESS_LEASE_TTL_SECONDS=30`. The concurrent-harness server (`127.0.0.1:18092`) used
  `MA_DATABASE_MAX_CONNECTIONS=32`, `MA_HARNESS_CONCURRENCY=5000`, and
  `MA_HARNESS_LEASE_TTL_SECONDS=60`. Each harness scale ran against a fresh server process.
- The local PostgreSQL instance is shared with other local databases; unrelated connections (for
  example, about 17 connections to the `runtide` database from a pre-existing local server) were
  present during the runs. Reported PostgreSQL connection counts are filtered to the benchmark
  database and exclude the sampler's own `psql` session; the global `max_connections=100` limit was
  shared with those unrelated connections.

### Reproducing the setup

```sh
# Build (release binary: target/release/ma-server)
cargo build --release -p ma-server

# Isolated database; then migrate and bootstrap a workspace API key.
psql "postgres://$PGUSER@127.0.0.1:5432/postgres" -c "CREATE DATABASE runtide_b4_bench"
export MA_DATABASE_URL="postgres://$PGUSER@127.0.0.1:5432/runtide_b4_bench"
export MA_DEPLOYMENT_PROFILE=development MA_AUTO_MIGRATE=false
export MA_KMS_PROVIDER=local MA_KMS_MASTER_KEY=local-dev-only-master-key
export MA_BLOB_BACKEND=local MA_BLOB_DIR=/tmp/runtide-b4-bench/blobs
target/release/ma-server migrate
target/release/ma-server bootstrap --workspace-name b4bench   # prints api_key=... once
export MA_BENCH_API_KEY=<printed key>

# HTTP benchmark server (replica A; add replica B on port 18091 for cross-replica SSE).
export MA_ANTHROPIC_BASE_URL=http://127.0.0.1:18080 MA_ANTHROPIC_API_KEY=mock-key
export MA_AUTH_RATE_LIMIT_PER_MINUTE=1000000 MA_AUTH_MAX_CONCURRENT=6000
export MA_DATABASE_MAX_CONNECTIONS=10
MA_BIND_ADDR=127.0.0.1:18090 MA_SERVER_BASE_URL=http://127.0.0.1:18090 \
  target/release/ma-server &

# Concurrent-harness server (fresh process per scale, port 18092).
MA_BIND_ADDR=127.0.0.1:18092 MA_SERVER_BASE_URL=http://127.0.0.1:18092 \
  MA_HARNESS_CONCURRENCY=5000 MA_DATABASE_MAX_CONNECTIONS=32 \
  MA_HARNESS_LEASE_TTL_SECONDS=60 target/release/ma-server &
```

The resource sampler was run alongside the load generator:

```sh
python3 scripts/bench-resource-sampler.py --database-url "$MA_DATABASE_URL" \
  --pid "$SERVER_PID" --interval 0.1
```

For harness runs it sampled PostgreSQL connections only (`--database-url ... --interval 0.25`)
because `scripts/bench-harness-concurrency.py` reports server RSS and file descriptors itself.

## Append throughput and latency

Command:

```sh
# 8 sessions × 100 batches × 4 events, concurrency 8
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:18090 --api-key "$MA_BENCH_API_KEY" \
  --mode append --append-event user.interrupt \
  --sessions 8 --events-per-session 100 --batch 4 --concurrency 8

# 16 sessions × 250 batches × 4 events, concurrency 16
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:18090 --api-key "$MA_BENCH_API_KEY" \
  --mode append --append-event user.interrupt \
  --sessions 16 --events-per-session 250 --batch 4 --concurrency 16
```

`--append-event user.interrupt` isolates the canonical append path without starting harness
turns. Latency is per HTTP `POST /v1/sessions/{id}/events` request containing a batch of 4 events;
throughput counts appended events, not requests. One client process and one server replica shared
the local host.

| Load | Events / requests | Throughput | p50 / p95 / p99 / max | Peak RSS | Peak FDs | PG conns (total / sampled active) | Raw JSON |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8 sessions × 100 batches × 4 events, concurrency 8 | 3,200 / 800 | 13,286.68 events/s | 2.135 / 3.058 / 6.688 / 13.414 ms | 17,472 KiB | 40 | 18 / 3 | [`append-8x100-b4-c8.json`](benchmarks/data/append-8x100-b4-c8.json), [`sampler`](benchmarks/data/append-8x100-b4-c8-sampler.json) |
| 16 sessions × 250 batches × 4 events, concurrency 16 | 16,000 / 4,000 | 13,569.92 events/s | 4.037 / 6.187 / 22.849 / 46.580 ms | 18,960 KiB | 48 | 18 / 7 | [`append-16x250-b4-c16.json`](benchmarks/data/append-16x250-b4-c16.json), [`sampler`](benchmarks/data/append-16x250-b4-c16-sampler.json) |

`/metrics` before/after deltas from the same runs:

- `runtide_events_appended_total`: +3,200 and +16,000.
- `runtide_event_append_duration_seconds_count` / `_sum`: 800 / 1.274226 s and
  4,000 / 12.281858 s (server-side append duration per batched request).
- `runtide_http_errors_total`: 0 in both runs.
- `runtide_db_pool_connections{pool="primary",state="max"}`: 10; after both runs the primary pool
  reported `size=10, idle=10`.
- Raw snapshots: [`append-8x100-b4-c8-metrics-before.txt`](benchmarks/data/append-8x100-b4-c8-metrics-before.txt),
  [`append-8x100-b4-c8-metrics-after.txt`](benchmarks/data/append-8x100-b4-c8-metrics-after.txt),
  [`append-16x250-b4-c16-metrics-before.txt`](benchmarks/data/append-16x250-b4-c16-metrics-before.txt),
  [`append-16x250-b4-c16-metrics-after.txt`](benchmarks/data/append-16x250-b4-c16-metrics-after.txt).

The four HTTP runs (two append, two SSE) ran sequentially against one fresh server process, so
RSS includes memory retained from earlier runs in that process; see
[`append-8x100-b4-c8-sampler.json`](benchmarks/data/append-8x100-b4-c8-sampler.json) and
[`sse-8x8x50-sampler.json`](benchmarks/data/sse-8x8x50-sampler.json) for the progression.

## SSE fan-out and delivery latency

Commands:

```sh
# Single replica, 8 sessions × 4 subscribers × 50 events.
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:18090 --api-key "$MA_BENCH_API_KEY" \
  --mode sse --sessions 8 --subscribers 4 --events-per-session 50

# Single replica with 8 subscribers per session.
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:18090 --api-key "$MA_BENCH_API_KEY" \
  --mode sse --sessions 8 --subscribers 8 --events-per-session 50

# Cross-replica: subscribers connect to replica A, appends go to replica B.
python3 scripts/performance-benchmark.py \
  --base-url http://127.0.0.1:18090 --append-base-url http://127.0.0.1:18091 \
  --api-key "$MA_BENCH_API_KEY" \
  --mode sse --sessions 8 --subscribers 4 --events-per-session 50
```

In `sse` mode the script opens all subscribers with `?replay=1`, then publishes one
`user.interrupt` event at a time and records `sent_at` **after** the publish HTTP response
returns; each delivery latency is subscriber receive time minus that post-publish timestamp
(fan-out delivery latency, excluding the append request duration). Delivery count is
events × subscribers; throughput is subscriber deliveries per second over the publish/collect
phase. One client process and loopback networking were used.

| Run | Deliveries | Elapsed | Deliveries/s | p50 / p95 / p99 / max | Fan-out queries / frames | Server RSS / FDs | PG conns (total / active) | Raw JSON |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Single replica, 8 sessions × 4 subscribers × 50 events | 1,600 | 0.3109 s | 5,145.84 | 0.100 / 0.233 / 0.360 / 0.772 ms | 400 / 400 | 22,544 KiB / 65 | 19 / 1 | [`sse-8x4x50.json`](benchmarks/data/sse-8x4x50.json), [`sampler`](benchmarks/data/sse-8x4x50-sampler.json) |
| Single replica, 8 sessions × 8 subscribers × 50 events | 3,200 | 0.3132 s | 10,215.89 | 0.142 / 0.292 / 0.373 / 1.603 ms | 400 / 400 | 25,040 KiB / 97 | 19 / 1 | [`sse-8x8x50.json`](benchmarks/data/sse-8x8x50.json), [`sampler`](benchmarks/data/sse-8x8x50-sampler.json) |
| Cross-replica (subscribers A, appends B), 8 sessions × 4 subscribers × 50 events | 1,600 | 0.3463 s | 4,619.69 | 0.133 / 0.288 / 0.400 / 0.685 ms | A: 400 / 400; B: 0 / 0 | A: 21,120 KiB / 64 | 27 / 2 (both replicas) | [`sse-8x4x50-cross.json`](benchmarks/data/sse-8x4x50-cross.json), [`sampler`](benchmarks/data/sse-8x4x50-cross-sampler.json) |

`/metrics` before/after deltas confirm one shared fan-out query and one serialized canonical frame
per event per serving replica:

- Single replica 8×4: `runtide_events_appended_total` +400,
  `runtide_sse_fanout_queries_total` +400, `runtide_sse_fanout_frames_total` +400.
- Single replica 8×8: same +400/+400/+400 with twice the subscriber deliveries.
- Cross-replica: replica B `runtide_events_appended_total` +400; replica A
  `runtide_sse_fanout_queries_total` +400 and `runtide_sse_fanout_frames_total` +400; replica B
  recorded 0 fan-out queries and 0 frames. All 1,600 subscriber deliveries were observed.
- Raw snapshots:
  [`sse-8x4x50-metrics-before.txt`](benchmarks/data/sse-8x4x50-metrics-before.txt),
  [`sse-8x4x50-metrics-after.txt`](benchmarks/data/sse-8x4x50-metrics-after.txt),
  [`sse-8x8x50-metrics-before.txt`](benchmarks/data/sse-8x8x50-metrics-before.txt),
  [`sse-8x8x50-metrics-after.txt`](benchmarks/data/sse-8x8x50-metrics-after.txt),
  [`sse-8x4x50-cross-metrics-a-before.txt`](benchmarks/data/sse-8x4x50-cross-metrics-a-before.txt),
  [`sse-8x4x50-cross-metrics-a-after.txt`](benchmarks/data/sse-8x4x50-cross-metrics-a-after.txt),
  [`sse-8x4x50-cross-metrics-b-before.txt`](benchmarks/data/sse-8x4x50-cross-metrics-b-before.txt),
  [`sse-8x4x50-cross-metrics-b-after.txt`](benchmarks/data/sse-8x4x50-cross-metrics-b-after.txt).

## Reconnect and Last-Event-ID replay

`scripts/bench-sse-resume.py` was run with subscribers on replica A and appends on replica B:

```sh
python3 scripts/bench-sse-resume.py \
  --base-url http://127.0.0.1:18090 --append-base-url http://127.0.0.1:18091 \
  --api-key "$MA_BENCH_API_KEY" --sessions 20 --timeout 10
```

For each session the script opens a live stream, appends a 4-event batch, verifies sequence 1–4,
disconnects, appends another 4-event batch while disconnected, and reconnects with
`Last-Event-ID: 4`, measuring from stream GET start to the first recovered frame and to the last
recovered frame (sequence 5–8). It then appends a 20-event history while disconnected and reconnects
with `Last-Event-ID: 8`, verifying sequence 9–28. Sessions run sequentially on loopback; there
were no errors and all 20 sessions passed sequence verification.

| Scenario | Frames verified | First frame p50 / p95 / p99 / max | Full catch-up p50 / p95 / p99 / max | Errors | Raw JSON |
| --- | --- | --- | --- | --- | --- |
| Reconnect with `Last-Event-ID` (4 missed events) | 4 | 0.764 / 1.265 / 1.587 / 1.587 ms | 0.781 / 1.283 / 1.605 / 1.605 ms | 0 | [`sse-resume-20.json`](benchmarks/data/sse-resume-20.json) |
| Offline history replay with `Last-Event-ID` (20 events) | 20 | 0.828 / 1.297 / 1.408 / 1.408 ms | 0.916 / 1.382 / 1.496 / 1.496 ms | 0 | [`sse-resume-20.json`](benchmarks/data/sse-resume-20.json) |

These timings include the stream GET, authentication, replay query against `session_events`, and
SSE frame writes for a small replay on loopback. They do not measure a server process crash,
network partition, or a large backlog replay.

## Concurrent harness turns

`scripts/bench-harness-concurrency.sh` starts a local mock Anthropic endpoint (4.0 s streamed
response in 8 chunks on port 18080), creates the sessions through the HTTP API, opens one SSE
stream per session before triggering turns, and reports first-token (`event_delta`) and completion
(`session.status_idle` / `session.status_terminated`) latency, errors, server RSS/FDs from its
0.5 s sampler, and interrupt-check metrics. Each scale used a fresh release `ma-server` process
with the harness configuration above. The PostgreSQL sampler sampled `pg_stat_activity` every
0.25 s for the benchmark database.

Command per scale (run as a fresh server process for each scale):

```sh
MA_BENCH_BASE_URL=http://127.0.0.1:18092 MA_BENCH_API_KEY="$MA_BENCH_API_KEY" \
  MA_BENCH_SESSIONS=100 MA_BENCH_SERVER_PID="$SERVER_PID" \
  MA_BENCH_MOCK_PORT=18080 MA_BENCH_STREAM_SECONDS=4.0 \
  scripts/bench-harness-concurrency.sh
```

| Concurrent turns | Succeeded / errors | First token p50 / p99 | Completion p50 / p99 | Peak RSS | Peak FDs | PG conns (total / sampled active) | Interrupt checks/s | DB interrupt queries/s | DB/check ratio | Raw JSON |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 100 / 0 | 634.914 / 654.981 ms | 4,170.192 / 4,180.823 ms | 61,168 KiB (~59.7 MiB) | 279 | 66 / 25 | 406.47 | 23.91 | 5.88% | [`harness-100.json`](benchmarks/data/harness-100.json), [`pg sampler`](benchmarks/data/harness-100-pg-sampler.json) |
| 500 | 500 / 0 | 939.931 / 1,038.180 ms | 4,450.354 / 4,563.253 ms | 206,160 KiB (~201.3 MiB) | 1,079 | 66 / 64 | 1,859.16 | 109.36 | 5.88% | [`harness-500.json`](benchmarks/data/harness-500.json), [`pg sampler`](benchmarks/data/harness-500-pg-sampler.json) |
| 1,000 | 1,000 / 0 | 1,250.076 / 1,554.050 ms | 4,760.900 / 5,076.704 ms | 384,096 KiB (~375.1 MiB) | 2,079 | 66 / 6 | 3,343.23 | 196.66 | 5.88% | [`harness-1000.json`](benchmarks/data/harness-1000.json), [`pg sampler`](benchmarks/data/harness-1000-pg-sampler.json) |

Observations from the same runs:

- Every turn succeeded with zero script errors and zero `runtide_http_errors_total`; server logs
  contained no ERROR/lease-loss messages for these scales (only the startup WARN that
  `MA_HARNESS_CONCURRENCY=5000` exceeds the background pool size of 32).
- `/metrics` after each scale reported `runtide_harness_runs_total` equal to the scale count
  (100 / 500 / 1,000), `runtide_http_errors_total=0`, and primary pool
  `size=32, idle=32, max=32`. The 66 total PostgreSQL connections sampled on the benchmark
  database match the two 32-connection pools plus two `LISTEN` connections; the lazy idempotency
  lock pool was not used.
- Interrupt checks occurred at roughly 4 per session per second (the 250 ms tick) and the sampled
  DB interrupt query ratio was 5.88% at all three scales (one recorded database check per session
  over the run), with interrupt check throughput rising from 406 to 3,343 checks/s.
- Peak RSS grew with sessions: ~59.7 MiB at 100, ~201.3 MiB at 500, and ~375.1 MiB at 1,000;
  peak file descriptors grew to 2,079 at 1,000 (about two descriptors per SSE/connection plus
  baseline). First-token and completion latency increase at higher scales while the mock stream
  is fixed at 4.0 s, consistent with local 8-core contention between the server, the single-process
  Python mock, and the load generator on the same host.
- Raw metrics snapshots for the before/after deltas: `harness-{100,500,1000}-metrics-before.txt`
  and `harness-{100,500,1000}-metrics-after.txt` in [`docs/benchmarks/data/`](benchmarks/data/).

## Scope, limitations, and attribution

This report covers only the runs above. The following are not measured or not claimed:

- **No 5,000 or 10,000+ concurrent-session run in this pass.** Scales 100, 500, and 1,000 were
  measured as listed. [`docs/performance.md`](performance.md) records a separate earlier local
  baseline that included 5,000 sessions; those numbers are not part of this report's raw data,
  and 10,000+ concurrency is not claimed.
- **No failover/restart exercise.** Cross-replica SSE and `Last-Event-ID` reconnect across two
  live replicas are measured; killing a replica, zero-downtime upgrade, network partition, or a
  large-backlog replay is not measured.
- **No containerized stack or worker sandbox run.** Docker daemon was unavailable; only local
  `ma-server` and local PostgreSQL were measured. `ma-worker`, container sandboxes, S3/blob
  backends, PgBouncer `transaction_pooler` mode, and real model providers were not exercised.
- **Loopback, shared host.** The load generator, mock model server, and `ma-server` shared the
  same 8-core host; client CPU/mock saturation contributes to higher-scale latency. These are not
  network-separated or multi-host capacity results.
- **Sampling limits.** RSS/FD peaks are sampled at 0.5 s by `bench-harness-concurrency.py` and at
  0.1 s by the HTTP resource sampler; FD counts from `lsof` include non-socket descriptors.
  PostgreSQL connection/active counts are sampled at 0.25 s and can miss sub-interval peaks; the
  active values (for example 25 at 100, 64 at 500, 6 at 1,000) are point-in-time snapshots, not
  maxima of every query. The local PostgreSQL server also served other databases during the runs.
  `/metrics` pool gauges were sampled after each run completed, which shows idle connections
  returned, not peak in-use pool depth; the runs predate the
  `runtide_db_pool_acquire_wait_seconds` histogram and recorded no pool-wait data.
- **Single run per configuration** with no repeated trials or confidence intervals. The HTTP
  append/SSE runs shared one server process sequentially (RSS includes retained allocations from
  earlier runs); each harness scale used a fresh process. `sse` delivery latency is measured from
  after the publish response returns, and reconnect/replay is sequential loopback traffic rather
  than a concurrent reconnect storm.
