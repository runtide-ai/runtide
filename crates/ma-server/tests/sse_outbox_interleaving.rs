// SPDX-License-Identifier: Apache-2.0

//! SSE / outbox interleaving and fault-injection tests.
//!
//! Covers canonical fan-out under concurrent appends, reconnects, and outbox
//! processing; outbox delivery faults (injected triggers) must not affect the
//! canonical session-event SSE path; multi-page replay must stay contiguous
//! and identical for concurrent subscribers; concurrent outbox workers must
//! process each row exactly once. Each test runs against a fresh temporary
//! database so injected triggers and global outbox claims stay isolated.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::collections::VecDeque;
use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::BodyDataStream;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, raw_send, send};
use ma_api::ids::{IdPrefix, new_id};
use ma_server::build_router;
use ma_server::state::AppState;
use ma_store::Store;
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use ma_store::outbox::OUTBOX_NOTIFICATION_CHANNEL;
use ma_store::sessions::NewSessionEvent;
use ma_store::work::SessionFence;
use serde_json::{Value, json};
use sqlx::postgres::PgListener;
use tokio::time::Instant;
use tokio_stream::StreamExt;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const FRAME_TIMEOUT: Duration = Duration::from_secs(10);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(25);
const QUIET_WINDOW: Duration = Duration::from_millis(600);
const NO_NOTIFICATION_WINDOW: Duration = Duration::from_millis(400);

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error + Send + Sync>::from(format!($($arg)*)));
        }
    };
}

async fn with_temp_database<T, F, Fut>(prefix: &str, run: F) -> T
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = TestResult<T>>,
{
    support::db::with_temp_database(prefix, run).await
}

struct Setup {
    store: Store,
    router: Router,
    workspace_id: String,
    admin_key: String,
}

async fn setup(url: &str) -> TestResult<Setup> {
    let store = Store::connect(url).await?;
    store.migrate().await?;
    let workspace_id = new_id(IdPrefix::Workspace);
    let (workspace, issued) = store
        .bootstrap_workspace(
            &workspace_id,
            &new_id(IdPrefix::ApiKey),
            &workspace_id,
            true,
        )
        .await?;
    let blob_dir = std::env::temp_dir().join(format!("runtide-sse-ix-{}", workspace.id));
    let mut state = AppState::for_tests(store.clone());
    state.blob = Arc::new(LocalBlobStore::new(blob_dir));
    state.kms = Arc::new(LocalKms::new(common::KMS_KEY));
    state.max_body_bytes = 4 * 1024 * 1024;
    Ok(Setup {
        store,
        router: build_router(state),
        workspace_id: workspace.id,
        admin_key: issued.key,
    })
}

async fn create_agent(router: &Router, admin_key: &str) -> TestResult<String> {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(admin_key),
        Some(json!({"name": "sse-ix-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    ensure!(status == StatusCode::OK, "create agent: {status} {agent}");
    Ok(agent["id"].as_str().expect("agent id").to_owned())
}

async fn create_environment(router: &Router, admin_key: &str) -> TestResult<String> {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(admin_key),
        Some(json!({"name": "sse-ix-env", "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    ensure!(
        status == StatusCode::OK,
        "create environment: {status} {environment}"
    );
    Ok(environment["id"].as_str().expect("env id").to_owned())
}

async fn create_environment_key(
    router: &Router,
    admin_key: &str,
    env_id: &str,
) -> TestResult<String> {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    ensure!(
        status == StatusCode::OK,
        "create env key: {status} {issued}"
    );
    Ok(issued["key"].as_str().expect("env key").to_owned())
}

async fn create_session(
    router: &Router,
    admin_key: &str,
    agent_id: &str,
    env_id: &str,
) -> TestResult<String> {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [
                {"type": "user.message", "content": [{"type": "text", "text": "initial"}]}
            ]
        })),
        &[],
    )
    .await;
    ensure!(
        status == StatusCode::OK,
        "create session: {status} {session}"
    );
    Ok(session["id"].as_str().expect("session id").to_owned())
}

fn parsed_secret_token(work: &Value) -> TestResult<String> {
    let secret = work["secret"]
        .as_str()
        .ok_or("claim response missing secret")?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .map_err(|error| -> Box<dyn Error + Send + Sync> {
            format!("decode secret: {error}").into()
        })?;
    let parsed: Value =
        serde_json::from_slice(&decoded).map_err(|error| -> Box<dyn Error + Send + Sync> {
            format!("parse secret: {error}").into()
        })?;
    Ok(parsed["sessions_token"]
        .as_str()
        .ok_or("secret missing sessions_token")?
        .to_owned())
}

struct Claim {
    token: String,
}

async fn claim_work(
    router: &Router,
    env_id: &str,
    env_key: &str,
    session_id: &str,
) -> TestResult<Claim> {
    let (status, claimed) = send(
        router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(env_key),
        None,
        &[("anthropic-worker-id", "sse-ix-worker")],
    )
    .await;
    ensure!(status == StatusCode::OK, "work poll: {status} {claimed}");
    ensure!(
        claimed["data"]["id"] == session_id,
        "work poll returned unexpected session: {claimed}"
    );
    let work_id = claimed["id"].as_str().ok_or("claim missing work id")?;
    let token = parsed_secret_token(&claimed)?;
    let (status, ack) = send(
        router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(env_key),
        None,
        &[],
    )
    .await;
    ensure!(status == StatusCode::OK, "work ack: {status} {ack}");
    Ok(Claim { token })
}

async fn session_fence(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    claim_token: &str,
) -> TestResult<SessionFence> {
    let auth = store
        .authenticate_session_token(claim_token)
        .await?
        .ok_or("session token not found")?;
    Ok(SessionFence {
        workspace_id: workspace_id.to_owned(),
        session_id: session_id.to_owned(),
        work_id: auth.work_id,
        token_id: auth.token_id,
        claim_generation: auth.claim_generation,
    })
}

fn interrupt_events(prefix: &str, count: usize) -> Vec<NewSessionEvent> {
    (0..count)
        .map(|index| {
            let id = format!("sevt_{prefix}_{index}");
            NewSessionEvent {
                id: id.clone(),
                event_type: "user.interrupt".to_owned(),
                payload: json!({"id": id, "type": "user.interrupt"}),
                thread_id: None,
                outcome: None,
            }
        })
        .collect()
}

#[derive(Debug)]
struct Frame {
    raw: String,
    event: Option<String>,
    id: Option<i64>,
    data: Value,
}

fn parse_frames(buffer: &mut String, frames: &mut VecDeque<Frame>) {
    while let Some(position) = buffer.find("\n\n") {
        let raw = buffer[..position].to_owned();
        buffer.drain(..position + 2);
        let mut event = None;
        let mut id = None;
        let mut data = String::new();
        for line in raw.lines() {
            if let Some(value) = line.strip_prefix("event: ") {
                event = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("id: ") {
                id = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("data: ") {
                data.push_str(value);
            }
        }
        // Comment lines (`: keepalive`) and empty-data frames are not events.
        if data.is_empty() {
            continue;
        }
        frames.push_back(Frame {
            raw,
            event,
            id: id.as_deref().and_then(|value| value.parse().ok()),
            data: serde_json::from_str(&data).expect("sse json data"),
        });
    }
}

struct SseReader {
    stream: BodyDataStream,
    buffer: String,
    pending: VecDeque<Frame>,
}

impl SseReader {
    async fn open(
        router: &Router,
        uri: &str,
        auth: Auth<'_>,
        last_event_id: Option<&str>,
    ) -> TestResult<Self> {
        let mut headers = Vec::new();
        if let Some(value) = last_event_id {
            headers.push(("last-event-id", value));
        }
        let response = raw_send(router, "GET", uri, auth, None, &headers).await;
        ensure!(
            response.status() == StatusCode::OK,
            "stream {uri} returned {}",
            response.status()
        );
        Ok(Self {
            stream: response.into_body().into_data_stream(),
            buffer: String::new(),
            pending: VecDeque::new(),
        })
    }

    async fn next_frame(&mut self) -> TestResult<Frame> {
        let deadline = Instant::now() + FRAME_TIMEOUT;
        loop {
            if let Some(frame) = self.pending.pop_front() {
                return Ok(frame);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("timed out waiting for SSE frame".into());
            }
            match tokio::time::timeout(remaining, self.stream.next()).await {
                Err(_) => return Err("timed out waiting for SSE chunk".into()),
                Ok(None) => return Err("SSE stream ended unexpectedly".into()),
                Ok(Some(Err(error))) => {
                    return Err(format!("SSE chunk error: {error}").into());
                }
                Ok(Some(Ok(chunk))) => {
                    self.buffer.push_str(std::str::from_utf8(&chunk)?);
                    parse_frames(&mut self.buffer, &mut self.pending);
                }
            }
        }
    }

    /// Reads frames whose ids form the exact inclusive range `start..=end`,
    /// rejecting gaps, duplicates, and out-of-order delivery.
    async fn read_contiguous(&mut self, start: i64, end: i64) -> TestResult<Vec<Frame>> {
        let mut out = Vec::new();
        let mut expect = start;
        while expect <= end {
            let frame = self.next_frame().await?;
            let seq = frame
                .id
                .ok_or_else(|| format!("frame missing id: {}", frame.raw))?;
            ensure!(
                seq == expect,
                "expected seq {expect}, got {seq} (event {:?}, data {})",
                frame.event,
                frame.data
            );
            out.push(frame);
            expect += 1;
        }
        Ok(out)
    }

    /// Collects every data-bearing frame that arrives within `window` of
    /// silence; an empty result proves the stream stays quiet.
    async fn drain_quiet(&mut self, window: Duration) -> TestResult<Vec<Frame>> {
        while let Ok(Some(Ok(chunk))) = tokio::time::timeout(window, self.stream.next()).await {
            self.buffer.push_str(std::str::from_utf8(&chunk)?);
            parse_frames(&mut self.buffer, &mut self.pending);
        }
        Ok(self.pending.drain(..).collect())
    }
}

async fn event_log(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> TestResult<Vec<(i64, String, String)>> {
    let rows = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT seq, id, type FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY seq ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(store.pool())
    .await?;
    Ok(rows)
}

#[derive(Debug)]
struct OutboxRowState {
    id: i64,
    event_id: String,
    event_seq: i64,
    attempts: i32,
    processed: bool,
}

async fn outbox_rows(store: &Store, workspace_id: &str) -> TestResult<Vec<OutboxRowState>> {
    let rows = sqlx::query_as::<_, (i64, String, i64, i32, bool)>(
        "SELECT id, event_id, event_seq, attempts, processed_at IS NOT NULL \
         FROM event_outbox WHERE workspace_id = $1 ORDER BY id ASC",
    )
    .bind(workspace_id)
    .fetch_all(store.pool())
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, event_id, event_seq, attempts, processed)| OutboxRowState {
                id,
                event_id,
                event_seq,
                attempts,
                processed,
            },
        )
        .collect())
}

async fn drain_notifications(
    listener: &mut PgListener,
    window: Duration,
) -> TestResult<Vec<Value>> {
    let mut payloads = Vec::new();
    while let Ok(Ok(notification)) = tokio::time::timeout(window, listener.recv()).await {
        payloads.push(
            serde_json::from_str::<Value>(notification.payload())
                .map_err(|error| format!("bad outbox payload: {error}"))?,
        );
    }
    Ok(payloads)
}

fn payload_key(payload: &Value) -> String {
    payload["outbox_id"].to_string()
}

async fn poll_until<F, Fut>(desc: &str, limit: Duration, mut probe: F) -> TestResult
where
    F: FnMut() -> Fut,
    Fut: Future<Output = TestResult<bool>>,
{
    if support::wait::wait_until_ok(limit, &mut probe).await? {
        Ok(())
    } else {
        Err(format!("timed out waiting for {desc}").into())
    }
}

async fn run_outbox_worker(
    store: Store,
    worker_id: String,
    batch_limit: i64,
    producers_done: Option<Arc<AtomicBool>>,
) -> TestResult<(u64, u64)> {
    let mut processed = 0u64;
    let mut failed = 0u64;
    let mut idle_rounds = 0u32;
    loop {
        let result = store
            .process_event_outbox_batch(&worker_id, batch_limit)
            .await?;
        processed += result.processed;
        failed += result.failed;
        if result.claimed == 0 {
            idle_rounds += 1;
        } else {
            idle_rounds = 0;
        }
        let released = producers_done
            .as_ref()
            .is_none_or(|flag| flag.load(Ordering::Acquire));
        if released && idle_rounds >= 2 {
            return Ok((processed, failed));
        }
        tokio::task::yield_now().await;
    }
}

async fn join_worker(
    handle: tokio::task::JoinHandle<TestResult<(u64, u64)>>,
) -> TestResult<(u64, u64)> {
    tokio::time::timeout(SETTLE_TIMEOUT, handle)
        .await
        .map_err(|_| "outbox worker did not settle in time")?
        .map_err(|error| format!("outbox worker task panicked: {error}"))?
}

async fn join_writer(
    handle: tokio::task::JoinHandle<Result<Vec<(i64, String)>, ma_store::StoreError>>,
) -> TestResult<Vec<(i64, String)>> {
    let outcome = tokio::time::timeout(SETTLE_TIMEOUT, handle)
        .await
        .map_err(|_| "event writer did not finish in time")?
        .map_err(|error| format!("event writer task panicked: {error}"))?
        .map_err(|error| format!("event writer append failed: {error}"))?;
    Ok(outcome)
}

/// Test 1: concurrent append batches (multiple fenced writers), two outbox
/// workers, a live SSE subscriber, and a mid-stream `Last-Event-ID` reconnect
/// all interleave; every committed event must reach the SSE pair exactly once
/// and every outbox row must be delivered exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_append_stream_and_outbox_deliver_every_event_once() {
    with_temp_database("sse_ix_conc", |url| async move {
        let setup = setup(&url).await?;
        let agent_id = create_agent(&setup.router, &setup.admin_key).await?;
        let env_id = create_environment(&setup.router, &setup.admin_key).await?;
        let env_key = create_environment_key(&setup.router, &setup.admin_key, &env_id).await?;
        let session_id =
            create_session(&setup.router, &setup.admin_key, &agent_id, &env_id).await?;
        let claim = claim_work(&setup.router, &env_id, &env_key, &session_id).await?;
        let fence =
            session_fence(&setup.store, &setup.workspace_id, &session_id, &claim.token).await?;

        let preset = interrupt_events("pre", 30);
        setup
            .store
            .append_events(
                &setup.workspace_id,
                &session_id,
                &preset,
                None,
                Some(&fence),
                "sse-ix-pre",
            )
            .await?;

        let mut listener = PgListener::connect(&url).await?;
        listener.listen(OUTBOX_NOTIFICATION_CHANNEL).await?;

        let stream_uri = format!("/v1/sessions/{session_id}/events/stream?replay=1");
        let mut reader =
            SseReader::open(&setup.router, &stream_uri, Auth::Bearer(&claim.token), None).await?;

        let writers_done = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        for writer_index in 0..3usize {
            let store = setup.store.clone();
            let workspace_id = setup.workspace_id.clone();
            let session_id = session_id.clone();
            let fence = fence.clone();
            writers.push(tokio::spawn(async move {
                let mut appended = Vec::new();
                for batch_index in 0..4usize {
                    let batch = interrupt_events(&format!("w{writer_index}b{batch_index}"), 5);
                    let rows = store
                        .append_events(
                            &workspace_id,
                            &session_id,
                            &batch,
                            None,
                            Some(&fence),
                            "sse-ix-writer",
                        )
                        .await?;
                    appended.extend(rows.iter().map(|row| (row.seq, row.id.clone())));
                    tokio::task::yield_now().await;
                }
                Ok::<_, ma_store::StoreError>(appended)
            }));
        }

        let mut worker_handles = Vec::new();
        for worker_index in 0..2u32 {
            let store = setup.store.clone();
            let done = Arc::clone(&writers_done);
            worker_handles.push(tokio::spawn(run_outbox_worker(
                store,
                format!("worker-{worker_index}"),
                13,
                Some(done),
            )));
        }

        // Mid-stream: the subscriber sees the contiguous prefix 1..=60 while
        // writers keep appending behind it.
        let first_segment = reader.read_contiguous(1, 60).await?;
        ensure!(
            first_segment
                .iter()
                .all(|frame| frame.data["id"].is_string()),
            "frame missing event id in first segment"
        );
        drop(reader);

        let mut writer_events: Vec<(i64, String)> = Vec::new();
        for handle in writers {
            writer_events.extend(join_writer(handle).await?);
        }
        writers_done.store(true, Ordering::Release);

        let mut total_processed = 0u64;
        let mut total_failed = 0u64;
        for handle in worker_handles {
            let (processed, failed) = join_worker(handle).await?;
            total_processed += processed;
            total_failed += failed;
        }
        ensure!(total_failed == 0, "outbox workers recorded failures");

        // The session event log is authoritative: contiguous, complete.
        let log = event_log(&setup.store, &setup.workspace_id, &session_id).await?;
        let total_seq = log.len() as i64;
        ensure!(
            total_seq == 91,
            "expected 91 committed events, got {total_seq}"
        );
        for (index, (seq, _id, _kind)) in log.iter().enumerate() {
            ensure!(
                *seq == index as i64 + 1,
                "event log gap at index {index}: seq {seq}"
            );
        }
        let log_by_seq: std::collections::HashMap<i64, (String, String)> = log
            .iter()
            .map(|(seq, id, kind)| (*seq, (id.clone(), kind.clone())))
            .collect();
        let writer_ids: std::collections::HashSet<&str> =
            writer_events.iter().map(|(_seq, id)| id.as_str()).collect();
        ensure!(
            writer_ids.len() == 60,
            "writers reported {} events",
            writer_ids.len()
        );
        for (seq, id) in &writer_events {
            let (log_id, _kind) = log_by_seq
                .get(seq)
                .ok_or_else(|| format!("writer event {id} at seq {seq} missing from log"))?;
            ensure!(log_id == id, "log/writer id mismatch at seq {seq}");
        }

        // Reconnect from the resume cursor: the remaining committed events are
        // replayed exactly once, continuing the first segment's seq.
        let mut resumed = SseReader::open(
            &setup.router,
            &stream_uri,
            Auth::Bearer(&claim.token),
            Some("60"),
        )
        .await?;
        let second_segment = resumed.read_contiguous(61, total_seq).await?;
        let extras = resumed.drain_quiet(QUIET_WINDOW).await?;
        ensure!(
            extras.is_empty(),
            "extra frames after full replay: {extras:?}"
        );

        for frame in first_segment.iter().chain(second_segment.iter()) {
            let seq = frame.id.expect("checked by read_contiguous");
            let (log_id, log_kind) = log_by_seq
                .get(&seq)
                .ok_or_else(|| format!("frame seq {seq} absent from log"))?;
            ensure!(
                frame.event.as_deref() == Some(log_kind.as_str()),
                "frame {seq} type {:?} != log {log_kind}",
                frame.event
            );
            ensure!(
                frame.data["id"] == log_id.as_str(),
                "frame {seq} id {} != log {log_id}",
                frame.data["id"]
            );
        }
        let delivered_ids: Vec<String> = first_segment
            .iter()
            .chain(second_segment.iter())
            .map(|frame| frame.data["id"].as_str().expect("id").to_owned())
            .collect();
        let unique_ids: std::collections::HashSet<&String> = delivered_ids.iter().collect();
        ensure!(
            unique_ids.len() == delivered_ids.len(),
            "duplicate event ids across stream segments"
        );
        let log_ids: std::collections::HashSet<&str> =
            log.iter().map(|(_seq, id, _kind)| id.as_str()).collect();
        ensure!(
            delivered_ids.len() as i64 == total_seq
                && delivered_ids.iter().all(|id| log_ids.contains(id.as_str())),
            "stream delivery does not cover the event log exactly once"
        );

        poll_until("all outbox rows processed", SETTLE_TIMEOUT, || async {
            let rows = outbox_rows(&setup.store, &setup.workspace_id).await?;
            Ok(rows.iter().all(|row| row.processed))
        })
        .await?;
        let rows = outbox_rows(&setup.store, &setup.workspace_id).await?;
        ensure!(
            rows.len() as i64 == total_seq,
            "outbox rows {} != committed events {total_seq}",
            rows.len()
        );
        for row in &rows {
            ensure!(
                row.attempts == 1,
                "outbox row {} reclaimed: attempts {}",
                row.id,
                row.attempts
            );
        }
        ensure!(
            total_processed == total_seq as u64,
            "workers processed {total_processed} rows, expected {total_seq}"
        );
        let row_seqs: std::collections::HashSet<i64> =
            rows.iter().map(|row| row.event_seq).collect();
        let row_ids: std::collections::HashSet<&str> =
            rows.iter().map(|row| row.event_id.as_str()).collect();
        let log_seqs: std::collections::HashSet<i64> =
            log.iter().map(|(seq, _id, _kind)| *seq).collect();
        ensure!(
            row_seqs == log_seqs && row_ids == log_ids,
            "outbox rows do not mirror the canonical event log"
        );

        let notifications = drain_notifications(&mut listener, QUIET_WINDOW).await?;
        let notified_keys: std::collections::HashSet<String> =
            notifications.iter().map(payload_key).collect();
        ensure!(
            notifications.len() == rows.len() && notified_keys.len() == rows.len(),
            "outbox notifications not exactly-once: {} notifications for {} rows",
            notifications.len(),
            rows.len()
        );
        let notified_seqs: std::collections::HashSet<i64> = notifications
            .iter()
            .map(|payload| payload["event_seq"].as_i64().unwrap_or_default())
            .collect();
        let log_seqs: std::collections::HashSet<i64> =
            log.iter().map(|(seq, _id, _kind)| *seq).collect();
        ensure!(
            notified_seqs == log_seqs,
            "notified event sequences differ from the event log"
        );
        Ok(())
    })
    .await;
}

/// Test 2: an injected trigger prevents outbox rows from being marked
/// processed and backs notifications off; the SSE stream still delivers the
/// canonical session-event frames, a `Last-Event-ID` reconnect recovers
/// events appended while disconnected, and recovery emits exactly one
/// notification per row without duplicate frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbox_mark_fault_keeps_sse_canonical_and_recovers_once() {
    with_temp_database("sse_ix_fault", |url| async move {
        let setup = setup(&url).await?;
        let agent_id = create_agent(&setup.router, &setup.admin_key).await?;
        let env_id = create_environment(&setup.router, &setup.admin_key).await?;
        let session_id =
            create_session(&setup.router, &setup.admin_key, &agent_id, &env_id).await?;

        sqlx::query(
            "CREATE FUNCTION sse_ix_fail_mark() RETURNS trigger \
             LANGUAGE plpgsql AS $$ \
             BEGIN \
               IF NEW.processed_at IS NOT NULL THEN \
                 RAISE EXCEPTION 'forced outbox mark failure for row %', NEW.id; \
               END IF; \
               RETURN NEW; \
             END \
             $$",
        )
        .execute(setup.store.pool())
        .await?;
        sqlx::query(
            "CREATE TRIGGER sse_ix_fail_mark \
             BEFORE UPDATE ON event_outbox \
             FOR EACH ROW EXECUTE FUNCTION sse_ix_fail_mark()",
        )
        .execute(setup.store.pool())
        .await?;

        let mut listener = PgListener::connect(&url).await?;
        listener.listen(OUTBOX_NOTIFICATION_CHANNEL).await?;

        let stream_uri = format!("/v1/sessions/{session_id}/events/stream?replay=1");
        let mut reader =
            SseReader::open(&setup.router, &stream_uri, Auth::ApiKey(&setup.admin_key), None)
                .await?;

        let batch_a = interrupt_events("faulta", 12);
        setup
            .store
            .append_events(
                &setup.workspace_id,
                &session_id,
                &batch_a,
                None,
                None,
                "sse-ix-fault-a",
            )
            .await?;

        // Outbox processing fails under the injected fault: rows stay
        // unprocessed with a retry backoff and no notification is published.
        let faulted = setup
            .store
            .process_event_outbox_batch("worker-fault", 50)
            .await?;
        ensure!(
            faulted.claimed == 13 && faulted.processed == 0 && faulted.failed == 13,
            "unexpected faulted batch result: {faulted:?}"
        );
        let rows = outbox_rows(&setup.store, &setup.workspace_id).await?;
        ensure!(rows.len() == 13, "expected 13 outbox rows, got {}", rows.len());
        for row in &rows {
            ensure!(
                !row.processed && row.attempts == 1,
                "faulted row {} not stuck: {row:?}",
                row.id
            );
        }
        let stuck = sqlx::query_scalar::<_, bool>(
            "SELECT bool_and(available_at > now()) AND bool_and(last_error LIKE '%forced outbox mark failure%') \
             FROM event_outbox WHERE workspace_id = $1 AND processed_at IS NULL",
        )
        .bind(&setup.workspace_id)
        .fetch_one(setup.store.pool())
        .await?;
        ensure!(stuck, "faulted rows missing backoff or injected error text");
        let probe = setup
            .store
            .claim_event_outbox_batch("worker-probe", 10, 5, 60)
            .await?;
        ensure!(
            probe.is_empty(),
            "backed-off rows were re-claimable immediately"
        );
        let early = drain_notifications(&mut listener, NO_NOTIFICATION_WINDOW).await?;
        ensure!(
            early.is_empty(),
            "notifications leaked while marks failed: {early:?}"
        );

        // The canonical SSE path is independent of outbox delivery: all 13
        // committed events still arrive despite the stuck outbox.
        let first_segment = reader.read_contiguous(1, 13).await?;
        let extras = reader.drain_quiet(QUIET_WINDOW).await?;
        ensure!(extras.is_empty(), "duplicate frames while outbox stuck: {extras:?}");
        let stuck_now = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND processed_at IS NULL",
        )
        .bind(&setup.workspace_id)
        .fetch_one(setup.store.pool())
        .await?;
        ensure!(
            stuck_now == 13,
            "outbox recovered on its own before the test did"
        );
        drop(reader);

        // While disconnected the notification stays lagged; reconnecting with
        // Last-Event-ID must recover everything via canonical replay.
        let batch_b = interrupt_events("faultb", 6);
        setup
            .store
            .append_events(
                &setup.workspace_id,
                &session_id,
                &batch_b,
                None,
                None,
                "sse-ix-fault-b",
            )
            .await?;
        let mut resumed = SseReader::open(
            &setup.router,
            &stream_uri,
            Auth::ApiKey(&setup.admin_key),
            Some("13"),
        )
        .await?;
        let second_segment = resumed.read_contiguous(14, 19).await?;
        let extras = resumed.drain_quiet(QUIET_WINDOW).await?;
        ensure!(
            extras.is_empty(),
            "reconnect produced extra frames: {extras:?}"
        );
        let log = event_log(&setup.store, &setup.workspace_id, &session_id).await?;
        ensure!(log.len() == 19, "expected 19 committed events");
        let delivered: Vec<String> = first_segment
            .iter()
            .chain(second_segment.iter())
            .map(|frame| frame.data["id"].as_str().expect("id").to_owned())
            .collect();
        let log_ids: Vec<&str> = log.iter().map(|(_seq, id, _kind)| id.as_str()).collect();
        let delivered_refs: Vec<&str> = delivered.iter().map(String::as_str).collect();
        ensure!(
            delivered_refs == log_ids,
            "stream+reconnect did not deliver the log exactly once"
        );

        // Recover: remove the fault, clear the backoff, and process again.
        sqlx::query("DROP TRIGGER sse_ix_fail_mark ON event_outbox")
            .execute(setup.store.pool())
            .await?;
        sqlx::query("DROP FUNCTION sse_ix_fail_mark()")
            .execute(setup.store.pool())
            .await?;
        sqlx::query(
            "UPDATE event_outbox SET available_at = now() - interval '1 second' \
             WHERE workspace_id = $1",
        )
        .bind(&setup.workspace_id)
        .execute(setup.store.pool())
        .await?;
        let recovered = setup
            .store
            .process_event_outbox_batch("worker-fault", 50)
            .await?;
        ensure!(
            recovered.claimed == 19 && recovered.processed == 19 && recovered.failed == 0,
            "unexpected recovered batch result: {recovered:?}"
        );
        let rows = outbox_rows(&setup.store, &setup.workspace_id).await?;
        for row in &rows {
            let expected_attempts = if row.event_seq <= 13 { 2 } else { 1 };
            ensure!(
                row.processed && row.attempts == expected_attempts,
                "recovered row {} wrong state: {row:?}",
                row.id
            );
        }
        let notifications = drain_notifications(&mut listener, QUIET_WINDOW).await?;
        let keys: std::collections::HashSet<String> =
            notifications.iter().map(payload_key).collect();
        ensure!(
            notifications.len() == 19 && keys.len() == 19,
            "recovery notifications not exactly-once: {} for 19 rows",
            notifications.len()
        );
        let late = drain_notifications(&mut listener, NO_NOTIFICATION_WINDOW).await?;
        ensure!(
            late.is_empty(),
            "duplicate notifications after recovery: {late:?}"
        );

        // Recovery must not re-emit SSE frames: a fresh stream from the final
        // cursor sees nothing new.
        let mut after_recovery = SseReader::open(
            &setup.router,
            &stream_uri,
            Auth::ApiKey(&setup.admin_key),
            Some("19"),
        )
        .await?;
        let extra_frames = after_recovery.drain_quiet(QUIET_WINDOW).await?;
        ensure!(
            extra_frames.is_empty(),
            "outbox recovery re-emitted SSE frames: {extra_frames:?}"
        );
        Ok(())
    })
    .await;
}

/// Test 3: a >200-event backlog forces multi-page replay; while new events
/// are appended and an outbox worker processes, two concurrent subscribers
/// must each see the full contiguous log and byte-identical canonical frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_page_replay_stays_ordered_and_canonical_across_subscribers() {
    with_temp_database("sse_ix_replay", |url| async move {
        let setup = setup(&url).await?;
        let agent_id = create_agent(&setup.router, &setup.admin_key).await?;
        let env_id = create_environment(&setup.router, &setup.admin_key).await?;
        let session_id =
            create_session(&setup.router, &setup.admin_key, &agent_id, &env_id).await?;

        let preset = interrupt_events("page", 250);
        setup
            .store
            .append_events(
                &setup.workspace_id,
                &session_id,
                &preset,
                None,
                None,
                "sse-ix-preset",
            )
            .await?;

        let stream_uri = format!("/v1/sessions/{session_id}/events/stream?replay=1");
        let mut reader_a = SseReader::open(
            &setup.router,
            &stream_uri,
            Auth::ApiKey(&setup.admin_key),
            None,
        )
        .await?;
        let mut reader_b = SseReader::open(
            &setup.router,
            &stream_uri,
            Auth::ApiKey(&setup.admin_key),
            None,
        )
        .await?;

        let writers_done = Arc::new(AtomicBool::new(false));
        let writer = {
            let store = setup.store.clone();
            let workspace_id = setup.workspace_id.clone();
            let session_id = session_id.clone();
            tokio::spawn(async move {
                let mut appended = Vec::new();
                for batch_index in 0..6usize {
                    let batch = interrupt_events(&format!("drip{batch_index}"), 20);
                    let rows = store
                        .append_events(
                            &workspace_id,
                            &session_id,
                            &batch,
                            None,
                            None,
                            "sse-ix-drip",
                        )
                        .await?;
                    appended.extend(rows.iter().map(|row| row.seq));
                    tokio::task::yield_now().await;
                }
                Ok::<_, ma_store::StoreError>(appended)
            })
        };
        let outbox_worker = {
            let store = setup.store.clone();
            let done = Arc::clone(&writers_done);
            tokio::spawn(run_outbox_worker(
                store,
                "worker-replay".to_owned(),
                50,
                Some(done),
            ))
        };

        let total_seq = 1 + 250 + 120;
        let frames_a = reader_a.read_contiguous(1, total_seq).await?;
        let frames_b = reader_b.read_contiguous(1, total_seq).await?;

        let appended = tokio::time::timeout(SETTLE_TIMEOUT, writer)
            .await
            .map_err(|_| "drip writer did not finish")?
            .map_err(|error| format!("drip writer panicked: {error}"))?
            .map_err(|error| format!("drip writer failed: {error}"))?;
        ensure!(appended.len() == 120, "drip writer appended too few");
        writers_done.store(true, Ordering::Release);
        let (processed, failed) = join_worker(outbox_worker).await?;
        ensure!(failed == 0, "outbox worker recorded failures during replay");

        let raw_a: Vec<&str> = frames_a.iter().map(|frame| frame.raw.as_str()).collect();
        let raw_b: Vec<&str> = frames_b.iter().map(|frame| frame.raw.as_str()).collect();
        ensure!(
            raw_a == raw_b,
            "concurrent subscribers diverged at frame {}",
            raw_a
                .iter()
                .zip(raw_b.iter())
                .position(|(left, right)| left != right)
                .map_or(usize::MAX, |index| index + 1)
        );
        for boundary in [200, 201, 250, 251, 371] {
            let frame = &frames_a[boundary as usize - 1];
            ensure!(
                frame.id == Some(boundary),
                "page boundary frame mismatch at {boundary}: {:?}",
                frame.id
            );
        }
        let log = event_log(&setup.store, &setup.workspace_id, &session_id).await?;
        ensure!(log.len() as i64 == total_seq, "event log length mismatch");
        for (index, (seq, id, _kind)) in log.iter().enumerate() {
            ensure!(
                *seq == index as i64 + 1 && frames_a[index].data["id"] == *id,
                "log/frame mismatch at seq {}",
                index + 1
            );
        }
        let extras_a = reader_a.drain_quiet(QUIET_WINDOW).await?;
        let extras_b = reader_b.drain_quiet(QUIET_WINDOW).await?;
        ensure!(
            extras_a.is_empty() && extras_b.is_empty(),
            "extra frames after full multi-page replay"
        );
        poll_until(
            "all replay-window rows processed",
            SETTLE_TIMEOUT,
            || async {
                let rows = outbox_rows(&setup.store, &setup.workspace_id).await?;
                Ok(rows.len() as i64 == total_seq && rows.iter().all(|row| row.processed))
            },
        )
        .await?;
        ensure!(
            processed as i64 == total_seq,
            "replay outbox worker processed {processed}, expected {total_seq}"
        );
        Ok(())
    })
    .await;
}

/// Test 4: two outbox workers with different ids drain the same backlog
/// concurrently; each row is processed exactly once, each notification fires
/// exactly once, and a live subscriber keeps seeing exactly-once frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_outbox_workers_process_each_row_once() {
    with_temp_database("sse_ix_workers", |url| async move {
        let setup = setup(&url).await?;
        let agent_id = create_agent(&setup.router, &setup.admin_key).await?;
        let env_id = create_environment(&setup.router, &setup.admin_key).await?;
        let session_id =
            create_session(&setup.router, &setup.admin_key, &agent_id, &env_id).await?;
        let backlog = interrupt_events("dual", 60);
        setup
            .store
            .append_events(
                &setup.workspace_id,
                &session_id,
                &backlog,
                None,
                None,
                "sse-ix-backlog",
            )
            .await?;

        let mut listener = PgListener::connect(&url).await?;
        listener.listen(OUTBOX_NOTIFICATION_CHANNEL).await?;

        let stream_uri = format!("/v1/sessions/{session_id}/events/stream?replay=1");
        let mut reader =
            SseReader::open(&setup.router, &stream_uri, Auth::ApiKey(&setup.admin_key), None)
                .await?;

        let worker_a = {
            let store = setup.store.clone();
            tokio::spawn(run_outbox_worker(
                store,
                "worker-alpha".to_owned(),
                9,
                None,
            ))
        };
        let worker_b = {
            let store = setup.store.clone();
            tokio::spawn(run_outbox_worker(store, "worker-beta".to_owned(), 9, None))
        };
        let (processed_a, failed_a) = join_worker(worker_a).await?;
        let (processed_b, failed_b) = join_worker(worker_b).await?;
        ensure!(
            failed_a == 0 && failed_b == 0,
            "workers recorded failures: {failed_a}/{failed_b}"
        );

        let total_seq = 61;
        let frames = reader.read_contiguous(1, total_seq).await?;
        let extras = reader.drain_quiet(QUIET_WINDOW).await?;
        ensure!(
            extras.is_empty(),
            "extra frames during concurrent outbox processing: {extras:?}"
        );
        ensure!(frames.len() as i64 == total_seq, "frame count mismatch");

        let rows = outbox_rows(&setup.store, &setup.workspace_id).await?;
        ensure!(
            rows.len() as i64 == total_seq,
            "outbox rows {} != {total_seq}",
            rows.len()
        );
        for row in &rows {
            ensure!(
                row.processed && row.attempts == 1,
                "row {} double-claimed or unprocessed: {row:?}",
                row.id
            );
        }
        let processed_total = processed_a + processed_b;
        ensure!(
            processed_total == total_seq as u64,
            "workers processed {processed_total} total (a={processed_a}, b={processed_b}), expected {total_seq}"
        );
        ensure!(
            processed_a > 0 && processed_b > 0,
            "workers did not share the backlog: a={processed_a}, b={processed_b}"
        );
        let notifications = drain_notifications(&mut listener, QUIET_WINDOW).await?;
        let keys: std::collections::HashSet<String> =
            notifications.iter().map(payload_key).collect();
        ensure!(
            notifications.len() as i64 == total_seq && keys.len() as i64 == total_seq,
            "notifications not exactly-once: {} for {total_seq} rows",
            notifications.len()
        );
        let notified_event_ids: std::collections::HashSet<String> = notifications
            .iter()
            .map(|payload| payload["event_id"].as_str().unwrap_or_default().to_owned())
            .collect();
        let log = event_log(&setup.store, &setup.workspace_id, &session_id).await?;
        let log_ids: std::collections::HashSet<String> =
            log.iter().map(|(_seq, id, _kind)| id.clone()).collect();
        ensure!(
            log.len() as i64 == total_seq && notified_event_ids == log_ids,
            "notified event ids differ from the canonical event log"
        );
        Ok(())
    })
    .await;
}
