// SPDX-License-Identifier: Apache-2.0

//! Batched attempt and tool-call upserts for fenced harness commits.
//!
//! Each write set is collapsed to one row per conflict key in Rust before the
//! single `UNNEST` upsert so duplicate keys keep the same last-wins update and
//! first-occurrence insert semantics as sequential per-row upserts.

use serde_json::Value;
use sqlx::{Postgres, Transaction};

use super::{HarnessAttemptWrite, HarnessLease, HarnessToolCallWrite};
use crate::StoreError;
use crate::usage::{TokenUsage, UsageLedgerBatchEntry, record_usage_batch_tx};

pub(crate) struct AttemptBatchRow<'a> {
    pub(crate) first: &'a HarnessAttemptWrite,
    pub(crate) last: &'a HarnessAttemptWrite,
    pub(crate) terminal: bool,
}

pub(crate) fn batch_attempts(attempts: &[HarnessAttemptWrite]) -> Vec<AttemptBatchRow<'_>> {
    let mut rows: Vec<AttemptBatchRow<'_>> = Vec::with_capacity(attempts.len());
    for attempt in attempts {
        let terminal = attempt.state != "started";
        if let Some(row) = rows
            .iter_mut()
            .find(|row| row.first.id.as_str() == attempt.id.as_str())
        {
            row.last = attempt;
            row.terminal |= terminal;
        } else {
            rows.push(AttemptBatchRow {
                first: attempt,
                last: attempt,
                terminal,
            });
        }
    }
    rows
}

pub(crate) struct ToolCallBatchRow<'a> {
    pub(crate) first: &'a HarnessToolCallWrite,
    pub(crate) last: &'a HarnessToolCallWrite,
    pub(crate) work_id: Option<&'a str>,
    pub(crate) claim_generation: Option<i64>,
    pub(crate) result_event_id: Option<&'a str>,
    pub(crate) mcp_snapshot_sha256: Option<&'a str>,
    pub(crate) child_thread_id: Option<&'a str>,
}

pub(crate) fn batch_tool_calls(calls: &[HarnessToolCallWrite]) -> Vec<ToolCallBatchRow<'_>> {
    let mut rows: Vec<ToolCallBatchRow<'_>> = Vec::with_capacity(calls.len());
    for call in calls {
        if let Some(row) = rows
            .iter_mut()
            .find(|row| row.first.tool_use_id.as_str() == call.tool_use_id.as_str())
        {
            row.last = call;
            if let Some(work_id) = call.work_id.as_deref() {
                row.work_id = Some(work_id);
            }
            if let Some(claim_generation) = call.claim_generation {
                row.claim_generation = Some(claim_generation);
            }
            if let Some(result_event_id) = call.result_event_id.as_deref() {
                row.result_event_id = Some(result_event_id);
            }
            if let Some(snapshot) = call.mcp_snapshot_sha256.as_deref() {
                row.mcp_snapshot_sha256 = Some(snapshot);
            }
            if let Some(child_thread_id) = call.child_thread_id.as_deref() {
                row.child_thread_id = Some(child_thread_id);
            }
        } else {
            rows.push(ToolCallBatchRow {
                first: call,
                last: call,
                work_id: call.work_id.as_deref(),
                claim_generation: call.claim_generation,
                result_event_id: call.result_event_id.as_deref(),
                mcp_snapshot_sha256: call.mcp_snapshot_sha256.as_deref(),
                child_thread_id: call.child_thread_id.as_deref(),
            });
        }
    }
    rows
}

/// Upserts attempts and records terminal-attempt usage in the caller's transaction.
pub(super) async fn upsert_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    lease: &HarnessLease,
    attempts: &[HarnessAttemptWrite],
) -> Result<(), StoreError> {
    if attempts.is_empty() {
        return Ok(());
    }
    let rows = batch_attempts(attempts);
    let ids: Vec<&str> = rows.iter().map(|row| row.first.id.as_str()).collect();
    let start_event_ids: Vec<&str> = rows
        .iter()
        .map(|row| row.first.start_event_id.as_str())
        .collect();
    let provider_ids: Vec<&str> = rows
        .iter()
        .map(|row| row.first.provider_id.as_str())
        .collect();
    let wire_models: Vec<&str> = rows
        .iter()
        .map(|row| row.first.wire_model.as_str())
        .collect();
    let request_manifests: Vec<&Value> =
        rows.iter().map(|row| &row.first.request_manifest).collect();
    let states: Vec<&str> = rows.iter().map(|row| row.last.state.as_str()).collect();
    let provider_states: Vec<&Value> = rows.iter().map(|row| &row.last.provider_state).collect();
    let usages: Vec<&Value> = rows.iter().map(|row| &row.last.usage).collect();
    let errors: Vec<Option<&Value>> = rows.iter().map(|row| row.last.error.as_ref()).collect();
    let terminals: Vec<bool> = rows.iter().map(|row| row.terminal).collect();
    sqlx::query(
        "INSERT INTO harness_model_attempts \
         (id, workspace_id, session_id, thread_id, run_id, start_event_id, provider_id, \
          wire_model, request_manifest, state, provider_state, usage, error, ended_at) \
         SELECT u.id, $11, $12, $13, $14, u.start_event_id, u.provider_id, u.wire_model, \
                u.request_manifest, u.state, u.provider_state, u.usage, u.error, \
                CASE WHEN u.terminal THEN now() ELSE NULL END \
         FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::jsonb[], \
                     $6::text[], $7::jsonb[], $8::jsonb[], $9::jsonb[], $10::bool[]) \
           AS u(id, start_event_id, provider_id, wire_model, request_manifest, state, \
                provider_state, usage, error, terminal) \
         ON CONFLICT (id) DO UPDATE SET \
            state = EXCLUDED.state, provider_state = EXCLUDED.provider_state, \
            usage = EXCLUDED.usage, error = EXCLUDED.error, \
            ended_at = COALESCE(EXCLUDED.ended_at, harness_model_attempts.ended_at)",
    )
    .bind(&ids)
    .bind(&start_event_ids)
    .bind(&provider_ids)
    .bind(&wire_models)
    .bind(&request_manifests)
    .bind(&states)
    .bind(&provider_states)
    .bind(&usages)
    .bind(&errors)
    .bind(&terminals)
    .bind(&lease.workspace_id)
    .bind(&lease.session_id)
    .bind(&lease.thread_id)
    .bind(&lease.run_id)
    .execute(&mut **tx)
    .await?;
    let entries: Vec<UsageLedgerBatchEntry<'_>> = attempts
        .iter()
        .filter(|attempt| attempt.state != "started")
        .map(|attempt| UsageLedgerBatchEntry {
            session_id: &lease.session_id,
            attempt_id: &attempt.id,
            provider_id: &attempt.provider_id,
            model: &attempt.wire_model,
            usage: TokenUsage::from_json(&attempt.usage),
        })
        .collect();
    record_usage_batch_tx(tx, &lease.workspace_id, &entries).await
}

/// Upserts tool-call projections in the caller's transaction.
pub(super) async fn upsert_tool_calls_tx(
    tx: &mut Transaction<'_, Postgres>,
    lease: &HarnessLease,
    calls: &[HarnessToolCallWrite],
) -> Result<(), StoreError> {
    if calls.is_empty() {
        return Ok(());
    }
    let rows = batch_tool_calls(calls);
    let tool_use_ids: Vec<&str> = rows
        .iter()
        .map(|row| row.first.tool_use_id.as_str())
        .collect();
    let families: Vec<&str> = rows.iter().map(|row| row.first.family.as_str()).collect();
    let names: Vec<&str> = rows.iter().map(|row| row.first.name.as_str()).collect();
    let states: Vec<&str> = rows.iter().map(|row| row.last.state.as_str()).collect();
    let work_ids: Vec<Option<&str>> = rows.iter().map(|row| row.work_id).collect();
    let claim_generations: Vec<Option<i64>> = rows.iter().map(|row| row.claim_generation).collect();
    let result_event_ids: Vec<Option<&str>> = rows.iter().map(|row| row.result_event_id).collect();
    let mcp_snapshots: Vec<Option<&str>> = rows.iter().map(|row| row.mcp_snapshot_sha256).collect();
    let child_thread_ids: Vec<Option<&str>> = rows.iter().map(|row| row.child_thread_id).collect();
    sqlx::query(
        "INSERT INTO harness_tool_calls \
         (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, \
          work_id, claim_generation, result_event_id, mcp_snapshot_sha256, child_thread_id) \
         SELECT u.tool_use_id, $10, $11, $12, $13, u.family, u.name, u.state, u.work_id, \
                u.claim_generation, u.result_event_id, u.mcp_snapshot_sha256, u.child_thread_id \
         FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], \
                     $6::bigint[], $7::text[], $8::text[], $9::text[]) \
           AS u(tool_use_id, family, name, state, work_id, claim_generation, result_event_id, \
                mcp_snapshot_sha256, child_thread_id) \
         ON CONFLICT (tool_use_id) DO UPDATE SET \
            state = EXCLUDED.state, \
            work_id = COALESCE(EXCLUDED.work_id, harness_tool_calls.work_id), \
            claim_generation = COALESCE(EXCLUDED.claim_generation, harness_tool_calls.claim_generation), \
            result_event_id = COALESCE(EXCLUDED.result_event_id, harness_tool_calls.result_event_id), \
            mcp_snapshot_sha256 = COALESCE(EXCLUDED.mcp_snapshot_sha256, harness_tool_calls.mcp_snapshot_sha256), \
            child_thread_id = COALESCE(EXCLUDED.child_thread_id, harness_tool_calls.child_thread_id), \
            updated_at = now()",
    )
    .bind(&tool_use_ids)
    .bind(&families)
    .bind(&names)
    .bind(&states)
    .bind(&work_ids)
    .bind(&claim_generations)
    .bind(&result_event_ids)
    .bind(&mcp_snapshots)
    .bind(&child_thread_ids)
    .bind(&lease.workspace_id)
    .bind(&lease.session_id)
    .bind(&lease.thread_id)
    .bind(&lease.run_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
