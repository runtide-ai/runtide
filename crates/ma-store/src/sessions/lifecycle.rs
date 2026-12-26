// SPDX-License-Identifier: Apache-2.0

//! Session lifecycle, creation, queries, updates, and status transitions.

use std::collections::HashMap;

use serde_json::{Map, Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{
    NewSession, NewSessionEvent, SESSION_COLUMNS, SessionRow, SessionStatusWrite, SessionThreadRow,
    StoreError, THREAD_COLUMNS, archive_session_row_tx, format_rfc3339, parse_domain_status,
    resolve_session_agent, resource_id_for, resource_targets::ResourceTargetAuth,
    transition_session_status_tx,
};
use crate::attribution::{ResourceAttribution, resolve_privacy_attribution};
use crate::kms::Kms;
use crate::resource_access::ResourceAccess;
use crate::{Store, map_session_write_error};

impl Store {
    pub(crate) async fn primary_thread_id(
        tx: &mut Transaction<'_, Postgres>,
        session_id: &str,
    ) -> Result<String, StoreError> {
        let id: Option<String> = sqlx::query_scalar(
            "SELECT id FROM session_threads WHERE session_id = $1 \
             AND parent_thread_id IS NULL ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        id.ok_or(StoreError::NotFound)
    }

    /// Creates a session with its primary thread, resources, and initial events.
    pub async fn create_session(
        &self,
        input: &NewSession,
        kms: &dyn Kms,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<SessionRow, StoreError> {
        self.create_session_with_admission(input, kms, actor, |_, _, _| Ok(()))
            .await
    }

    /// Creates a session after validating resolved multiagent snapshots for admission.
    pub async fn create_session_with_admission<F>(
        &self,
        input: &NewSession,
        kms: &dyn Kms,
        actor: impl Into<ResourceAttribution>,
        validate_multiagent: F,
    ) -> Result<SessionRow, StoreError>
    where
        F: Fn(&str, i32, &Value) -> Result<(), String>,
    {
        self.create_session_with_admission_inner(input, kms, actor, &validate_multiagent, None)
            .await
    }

    /// Creates a session after validating resolved multiagent snapshots for admission.
    #[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
    pub(super) async fn create_session_with_admission_inner<F>(
        &self,
        input: &NewSession,
        kms: &dyn Kms,
        actor: impl Into<ResourceAttribution>,
        validate_multiagent: &F,
        access: Option<&ResourceAccess<'_>>,
    ) -> Result<SessionRow, StoreError>
    where
        F: Fn(&str, i32, &Value) -> Result<(), String>,
    {
        let attribution = actor.into();
        let needs_dek = input
            .resources
            .iter()
            .any(|resource| resource.kind == "github_repository");
        let dek = if needs_dek {
            Some(
                self.get_or_create_active_dek(&input.workspace_id, kms)
                    .await?,
            )
        } else {
            None
        };
        let mut tx = self.begin_scoped_tx(&input.workspace_id).await?;
        crate::mutation_guard::lock_workspace_for_new_work(&mut tx, &input.workspace_id).await?;
        let resolved_attribution =
            resolve_privacy_attribution(&mut tx, &input.workspace_id, &attribution).await?;
        // Serialize session creation on the workspace limits row so concurrent
        // requests cannot both pass a max_active_sessions check.
        let configured_limit: Option<Option<i32>> = sqlx::query_scalar(
            "SELECT max_active_sessions FROM workspace_limits \
             WHERE workspace_id = $1 FOR UPDATE",
        )
        .bind(&input.workspace_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(Some(limit)) = configured_limit {
            if limit <= 0 {
                return Err(StoreError::RateLimited(
                    "workspace active session limit reached".to_owned(),
                ));
            }
            let active: i64 = sqlx::query_scalar(
                "SELECT count(*)::bigint FROM sessions \
                 WHERE workspace_id = $1 AND archived_at IS NULL AND status <> 'terminated'",
            )
            .bind(&input.workspace_id)
            .fetch_one(&mut *tx)
            .await?;
            if active >= i64::from(limit) {
                return Err(StoreError::RateLimited(
                    "workspace active session limit reached".to_owned(),
                ));
            }
        }
        let resolved = resolve_session_agent(&mut tx, &input.workspace_id, &input.agent).await?;
        let agent_id = resolved.id;
        let agent_version = resolved.version;
        let agent_snapshot = resolved.snapshot;
        let harness_id = resolved.harness_id;
        let harness_version = resolved.harness_version;
        if let Some(agents) = agent_snapshot
            .get("multiagent")
            .and_then(|value| value.get("agents"))
            .and_then(Value::as_array)
        {
            validate_multiagent(&harness_id, harness_version, &agent_snapshot)
                .map_err(StoreError::Invalid)?;
            for member in agents {
                validate_multiagent(&harness_id, harness_version, member)
                    .map_err(StoreError::Invalid)?;
            }
        }
        let environment: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments \
             WHERE workspace_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(&input.workspace_id)
        .bind(&input.environment_id)
        .fetch_optional(&mut *tx)
        .await?;
        match environment {
            None => return Err(StoreError::NotFound),
            Some(Some(_)) => {
                return Err(StoreError::Invalid(
                    "environment is archived and cannot start a session".to_owned(),
                ));
            }
            Some(None) => {}
        }
        for vault_id in &input.vault_ids {
            let vault: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
                "SELECT archived_at FROM vaults \
                 WHERE workspace_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(&input.workspace_id)
            .bind(vault_id)
            .fetch_optional(&mut *tx)
            .await?;
            match vault {
                None => return Err(StoreError::NotFound),
                Some(Some(_)) => {
                    return Err(StoreError::Invalid(format!("vault {vault_id} is archived")));
                }
                Some(None) => {}
            }
        }
        if let Some(access) = access {
            match self
                .authorize_session_resource_targets_tx(&mut tx, access, &input.resources)
                .await?
            {
                ResourceTargetAuth::Allow => {}
                ResourceTargetAuth::NotFound => return Err(StoreError::NotFound),
                ResourceTargetAuth::Denied(error) => {
                    tx.commit().await?;
                    return Err(error);
                }
            }
        }
        let session_sql = format!(
            "INSERT INTO sessions \
             (id, workspace_id, environment_id, deployment_id, agent_id, agent_version, \
              agent_snapshot, title, metadata, status, vault_ids, revision, harness_id, \
              harness_version, owner_subject_type, owner_subject_id, created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'idle', $10, 1, $11, $12, $13, $14, $15) \
             RETURNING {SESSION_COLUMNS}"
        );
        let mut session = sqlx::query_as::<_, SessionRow>(&session_sql)
            .bind(&input.id)
            .bind(&input.workspace_id)
            .bind(&input.environment_id)
            .bind(&input.deployment_id)
            .bind(&agent_id)
            .bind(agent_version)
            .bind(&agent_snapshot)
            .bind(&input.title)
            .bind(&input.metadata)
            .bind(&input.vault_ids)
            .bind(&harness_id)
            .bind(harness_version)
            .bind(resolved_attribution.owner_subject_type)
            .bind(resolved_attribution.owner_subject_id)
            .bind(resolved_attribution.created_by_principal_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| map_session_write_error(error, "session already exists"))?;
        let thread_sql = format!(
            "INSERT INTO session_threads \
             (id, workspace_id, session_id, parent_thread_id, status, agent_snapshot, \
              harness_id, harness_version) \
             VALUES ($1, $2, $3, NULL, 'idle', $4, $5, $6) \
             RETURNING {THREAD_COLUMNS}"
        );
        sqlx::query_as::<_, SessionThreadRow>(&thread_sql)
            .bind(&input.primary_thread_id)
            .bind(&input.workspace_id)
            .bind(&input.id)
            .bind(&agent_snapshot)
            .bind(&harness_id)
            .bind(harness_version)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| map_session_write_error(error, "session thread already exists"))?;
        let mut resource_count = 0usize;
        for resource in &input.resources {
            let resource_id = resource_id_for(resource);
            let resolved = Self::resolve_resource(
                &mut tx,
                &input.workspace_id,
                &input.id,
                &resource_id,
                resource,
                dek.as_ref(),
            )
            .await?;
            Self::ensure_resource_not_duplicated(&mut tx, &input.id, &resolved).await?;
            Self::insert_resource(
                &mut tx,
                &resource_id,
                &input.workspace_id,
                &input.id,
                &resolved,
            )
            .await?;
            resource_count += 1;
        }
        let mut outcomes: Vec<Value> = Vec::new();
        let mut next_seq = 0i64;
        let (initial_rows, new_count, new_actionable) = Self::append_event_rows(
            &mut tx,
            &input.workspace_id,
            &input.id,
            &input.primary_thread_id,
            &input.primary_thread_id,
            &input.initial_events,
            &HashMap::new(),
            &mut next_seq,
            &mut outcomes,
        )
        .await?;
        if new_count > 0 {
            Self::wake_harness_on_events_tx(
                &mut tx,
                &input.workspace_id,
                &input.id,
                &input.primary_thread_id,
                &initial_rows,
                &session.status,
                session.stop_reason.as_ref(),
            )
            .await?;
        }
        let extra_revision = i64::try_from(resource_count + new_count).unwrap_or(0);
        if extra_revision > 0 || !outcomes.is_empty() {
            session = sqlx::query_as::<_, SessionRow>(&format!(
                "UPDATE sessions SET outcome_evaluations = $3, revision = revision + $4, \
                 updated_at = now() WHERE workspace_id = $1 AND id = $2 \
                 RETURNING {SESSION_COLUMNS}"
            ))
            .bind(&input.workspace_id)
            .bind(&input.id)
            .bind(Value::Array(outcomes))
            .bind(extra_revision)
            .fetch_one(&mut *tx)
            .await?;
            if new_count > 0 {
                Self::notify_session(&mut tx, &input.workspace_id, &input.id).await?;
            }
        }
        if new_actionable {
            Self::ensure_session_work_in_tx(
                &mut tx,
                &input.workspace_id,
                &input.id,
                &input.environment_id,
            )
            .await?;
        }
        self.append_audit(
            &mut tx,
            &input.workspace_id,
            &attribution.audit_actor,
            "session.create",
            Some("session"),
            Some(&input.id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(session)
    }

    /// Fetches one session.
    pub async fn get_session(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionRow>(&format!(
            "SELECT {SESSION_COLUMNS} FROM sessions WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    pub(crate) async fn stop_session_work_and_revoke_tokens(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE environment_work \
             SET state = 'stopped', stop_requested_at = COALESCE(stop_requested_at, now()), \
                 stopped_at = COALESCE(stopped_at, now()), claim_worker_id = NULL, \
                 claimed_at = NULL, revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
               AND state <> 'stopped'",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE session_tokens SET revoked_at = COALESCE(revoked_at, now()) \
             WHERE workspace_id = $1 AND session_id = $2 AND revoked_at IS NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE harness_runs \
             SET state = 'cancelled', runnable = false, wake_reason = NULL, \
                 lease_owner = NULL, lease_expires_at = NULL, \
                 completed_at = COALESCE(completed_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        let terminated_children =
            super::threads::terminate_child_threads_tx(tx, workspace_id, session_id, now).await?;
        if terminated_children > 0 {
            Self::notify_session(tx, workspace_id, session_id).await?;
        }
        Ok(())
    }

    /// Archives a session and revokes its active grants in the caller's transaction.
    pub(crate) async fn archive_session_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        actor: &str,
        revoked_by_principal_id: Option<&str>,
    ) -> Result<SessionRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let row = archive_session_row_tx(tx, workspace_id, session_id, now)
            .await?
            .ok_or(StoreError::NotFound)?;
        Self::stop_session_work_and_revoke_tokens(tx, workspace_id, session_id, now).await?;
        crate::resource_access::revoke_resource_grants_tx(
            tx,
            workspace_id,
            ma_domain::authorization::ResourceType::Session,
            session_id,
            revoked_by_principal_id,
        )
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "session.archive",
            Some("session"),
            Some(session_id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    /// Permanently deletes a session and revokes its active grants in the
    /// caller's transaction.
    pub(crate) async fn delete_session_with_event_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        event: &NewSessionEvent,
        actor: &str,
        revoked_by_principal_id: Option<&str>,
    ) -> Result<String, StoreError> {
        let processed_at = super::deleted::validate_deleted_event(event)?;
        let id: String = sqlx::query_scalar(
            "SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let next_seq: i64 = sqlx::query_scalar(
            "SELECT GREATEST( \
               COALESCE((SELECT MAX(seq) FROM session_events \
                         WHERE workspace_id = $1 AND session_id = $2), 0), \
               COALESCE((SELECT MAX(seq) FROM session_deleted_events \
                         WHERE workspace_id = $1 AND session_id = $2), 0) \
             ) + 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO session_deleted_events \
             (workspace_id, session_id, seq, id, processed_at) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(next_seq)
        .bind(&event.id)
        .bind(processed_at)
        .execute(&mut **tx)
        .await?;
        Self::notify_session(tx, workspace_id, session_id).await?;
        crate::resource_access::revoke_resource_grants_tx(
            tx,
            workspace_id,
            ma_domain::authorization::ResourceType::Session,
            session_id,
            revoked_by_principal_id,
        )
        .await?;
        sqlx::query("DELETE FROM sessions WHERE workspace_id = $1 AND id = $2")
            .bind(workspace_id)
            .bind(session_id)
            .execute(&mut **tx)
            .await?;
        crate::outbox_lock::lock_event_outbox_rows_tx(
            tx,
            crate::outbox_lock::OutboxRowsLock::Session {
                workspace_id,
                session_id,
            },
        )
        .await?;
        sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1 AND session_id = $2")
            .bind(workspace_id)
            .bind(session_id)
            .execute(&mut **tx)
            .await?;
        sqlx::query(
            "INSERT INTO deletion_tombstones \
             (workspace_id, resource_type, resource_id, status, attempts, completed_at) \
             VALUES ($1, 'session', $2, 'completed', 0, now()) \
             ON CONFLICT (resource_type, resource_id) DO UPDATE SET \
               status = 'completed', \
               completed_at = COALESCE(deletion_tombstones.completed_at, now()), \
               last_error = NULL \
             WHERE deletion_tombstones.workspace_id = EXCLUDED.workspace_id",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "session.delete",
            Some("session"),
            Some(&id),
            "success",
            None,
        )
        .await?;
        Ok(id)
    }

    /// Server-side status transition that appends the lifecycle event atomically.
    pub async fn set_session_status(
        &self,
        workspace_id: &str,
        session_id: &str,
        status: &str,
        stop_reason: Option<Value>,
        actor: &str,
    ) -> Result<SessionRow, StoreError> {
        let next_status = parse_domain_status(status)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, SessionRow>(&format!(
            "SELECT {SESSION_COLUMNS} FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict("session is archived".to_owned()));
        }
        let current_status = parse_domain_status(&current.status)?;
        if !current_status.can_transition_to(next_status) {
            return Err(StoreError::Invalid(format!(
                "session status cannot transition from {} to {status}",
                current.status
            )));
        }
        let stop = if next_status == ma_domain::SessionStatus::Idle {
            stop_reason.or_else(|| Some(json!({"type": "end_turn"})))
        } else {
            None
        };
        let now = OffsetDateTime::now_utc();
        let row = transition_session_status_tx(
            &mut tx,
            workspace_id,
            session_id,
            &SessionStatusWrite {
                status,
                stop_reason: stop.as_ref(),
                usage: None,
                outcome_evaluations: None,
                at: now,
            },
        )
        .await?
        .ok_or(StoreError::NotFound)?;
        if next_status == ma_domain::SessionStatus::Terminated {
            Self::stop_session_work_and_revoke_tokens(&mut tx, workspace_id, session_id, now)
                .await?;
        }
        let primary = Self::primary_thread_id(&mut tx, session_id).await?;
        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM session_events WHERE session_id = $1",
        )
        .bind(session_id)
        .fetch_one(&mut *tx)
        .await?;
        let event_id = format!("sevt_{}", uuid::Uuid::now_v7().simple());
        let event_type = match next_status {
            ma_domain::SessionStatus::Rescheduling => "session.status_rescheduled",
            ma_domain::SessionStatus::Running => "session.status_running",
            ma_domain::SessionStatus::Idle => "session.status_idle",
            ma_domain::SessionStatus::Terminated => "session.status_terminated",
        };
        let mut payload = Map::new();
        payload.insert("type".to_owned(), Value::String(event_type.to_owned()));
        payload.insert("id".to_owned(), Value::String(event_id.clone()));
        payload.insert(
            "processed_at".to_owned(),
            Value::String(format_rfc3339(now)),
        );
        if next_status == ma_domain::SessionStatus::Idle {
            payload.insert(
                "stop_reason".to_owned(),
                stop.clone().unwrap_or_else(|| json!({"type": "end_turn"})),
            );
        }
        sqlx::query(
            "INSERT INTO session_events (workspace_id, session_id, seq, id, thread_id, type, data) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(next_seq)
        .bind(&event_id)
        .bind(&primary)
        .bind(event_type)
        .bind(Value::Object(payload))
        .execute(&mut *tx)
        .await?;
        crate::outbox::enqueue_event_outbox_tx(
            &mut tx,
            workspace_id,
            session_id,
            &event_id,
            next_seq,
            event_type,
        )
        .await?;
        Self::notify_session(&mut tx, workspace_id, session_id).await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session.status",
            Some("session"),
            Some(session_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
