// SPDX-License-Identifier: Apache-2.0

//! Deployment definitions, resource secrets, runs, readiness, and scheduler support.

mod authorized;
mod crud;
mod lifecycle;
mod queries;
mod readiness;
mod run_admission;
mod runs;
mod scheduler;
mod secrets;
mod types;

pub use types::{
    DeploymentErrorType, DeploymentListFilters, DeploymentResourceSecretInput, DeploymentRow,
    DeploymentRunListFilters, DeploymentRunRow, DeploymentUpdate, NewDeployment,
};

pub(super) const DEPLOYMENT_COLUMNS: &str = "id, workspace_id, name, description, agent_id, \
    agent_version, environment_id, vault_ids, initial_events, resources, metadata, \
    schedule_expression, schedule_timezone, schedule_last_run_at, schedule_anchor_at, status, \
    paused_reason, revision, archived_at, created_at, updated_at, owner_subject_type, \
    owner_subject_id, created_by_principal_id";
pub(super) const DEPLOYMENT_RUN_COLUMNS: &str = "id, workspace_id, deployment_id, agent_id, \
    agent_version, trigger_type, scheduled_at, session_id, error, revision, created_at, updated_at";
