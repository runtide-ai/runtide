// SPDX-License-Identifier: Apache-2.0

//! Owner-scoped privacy resource authorization matrix, bypass coverage, and
//! structured authorization audit tests.

#[path = "authorization/audit.rs"]
mod audit;
#[path = "authorization/cases.rs"]
mod cases;
#[path = "authorization/deployment_audit.rs"]
mod deployment_audit;
#[path = "authorization/deployment_mounts.rs"]
mod deployment_mounts;
#[path = "authorization/deployment_resources.rs"]
mod deployment_resources;
#[path = "authorization/dream_execution.rs"]
mod dream_execution;

#[path = "authorization/dream_inputs.rs"]
mod dream_inputs;

#[path = "authorization/dream_resources.rs"]
mod dream_resources;
#[path = "authorization/grants.rs"]
mod grants;
#[path = "authorization/matrix.rs"]
mod matrix;
#[path = "authorization/memory_audit.rs"]
mod memory_audit;
#[path = "authorization/memory_resources.rs"]
mod memory_resources;
#[path = "authorization/mount_audit.rs"]
mod mount_audit;
#[path = "authorization/session_attach_auth.rs"]
mod session_attach_auth;
#[path = "authorization/session_attachment_reads.rs"]
mod session_attachment_reads;
#[path = "authorization/session_effective_tools.rs"]
mod session_effective_tools;
#[path = "authorization/session_mounts.rs"]
mod session_mounts;
#[path = "authorization/sharing_denials.rs"]
mod sharing_denials;
#[path = "authorization/sharing_membership.rs"]
mod sharing_membership;
#[path = "authorization/sharing_routes.rs"]
mod sharing_routes;
#[path = "authorization/support.rs"]
mod support;
#[path = "authorization/worker_invariants.rs"]
mod worker_invariants;
