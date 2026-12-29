// SPDX-License-Identifier: Apache-2.0

//! Schema metadata and `config check` row rendering for Environment worker auto-launch.

use super::check::rows::{SettingRow, UNSET, push_plain, push_secret};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};
use super::worker_launch::{
    ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS, ENV_WORKER_LAUNCH_BACKOFF_MAX_MS,
    ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE, ENV_WORKER_LAUNCH_CREDENTIAL,
    ENV_WORKER_LAUNCH_CREDENTIAL_FILE, ENV_WORKER_LAUNCH_DEFAULT_PROFILE,
    ENV_WORKER_LAUNCH_ENABLED, ENV_WORKER_LAUNCH_FAILURE_THRESHOLD, ENV_WORKER_LAUNCH_GLOBAL_CAP,
    ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS, ENV_WORKER_LAUNCH_LEASE_SECONDS,
    ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE, ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS,
    ENV_WORKER_LAUNCH_QUEUE_CAP, ENV_WORKER_LAUNCH_SWEEP_BATCH, ENV_WORKER_LAUNCH_SWEEP_SECONDS,
    WorkerLaunchConfig, lease_within_presence_ratio,
};

pub(crate) const SETTINGS: &[SettingSpec] = &[
    plain(
        "worker_launch_enabled",
        ENV_WORKER_LAUNCH_ENABLED,
        "Enable Environment worker auto-launch extension write routes and the internal launcher API; default false (read route and capabilities stay available).",
    ),
    plain(
        "worker_launch_credential_file",
        ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
        "Preferred accepted launcher credential file: regular, non-symlink, mode 0600 or stricter, one ma_lau_... or sha256:<64 hex> value per line; required when worker_launch_enabled is true.",
    ),
    SettingSpec {
        key: "worker_launch_credential",
        env: ENV_WORKER_LAUNCH_CREDENTIAL,
        aliases: &[],
        secret: true,
        description: "Development-only inline launcher credential (redacted in reports); production requires worker_launch_credential_file.",
    },
    plain(
        "worker_launch_default_profile",
        ENV_WORKER_LAUNCH_DEFAULT_PROFILE,
        "Launcher profile name used when PUT desired state omits profile (default).",
    ),
    plain(
        "worker_launch_max_active_per_workspace",
        ENV_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE,
        "Per-Workspace active auto-launched worker cap when workspace_limits.max_active_workers is unset (default 8, zero allowed).",
    ),
    plain(
        "worker_launch_global_cap",
        ENV_WORKER_LAUNCH_GLOBAL_CAP,
        "Deployment-wide concurrent launch/provisioning/online cap enforced at claim time (default 32, positive).",
    ),
    plain(
        "worker_launch_queue_cap",
        ENV_WORKER_LAUNCH_QUEUE_CAP,
        "Deployment-wide bound on the requested launch backlog (default 128, positive).",
    ),
    plain(
        "worker_launch_failure_threshold",
        ENV_WORKER_LAUNCH_FAILURE_THRESHOLD,
        "Consecutive launcher failures at which the server transitions a launch to failed (default 5, at least 1).",
    ),
    plain(
        "worker_launch_backoff_initial_ms",
        ENV_WORKER_LAUNCH_BACKOFF_INITIAL_MS,
        "First retry delay before jitter in milliseconds (default 1000, positive).",
    ),
    plain(
        "worker_launch_backoff_max_ms",
        ENV_WORKER_LAUNCH_BACKOFF_MAX_MS,
        "Retry delay ceiling in milliseconds (default 600000, at least worker_launch_backoff_initial_ms).",
    ),
    plain(
        "worker_launch_lease_seconds",
        ENV_WORKER_LAUNCH_LEASE_SECONDS,
        "Claim lease TTL in seconds, clamped to 15-900 and at least 2 * worker_launch_presence_timeout_seconds (default 60).",
    ),
    plain(
        "worker_launch_presence_timeout_seconds",
        ENV_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS,
        "Staleness bound for online launch presence in seconds (default 30, positive).",
    ),
    plain(
        "worker_launch_sweep_seconds",
        ENV_WORKER_LAUNCH_SWEEP_SECONDS,
        "Presence sweep cadence in seconds (default 15, positive).",
    ),
    plain(
        "worker_launch_sweep_batch",
        ENV_WORKER_LAUNCH_SWEEP_BATCH,
        "Launch rows processed per presence sweep batch (default 200, positive).",
    ),
    plain(
        "worker_launch_change_limit_per_minute",
        ENV_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE,
        "Worker-launch churn lane changes per minute per Workspace across environment create/delete and desired-state/retry writes (default 20, positive).",
    ),
    plain(
        "worker_launch_history_retention_days",
        ENV_WORKER_LAUNCH_HISTORY_RETENTION_DAYS,
        "Retention window in days for terminal non-current launches and revoked launch credentials (default 30, positive).",
    ),
];

impl WorkerLaunchConfig {
    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(
            rows,
            loaded,
            "worker_launch_enabled",
            format!(
                "{} (accepted launcher credentials: {})",
                self.enabled,
                self.accepted_credential_count()
            ),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_credential_file",
            self.credential_file
                .clone()
                .unwrap_or_else(|| UNSET.to_owned()),
        );
        push_secret(
            rows,
            loaded,
            "worker_launch_credential",
            self.credential_inline,
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_default_profile",
            self.default_profile.clone(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_max_active_per_workspace",
            self.max_active_per_workspace.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_global_cap",
            self.global_cap.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_queue_cap",
            self.queue_cap.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_failure_threshold",
            self.failure_threshold.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_backoff_initial_ms",
            self.backoff_initial_ms.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_backoff_max_ms",
            self.backoff_max_ms.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_lease_seconds",
            format!(
                "{} (presence timeout {}s, lease >= 2x presence: {})",
                self.lease_seconds,
                self.presence_timeout_seconds,
                lease_within_presence_ratio(self.lease_seconds, self.presence_timeout_seconds)
            ),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_presence_timeout_seconds",
            self.presence_timeout_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_sweep_seconds",
            self.sweep_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_sweep_batch",
            self.sweep_batch.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_change_limit_per_minute",
            self.change_limit_per_minute.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "worker_launch_history_retention_days",
            self.history_retention_days.to_string(),
        );
    }
}
