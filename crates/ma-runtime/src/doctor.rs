// SPDX-License-Identifier: Apache-2.0

//! One-shot configuration and connectivity diagnostics for `ma-server doctor`.
//!
//! Checks never mutate external state: configuration is validated, the local
//! blob directory is inspected without creating it, blob/KMS clients are built
//! for configuration sanity only, and Postgres is queried read-only for
//! connectivity and schema readiness. Output never includes secret values.

use serde::Serialize;

use crate::config::{Config, ConfigError, LoadedConfig, config_error_remediation};

pub(crate) mod checks;

/// Outcome of one doctor check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    /// Check passed.
    Pass,
    /// Check passed with an actionable warning.
    Warn,
    /// Check failed and makes the doctor command exit nonzero.
    Fail,
    /// Check was skipped because a prerequisite check failed.
    Skipped,
}

impl CheckStatus {
    fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
            Self::Skipped => "SKIP",
        }
    }
}

/// One diagnostic check result.
#[derive(Debug, Clone, Serialize)]
pub struct DoctorCheck {
    /// Stable check name.
    pub name: String,
    /// Check outcome.
    pub status: CheckStatus,
    /// Secret-safe diagnostic message.
    pub message: String,
    /// Optional actionable remediation text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remediation: Option<String>,
}

impl DoctorCheck {
    fn new(name: &str, status: CheckStatus, message: impl Into<String>) -> Self {
        Self {
            name: name.to_owned(),
            status,
            message: message.into(),
            remediation: None,
        }
    }

    pub(super) fn pass(name: &str, message: impl Into<String>) -> Self {
        Self::new(name, CheckStatus::Pass, message)
    }

    pub(super) fn warn(
        name: &str,
        message: impl Into<String>,
        remediation: impl Into<String>,
    ) -> Self {
        Self {
            remediation: Some(remediation.into()),
            ..Self::new(name, CheckStatus::Warn, message)
        }
    }

    pub(super) fn fail(
        name: &str,
        message: impl Into<String>,
        remediation: impl Into<String>,
    ) -> Self {
        Self {
            remediation: Some(remediation.into()),
            ..Self::new(name, CheckStatus::Fail, message)
        }
    }

    pub(super) fn skipped(name: &str, message: impl Into<String>) -> Self {
        Self::new(name, CheckStatus::Skipped, message)
    }
}

/// Complete doctor report.
#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    /// `true` when no check failed (warnings do not fail the command).
    pub ok: bool,
    /// Ordered check results.
    pub checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    /// Returns `true` when any check failed.
    #[must_use]
    pub fn has_failures(&self) -> bool {
        !self.ok
    }

    /// Returns `true` when any check produced a warning.
    #[must_use]
    pub fn has_warnings(&self) -> bool {
        self.checks
            .iter()
            .any(|check| check.status == CheckStatus::Warn)
    }
}

fn finish(checks: Vec<DoctorCheck>) -> DoctorReport {
    let ok = !checks.iter().any(|check| check.status == CheckStatus::Fail);
    DoctorReport { ok, checks }
}

fn push_skipped(checks: &mut Vec<DoctorCheck>, names: &[&str], reason: &str) {
    for name in names {
        checks.push(DoctorCheck::skipped(name, reason));
    }
}

/// Runs all diagnostics against the configured environment and optional config file.
pub async fn diagnose(config_path: Option<&str>) -> DoctorReport {
    let loaded = Config::load_detailed(config_path).await;
    diagnose_loaded(loaded).await
}

/// Runs diagnostics against an already-loaded configuration.
pub async fn diagnose_loaded(loaded: Result<LoadedConfig, ConfigError>) -> DoctorReport {
    let mut checks = Vec::new();
    let loaded = match loaded {
        Ok(loaded) => loaded,
        Err(error) => {
            checks.push(DoctorCheck::fail(
                "config",
                format!("configuration could not be loaded: {error}"),
                config_error_remediation(&error),
            ));
            push_skipped(
                &mut checks,
                &[
                    "local_paths",
                    "blob",
                    "kms",
                    "worker_launch",
                    "database",
                    "schema",
                ],
                "skipped: configuration could not be loaded",
            );
            return finish(checks);
        }
    };
    if let Err(error) = loaded.config.validate_runtime() {
        checks.push(DoctorCheck::fail(
            "config",
            format!("configuration is invalid: {error}"),
            config_error_remediation(&error),
        ));
        push_skipped(
            &mut checks,
            &[
                "local_paths",
                "blob",
                "kms",
                "worker_launch",
                "database",
                "schema",
            ],
            "skipped: configuration is invalid",
        );
        return finish(checks);
    }
    let file = loaded
        .config_file
        .as_ref()
        .map_or_else(|| "none".to_owned(), |path| path.display().to_string());
    checks.push(DoctorCheck::pass(
        "config",
        format!(
            "configuration is valid (profile: {}, isolation profile: {}, config file: {file})",
            loaded.config.http.deployment_profile, loaded.config.http.isolation_profile
        ),
    ));
    if let Some(warning) = &loaded.config_file_warning {
        checks.push(DoctorCheck::warn(
            "config_file_permissions",
            warning.clone(),
            "restrict the configuration file to mode 0600 (chmod 600) and make sure it is not a symlink",
        ));
    }
    let config = &loaded.config;
    let (database, schema, launch_stats) = checks::check_database(config).await;
    checks.push(checks::check_local_paths(config).await);
    checks.push(checks::check_blob(config));
    checks.push(checks::check_kms(config));
    let mut worker_launch = checks::check_worker_launch(config);
    checks::append_worker_launch_stats(&mut worker_launch, launch_stats.as_ref());
    checks.push(worker_launch);
    checks.push(database);
    checks.push(schema);
    finish(checks)
}

/// Renders a doctor report as human-readable text.
#[must_use]
pub fn render_text(report: &DoctorReport) -> String {
    let mut out = String::new();
    for check in &report.checks {
        out.push_str(&format!(
            "{:<4} {}: {}\n",
            check.status.label(),
            check.name,
            check.message
        ));
        if let Some(remediation) = &check.remediation {
            out.push_str(&format!("     fix: {remediation}\n"));
        }
    }
    out.push_str(if report.ok {
        "doctor: ok\n"
    } else {
        "doctor: failed\n"
    });
    out
}

/// Renders a doctor report as pretty-printed JSON.
pub fn render_json(report: &DoctorReport) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(report)
}
