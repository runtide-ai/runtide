// SPDX-License-Identifier: Apache-2.0

//! Single operation table for the closed `/internal/launcher/**` set.
//!
//! Routing, request matching, authentication gating, logging, and metrics all
//! derive from [`LAUNCHER_OPERATIONS`].

use axum::Router;
use axum::routing::any;

use crate::handlers;
use crate::state::AppState;

type LauncherRouteRegistration = fn(Router<AppState>, &'static str) -> Router<AppState>;

/// Static metadata and route registration for one closed launcher operation.
#[derive(Debug)]
struct LauncherOperationSpec {
    /// Stable label used in metrics and structured logs.
    label: &'static str,
    method: &'static str,
    /// Axum-style path pattern; `{launch_request_id}` captures the launch id.
    path_pattern: &'static str,
    requires_json: bool,
    handler: LauncherRouteRegistration,
}

fn register_claims(router: Router<AppState>, path: &'static str) -> Router<AppState> {
    router.route(path, any(handlers::launcher::claims))
}

fn register_reports(router: Router<AppState>, path: &'static str) -> Router<AppState> {
    router.route(path, any(handlers::launcher::reports))
}

fn register_credentials(router: Router<AppState>, path: &'static str) -> Router<AppState> {
    router.route(path, any(handlers::launcher::credentials))
}

fn register_snapshot(router: Router<AppState>, path: &'static str) -> Router<AppState> {
    router.route(path, any(handlers::launcher::snapshot))
}

static LAUNCHER_OPERATIONS: [LauncherOperationSpec; 4] = [
    LauncherOperationSpec {
        label: "claims",
        method: "POST",
        path_pattern: "/internal/launcher/claims",
        requires_json: true,
        handler: register_claims,
    },
    LauncherOperationSpec {
        label: "reports",
        method: "POST",
        path_pattern: "/internal/launcher/launches/{launch_request_id}/reports",
        requires_json: true,
        handler: register_reports,
    },
    LauncherOperationSpec {
        label: "credentials",
        method: "POST",
        path_pattern: "/internal/launcher/launches/{launch_request_id}/credentials",
        requires_json: true,
        handler: register_credentials,
    },
    LauncherOperationSpec {
        label: "snapshot",
        method: "GET",
        path_pattern: "/internal/launcher/snapshot",
        requires_json: false,
        handler: register_snapshot,
    },
];

/// Closed launcher operation selected for an internal request.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LauncherOperation(&'static LauncherOperationSpec);

impl PartialEq for LauncherOperation {
    fn eq(&self, other: &Self) -> bool {
        self.0.label == other.0.label
    }
}

impl Eq for LauncherOperation {}

impl LauncherOperation {
    /// Returns the closed-set `claims` operation.
    pub(crate) fn claims() -> Self {
        Self(&LAUNCHER_OPERATIONS[0])
    }

    /// Stable operation label used in metrics and logs.
    pub(crate) const fn as_str(self) -> &'static str {
        self.0.label
    }

    /// Whether this operation requires `Content-Type: application/json`.
    pub(crate) const fn requires_json(self) -> bool {
        self.0.requires_json
    }
}

/// Matched closed-set operation plus the `launch_request_id` captured by its
/// path pattern.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LauncherOperationMatch<'a> {
    pub(crate) operation: LauncherOperation,
    pub(crate) launch_request_id: Option<&'a str>,
}

/// Registers every closed launcher operation route for all HTTP methods so the
/// launcher middleware owns method matching and rejects mismatches with the
/// same 404 envelope as unknown paths.
pub(crate) fn register_launcher_routes(router: Router<AppState>) -> Router<AppState> {
    LAUNCHER_OPERATIONS.iter().fold(router, |router, spec| {
        (spec.handler)(router, spec.path_pattern)
    })
}

fn match_path_pattern<'a>(pattern: &str, path: &'a str) -> Option<Option<&'a str>> {
    let mut pattern_segments = pattern.split('/');
    let mut path_segments = path.split('/');
    let mut launch_request_id = None;
    loop {
        match (pattern_segments.next(), path_segments.next()) {
            (None, None) => return Some(launch_request_id),
            (Some(pattern_segment), Some(path_segment)) => {
                if let Some(parameter) = pattern_segment
                    .strip_prefix('{')
                    .and_then(|rest| rest.strip_suffix('}'))
                {
                    if parameter != "launch_request_id" || path_segment.is_empty() {
                        return None;
                    }
                    launch_request_id = Some(path_segment);
                } else if pattern_segment != path_segment {
                    return None;
                }
            }
            _ => return None,
        }
    }
}

/// Matches only the methods and paths listed in the closed operation table.
pub(crate) fn match_launcher_operation<'a>(
    method: &str,
    path: &'a str,
) -> Option<LauncherOperationMatch<'a>> {
    for spec in &LAUNCHER_OPERATIONS {
        if spec.method != method {
            continue;
        }
        if let Some(launch_request_id) = match_path_pattern(spec.path_pattern, path) {
            return Some(LauncherOperationMatch {
                operation: LauncherOperation(spec),
                launch_request_id,
            });
        }
    }
    None
}

mod tests;
