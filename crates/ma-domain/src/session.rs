// SPDX-License-Identifier: Apache-2.0

//! Session lifecycle status.

use serde::{Deserialize, Serialize};

/// Lifecycle status of a Managed Agents session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    /// A failed run is being retried.
    Rescheduling,
    /// An execution is in progress.
    Running,
    /// Waiting for input or settled.
    Idle,
    /// Permanently ended.
    Terminated,
}

impl SessionStatus {
    /// All lifecycle statuses in declaration order.
    pub const ALL: [Self; 4] = [
        Self::Rescheduling,
        Self::Running,
        Self::Idle,
        Self::Terminated,
    ];

    /// Canonical database and wire string for this status.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rescheduling => "rescheduling",
            Self::Running => "running",
            Self::Idle => "idle",
            Self::Terminated => "terminated",
        }
    }

    /// Parses a canonical status string, returning `None` for unknown values.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
    }

    /// Returns `true` when a session may move from `self` to `next`.
    ///
    /// `Terminated` is terminal. `Running` and `Idle` alternate as turns start
    /// and settle, `Rescheduling` bridges a failed run back to `Running`, and
    /// any non-terminal status may terminate.
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Rescheduling, Self::Running)
                | (Self::Rescheduling, Self::Terminated)
                | (Self::Running, Self::Idle)
                | (Self::Running, Self::Rescheduling)
                | (Self::Running, Self::Terminated)
                | (Self::Idle, Self::Running)
                | (Self::Idle, Self::Terminated)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [SessionStatus; 4] = [
        SessionStatus::Rescheduling,
        SessionStatus::Running,
        SessionStatus::Idle,
        SessionStatus::Terminated,
    ];

    #[test]
    fn terminal_status_accepts_no_transitions() {
        for next in ALL {
            assert!(
                !SessionStatus::Terminated.can_transition_to(next),
                "Terminated -> {next:?} must be rejected"
            );
        }
    }

    #[test]
    fn no_status_transitions_to_itself() {
        for status in ALL {
            assert!(
                !status.can_transition_to(status),
                "{status:?} -> {status:?} must be rejected"
            );
        }
    }

    #[test]
    fn allowed_transitions_are_exact() {
        let expected = [
            (SessionStatus::Rescheduling, SessionStatus::Running),
            (SessionStatus::Rescheduling, SessionStatus::Terminated),
            (SessionStatus::Running, SessionStatus::Idle),
            (SessionStatus::Running, SessionStatus::Rescheduling),
            (SessionStatus::Running, SessionStatus::Terminated),
            (SessionStatus::Idle, SessionStatus::Running),
            (SessionStatus::Idle, SessionStatus::Terminated),
        ];
        for from in ALL {
            for to in ALL {
                let want = expected.contains(&(from, to));
                assert_eq!(from.can_transition_to(to), want, "{from:?} -> {to:?}");
            }
        }
    }

    #[test]
    fn serializes_with_snake_case_names() {
        assert_eq!(
            serde_json::to_value(SessionStatus::Rescheduling).expect("serialize"),
            serde_json::json!("rescheduling")
        );
        assert_eq!(
            serde_json::from_str::<SessionStatus>(r#""terminated""#).expect("deserialize"),
            SessionStatus::Terminated
        );
    }
}
