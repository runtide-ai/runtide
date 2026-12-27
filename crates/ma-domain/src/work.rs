// SPDX-License-Identifier: Apache-2.0

//! Environment work item lifecycle.

use serde::{Deserialize, Serialize};

/// Lifecycle state of an environment work item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkState {
    /// Waiting for a worker to claim the item.
    Queued,
    /// Claimed; the worker is preparing its sandbox.
    Starting,
    /// Claimed and executing.
    Active,
    /// A stop was requested; the worker is shutting down.
    Stopping,
    /// Finished; terminal.
    Stopped,
}

impl WorkState {
    /// All lifecycle states in declaration order.
    pub const ALL: [Self; 5] = [
        Self::Queued,
        Self::Starting,
        Self::Active,
        Self::Stopping,
        Self::Stopped,
    ];

    /// Canonical database and wire string for this state.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Active => "active",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        }
    }

    /// Parses a canonical state string, returning `None` for unknown values.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_str() == value)
    }

    /// Returns `true` when a work item may move from `self` to `next`.
    ///
    /// `Starting` and `Active` may return to `Queued` when a claim's lease
    /// expires and the server reclaims the item for another worker. `Stopped`
    /// is terminal.
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Queued, Self::Starting)
                | (Self::Queued, Self::Stopped)
                | (Self::Starting, Self::Active)
                | (Self::Starting, Self::Queued)
                | (Self::Starting, Self::Stopping)
                | (Self::Starting, Self::Stopped)
                | (Self::Active, Self::Queued)
                | (Self::Active, Self::Stopping)
                | (Self::Active, Self::Stopped)
                | (Self::Stopping, Self::Stopped)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [WorkState; 5] = [
        WorkState::Queued,
        WorkState::Starting,
        WorkState::Active,
        WorkState::Stopping,
        WorkState::Stopped,
    ];

    #[test]
    fn stopped_accepts_no_transitions() {
        for next in ALL {
            assert!(
                !WorkState::Stopped.can_transition_to(next),
                "Stopped -> {next:?} must be rejected"
            );
        }
    }

    #[test]
    fn no_state_transitions_to_itself() {
        for state in ALL {
            assert!(
                !state.can_transition_to(state),
                "{state:?} -> {state:?} must be rejected"
            );
        }
    }

    #[test]
    fn allowed_transitions_are_exact() {
        let expected = [
            (WorkState::Queued, WorkState::Starting),
            (WorkState::Queued, WorkState::Stopped),
            (WorkState::Starting, WorkState::Active),
            (WorkState::Starting, WorkState::Queued),
            (WorkState::Starting, WorkState::Stopping),
            (WorkState::Starting, WorkState::Stopped),
            (WorkState::Active, WorkState::Queued),
            (WorkState::Active, WorkState::Stopping),
            (WorkState::Active, WorkState::Stopped),
            (WorkState::Stopping, WorkState::Stopped),
        ];
        for from in ALL {
            for to in ALL {
                let want = expected.contains(&(from, to));
                assert_eq!(from.can_transition_to(to), want, "{from:?} -> {to:?}");
            }
        }
    }

    #[test]
    fn serializes_with_anthropic_state_names() {
        assert_eq!(
            serde_json::to_value(WorkState::Queued).expect("serialize"),
            serde_json::json!("queued")
        );
        assert_eq!(
            serde_json::from_str::<WorkState>(r#""stopping""#).expect("deserialize"),
            WorkState::Stopping
        );
    }
}
