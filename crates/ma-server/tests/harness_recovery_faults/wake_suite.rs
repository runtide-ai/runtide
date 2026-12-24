// SPDX-License-Identifier: Apache-2.0

//! Focused submodules for parked-run wake compensation and child wake faults.

#[path = "wake_compensation.rs"]
mod wake_compensation;

#[path = "child_wake_recovery.rs"]
mod child_wake_recovery;

#[path = "wake_isolation.rs"]
mod wake_isolation;

#[path = "wake_limits.rs"]
mod wake_limits;
