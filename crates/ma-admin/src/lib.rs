// SPDX-License-Identifier: Apache-2.0

//! Administrative CLI commands, configuration-check/doctor entry points, and
//! startup argument parsing shared by the `ma-server` binary (ADR 0073).

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod cli;
pub mod startup;
