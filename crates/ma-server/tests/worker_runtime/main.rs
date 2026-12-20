// SPDX-License-Identifier: Apache-2.0

//! Worker runtime integration tests: ma-server harness + ma-worker reference worker.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

#[path = "../common/mod.rs"]
mod common;

#[path = "../../../../tests/support/mod.rs"]
mod test_support;

mod git;
mod hydration;
mod mcp;
mod memory;
mod multiagent;
mod recovery;
mod support;
mod tools;
