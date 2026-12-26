// SPDX-License-Identifier: Apache-2.0

//! Shared integration-test support: temporary Postgres databases and
//! no-sleep synchronization helpers.
//!
//! `ma-server` and `ma-store` integration tests include this file with
//!
//! ```ignore
//! #[path = "../../../tests/support/mod.rs"]
//! mod support;
//! ```
//!
//! `ma-worker` tests have no database dependency and include
//! `tests/support/wait.rs` directly.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

pub mod access;
pub mod db;
pub mod rls;
pub mod wait;
