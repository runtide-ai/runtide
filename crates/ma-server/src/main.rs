// SPDX-License-Identifier: Apache-2.0

//! Process entrypoint for `ma-server`.
//!
//! Subcommands:
//! - `ma-server migrate` — applies pending migrations and exits.
//! - `ma-server validate-constraints` — validates every `NOT VALID` foreign key in
//!   the current schema and exits; fails if legacy rows violate a constraint.
//! - `ma-server bootstrap --workspace-name <name> [--admin]` — provisions a
//!   workspace and prints one API key once.
//! - `ma-server replay-tombstones` — reapplies recorded deletion tombstones to
//!   the connected database and exits (restore reconciliation).
//! - `ma-server config check [--explain] [--config <path>]` — validates
//!   configuration and prints effective settings with their sources.
//! - `ma-server doctor [--json] [--config <path>]` — runs one-shot
//!   configuration, local-path, blob/KMS, database, and schema diagnostics.
//! - `ma-server` — loads configuration, connects to Postgres, optionally
//!   applies migrations when `MA_AUTO_MIGRATE=true`, and serves until a
//!   shutdown signal arrives.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use anyhow::Context;
use clap::Parser;
use ma_admin::cli;
use ma_admin::startup::{AdminCommand, Cli, Command, ConfigCommand};
use ma_server::logging;

mod serve;

#[cfg(test)]
#[path = "serve/tests.rs"]
mod serve_tests;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = match Cli::try_parse_from(std::env::args_os()) {
        Ok(cli) => cli,
        // clap reports `--help` through an error whose rendering belongs on stdout.
        Err(error) if !error.use_stderr() => {
            error
                .print()
                .map_err(|print_error| anyhow::anyhow!("print help: {print_error}"))?;
            return Ok(());
        }
        Err(error) => return Err(anyhow::Error::new(error)),
    };
    cli.validate().map_err(anyhow::Error::new)?;
    let log_format = ma_server::config::log_format_from_env_and_file(cli.config.as_deref())
        .await
        .context("invalid logging configuration")?;
    logging::init(log_format)
        .map_err(|message| anyhow::anyhow!("{message}"))
        .context("initialize logging")?;
    let Cli {
        config,
        command,
        allow_isolation_profile_relaxation,
    } = cli;
    match command {
        None => serve::serve(config, allow_isolation_profile_relaxation).await,
        Some(Command::Migrate) => cli::run_migrate(config).await,
        Some(Command::ValidateConstraints) => cli::run_validate_constraints(config).await,
        Some(Command::ReplayTombstones) => cli::run_replay_tombstones(config).await,
        Some(Command::Bootstrap(args)) => cli::run_bootstrap(args, config).await,
        Some(Command::ApiKey(args)) => cli::run_api_key(args).await,
        Some(Command::EnvKey(args)) => cli::run_env_key(args).await,
        Some(Command::Workspace(args)) => cli::run_workspace(args).await,
        Some(Command::Admin { command }) => match command {
            AdminCommand::ApiKey(args) => cli::run_api_key(args).await,
            AdminCommand::EnvKey(args) => cli::run_env_key(args).await,
            AdminCommand::Workspace(args) => cli::run_workspace(args).await,
        },
        Some(Command::Config { command }) => match command {
            ConfigCommand::Check(args) => cli::run_config_check(config, args).await,
        },
        Some(Command::Doctor(args)) => cli::run_doctor(config, args).await,
    }
}
