// SPDX-License-Identifier: Apache-2.0

//! CLI parsing and admin connection resolution tests.

use crate::startup;
use secrecy::ExposeSecret;

fn cli_from(args: &[&str]) -> clap::error::Result<startup::Cli> {
    use clap::Parser;
    startup::Cli::try_parse_from(std::iter::once("ma-server").chain(args.iter().copied()))
}

fn bootstrap_from(args: &[&str]) -> startup::BootstrapCli {
    match cli_from(args).expect("bootstrap parse").command {
        Some(startup::Command::Bootstrap(cli)) => cli,
        other => panic!("expected bootstrap, got {other:?}"),
    }
}

#[test]
fn cli_parses_operational_subcommands_and_serve_default() {
    assert!(cli_from(&[]).expect("serve default").command.is_none());
    assert!(matches!(
        cli_from(&["migrate"]).expect("migrate").command,
        Some(startup::Command::Migrate)
    ));
    assert!(matches!(
        cli_from(&["validate-constraints"])
            .expect("validate-constraints")
            .command,
        Some(startup::Command::ValidateConstraints)
    ));
    assert!(matches!(
        cli_from(&["replay-tombstones"])
            .expect("replay-tombstones")
            .command,
        Some(startup::Command::ReplayTombstones)
    ));
}

#[test]
fn cli_parses_global_isolation_profile_relaxation_flag_for_serve_only_dispatch() {
    let serve = cli_from(&["--allow-isolation-profile-relaxation"]).expect("serve relaxation flag");
    assert!(serve.allow_isolation_profile_relaxation);
    assert!(serve.command.is_none());

    let absent = cli_from(&[]).expect("serve default");
    assert!(!absent.allow_isolation_profile_relaxation);

    let after_command = cli_from(&["doctor", "--allow-isolation-profile-relaxation"])
        .expect("global flag after subcommand");
    assert!(after_command.allow_isolation_profile_relaxation);
    assert!(matches!(
        after_command.command,
        Some(startup::Command::Doctor(_))
    ));
    assert_eq!(
        after_command.validate(),
        Err(startup::CliError::ServeOnlyFlag(
            "--allow-isolation-profile-relaxation"
        ))
    );
    assert!(serve.validate().is_ok());
}

#[test]
fn cli_parses_config_check_and_doctor_with_global_config_flag() {
    let serve = cli_from(&["--config", "/etc/runtide/runtide.toml"]).expect("serve config");
    assert_eq!(serve.config.as_deref(), Some("/etc/runtide/runtide.toml"));
    assert!(serve.command.is_none());

    let after = cli_from(&["config", "check", "--explain", "--config", "local.toml"])
        .expect("config check parse");
    assert_eq!(after.config.as_deref(), Some("local.toml"));
    let Some(startup::Command::Config { command }) = after.command else {
        panic!("expected config command");
    };
    let startup::ConfigCommand::Check(args) = command;
    assert!(args.explain);

    let plain = cli_from(&["config", "check"]).expect("config check default");
    let Some(startup::Command::Config { command }) = plain.command else {
        panic!("expected config command");
    };
    let startup::ConfigCommand::Check(args) = command;
    assert!(!args.explain);

    let doctor = cli_from(&["doctor", "--json", "--config", "doctor.toml"]).expect("doctor parse");
    assert_eq!(doctor.config.as_deref(), Some("doctor.toml"));
    let Some(startup::Command::Doctor(args)) = doctor.command else {
        panic!("expected doctor command");
    };
    assert!(args.json);

    let before = cli_from(&["--config", "first.toml", "--config", "second.toml"])
        .expect("last-wins config flag");
    assert_eq!(before.config.as_deref(), Some("second.toml"));
}

#[test]
fn cli_parses_bootstrap_flags_and_requires_workspace_name() {
    let cli = bootstrap_from(&["bootstrap", "--workspace-name", "acme", "--admin"]);
    assert_eq!(
        cli.resolve().expect("bootstrap args"),
        startup::BootstrapArgs {
            workspace_name: "acme".to_owned(),
            admin: true,
        }
    );
    assert_eq!(
        bootstrap_from(&["bootstrap"]).resolve(),
        Err(startup::CliError::MissingWorkspaceName)
    );
    assert_eq!(
        bootstrap_from(&[
            "bootstrap",
            "--workspace-name",
            "first",
            "--workspace-name",
            "second",
        ])
        .workspace_name
        .as_deref(),
        Some("second"),
        "repeated flags keep last-wins semantics"
    );
}

#[test]
fn cli_parses_api_key_flags_and_rejects_unknown_flags() {
    let Some(startup::Command::ApiKey(args)) = cli_from(&[
        "api-key",
        "create",
        "--workspace-id",
        "ws_first",
        "--workspace-id",
        "ws_1",
        "--admin",
        "--read-only",
        "--scopes",
        "workspace_read, workspace_admin",
        "--base-url",
        "http://api.example",
        "--api-key",
        "ma_key_1",
    ])
    .expect("api-key parse")
    .command
    else {
        panic!("expected api-key");
    };
    assert_eq!(args.action.as_deref(), Some("create"));
    assert_eq!(args.workspace_id.as_deref(), Some("ws_1"));
    assert_eq!(args.key_id, None);
    assert!(args.admin);
    assert!(args.read_only);
    assert_eq!(
        args.scopes.as_deref(),
        Some("workspace_read, workspace_admin")
    );
    assert_eq!(args.base_url.as_deref(), Some("http://api.example"));
    assert_eq!(args.api_key.as_deref(), Some("ma_key_1"));

    let revoke = cli_from(&[
        "api-key",
        "revoke",
        "--workspace-id",
        "ws_1",
        "--key-id",
        "key_1",
    ])
    .expect("revoke parse")
    .command;
    let Some(startup::Command::ApiKey(args)) = revoke else {
        panic!("expected api-key");
    };
    assert_eq!(args.action.as_deref(), Some("revoke"));
    assert_eq!(args.key_id.as_deref(), Some("key_1"));

    let error = cli_from(&["api-key", "create", "--bogus"]).expect_err("unknown flag rejected");
    assert!(error.to_string().contains("--bogus"), "{error}");
}

#[test]
fn cli_parses_env_key_and_workspace_commands() {
    let Some(startup::Command::EnvKey(args)) = cli_from(&[
        "env-key",
        "create",
        "--environment-id",
        "env_1",
        "--workspace-id",
        "ws_1",
        "--base-url",
        "http://api.example",
        "--api-key",
        "ma_key_1",
    ])
    .expect("env-key parse")
    .command
    else {
        panic!("expected env-key");
    };
    assert_eq!(args.action.as_deref(), Some("create"));
    assert_eq!(args.environment_id.as_deref(), Some("env_1"));
    assert_eq!(args.workspace_id.as_deref(), Some("ws_1"));
    assert_eq!(args.base_url.as_deref(), Some("http://api.example"));
    assert_eq!(args.api_key.as_deref(), Some("ma_key_1"));

    let Some(startup::Command::Workspace(args)) = cli_from(&[
        "workspace",
        "update-name",
        "--workspace-id",
        "ws_1",
        "--name",
        "acme",
        "--base-url",
        "http://api.example",
        "--api-key",
        "ma_key_1",
    ])
    .expect("workspace parse")
    .command
    else {
        panic!("expected workspace");
    };
    assert_eq!(args.action.as_deref(), Some("update-name"));
    assert_eq!(args.workspace_id.as_deref(), Some("ws_1"));
    assert_eq!(args.name.as_deref(), Some("acme"));

    let error = cli_from(&["env-key", "create", "--bogus"]).expect_err("unknown env-key flag");
    assert!(error.to_string().contains("--bogus"), "{error}");
    let error = cli_from(&["workspace", "get", "--bogus"]).expect_err("unknown workspace flag");
    assert!(error.to_string().contains("--bogus"), "{error}");
}

#[test]
fn cli_parses_admin_aliases_into_same_shapes() {
    let Some(startup::Command::Admin { command }) = cli_from(&[
        "admin",
        "api-key",
        "revoke",
        "--workspace-id",
        "ws_1",
        "--key-id",
        "key_1",
    ])
    .expect("admin api-key parse")
    .command
    else {
        panic!("expected admin");
    };
    let startup::AdminCommand::ApiKey(args) = command else {
        panic!("expected admin api-key, got {command:?}");
    };
    assert_eq!(args.action.as_deref(), Some("revoke"));
    assert_eq!(args.workspace_id.as_deref(), Some("ws_1"));
    assert_eq!(args.key_id.as_deref(), Some("key_1"));

    let Some(startup::Command::Admin { command }) =
        cli_from(&["admin", "env-key", "create", "--environment-id", "env_1"])
            .expect("admin env-key parse")
            .command
    else {
        panic!("expected admin");
    };
    let startup::AdminCommand::EnvKey(args) = command else {
        panic!("expected admin env-key, got {command:?}");
    };
    assert_eq!(args.environment_id.as_deref(), Some("env_1"));

    let Some(startup::Command::Admin { command }) =
        cli_from(&["admin", "workspace", "get", "--workspace-id", "ws_1"])
            .expect("admin workspace parse")
            .command
    else {
        panic!("expected admin");
    };
    let startup::AdminCommand::Workspace(args) = command else {
        panic!("expected admin workspace, got {command:?}");
    };
    assert_eq!(args.action.as_deref(), Some("get"));

    let error = cli_from(&["admin"]).expect_err("admin requires a subcommand");
    assert!(error.use_stderr(), "{error}");
}

#[test]
fn cli_handles_help_and_rejects_unknown_subcommands() {
    let help = cli_from(&["--help"]).expect_err("clap reports help as an error");
    assert!(!help.use_stderr(), "help belongs on stdout");
    let rendered = help.to_string();
    for expected in [
        "migrate",
        "validate-constraints",
        "replay-tombstones",
        "bootstrap",
        "api-key",
        "env-key",
        "workspace",
        "admin",
    ] {
        assert!(
            rendered.contains(expected),
            "help output missing {expected}: {rendered}"
        );
    }
    let bootstrap_help = cli_from(&["bootstrap", "--help"]).expect_err("bootstrap help");
    assert!(
        bootstrap_help.to_string().contains("--workspace-name"),
        "{bootstrap_help}"
    );
    let api_key_help = cli_from(&["api-key", "--help"]).expect_err("api-key help");
    assert!(
        api_key_help.to_string().contains("--scopes"),
        "{api_key_help}"
    );

    let error = cli_from(&["frobnicate"]).expect_err("unknown subcommand rejected");
    assert!(error.use_stderr(), "{error}");
    assert!(error.to_string().contains("frobnicate"), "{error}");
}

#[test]
fn admin_cli_resolution_prefers_flags_then_defaults() {
    let explicit = startup::resolve_admin_cli(
        Some("https://api.example/".to_owned()),
        Some("ma_key_explicit".to_owned()),
        Some("https://env.example".to_owned()),
        Some("ma_key_env".to_owned()),
    )
    .expect("explicit cli");
    assert_eq!(explicit.base_url, "https://api.example");
    assert_eq!(explicit.api_key.expose_secret(), "ma_key_explicit");

    let fallback = startup::resolve_admin_cli(None, None, None, Some("ma_key_env".to_owned()))
        .expect("env cli");
    assert_eq!(fallback.base_url, "http://127.0.0.1:8080");
    assert_eq!(fallback.api_key.expose_secret(), "ma_key_env");

    for loopback in [
        "http://127.0.0.1:8080",
        "http://localhost:8080",
        "http://[::1]:8080",
    ] {
        let cli = startup::resolve_admin_cli(
            Some(loopback.to_owned()),
            Some("ma_key_loopback".to_owned()),
            None,
            None,
        )
        .expect("loopback http allowed");
        assert_eq!(cli.base_url, loopback.trim_end_matches('/'));
    }

    for invalid in [
        "http://api.example",
        "http://10.0.0.5:8080",
        "ftp://api.example",
        "https://user:secret@api.example",
        "https://api.example?x=1",
        "https://api.example#fragment",
        "not a url",
    ] {
        let error = startup::resolve_admin_cli(
            Some(invalid.to_owned()),
            Some("ma_key_admin".to_owned()),
            None,
            None,
        )
        .expect_err("insecure base URL rejected");
        assert!(
            matches!(error, startup::CliError::InvalidBaseUrl(_)),
            "{invalid}: {error:?}"
        );
    }

    assert!(matches!(
        startup::resolve_admin_cli(None, Some("  ".to_owned()), None, None),
        Err(startup::CliError::MissingAdminApiKey)
    ));
}
