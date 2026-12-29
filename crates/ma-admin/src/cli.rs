// SPDX-License-Identifier: Apache-2.0

//! One-shot administrative CLI commands and admin API client.

use std::io::Write;
use std::time::Duration;

use crate::startup::{ApiKeyCli, BootstrapCli, ConfigCheckCli, DoctorCli, EnvKeyCli, WorkspaceCli};
use anyhow::{Context, bail};
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::Scope;
use ma_runtime::config::Config;
use ma_runtime::wiring::{StoreRole, build_store_config};
use ma_store::Store;
use ma_store::identity_global::identity_issuer_preflight;
use ma_tls::ensure_crypto_provider;
use secrecy::{ExposeSecret, SecretString};

/// Replays recorded deletion tombstones against the configured database.
pub async fn run_replay_tombstones(config_path: Option<String>) -> anyhow::Result<()> {
    let config = Config::load(config_path.as_deref())
        .await
        .context("invalid configuration")?;
    let store = Store::connect_with_config(build_store_config(&config, StoreRole::Background))
        .await
        .context("connect to Postgres")?;
    if !store
        .schema_up_to_date()
        .await
        .context("check database schema")?
    {
        bail!("database schema is not up to date; run `ma-server migrate` first");
    }
    let result = store
        .replay_deletion_tombstones()
        .await
        .context("replay deletion tombstones")?;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "workspaces={}", result.workspaces)?;
    writeln!(stdout, "sessions_deleted={}", result.sessions_deleted)?;
    writeln!(
        stdout,
        "session_events_deleted={}",
        result.session_events_deleted
    )?;
    writeln!(
        stdout,
        "tombstones_completed={}",
        result.tombstones_completed
    )?;
    Ok(())
}

/// Applies pending database migrations and exits.
pub async fn run_migrate(config_path: Option<String>) -> anyhow::Result<()> {
    let config = Config::load(config_path.as_deref())
        .await
        .context("invalid configuration")?;
    let store = Store::connect_with_config(build_store_config(&config, StoreRole::Migration))
        .await
        .context("connect to Postgres")?;
    store.migrate().await.context("run database migrations")?;
    if let Some(oidc) = &config.http.oidc {
        let issuers = store
            .list_user_identity_issuers()
            .await
            .context("load migrated OIDC identity issuers")?;
        let preflight = identity_issuer_preflight(&oidc.issuer, &issuers)
            .map_err(|error| anyhow::anyhow!("invalid configured OIDC issuer: {error}"))?;
        if !preflight.mismatched_issuers.is_empty() {
            bail!(
                "OIDC issuer preflight failed: migrated user identities use issuer(s) {} but the configured MA_OIDC_ISSUER normalizes to {}; resolve identity issuer mismatches before enabling human membership",
                preflight.mismatched_issuers.join(", "),
                preflight.configured_issuer
            );
        }
    }
    Ok(())
}

/// Validates remaining `NOT VALID` foreign key constraints and exits.
pub async fn run_validate_constraints(config_path: Option<String>) -> anyhow::Result<()> {
    let config = Config::load(config_path.as_deref())
        .await
        .context("invalid configuration")?;
    let store = Store::connect_with_config(build_store_config(&config, StoreRole::Migration))
        .await
        .context("connect to Postgres")?;
    if !store
        .schema_up_to_date()
        .await
        .context("check database schema")?
    {
        bail!("database schema is not up to date; run `ma-server migrate` first");
    }
    let validated = store
        .validate_constraints()
        .await
        .context("validate workspace constraints")?;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "validated_constraints={}", validated.len())?;
    Ok(())
}

/// Provisions a workspace and prints one API key once.
pub async fn run_bootstrap(args: BootstrapCli, config_path: Option<String>) -> anyhow::Result<()> {
    let crate::startup::BootstrapArgs {
        workspace_name,
        admin,
    } = args.resolve()?;
    let config = Config::load(config_path.as_deref())
        .await
        .context("invalid configuration")?;
    let store = Store::connect_with_config(build_store_config(&config, StoreRole::App))
        .await
        .context("connect to Postgres")?;
    if !store
        .schema_up_to_date()
        .await
        .context("check database schema")?
    {
        bail!("database schema is not up to date; run `ma-server migrate` first");
    }
    let (workspace, issued) = store
        .bootstrap_workspace(
            &new_id(IdPrefix::Workspace),
            &new_id(IdPrefix::ApiKey),
            &workspace_name,
            admin,
        )
        .await
        .context("bootstrap workspace")?;
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "workspace_id={}", workspace.id)?;
    writeln!(stdout, "workspace_name={}", workspace.name)?;
    writeln!(stdout, "api_key_id={}", issued.id)?;
    writeln!(stdout, "api_key={}", issued.key)?;
    Ok(())
}

fn write_stdout(text: &str) -> anyhow::Result<()> {
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(text.as_bytes())?;
    Ok(())
}

/// Loads configuration, validates deployment profile rules, and prints effective settings.
pub async fn run_config_check(
    config_path: Option<String>,
    args: ConfigCheckCli,
) -> anyhow::Result<()> {
    let loaded = match Config::load_detailed(config_path.as_deref()).await {
        Ok(loaded) => loaded,
        Err(error) => {
            let report = ma_runtime::config::render_config_error(&error, args.explain);
            write_stdout(&report)?;
            bail!("configuration check failed");
        }
    };
    let validation = loaded.config.validate_runtime();
    let report =
        ma_runtime::config::render_config_report(&loaded, validation.as_ref().err(), args.explain);
    write_stdout(&report)?;
    if let Err(error) = validation {
        bail!("configuration check failed: {error}");
    }
    Ok(())
}

/// Runs one-shot configuration, path, connectivity, and schema diagnostics.
pub async fn run_doctor(config_path: Option<String>, args: DoctorCli) -> anyhow::Result<()> {
    let report = ma_runtime::doctor::diagnose(config_path.as_deref()).await;
    if args.json {
        let rendered = ma_runtime::doctor::render_json(&report).context("render doctor JSON")?;
        write_stdout(&format!("{rendered}\n"))?;
    } else {
        write_stdout(&ma_runtime::doctor::render_text(&report))?;
    }
    if report.has_failures() {
        bail!("doctor found failing checks");
    }
    if args.strict && report.has_warnings() {
        bail!("doctor found warnings in strict mode");
    }
    Ok(())
}

struct AdminClient {
    base_url: String,
    api_key: SecretString,
    http: reqwest::Client,
}

fn verify_workspace_id(workspace: &serde_json::Value, expected: &str) -> anyhow::Result<()> {
    let actual = workspace
        .get("id")
        .and_then(serde_json::Value::as_str)
        .context("admin workspace response missing id")?;
    if actual != expected {
        bail!("--workspace-id {expected:?} does not match the authenticated workspace {actual:?}");
    }
    Ok(())
}

impl AdminClient {
    fn from_flags(base_url: Option<String>, api_key: Option<String>) -> anyhow::Result<Self> {
        ensure_crypto_provider();
        let (env_base_url, env_api_key) = ma_runtime::config::admin_cli_defaults();
        let crate::startup::AdminCli { base_url, api_key } =
            crate::startup::resolve_admin_cli(base_url, api_key, env_base_url, env_api_key)?;
        Ok(Self {
            base_url,
            api_key,
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(30))
                .build()
                .context("build admin HTTP client")?,
        })
    }

    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> anyhow::Result<serde_json::Value> {
        let url = format!("{}{path}", self.base_url);
        let mut request = self
            .http
            .request(method, url)
            .header("x-api-key", self.api_key.expose_secret());
        if let Some(body) = body {
            let encoded = serde_json::to_string(&body)?;
            request = request
                .header("content-type", "application/json")
                .body(encoded);
        }
        let response = request.send().await.context("send admin request")?;
        let status = response.status();
        let text = response.text().await.context("read admin response")?;
        if !status.is_success() {
            bail!("admin request failed with HTTP {status}: {text}");
        }
        serde_json::from_str(&text).context("parse admin response")
    }

    async fn assert_workspace(&self, expected: &str) -> anyhow::Result<()> {
        let workspace = self
            .request(reqwest::Method::GET, "/v1/runtide/admin/workspaces", None)
            .await?;
        verify_workspace_id(&workspace, expected)
    }
}

/// Manages workspace API keys through the admin API.
pub async fn run_api_key(args: ApiKeyCli) -> anyhow::Result<()> {
    let ApiKeyCli {
        action,
        workspace_id,
        key_id,
        admin,
        read_only,
        scopes,
        base_url,
        api_key,
    } = args;
    let Some(action) = action.as_deref() else {
        bail!("api-key expects `create` or `revoke`");
    };
    let client = AdminClient::from_flags(base_url, api_key)?;
    if let Some(workspace_id) = &workspace_id {
        client.assert_workspace(workspace_id).await?;
    }
    let api_keys_path = "/v1/runtide/admin/api_keys";
    let response = match action {
        "create" => {
            let scope_list = if let Some(value) = scopes {
                let mut parsed: Vec<String> = Vec::new();
                for name in value
                    .split(',')
                    .map(str::trim)
                    .filter(|part| !part.is_empty())
                {
                    let scope =
                        Scope::parse(name).with_context(|| format!("unknown scope {name:?}"))?;
                    if matches!(scope, Scope::SessionClaimed | Scope::EnvironmentWork) {
                        bail!("scope {name:?} cannot be assigned to a workspace API key");
                    }
                    if !parsed.iter().any(|existing| existing.as_str() == name) {
                        parsed.push(name.to_owned());
                    }
                }
                parsed
            } else {
                let mut parsed = vec!["workspace_read".to_owned()];
                if !read_only {
                    parsed.push("workspace_write".to_owned());
                }
                if admin {
                    parsed.push("workspace_admin".to_owned());
                }
                parsed
            };
            client
                .request(
                    reqwest::Method::POST,
                    api_keys_path,
                    Some(serde_json::json!({"scopes": scope_list})),
                )
                .await?
        }
        "revoke" => {
            let key_id = key_id.context("--key-id is required")?;
            client
                .request(
                    reqwest::Method::DELETE,
                    &format!("{api_keys_path}/{key_id}"),
                    None,
                )
                .await?
        }
        other => bail!("unknown api-key action {other:?}"),
    };
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{}", serde_json::to_string_pretty(&response)?)?;
    Ok(())
}

/// Manages environment keys through the admin API.
pub async fn run_env_key(args: EnvKeyCli) -> anyhow::Result<()> {
    let EnvKeyCli {
        action,
        environment_id,
        workspace_id,
        key_id,
        base_url,
        api_key,
    } = args;
    let Some(action) = action.as_deref() else {
        bail!("env-key expects `create` or `revoke`");
    };
    let environment_id = environment_id.context("--environment-id is required")?;
    let client = AdminClient::from_flags(base_url, api_key)?;
    if let Some(workspace_id) = &workspace_id {
        client.assert_workspace(workspace_id).await?;
    }
    let response = match action {
        "create" => {
            client
                .request(
                    reqwest::Method::POST,
                    &format!("/v1/runtide/admin/environments/{environment_id}/keys"),
                    Some(serde_json::json!({})),
                )
                .await?
        }
        "revoke" => {
            let key_id = key_id.context("--key-id is required")?;
            client
                .request(
                    reqwest::Method::DELETE,
                    &format!("/v1/runtide/admin/environments/{environment_id}/keys/{key_id}"),
                    None,
                )
                .await?
        }
        other => bail!("unknown env-key action {other:?}"),
    };
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{}", serde_json::to_string_pretty(&response)?)?;
    Ok(())
}

/// Reads or renames workspaces through the admin API.
pub async fn run_workspace(args: WorkspaceCli) -> anyhow::Result<()> {
    let WorkspaceCli {
        action,
        workspace_id,
        name,
        base_url,
        api_key,
    } = args;
    let Some(action) = action.as_deref() else {
        bail!("workspace expects `get` or `update-name`");
    };
    let client = AdminClient::from_flags(base_url, api_key)?;
    let workspace_path = "/v1/runtide/admin/workspaces";
    let response = match action {
        "get" => {
            let workspace = client
                .request(reqwest::Method::GET, workspace_path, None)
                .await?;
            if let Some(workspace_id) = &workspace_id {
                verify_workspace_id(&workspace, workspace_id)?;
            }
            workspace
        }
        "update-name" => {
            if let Some(workspace_id) = &workspace_id {
                client.assert_workspace(workspace_id).await?;
            }
            let name = name.context("--name is required")?;
            client
                .request(
                    reqwest::Method::PATCH,
                    workspace_path,
                    Some(serde_json::json!({"name": name})),
                )
                .await?
        }
        other => bail!("unknown workspace action {other:?}"),
    };
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{}", serde_json::to_string_pretty(&response)?)?;
    Ok(())
}
