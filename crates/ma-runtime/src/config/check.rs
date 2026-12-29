// SPDX-License-Identifier: Apache-2.0

//! Effective-configuration reports for `ma-server config check`.

use super::ConfigError;
use super::load::LoadedConfig;
use super::schema::spec_for_env;

pub(super) mod rows;

use rows::build_rows;

fn display_config_file(loaded: &LoadedConfig) -> String {
    loaded
        .config_file
        .as_ref()
        .map_or_else(|| "none".to_owned(), |path| path.display().to_string())
}

fn explain_notes(loaded: &LoadedConfig) -> Vec<String> {
    let config = &loaded.config;
    let mut notes = Vec::new();
    match &loaded.config_file {
        Some(path) => notes.push(format!(
            "precedence: defaults < config file ({}) < MA_* environment variables < explicit CLI flags",
            path.display()
        )),
        None => notes.push(
            "no config file loaded; create runtide.toml, pass --config <path>, or set MA_CONFIG_FILE"
                .to_owned(),
        ),
    }
    if config.storage.kms_provider == "local" {
        notes.push(
            "kms_provider=local is development-only; production requires MA_KMS_PROVIDER=vault with MA_VAULT_ADDR, MA_VAULT_TOKEN, and MA_VAULT_TRANSIT_KEY"
                .to_owned(),
        );
        if !config.storage.missing_kms_env_vars().is_empty() {
            notes.push(
                "MA_KMS_MASTER_KEY (or `kms_master_key`) is required when MA_KMS_PROVIDER=local; startup fails without it"
                    .to_owned(),
            );
        }
    } else {
        let missing = config.storage.missing_kms_env_vars();
        if !missing.is_empty() {
            notes.push(format!(
                "vault KMS is missing {}; set them in the environment or config file",
                missing.join(", ")
            ));
        }
    }
    if config.storage.blob_backend == "local" {
        notes.push(format!(
            "local blob backend stores objects under `{}`; ensure the directory exists and is writable by the server or set MA_BLOB_DIR",
            config.storage.blob_dir
        ));
    } else {
        let missing = config.storage.missing_blob_env_vars();
        if !missing.is_empty() {
            notes.push(format!(
                "s3 blob backend is missing {}; set them in the environment or config file",
                missing.join(", ")
            ));
        }
    }
    if config
        .providers
        .profiles
        .iter()
        .any(|provider| provider.catalog.is_some())
    {
        notes.push(
            "provider profile catalog blocks decouple model discovery from the inference protocol; omitted catalog base_url/list_models inherit the profile values, the profile api_key is inherited only for the same origin (cross-origin catalogs require an explicit catalog key), and top-level models remain the explicit fallback"
                .to_owned(),
        );
    }
    if !config
        .providers
        .profiles
        .iter()
        .any(|provider| provider.api_key.is_some())
    {
        notes.push(
            "model requests require provider credentials in MA_MODEL_PROVIDERS_JSON or MA_ANTHROPIC_API_KEY (or ANTHROPIC_API_KEY); missing keys fail model calls cleanly"
                .to_owned(),
        );
    }
    if config.database.auto_migrate {
        notes.push(
            "MA_AUTO_MIGRATE=true applies migrations at startup; use only in development and run `ma-server migrate` in production"
                .to_owned(),
        );
    }
    if config.http.is_production() {
        notes.push(
            "production profile requires vault KMS, s3 blobs, https endpoints, MA_DATABASE_BACKGROUND_URL, and MA_AUTO_MIGRATE=false; run `ma-server doctor` for connectivity checks"
                .to_owned(),
        );
    }
    notes
}

/// Renders the configuration-check report, redacting secret values.
#[must_use]
pub fn render_config_report(
    loaded: &LoadedConfig,
    validation_error: Option<&ConfigError>,
    explain: bool,
) -> String {
    let rows = build_rows(&loaded.config, loaded);
    let mut out = String::new();
    out.push_str(&format!(
        "config_file = {}  (source: {})\n",
        display_config_file(loaded),
        loaded.config_file_source
    ));
    if let Some(warning) = &loaded.config_file_warning {
        out.push_str(&format!("config_file_warning = {warning}\n"));
    }
    for row in &rows {
        out.push_str(&format!(
            "{} = {}  (source: {})\n",
            row.key, row.value, row.source
        ));
        if explain {
            out.push_str(&format!("    {}\n", row.description));
            out.push_str(&format!(
                "    override: `{}` in a config file or {} in the environment\n",
                row.key, row.env
            ));
        }
    }
    if explain {
        out.push_str("\nexplain:\n");
        for note in explain_notes(loaded) {
            out.push_str(&format!("  - {note}\n"));
        }
    }
    match validation_error {
        Some(error) => {
            out.push_str(&format!("validation = failed: {error}\n"));
            if explain {
                out.push_str(&format!("fix: {}\n", config_error_remediation(error)));
            }
        }
        None => out.push_str("validation = ok\n"),
    }
    out
}

/// Renders a configuration load error with optional actionable remediation.
#[must_use]
pub fn render_config_error(error: &ConfigError, explain: bool) -> String {
    let mut out = format!("config = invalid: {error}\n");
    if explain {
        out.push_str(&format!("fix: {}\n", config_error_remediation(error)));
    }
    out
}

/// Returns an actionable remediation hint for a configuration error.
#[must_use]
pub fn config_error_remediation(error: &ConfigError) -> String {
    match error {
        ConfigError::Missing(name) => {
            let name = *name;
            let key = spec_for_env(name).map_or(name, |spec| spec.key);
            format!(
                "set {name} in the environment or `{key}` in the config file, then re-run `ma-server config check`"
            )
        }
        ConfigError::Invalid { name, reason } => {
            let name = *name;
            let key = spec_for_env(name).map_or(name, |spec| spec.key);
            format!(
                "fix {name} (`{key}` in the config file): {reason}; environment variables override config-file values, and defaults apply when neither is set"
            )
        }
        ConfigError::ConfigFile { path, reason } => format!(
            "correct `{path}` ({reason}); run `ma-server config check --explain` after editing or pass --config <path> to inspect another file"
        ),
    }
}
