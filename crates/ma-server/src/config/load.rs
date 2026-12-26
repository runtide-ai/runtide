// SPDX-License-Identifier: Apache-2.0

//! Configuration-file resolution, layered loading, and source tracking.
//!
//! Precedence is defaults < config file < `MA_*` environment variables <
//! explicit CLI overrides. The only setting-level CLI flag is `--config`,
//! which selects the file; explicit per-setting overrides are not defined.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

use super::file::ConfigFile;
use super::observability::ENV_LOG_FORMAT;
use super::schema::{settings, spec_for_env};
use super::{Config, ConfigError, LogFormat};

/// Environment variable naming an explicit configuration file.
pub(crate) const ENV_CONFIG_FILE: &str = "MA_CONFIG_FILE";
/// Default configuration file name looked up in the working directory.
pub(crate) const DEFAULT_CONFIG_FILE: &str = "runtide.toml";

/// Where an effective setting value came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValueSource {
    /// Built-in default.
    #[default]
    Default,
    /// Configuration file.
    File,
    /// Environment variable.
    Env,
    /// Explicit CLI flag.
    Cli,
}

impl ValueSource {
    /// Returns the stable lower-case source name used in reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::File => "file",
            Self::Env => "env",
            Self::Cli => "cli",
        }
    }
}

impl fmt::Display for ValueSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Effective configuration together with the source of each documented setting.
#[derive(Debug, Clone)]
pub struct LoadedConfig {
    /// Validated runtime configuration.
    pub config: Config,
    /// Path of the loaded configuration file, when one was found.
    pub config_file: Option<PathBuf>,
    /// How the configuration file was selected (`--config`, `MA_CONFIG_FILE`, or default).
    pub config_file_source: ValueSource,
    /// Non-fatal warning about the configuration file (for example insecure permissions).
    pub config_file_warning: Option<String>,
    sources: BTreeMap<&'static str, ValueSource>,
}

impl LoadedConfig {
    /// Returns the source of a documented setting key, defaulting to `default`.
    #[must_use]
    pub fn source(&self, key: &str) -> ValueSource {
        self.sources.get(key).copied().unwrap_or_default()
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_value<F>(lookup: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    non_empty(lookup(name))
}

pub(crate) fn resolve_config_file<F>(
    cli_path: Option<&Path>,
    env_lookup: &F,
    default_exists: bool,
) -> Result<Option<(PathBuf, ValueSource)>, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(path) = cli_path {
        if path.as_os_str().is_empty() {
            return Err(ConfigError::ConfigFile {
                path: String::new(),
                reason: "configuration file path from --config is empty".to_owned(),
            });
        }
        return Ok(Some((path.to_path_buf(), ValueSource::Cli)));
    }
    if let Some(value) = env_value(env_lookup, ENV_CONFIG_FILE) {
        return Ok(Some((PathBuf::from(value), ValueSource::Env)));
    }
    if default_exists {
        return Ok(Some((
            PathBuf::from(DEFAULT_CONFIG_FILE),
            ValueSource::Default,
        )));
    }
    Ok(None)
}

async fn read_config_file<F>(
    cli_path: Option<&Path>,
    env_lookup: &F,
) -> Result<(Option<ConfigFile>, ValueSource), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let default_exists = tokio::fs::try_exists(DEFAULT_CONFIG_FILE)
        .await
        .unwrap_or(true);
    let resolved = resolve_config_file(cli_path, env_lookup, default_exists)?;
    match resolved {
        Some((path, source)) => Ok((Some(ConfigFile::read(path).await?), source)),
        None => Ok((None, ValueSource::Default)),
    }
}

fn annotate_file_error(
    error: ConfigError,
    config_file: Option<&ConfigFile>,
    file_values: &BTreeMap<&'static str, String>,
) -> ConfigError {
    let ConfigError::Invalid { name, reason } = error else {
        return error;
    };
    let Some(file) = config_file else {
        return ConfigError::Invalid { name, reason };
    };
    if !file_values.contains_key(name) {
        return ConfigError::Invalid { name, reason };
    }
    let key = spec_for_env(name).map_or(name, |spec| spec.key);
    ConfigError::ConfigFile {
        path: file.path().display().to_string(),
        reason: format!("invalid value for `{key}`: {reason}"),
    }
}

pub(crate) fn build_loaded_config<F>(
    config_file: Option<ConfigFile>,
    config_file_source: ValueSource,
    env_lookup: F,
) -> Result<LoadedConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut sources = BTreeMap::new();
    for spec in settings() {
        let env_set = env_value(&env_lookup, spec.env).is_some()
            || spec
                .aliases
                .iter()
                .any(|alias| env_value(&env_lookup, alias).is_some());
        let file_set = config_file
            .as_ref()
            .and_then(|file| file.get(spec.env))
            .map(str::trim)
            .is_some_and(|value| !value.is_empty());
        let source = if env_set {
            ValueSource::Env
        } else if file_set {
            ValueSource::File
        } else {
            ValueSource::Default
        };
        sources.insert(spec.key, source);
    }
    let mut file_values: BTreeMap<&'static str, String> = BTreeMap::new();
    if let Some(file) = &config_file {
        for spec in settings() {
            if sources.get(spec.key) == Some(&ValueSource::Env) {
                continue;
            }
            if let Some(value) = file.get(spec.env) {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    file_values.insert(spec.env, trimmed.to_owned());
                }
            }
        }
    }
    let layered =
        |name: &str| env_value(&env_lookup, name).or_else(|| file_values.get(name).cloned());
    match Config::from_source(layered) {
        Ok(config) => {
            let warning = config_file
                .as_ref()
                .and_then(|file| file.warning().map(str::to_owned));
            if config.http.is_production()
                && let Some(warning) = warning.as_ref()
            {
                return Err(ConfigError::ConfigFile {
                    path: config_file
                        .as_ref()
                        .map_or_else(String::new, |file| file.path().display().to_string()),
                    reason: warning.clone(),
                });
            }
            Ok(LoadedConfig {
                config,
                config_file: config_file.as_ref().map(|file| file.path().to_path_buf()),
                config_file_source,
                config_file_warning: warning,
                sources,
            })
        }
        Err(error) => Err(annotate_file_error(
            error,
            config_file.as_ref(),
            &file_values,
        )),
    }
}

impl Config {
    /// Loads configuration from defaults, an optional config file, and the process environment.
    ///
    /// `config_path` is the explicit `--config` value; when absent,
    /// `MA_CONFIG_FILE` and then `runtide.toml` in the working directory are
    /// consulted.
    pub async fn load(config_path: Option<&str>) -> Result<Self, ConfigError> {
        Self::load_detailed(config_path)
            .await
            .map(|loaded| loaded.config)
    }

    /// Loads configuration and records the source of every documented setting.
    #[allow(clippy::disallowed_methods)] // the single boundary allowed to read the environment
    pub async fn load_detailed(config_path: Option<&str>) -> Result<LoadedConfig, ConfigError> {
        Self::load_detailed_with(config_path, |name| std::env::var(name).ok()).await
    }

    /// Loads configuration using a caller-supplied environment variable lookup.
    ///
    /// This supports embedders and tests that need an explicit environment
    /// source instead of the process environment.
    pub async fn load_detailed_with<F>(
        config_path: Option<&str>,
        env_lookup: F,
    ) -> Result<LoadedConfig, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let cli_path = config_path.map(Path::new);
        let (config_file, config_file_source) = read_config_file(cli_path, &env_lookup).await?;
        let mut loaded = build_loaded_config(config_file, config_file_source, env_lookup)?;
        loaded.config.load_worker_launch_credentials().await?;
        Ok(loaded)
    }
}

/// Resolves `MA_LOG_FORMAT` early, consulting the config file when the environment is unset.
///
/// File-read or file-parse failures are ignored here so later commands can
/// report them with full context; a malformed `MA_LOG_FORMAT` is still rejected.
#[allow(clippy::disallowed_methods)] // the single boundary allowed to read the environment
pub async fn log_format_from_env_and_file(
    config_path: Option<&str>,
) -> Result<LogFormat, ConfigError> {
    log_format_from_env_and_file_with(config_path, |name| std::env::var(name).ok()).await
}

pub(crate) async fn log_format_from_env_and_file_with<F>(
    config_path: Option<&str>,
    env_lookup: F,
) -> Result<LogFormat, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(value) = env_value(&env_lookup, ENV_LOG_FORMAT) {
        return LogFormat::parse(&value);
    }
    let cli_path = config_path.map(Path::new);
    let file_format = read_config_file(cli_path, &env_lookup)
        .await
        .ok()
        .and_then(|(file, _)| file)
        .and_then(|file| {
            file.get(ENV_LOG_FORMAT)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
        });
    Ok(match file_format {
        Some(value) => LogFormat::parse(&value).unwrap_or(LogFormat::Text),
        None => LogFormat::Text,
    })
}
