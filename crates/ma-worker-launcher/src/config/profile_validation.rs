// SPDX-License-Identifier: Apache-2.0

//! Launcher profile validation rules.

use ma_domain::worker_launch::is_valid_profile_name;

use super::ConfigError;
use super::profiles::{
    DeploymentProfile, ProfileConfig, ProfileProvider, RawProfile, SandboxProvider,
};
use crate::placeholder::{PLACEHOLDERS, PlaceholderValues, render_template, template_placeholders};

fn profile_error(index: usize, field: &str, reason: &str) -> ConfigError {
    ConfigError::Invalid(format!("profiles[{index}].{field}: {reason}"))
}

fn parse_worker_env(
    index: usize,
    raw: Option<std::collections::BTreeMap<String, String>>,
) -> Result<std::collections::BTreeMap<String, String>, ConfigError> {
    let mut env = std::collections::BTreeMap::new();
    for (key, value) in raw.unwrap_or_default() {
        if key.is_empty() || key.contains('=') || key.contains('\0') {
            return Err(profile_error(
                index,
                "worker_env",
                "environment variable names must be non-empty and must not contain '=' or NUL",
            ));
        }
        if value.contains('\0') {
            return Err(profile_error(
                index,
                "worker_env",
                "environment variable values must not contain NUL",
            ));
        }
        if matches!(
            key.as_str(),
            "MA_WORKER_ENVIRONMENT_KEY" | "MA_DEPLOYMENT_PROFILE" | "MA_SANDBOX_PROVIDER"
        ) {
            return Err(profile_error(
                index,
                "worker_env",
                &format!("{key} is owned by the launcher or the worker credential file"),
            ));
        }
        env.insert(key, value);
    }
    Ok(env)
}

fn reject_credential_argv(index: usize, field: &str, args: &[String]) -> Result<(), ConfigError> {
    for arg in args {
        let forbidden_flag = arg == "--environment-key" || arg.starts_with("--environment-key=");
        if forbidden_flag || arg.contains("MA_WORKER_ENVIRONMENT_KEY") {
            return Err(profile_error(
                index,
                field,
                "the launch credential must be delivered only through the per-launch 0600 credential file",
            ));
        }
    }
    Ok(())
}

fn validate_args(
    index: usize,
    field: &str,
    args: &[String],
    allowed: &[&'static str],
    require: &[&'static str],
) -> Result<(), ConfigError> {
    reject_credential_argv(index, field, args)?;
    let mut found = Vec::new();
    for template in args {
        let placeholders = template_placeholders(template)
            .map_err(|error| profile_error(index, field, &format!("invalid template: {error}")))?;
        for placeholder in placeholders {
            if !allowed.contains(&placeholder) {
                return Err(profile_error(
                    index,
                    field,
                    &format!("placeholder {{{placeholder}}} is not available here"),
                ));
            }
            if !found.contains(&placeholder) {
                found.push(placeholder);
            }
        }
    }
    for required in require {
        if !found.contains(required) {
            return Err(profile_error(
                index,
                field,
                &format!("template must reference {{{required}}}"),
            ));
        }
    }
    Ok(())
}

fn parse_sandbox_and_deployment(
    index: usize,
    provider: ProfileProvider,
    raw_sandbox: Option<String>,
    raw_deployment: Option<String>,
) -> Result<(SandboxProvider, DeploymentProfile), ConfigError> {
    let default_sandbox = match provider {
        ProfileProvider::LocalProcess => SandboxProvider::Local,
        ProfileProvider::ExternalSpec => SandboxProvider::Container,
    };
    let default_deployment = match provider {
        ProfileProvider::LocalProcess => DeploymentProfile::Development,
        ProfileProvider::ExternalSpec => DeploymentProfile::Production,
    };
    let sandbox = match raw_sandbox {
        None => default_sandbox,
        Some(value) => SandboxProvider::parse(value.trim()).ok_or_else(|| {
            profile_error(
                index,
                "sandbox_provider",
                "expected local, container, or kubernetes",
            )
        })?,
    };
    let deployment = match raw_deployment {
        None => default_deployment,
        Some(value) => DeploymentProfile::parse(value.trim()).ok_or_else(|| {
            profile_error(
                index,
                "deployment_profile",
                "expected production or development",
            )
        })?,
    };
    if deployment == DeploymentProfile::Production && !sandbox.is_isolation() {
        return Err(profile_error(
            index,
            "deployment_profile",
            "production requires sandbox_provider container or kubernetes",
        ));
    }
    Ok((sandbox, deployment))
}

fn parse_image(index: usize, raw: Option<String>) -> Result<Option<String>, ConfigError> {
    let Some(image) = raw else {
        return Ok(None);
    };
    let trimmed = image.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) || trimmed.contains('\0') {
        return Err(profile_error(
            index,
            "image",
            "must be a non-empty image reference without whitespace",
        ));
    }
    Ok(Some(trimmed.to_owned()))
}

/// Validates and builds one profile from its parsed TOML table.
pub(super) fn build_profile(index: usize, raw: RawProfile) -> Result<ProfileConfig, ConfigError> {
    let name = raw
        .name
        .clone()
        .ok_or_else(|| profile_error(index, "name", "is required"))?;
    if !is_valid_profile_name(&name) {
        return Err(profile_error(
            index,
            "name",
            "expected ^[a-z0-9][a-z0-9._-]{0,63}$",
        ));
    }
    let provider_raw = raw
        .provider
        .clone()
        .ok_or_else(|| profile_error(index, "provider", "is required"))?;
    let provider = ProfileProvider::parse(provider_raw.trim()).ok_or_else(|| {
        profile_error(index, "provider", "expected local-process or external-spec")
    })?;
    let worker_env = parse_worker_env(index, raw.worker_env.clone())?;
    let (sandbox_provider, deployment_profile) = parse_sandbox_and_deployment(
        index,
        provider,
        raw.sandbox_provider.clone(),
        raw.deployment_profile.clone(),
    )?;
    let image = parse_image(index, raw.image.clone())?;
    let stop_on_release = raw
        .stop_on_release
        .unwrap_or(provider == ProfileProvider::ExternalSpec);
    let base = ProfileBase {
        name,
        provider,
        worker_env,
        sandbox_provider,
        deployment_profile,
        stop_on_release,
    };
    match provider {
        ProfileProvider::LocalProcess => build_local_profile(index, raw, base),
        ProfileProvider::ExternalSpec => build_external_profile(index, raw, base, image),
    }
}

struct ProfileBase {
    name: String,
    provider: ProfileProvider,
    worker_env: std::collections::BTreeMap<String, String>,
    sandbox_provider: SandboxProvider,
    deployment_profile: DeploymentProfile,
    stop_on_release: bool,
}

fn build_local_profile(
    index: usize,
    raw: RawProfile,
    base: ProfileBase,
) -> Result<ProfileConfig, ConfigError> {
    for (field, present) in [
        ("command", raw.command.is_some()),
        ("run_args", raw.run_args.is_some()),
        ("inspect_args", raw.inspect_args.is_some()),
        ("remove_args", raw.remove_args.is_some()),
        ("list_args", raw.list_args.is_some()),
        ("image", raw.image.is_some()),
    ] {
        if present {
            return Err(profile_error(
                index,
                field,
                "is not allowed for local-process profiles",
            ));
        }
    }
    let worker_args = raw.worker_args.unwrap_or_default();
    let allowed = [
        "launch_request_id",
        "environment_id",
        "workspace_id",
        "worker_id",
        "credential_file",
        "api_url",
    ];
    validate_args(index, "worker_args", &worker_args, &allowed, &[])?;
    Ok(ProfileConfig {
        name: base.name,
        provider: base.provider,
        worker_args,
        worker_env: base.worker_env,
        command: None,
        run_args: Vec::new(),
        inspect_args: Vec::new(),
        remove_args: Vec::new(),
        list_args: None,
        image: None,
        sandbox_provider: base.sandbox_provider,
        deployment_profile: base.deployment_profile,
        stop_on_release: base.stop_on_release,
    })
}

struct ExternalParts {
    run_args: Vec<String>,
    inspect_args: Vec<String>,
    remove_args: Vec<String>,
    list_args: Option<Vec<String>>,
}

fn validate_external_args(
    index: usize,
    raw: &RawProfile,
    image: &Option<String>,
) -> Result<ExternalParts, ConfigError> {
    let run_args = raw
        .run_args
        .clone()
        .ok_or_else(|| profile_error(index, "run_args", "is required"))?;
    if run_args.is_empty() {
        return Err(profile_error(index, "run_args", "must not be empty"));
    }
    let inspect_args = raw
        .inspect_args
        .clone()
        .ok_or_else(|| profile_error(index, "inspect_args", "is required"))?;
    let remove_args = raw
        .remove_args
        .clone()
        .ok_or_else(|| profile_error(index, "remove_args", "is required"))?;
    if inspect_args.is_empty() || remove_args.is_empty() {
        return Err(profile_error(
            index,
            "inspect_args",
            "inspect_args and remove_args must not be empty",
        ));
    }
    let mut all_placeholders: Vec<&'static str> = PLACEHOLDERS.to_vec();
    if image.is_none() {
        all_placeholders.retain(|name| *name != "image");
    }
    let run_allowed: Vec<&'static str> = all_placeholders
        .iter()
        .copied()
        .filter(|name| *name != "provider_ref")
        .collect();
    validate_args(index, "run_args", &run_args, &run_allowed, &[])?;
    validate_args(
        index,
        "inspect_args",
        &inspect_args,
        &all_placeholders,
        &["provider_ref"],
    )?;
    validate_args(
        index,
        "remove_args",
        &remove_args,
        &all_placeholders,
        &["provider_ref"],
    )?;
    if let Some(list_args) = &raw.list_args {
        if list_args.is_empty() {
            return Err(profile_error(index, "list_args", "must not be empty"));
        }
        let list_allowed: Vec<&'static str> = if image.is_some() {
            vec!["image"]
        } else {
            Vec::new()
        };
        validate_args(index, "list_args", list_args, &list_allowed, &[])?;
    }
    let mut values = PlaceholderValues::new();
    if let Some(image) = image {
        values.set("image", image.clone());
    }
    for (field, args) in [
        ("run_args", &run_args),
        ("inspect_args", &inspect_args),
        ("remove_args", &remove_args),
    ] {
        for template in args {
            let placeholders = template_placeholders(template).unwrap_or_default();
            if placeholders.contains(&"image") && image.is_none() {
                return Err(profile_error(
                    index,
                    field,
                    "uses {image} but image is not configured",
                ));
            }
        }
    }
    for key in [
        "launch_request_id",
        "environment_id",
        "workspace_id",
        "worker_id",
        "provider_ref",
        "credential_file",
        "api_url",
    ] {
        values.set(key, "validation");
    }
    for (field, args) in [
        ("run_args", &run_args),
        ("inspect_args", &inspect_args),
        ("remove_args", &remove_args),
    ] {
        for template in args {
            render_template(template, &values).map_err(|error| {
                profile_error(index, field, &format!("invalid template: {error}"))
            })?;
        }
    }
    if let Some(list_args) = &raw.list_args {
        values.set("api_url", "http://127.0.0.1");
        for template in list_args {
            render_template(template, &values).map_err(|error| {
                profile_error(index, "list_args", &format!("invalid template: {error}"))
            })?;
        }
    }
    Ok(ExternalParts {
        run_args,
        inspect_args,
        remove_args,
        list_args: raw.list_args.clone(),
    })
}

fn build_external_profile(
    index: usize,
    raw: RawProfile,
    base: ProfileBase,
    image: Option<String>,
) -> Result<ProfileConfig, ConfigError> {
    if raw.worker_args.is_some() {
        return Err(profile_error(
            index,
            "worker_args",
            "is not allowed for external-spec profiles",
        ));
    }
    let command_raw = raw
        .command
        .clone()
        .ok_or_else(|| profile_error(index, "command", "is required"))?;
    let command = std::path::PathBuf::from(command_raw.trim());
    if !command.is_absolute() {
        return Err(profile_error(index, "command", "must be an absolute path"));
    }
    let command_text = command.to_string_lossy();
    if command_text.contains('{') || command_text.contains('}') {
        return Err(profile_error(
            index,
            "command",
            "placeholders are not allowed in the executable position",
        ));
    }
    let parts = validate_external_args(index, &raw, &image)?;
    Ok(ProfileConfig {
        name: base.name,
        provider: base.provider,
        worker_args: Vec::new(),
        worker_env: base.worker_env,
        command: Some(command),
        run_args: parts.run_args,
        inspect_args: parts.inspect_args,
        remove_args: parts.remove_args,
        list_args: parts.list_args,
        image,
        sandbox_provider: base.sandbox_provider,
        deployment_profile: base.deployment_profile,
        stop_on_release: base.stop_on_release,
    })
}
