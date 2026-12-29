// SPDX-License-Identifier: Apache-2.0
//! Launcher credential parsing, file validation, constant-time matching, and
//! startup credential configuration tests.

use std::cell::Cell;
use std::path::{Path, PathBuf};

use ma_store::identity::hash_secret;

use super::super::database::ENV_DATABASE_URL;
use super::super::worker_launch::{
    ENV_WORKER_LAUNCH_CREDENTIAL, ENV_WORKER_LAUNCH_CREDENTIAL_FILE, ENV_WORKER_LAUNCH_ENABLED,
};
use super::super::worker_launch_credentials::{
    LauncherCredential, match_credential, parse_credentials_text, parse_single_credential,
    verify_digest,
};
use super::super::{Config, ConfigError};

fn token(fill: char) -> String {
    format!("ma_lau_{}", fill.to_string().repeat(43))
}

fn temp_dir(prefix: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runtide-{prefix}-{}",
        uuid::Uuid::now_v7().simple()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[cfg(unix)]
fn write_file_mode(path: &Path, mode: u32, contents: &str) {
    use std::os::unix::fs::PermissionsExt;
    if path.exists() {
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::write(path, contents).expect("write file");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("set permissions");
}

fn base_config(pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
    let mut all = vec![(ENV_DATABASE_URL, "postgres://localhost/runtide")];
    if !pairs.iter().any(|(key, _)| *key == "MA_DEPLOYMENT_PROFILE") {
        all.push(("MA_DEPLOYMENT_PROFILE", "development"));
    }
    all.extend_from_slice(pairs);
    Config::from_source(|name| {
        all.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

async fn load_credentials(pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
    let mut config = base_config(pairs)?;
    config.load_worker_launch_credentials().await?;
    Ok(config)
}

#[test]
fn credentials_parse_plaintext_hashed_labels_and_compare_every_digest() {
    let first = token('A');
    let second = token('B');
    let second_hex = hex::encode(hash_secret(&second));
    let text = format!("\n {first} \n\nsha256:{second_hex}\n");
    let credentials = parse_credentials_text(&text).expect("parse credentials");
    assert_eq!(credentials.len(), 2);
    assert_eq!(credentials[0].label(), "default");
    assert_eq!(credentials[1].label(), "credential-2");
    assert_eq!(credentials[0].digest(), hash_secret(&first).as_slice());
    assert_eq!(credentials[1].digest(), hash_secret(&second).as_slice());

    let debug = format!("{credentials:?}");
    assert!(!debug.contains(&first), "{debug}");
    assert!(!debug.contains(&second), "{debug}");
    assert!(!debug.contains(&second_hex), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");

    let config = base_config(&[]).expect("config");
    let mut configured = config.worker_launch.clone();
    configured.add_launcher_credential(&first).expect("first");
    configured.add_launcher_credential(&second).expect("second");
    assert_eq!(
        configured.authenticate_launcher(&first).as_deref(),
        Some("default")
    );
    assert_eq!(
        configured.authenticate_launcher(&second).as_deref(),
        Some("credential-2")
    );
    assert_eq!(configured.authenticate_launcher(&token('C')), None);
    assert_eq!(
        configured
            .add_launcher_credential(&first)
            .expect_err("duplicate"),
        "duplicate launcher credential"
    );

    let presented = hash_secret(&first);
    let comparisons = Cell::new(0_usize);
    let matched = match_credential(&presented, &credentials, |presented, digest| {
        comparisons.set(comparisons.get() + 1);
        verify_digest(presented, digest)
    });
    assert_eq!(matched.map(LauncherCredential::label), Some("default"));
    assert_eq!(comparisons.get(), credentials.len());

    let presented = hash_secret(&second);
    let comparisons = Cell::new(0_usize);
    let matched = match_credential(&presented, &credentials, |presented, digest| {
        comparisons.set(comparisons.get() + 1);
        verify_digest(presented, digest)
    });
    assert_eq!(matched.map(LauncherCredential::label), Some("credential-2"));
    assert_eq!(comparisons.get(), credentials.len());

    let presented = hash_secret(&token('C'));
    let comparisons = Cell::new(0_usize);
    let matched = match_credential(&presented, &credentials, |presented, digest| {
        comparisons.set(comparisons.get() + 1);
        verify_digest(presented, digest)
    });
    assert!(matched.is_none());
    assert_eq!(comparisons.get(), credentials.len());
}

#[test]
fn credentials_reject_malformed_empty_and_duplicate_values() {
    let first = token('D');
    for (text, expected) in [
        (String::new(), "contains no credentials"),
        (" \n\t\n".to_owned(), "contains no credentials"),
        ("ma_key_secret".to_owned(), "plaintext ma_lau_"),
        ("ma_lau_short".to_owned(), "43 url-safe"),
        ("sha256:abcd".to_owned(), "sha256:<64 hex"),
        (format!("sha256:{}", "z".repeat(64)), "sha256:<64 hex"),
    ] {
        let error = parse_credentials_text(&text).expect_err("malformed credential");
        assert!(error.contains(expected), "{text:?}: {error}");
        assert!(!error.contains(&first), "{error}");
    }
    let duplicate_plain = format!("{first}\n{first}\n");
    let error = parse_credentials_text(&duplicate_plain).expect_err("duplicate plaintext");
    assert!(
        error.contains("line 2") && error.contains("duplicate"),
        "{error}"
    );
    let duplicate_mixed = format!("{first}\nsha256:{}\n", hex::encode(hash_secret(&first)));
    let error = parse_credentials_text(&duplicate_mixed).expect_err("duplicate digest");
    assert!(error.contains("duplicate"), "{error}");
    assert!(!error.contains(&first), "{error}");

    let error = parse_single_credential("not-a-credential").expect_err("invalid inline");
    assert!(error.contains("ma_lau_"), "{error}");

    for value in ["not-a-credential", "ma_lau_short"] {
        let error = base_config(&[(ENV_WORKER_LAUNCH_CREDENTIAL, value)])
            .expect_err("invalid inline credential");
        assert!(
            matches!(&error, ConfigError::Invalid { name, .. } if *name == ENV_WORKER_LAUNCH_CREDENTIAL),
            "{error:?}"
        );
        assert!(!error.to_string().contains("not-a-credential"), "{error}");
    }
}

#[tokio::test]
async fn credential_file_checks_regular_non_symlink_mode_and_contents() {
    let dir = temp_dir("launcher-cred");
    let first = token('E');
    let second = token('F');
    let second_hex = hex::encode(hash_secret(&second));
    let path = dir.join("credentials");
    #[cfg(unix)]
    write_file_mode(&path, 0o600, &format!("{first}\nsha256:{second_hex}\n"));
    #[cfg(not(unix))]
    std::fs::write(&path, format!("{first}\nsha256:{second_hex}\n")).expect("write file");
    let path_string = path.display().to_string();

    let config = load_credentials(&[
        (ENV_WORKER_LAUNCH_ENABLED, "true"),
        (ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string),
    ])
    .await
    .expect("load credential file");
    assert!(config.worker_launch.credential_file.is_some());
    assert!(!config.worker_launch.credential_inline);
    assert_eq!(config.worker_launch.accepted_credential_count(), 2);
    assert_eq!(
        config
            .worker_launch
            .authenticate_launcher(&first)
            .as_deref(),
        Some("default")
    );
    assert_eq!(
        config
            .worker_launch
            .authenticate_launcher(&second)
            .as_deref(),
        Some("credential-2")
    );
    let debug = format!("{:?}", config.worker_launch);
    assert!(!debug.contains(&first), "{debug}");
    assert!(!debug.contains(&second), "{debug}");
    assert!(!debug.contains(&second_hex), "{debug}");
    config.validate_runtime().expect("runtime validation");

    #[cfg(unix)]
    {
        write_file_mode(&path, 0o640, &first);
        let error = load_credentials(&[(ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string)])
            .await
            .expect_err("group-readable file rejected");
        assert!(error.to_string().contains("group or others"), "{error}");
        write_file_mode(&path, 0o644, &first);
        let error = load_credentials(&[(ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string)])
            .await
            .expect_err("world-readable file rejected");
        assert!(error.to_string().contains("group or others"), "{error}");
        write_file_mode(&path, 0o400, &first);
        load_credentials(&[(ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string)])
            .await
            .expect("stricter read-only mode accepted");
        write_file_mode(&path, 0o600, &first);
        let link = dir.join("credentials-link");
        std::os::unix::fs::symlink(&path, &link).expect("symlink");
        let error = load_credentials(&[(
            ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
            &link.display().to_string(),
        )])
        .await
        .expect_err("symlink rejected");
        assert!(error.to_string().contains("symlink"), "{error}");
        let _ = std::fs::remove_file(link);
    }

    let missing = dir.join("missing");
    let error = load_credentials(&[(
        ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
        &missing.display().to_string(),
    )])
    .await
    .expect_err("missing file rejected");
    assert!(error.to_string().contains("file not found"), "{error}");

    let directory = dir.join("directory");
    std::fs::create_dir_all(&directory).expect("directory");
    let error = load_credentials(&[(
        ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
        &directory.display().to_string(),
    )])
    .await
    .expect_err("directory rejected");
    assert!(error.to_string().contains("regular file"), "{error}");

    #[cfg(unix)]
    {
        write_file_mode(&path, 0o600, "\n\n");
        let error = load_credentials(&[(ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string)])
            .await
            .expect_err("empty file rejected");
        assert!(error.to_string().contains("no credentials"), "{error}");
        write_file_mode(&path, 0o600, "invalid-line\n");
        let error = load_credentials(&[(ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string)])
            .await
            .expect_err("malformed line rejected");
        assert!(error.to_string().contains("line 1"), "{error}");
        assert!(!error.to_string().contains("invalid-line"), "{error}");
        write_file_mode(&path, 0o600, &format!("{first}\n{first}\n"));
        let error = load_credentials(&[(ENV_WORKER_LAUNCH_CREDENTIAL_FILE, &path_string)])
            .await
            .expect_err("duplicate file line rejected");
        assert!(error.to_string().contains("duplicate"), "{error}");
        write_file_mode(&path, 0o600, &format!("{first}\n{second}\n"));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn credential_source_precedence_and_startup_validation() {
    let inline = token('G');
    let file_token = token('H');
    let dir = temp_dir("launcher-precedence");
    let path = dir.join("credentials");
    #[cfg(unix)]
    write_file_mode(&path, 0o600, &file_token);
    #[cfg(not(unix))]
    std::fs::write(&path, &file_token).expect("write file");

    let config = base_config(&[(ENV_WORKER_LAUNCH_CREDENTIAL, &inline)]).expect("inline config");
    assert!(config.worker_launch.credential_inline);
    assert_eq!(config.worker_launch.accepted_credential_count(), 1);
    assert_eq!(
        config
            .worker_launch
            .authenticate_launcher(&inline)
            .as_deref(),
        Some("default")
    );
    let debug = format!("{config:?}");
    assert!(!debug.contains(&inline), "{debug}");
    config.validate_runtime().expect("inline in development");

    let config = load_credentials(&[
        (ENV_WORKER_LAUNCH_ENABLED, "true"),
        (
            ENV_WORKER_LAUNCH_CREDENTIAL_FILE,
            &path.display().to_string(),
        ),
        (ENV_WORKER_LAUNCH_CREDENTIAL, &inline),
    ])
    .await
    .expect("file preferred over inline");
    assert_eq!(config.worker_launch.accepted_credential_count(), 1);
    assert_eq!(
        config
            .worker_launch
            .authenticate_launcher(&file_token)
            .as_deref(),
        Some("default")
    );
    assert_eq!(config.worker_launch.authenticate_launcher(&inline), None);

    let enabled = base_config(&[(ENV_WORKER_LAUNCH_ENABLED, "true")]).expect("enabled config");
    let error = enabled
        .validate_runtime()
        .expect_err("enabled requires credentials");
    assert!(
        matches!(&error, ConfigError::Invalid { name, .. } if *name == ENV_WORKER_LAUNCH_CREDENTIAL_FILE),
        "{error:?}"
    );

    let production = base_config(&[
        ("MA_DEPLOYMENT_PROFILE", "production"),
        (ENV_WORKER_LAUNCH_CREDENTIAL, &inline),
    ])
    .expect("production parse");
    let error = production
        .validate_runtime()
        .expect_err("production rejects inline credential");
    assert!(
        matches!(&error, ConfigError::Invalid { name, .. } if *name == ENV_WORKER_LAUNCH_CREDENTIAL),
        "{error:?}"
    );
    assert!(error.to_string().contains("development-only"), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn config_check_and_doctor_report_credential_summary_without_secrets() {
    use super::super::file::ConfigFile;
    use super::super::load::build_loaded_config;
    use super::super::{ValueSource, render_config_report};
    use crate::doctor::checks;

    let inline = token('J');
    let contents = format!(
        "database_url = \"postgres://db/runtide\"\n\
         deployment_profile = \"development\"\n\
         worker_launch_enabled = true\n\
         worker_launch_credential = \"{inline}\"\n"
    );
    let file = ConfigFile::parse(PathBuf::from("runtide.toml"), &contents).expect("config file");
    let loaded =
        build_loaded_config(Some(file), ValueSource::File, |_| None).expect("loaded config");
    let report = render_config_report(&loaded, None, false);
    assert!(
        report.contains("worker_launch_enabled = true (accepted launcher credentials: 1)"),
        "{report}"
    );
    assert!(
        report.contains("worker_launch_credential = <redacted>"),
        "{report}"
    );
    assert!(!report.contains(&inline), "{report}");
    let doctor = checks::check_worker_launch(&loaded.config);
    assert!(
        doctor.message.contains("accepted launcher credentials: 1"),
        "{}",
        doctor.message
    );
    assert!(!doctor.message.contains(&inline), "{}", doctor.message);
}
