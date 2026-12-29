// SPDX-License-Identifier: Apache-2.0
//! Doctor failure-path and secret-safety tests that do not require an external DB.

use std::path::PathBuf;

use super::super::file::ConfigFile;
use super::super::load::build_loaded_config;
use super::super::{Config, ConfigError, LoadedConfig, ValueSource};
use crate::doctor::checks;
use crate::doctor::{
    CheckStatus, DoctorCheck, DoctorReport, diagnose_loaded, render_json, render_text,
};

fn loaded(contents: &str) -> LoadedConfig {
    let file = ConfigFile::parse(PathBuf::from("test.toml"), contents).expect("config file");
    build_loaded_config(Some(file), ValueSource::File, |_| None).expect("loaded config")
}

fn config(contents: &str) -> Config {
    let mut text = contents.to_owned();
    if !contents.contains("database_url") {
        text.push_str("\ndatabase_url = \"postgres://localhost/runtide\"\n");
    }
    if !contents.contains("deployment_profile") {
        text.push_str("\ndeployment_profile = \"development\"\n");
    }
    loaded(&text).config
}

fn find<'a>(report: &'a DoctorReport, name: &str) -> &'a DoctorCheck {
    report
        .checks
        .iter()
        .find(|check| check.name == name)
        .unwrap_or_else(|| panic!("missing check {name}"))
}

#[tokio::test]
async fn invalid_config_reports_failure_and_skips_dependent_checks() {
    let report = diagnose_loaded(Err(ConfigError::Missing("MA_DATABASE_URL"))).await;
    assert!(!report.ok);
    assert!(report.has_failures());
    let config = find(&report, "config");
    assert_eq!(config.status, CheckStatus::Fail);
    assert!(
        config.message.contains("MA_DATABASE_URL"),
        "{}",
        config.message
    );
    assert!(
        config
            .remediation
            .as_deref()
            .is_some_and(|text| text.contains("fix") || text.contains("set")),
        "{:?}",
        config.remediation
    );
    for name in ["local_paths", "blob", "kms", "database", "schema"] {
        assert_eq!(find(&report, name).status, CheckStatus::Skipped, "{name}");
    }
    let text = render_text(&report);
    assert!(text.contains("FAIL config:"), "{text}");
    assert!(text.contains("doctor: failed"), "{text}");
    let json = render_json(&report).expect("json");
    let value: serde_json::Value = serde_json::from_str(&json).expect("parse json");
    assert_eq!(value["ok"], serde_json::Value::Bool(false));
    assert_eq!(value["checks"][0]["name"], "config");
}

#[tokio::test]
async fn runtime_validation_failure_skips_dependent_checks() {
    let loaded = loaded(
        r#"
database_url = "postgres://db/runtide"
deployment_profile = "production"
kms_provider = "local"
blob_backend = "local"
"#,
    );
    let report = diagnose_loaded(Ok(loaded)).await;
    assert!(!report.ok);
    let config = find(&report, "config");
    assert_eq!(config.status, CheckStatus::Fail);
    assert!(
        config.message.contains("MA_DATABASE_BACKGROUND_URL"),
        "{}",
        config.message
    );
    assert_eq!(find(&report, "database").status, CheckStatus::Skipped);
}

#[tokio::test]
async fn local_path_failure_and_database_url_failure_are_reported_secret_safely() {
    let root = std::env::temp_dir().join(format!(
        "runtide-doctor-test-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir_all(&root)
        .await
        .expect("create temp dir");
    let blocker = root.join("not-a-directory");
    tokio::fs::write(&blocker, b"file")
        .await
        .expect("write file");
    let blob_dir = blocker.display().to_string();
    let contents = format!(
        "database_url = \"not-a-database-url-doctor-db-secret\"\n\
         deployment_profile = \"development\"\n\
         blob_backend = \"local\"\n\
         blob_dir = \"{blob_dir}\"\n\
         kms_provider = \"local\"\n\
         kms_master_key = \"doctor-kms-secret\"\n"
    );
    let loaded = loaded(&contents);
    let report = diagnose_loaded(Ok(loaded)).await;
    assert!(!report.ok);
    assert_eq!(find(&report, "config").status, CheckStatus::Pass);
    let local_paths = find(&report, "local_paths");
    assert_eq!(local_paths.status, CheckStatus::Fail);
    assert!(
        local_paths.message.contains("not a directory"),
        "{}",
        local_paths.message
    );
    assert!(local_paths.remediation.is_some());
    assert_eq!(find(&report, "blob").status, CheckStatus::Pass);
    assert_eq!(find(&report, "kms").status, CheckStatus::Pass);
    let database = find(&report, "database");
    assert_eq!(database.status, CheckStatus::Fail);
    assert!(database.remediation.is_some());
    assert_eq!(find(&report, "schema").status, CheckStatus::Skipped);

    for rendered in [render_text(&report), render_json(&report).expect("json")] {
        assert!(!rendered.contains("doctor-db-secret"), "{rendered}");
        assert!(!rendered.contains("doctor-kms-secret"), "{rendered}");
        assert!(!rendered.contains("not-a-database-url"), "{rendered}");
    }
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn local_blob_directory_checks_cover_missing_existing_and_unwritable_paths() {
    let root = std::env::temp_dir().join(format!(
        "runtide-doctor-paths-{}",
        uuid::Uuid::now_v7().simple()
    ));
    tokio::fs::create_dir_all(&root)
        .await
        .expect("create temp dir");

    let existing = config(&format!(
        "blob_backend = \"local\"\nblob_dir = \"{}\"\n",
        root.display()
    ));
    let check = checks::check_local_paths(&existing).await;
    assert_eq!(check.status, CheckStatus::Pass, "{}", check.message);

    let missing_dir = root.join("nested/blobs");
    let missing = config(&format!(
        "blob_backend = \"local\"\nblob_dir = \"{}\"\n",
        missing_dir.display()
    ));
    let check = checks::check_local_paths(&missing).await;
    assert_eq!(check.status, CheckStatus::Warn, "{}", check.message);
    assert!(check.remediation.is_some());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir = root.join("readonly");
        tokio::fs::create_dir_all(&dir)
            .await
            .expect("create readonly dir");
        tokio::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555))
            .await
            .expect("set readonly");
        let readonly = config(&format!(
            "blob_backend = \"local\"\nblob_dir = \"{}\"\n",
            dir.display()
        ));
        let check = checks::check_local_paths(&readonly).await;
        assert_eq!(check.status, CheckStatus::Fail, "{}", check.message);
        tokio::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))
            .await
            .expect("restore permissions");
    }

    let s3 = config("blob_backend = \"s3\"\n");
    let check = checks::check_local_paths(&s3).await;
    assert_eq!(check.status, CheckStatus::Pass);
    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[test]
fn blob_and_kms_sanity_checks_report_actionable_failures() {
    let missing_kms = config("kms_provider = \"local\"\n");
    let check = checks::check_kms(&missing_kms);
    assert_eq!(check.status, CheckStatus::Fail);
    assert!(
        check.message.contains("MA_KMS_MASTER_KEY"),
        "{}",
        check.message
    );
    assert!(check.remediation.is_some());

    let vault_missing = config("kms_provider = \"vault\"\n");
    let check = checks::check_kms(&vault_missing);
    assert_eq!(check.status, CheckStatus::Fail);
    assert!(
        check.message.contains("MA_VAULT_ADDR")
            && check.message.contains("MA_VAULT_TOKEN")
            && check.message.contains("MA_VAULT_TRANSIT_KEY"),
        "{}",
        check.message
    );

    let vault_ok = config(
        "kms_provider = \"vault\"\n\
         vault_addr = \"https://vault.example.test:8200\"\n\
         vault_token = \"vault-doctor-secret\"\n\
         vault_transit_key = \"runtide\"\n",
    );
    let check = checks::check_kms(&vault_ok);
    assert_eq!(check.status, CheckStatus::Pass, "{}", check.message);
    assert!(!format!("{check:?}").contains("vault-doctor-secret"));

    let s3_missing = config("blob_backend = \"s3\"\n");
    let check = checks::check_blob(&s3_missing);
    assert_eq!(check.status, CheckStatus::Fail);
    assert!(
        check.message.contains("MA_S3_ENDPOINT"),
        "{}",
        check.message
    );

    let s3_insecure = config(
        "blob_backend = \"s3\"\n\
         s3_endpoint = \"http://s3.example.test\"\n\
         s3_bucket = \"runtide\"\n\
         s3_access_key_id = \"access-key-secret\"\n\
         s3_secret_access_key = \"secret-key-secret\"\n",
    );
    let check = checks::check_blob(&s3_insecure);
    assert_eq!(check.status, CheckStatus::Fail);
    assert!(!check.message.contains("secret-key-secret"));

    let s3_ok = config(
        "blob_backend = \"s3\"\n\
         s3_endpoint = \"https://s3.example.test\"\n\
         s3_bucket = \"runtide\"\n\
         s3_access_key_id = \"access-key-secret\"\n\
         s3_secret_access_key = \"secret-key-secret\"\n",
    );
    let check = checks::check_blob(&s3_ok);
    assert_eq!(check.status, CheckStatus::Pass, "{}", check.message);
}

#[test]
fn worker_launch_check_fails_without_credentials_and_warns_on_stuck_launches() {
    let missing_credentials = config("worker_launch_enabled = true\n");
    let check = checks::check_worker_launch(&missing_credentials);
    assert_eq!(check.status, CheckStatus::Fail, "{}", check.message);
    assert!(check.remediation.is_some());

    let credential = format!("ma_lau_{}", "A".repeat(43));
    let configured = config(&format!(
        "worker_launch_enabled = true\nworker_launch_credential = \"{credential}\"\n"
    ));
    let mut check = checks::check_worker_launch(&configured);
    assert_eq!(check.status, CheckStatus::Pass, "{}", check.message);
    let stats = ma_store::worker_launch::WorkerLaunchStats {
        stuck_requested: 1,
        stuck_cleanup: 1,
        ..Default::default()
    };
    checks::append_worker_launch_stats(&mut check, Some(&stats));
    assert_eq!(check.status, CheckStatus::Warn, "{}", check.message);
    assert!(check.remediation.is_some());
    let report = DoctorReport {
        ok: true,
        checks: vec![check],
    };
    assert!(report.has_warnings());
    assert!(!report.has_failures());
}
