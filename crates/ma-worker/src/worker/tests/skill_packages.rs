// SPDX-License-Identifier: Apache-2.0

//! Skill package unpacking: directory reservation, top-level stripping, and duplicate entries.

use std::io::Write as _;
use std::sync::{Arc, Mutex};

use ma_api::resources::sanitize_skill_directory;
use tracing_subscriber::fmt::MakeWriter;

use super::super::skills::{collect_session_skills, extract_skill_zip, reserve_skill_directory};
use super::harness::temp_work_root;
use crate::sandbox::{LocalSandbox, LocalSandboxOptions, Sandbox};

#[test]
fn duplicate_skill_directories_are_rejected() {
    let mut directories = std::collections::HashSet::new();
    reserve_skill_directory(&mut directories, "Demo").expect("first");
    assert!(reserve_skill_directory(&mut directories, "demo").is_err());
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[test]
fn anthropic_skills_are_skipped_with_a_safe_debug_log() {
    let session = serde_json::json!({
        "agent": {
            "skills": [
                {
                    "type": "anthropic",
                    "skill_id": "skill_pdf",
                    "version": "latest",
                    "content": "anthropic-skill-secret"
                },
                {"type": "anthropic"},
                {"type": "custom", "skill_id": "skill_custom", "version": "2"},
                {"name": "not a skill reference"}
            ],
            "multiagent": {
                "agents": [{
                    "skills": [
                        {"type": "anthropic", "skill_id": "skill_xlsx"},
                        {"type": "custom", "skill_id": "skill_roster", "version": 1}
                    ]
                }]
            }
        }
    });
    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(buffer.clone())
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .finish();
    let collected = tracing::subscriber::with_default(subscriber, || {
        collect_session_skills(&session).expect("collect skills")
    });
    assert_eq!(
        collected,
        vec![
            ("skill_custom".to_owned(), "2".to_owned()),
            ("skill_roster".to_owned(), "1".to_owned()),
        ]
    );
    let logs = String::from_utf8(buffer.0.lock().expect("buffer").clone()).expect("utf8");
    let skipped_lines: Vec<&str> = logs
        .lines()
        .filter(|line| line.contains("skipping anthropic-managed skill"))
        .collect();
    assert_eq!(skipped_lines.len(), 3, "{logs}");
    assert!(logs.contains("skill_pdf"), "{logs}");
    assert!(logs.contains("skill_xlsx"), "{logs}");
    assert!(logs.contains("<missing>"), "{logs}");
    assert!(
        !logs.contains("skill_custom") && !logs.contains("skill_roster"),
        "custom skills must not be logged as skipped: {logs}"
    );
    assert!(
        !logs.contains("anthropic-skill-secret"),
        "skill contents must never be logged: {logs}"
    );
}

#[tokio::test]
async fn skill_zip_strips_raw_top_level_directory_before_sanitizing() {
    let raw_directory = "My Skill!";
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    writer
        .start_file(format!("{raw_directory}/SKILL.md"), options)
        .expect("start file");
    writer.write_all(b"# Skill body").expect("write skill");
    let bytes = writer.finish().expect("finish zip").into_inner();
    let root = temp_work_root("skill-strip");
    let sandbox = LocalSandbox::create(root, LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let directory = sanitize_skill_directory(raw_directory);
    extract_skill_zip(bytes, raw_directory, &directory, &sandbox)
        .await
        .expect("extract skill");
    let expected = sandbox
        .workdir()
        .join("skills")
        .join(&directory)
        .join("SKILL.md");
    assert_eq!(
        tokio::fs::read_to_string(&expected).await.expect("skill"),
        "# Skill body"
    );
    assert!(
        !sandbox
            .workdir()
            .join("skills")
            .join(&directory)
            .join(raw_directory)
            .exists(),
        "raw top-level directory should be stripped, not nested under the sanitized name"
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn skill_zip_rejects_duplicate_entry_paths() {
    let raw_directory = "skill";
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    writer
        .start_file(format!("{raw_directory}/SKILL.md"), options)
        .expect("start file");
    writer.write_all(b"first").expect("write");
    writer
        .start_file(format!("{raw_directory}/skill.md"), options)
        .expect("start duplicate");
    writer.write_all(b"second").expect("write");
    let bytes = writer.finish().expect("finish zip").into_inner();
    let sandbox = LocalSandbox::create(temp_work_root("skill-dup"), LocalSandboxOptions::default())
        .await
        .expect("sandbox");
    let error = extract_skill_zip(bytes, raw_directory, "skill", &sandbox)
        .await
        .expect_err("duplicate entries rejected");
    assert!(error.to_string().contains("duplicate"), "{error}");
    let _ = sandbox.cleanup().await;
}
