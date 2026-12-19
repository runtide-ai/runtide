// SPDX-License-Identifier: Apache-2.0

//! Skill package unpacking: directory reservation, top-level stripping, and duplicate entries.

use std::io::Write as _;

use super::super::skills::{extract_skill_zip, reserve_skill_directory, sanitize_safe_segment};
use super::harness::temp_work_root;
use crate::sandbox::{LocalSandbox, LocalSandboxOptions, Sandbox};

#[test]
fn duplicate_skill_directories_are_rejected() {
    let mut directories = std::collections::HashSet::new();
    reserve_skill_directory(&mut directories, "Demo").expect("first");
    assert!(reserve_skill_directory(&mut directories, "demo").is_err());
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
    let directory = sanitize_safe_segment(raw_directory);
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
