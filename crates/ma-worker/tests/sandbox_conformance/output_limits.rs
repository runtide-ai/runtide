// SPDX-License-Identifier: Apache-2.0

//! Output-bound contract checks for the local sandbox: `read` continuation hints,
//! `grep` result caps, and `bash` tail truncation with bounded `.tmp` spilling.

use ma_worker::LocalSandbox;
use ma_worker::{LocalSandboxOptions, Sandbox};
use serde_json::json;
use tokio::sync::watch;

use super::fresh_root;

#[tokio::test]
async fn local_sandbox_read_reports_view_range_hints() {
    let root = fresh_root("read-hints");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let content: String = (1..=2_005).map(|n| format!("line-{n}\n")).collect();
    sandbox
        .write_file("long.txt", content.as_bytes())
        .await
        .expect("write file");

    let full = sandbox
        .execute("read", &json!({"file_path": "long.txt"}), &mut stop)
        .await;
    assert!(!full.is_error, "{}", full.content);
    assert!(
        full.content
            .contains("[Showing lines 1-2000 of 2005. Use view_range=[2001, 2005] to continue]"),
        "{}",
        &full.content[full.content.len().saturating_sub(120)..]
    );
    assert!(
        !full.content.contains("offset"),
        "legacy offset hint is gone"
    );

    let head = sandbox
        .execute(
            "read",
            &json!({"file_path": "long.txt", "view_range": [1, 10]}),
            &mut stop,
        )
        .await;
    assert!(!head.is_error, "{}", head.content);
    assert!(
        head.content
            .contains("Use view_range=[11, 2005] to continue"),
        "{}",
        head.content
    );

    let tail = sandbox
        .execute(
            "read",
            &json!({"file_path": "long.txt", "view_range": [2001, 2005]}),
            &mut stop,
        )
        .await;
    assert!(!tail.is_error, "{}", tail.content);
    assert!(
        !tail.content.contains("Showing lines") && !tail.content.contains("view_range="),
        "a complete view_range must not carry a continuation hint: {}",
        tail.content
    );
    assert!(tail.content.contains("line-2005"));
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_grep_caps_results_and_bounds_line_output() {
    let root = fresh_root("grep-results");
    let options = LocalSandboxOptions {
        max_search_results: 1,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    sandbox
        .write_file("pair.log", b"SHORTMATCH one\nSHORTMATCH two\n")
        .await
        .expect("write pair");
    let capped = sandbox
        .execute("grep", &json!({"pattern": "SHORTMATCH"}), &mut stop)
        .await;
    assert!(!capped.is_error, "{}", capped.content);
    assert!(
        capped.content.contains("[results truncated]"),
        "{}",
        capped.content
    );
    assert_eq!(
        capped
            .content
            .lines()
            .filter(|line| line.starts_with("pair.log:"))
            .count(),
        1,
        "max_search_results=1 keeps exactly one match: {}",
        capped.content
    );
    sandbox.cleanup().await.expect("cleanup");

    // max_output_bytes=256 reserves the "[line truncated]" marker inside the
    // single-line limit: the oversized line stays visible and within the cap.
    let line_root = fresh_root("grep-linecap");
    let line_options = LocalSandboxOptions {
        max_output_bytes: 256,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(line_root.clone(), line_options)
        .await
        .expect("create line sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    sandbox
        .write_file(
            "long.log",
            format!("LONGMATCH {}\n", "x".repeat(300)).as_bytes(),
        )
        .await
        .expect("write long line");
    let bounded = sandbox
        .execute("grep", &json!({"pattern": "LONGMATCH"}), &mut stop)
        .await;
    assert!(!bounded.is_error, "{}", bounded.content);
    assert!(
        bounded.content.len() <= 256,
        "output cap breached: {}",
        bounded.content.len()
    );
    assert!(
        bounded.content.contains("[line truncated]"),
        "the clipped line keeps its marker inside the cap: {}",
        bounded.content
    );
    assert!(
        !bounded.content.contains("[output truncated]"),
        "no head-cut wrapper should remain: {}",
        bounded.content
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_bash_tail_truncation_spills_full_output() {
    let root = fresh_root("bash-spill");
    let options = LocalSandboxOptions {
        max_output_bytes: 512,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "printf 'EARLY-HEAD-MARKER\\n'; for i in $(seq 1 3000); do echo \"line-$i\"; done"}),
            &mut stop,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(
        result.content.contains("line-3000"),
        "tail must reach the end"
    );
    assert!(
        result
            .content
            .contains("[output truncated: showing last 2000 lines / 512 bytes of "),
        "{}",
        &result.content[..result.content.len().min(220)]
    );
    assert!(
        !result.content.contains("EARLY-HEAD-MARKER"),
        "head must be dropped"
    );

    let marker_at = result
        .content
        .find(".tmp/bash-output-")
        .expect("spill path in marker");
    let end = result.content[marker_at..]
        .find(".log")
        .map(|offset| marker_at + offset + ".log".len())
        .expect("spill path ends in .log");
    let spilled = sandbox.workdir().join(&result.content[marker_at..end]);
    let spilled_text = tokio::fs::read_to_string(&spilled)
        .await
        .unwrap_or_else(|error| panic!("read {}: {error}", spilled.display()));
    assert!(spilled_text.contains("EARLY-HEAD-MARKER"));
    assert!(spilled_text.contains("line-3000"));
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_bash_spill_retention_is_bounded() {
    let root = fresh_root("bash-retention");
    let options = LocalSandboxOptions {
        max_output_bytes: 64,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let tmp = sandbox.workdir().join(".tmp");
    for _ in 0..10 {
        let result = sandbox
            .execute(
                "bash",
                &json!({"command": "yes x | head -n 200"}),
                &mut stop,
            )
            .await;
        assert!(!result.is_error, "{}", result.content);
        let mut spills = 0usize;
        let Ok(mut entries) = tokio::fs::read_dir(&tmp).await else {
            continue;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with("bash-output-")
            {
                spills += 1;
            }
        }
        assert!(spills <= 8, "spill retention breached: {spills} files");
    }
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_bash_utf8_tail_stays_on_char_boundaries() {
    let root = fresh_root("bash-utf8");
    let max_output_bytes = 512;
    let options = LocalSandboxOptions {
        max_output_bytes,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "printf '中文日本語%.0s' {1..100}"}),
            &mut stop,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(
        result.content.contains("[output truncated"),
        "{}",
        result.content
    );
    assert!(
        result
            .content
            .contains("full output saved to .tmp/bash-output-"),
        "{}",
        result.content
    );
    let marker_end = result.content.rfind("]\n").expect("marker close") + 2;
    let tail = &result.content[marker_end..];
    assert!(!tail.is_empty(), "tail keeps whole characters");
    assert!(
        result.content.len() <= max_output_bytes,
        "output fits the byte limit: {}",
        result.content.len()
    );
    assert!(tail.chars().any(|c| matches!(c, '中' | '文' | '日' | '語')));
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_bash_capture_overflow_marks_uncaptured_tail() {
    let root = fresh_root("bash-capture-overflow");
    let sandbox = LocalSandbox::create(root.clone(), LocalSandboxOptions::default())
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "head -c 2500000 /dev/zero | tr '\\0' 'x'"}),
            &mut stop,
        )
        .await;
    let head = &result.content[..result.content.len().min(320)];
    assert!(!result.is_error, "{head}");
    assert!(
        result.content.contains(
            "output exceeded the 2097152 bytes/stream capture limit (2500000 bytes produced)"
        ),
        "{head}"
    );
    assert!(
        result
            .content
            .contains("captured prefix saved to .tmp/bash-output-"),
        "{head}"
    );
    assert!(
        result.content.contains("trailing output was not captured"),
        "overflow marker must label the lost tail: {head}"
    );
    assert!(
        !result.content.contains("full output saved"),
        "capture overflow must not claim the whole output was spilled: {head}"
    );

    let marker_at = result
        .content
        .find(".tmp/bash-output-")
        .expect("spill path in marker");
    let end = result.content[marker_at..]
        .find(".log")
        .map(|offset| marker_at + offset + ".log".len())
        .expect("spill path ends in .log");
    let spilled = sandbox.workdir().join(&result.content[marker_at..end]);
    let spilled_len = tokio::fs::metadata(&spilled)
        .await
        .unwrap_or_else(|error| panic!("stat {}: {error}", spilled.display()))
        .len();
    assert!(spilled_len > 0, "spill file must hold the captured prefix");
    assert!(
        spilled_len <= 4 * 1024 * 1024,
        "spill file must stay within its 4 MiB bound: {spilled_len}"
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_grep_bounds_wide_character_lines_by_bytes() {
    let root = fresh_root("grep-wide-chars");
    let options = LocalSandboxOptions {
        max_output_bytes: 256,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    sandbox
        .write_file(
            "wide.log",
            format!("LONGMATCH {}\n", "中".repeat(300)).as_bytes(),
        )
        .await
        .expect("write wide line");
    let bounded = sandbox
        .execute("grep", &json!({"pattern": "LONGMATCH"}), &mut stop)
        .await;
    assert!(!bounded.is_error, "{}", bounded.content);
    assert!(
        bounded.content.len() <= 256,
        "wide-character line breached the byte cap: {}",
        bounded.content.len()
    );
    assert!(
        bounded.content.contains("[line truncated]"),
        "the byte-clipped wide line keeps its marker inside the cap: {}",
        bounded.content
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_read_range_keeps_continuation_hint_when_truncated() {
    let root = fresh_root("read-range-hint");
    let options = LocalSandboxOptions {
        max_output_bytes: 512,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let content: String = (1..=100)
        .map(|n| format!("line-{n}-{}\n", "x".repeat(200)))
        .collect();
    sandbox
        .write_file("wide.txt", content.as_bytes())
        .await
        .expect("write file");
    let result = sandbox
        .execute(
            "read",
            &json!({"file_path": "wide.txt", "view_range": [1, 10]}),
            &mut stop,
        )
        .await;
    assert!(!result.is_error, "{}", result.content);
    assert!(
        result.content.len() <= 512,
        "output cap breached: {}",
        result.content.len()
    );
    assert!(
        result
            .content
            .contains("Use view_range=[11, 100] to continue"),
        "the continuation hint must survive head truncation: {}",
        &result.content[result.content.len().saturating_sub(220)..]
    );
    sandbox.cleanup().await.expect("cleanup");
}

#[tokio::test]
async fn local_sandbox_bash_spill_cap_marker_is_truthful() {
    let root = fresh_root("bash-spill-cap");
    // The per-stream capture cap follows max_output_bytes (5 MiB), so the whole
    // 5,000,000-byte output is captured; each spill file stays capped at 4 MiB.
    let options = LocalSandboxOptions {
        max_output_bytes: 5 * 1024 * 1024,
        ..Default::default()
    };
    let sandbox = LocalSandbox::create(root.clone(), options)
        .await
        .expect("create sandbox");
    let (_stop_tx, mut stop) = watch::channel(false);
    let result = sandbox
        .execute(
            "bash",
            &json!({"command": "head -c 5000000 /dev/zero | tr '\\0' 'x'"}),
            &mut stop,
        )
        .await;
    let head = &result.content[..result.content.len().min(320)];
    assert!(!result.is_error, "{head}");
    assert!(
        result
            .content
            .contains("first 4194304 bytes saved to .tmp/bash-output-"),
        "capped spill must state the saved prefix: {head}"
    );
    assert!(
        !result.content.contains("full output saved"),
        "a capped spill must not claim the whole output was saved: {head}"
    );

    let marker_at = result
        .content
        .find(".tmp/bash-output-")
        .expect("spill path in marker");
    let end = result.content[marker_at..]
        .find(".log")
        .map(|offset| marker_at + offset + ".log".len())
        .expect("spill path ends in .log");
    let spilled = sandbox.workdir().join(&result.content[marker_at..end]);
    let spilled_len = tokio::fs::metadata(&spilled)
        .await
        .unwrap_or_else(|error| panic!("stat {}: {error}", spilled.display()))
        .len();
    assert_eq!(
        spilled_len,
        4 * 1024 * 1024,
        "the spill file holds exactly the 4 MiB cap"
    );
    sandbox.cleanup().await.expect("cleanup");
}
