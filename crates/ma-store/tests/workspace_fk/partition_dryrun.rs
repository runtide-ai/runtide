// SPDX-License-Identifier: Apache-2.0

//! End-to-end evidence check for `scripts/partition-dryrun.py`: it must pass
//! against an isolated temporary database and emit the migration evidence report.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use serde_json::{Value, json};

use crate::support::db::database_url;

fn field<'a>(report: &'a Value, pointer: &str) -> &'a Value {
    report
        .pointer(pointer)
        .unwrap_or_else(|| panic!("dry-run report is missing {pointer}"))
}

fn assert_true(report: &Value, pointers: &[&str]) {
    for pointer in pointers {
        assert_eq!(
            field(report, pointer),
            &Value::Bool(true),
            "{pointer} expected true"
        );
    }
}

fn assert_count(report: &Value, pointer: &str, expected: i64) {
    assert_eq!(
        field(report, pointer).as_i64(),
        Some(expected),
        "{pointer} expected {expected}"
    );
}

fn number(report: &Value, pointer: &str) -> i64 {
    field(report, pointer)
        .as_i64()
        .unwrap_or_else(|| panic!("dry-run report field {pointer} is not a number"))
}

#[test]
fn partition_dryrun_script_passes_on_isolated_database() {
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/partition-dryrun.py")
        .canonicalize()
        .expect("partition-dryrun.py exists");
    let report_path = std::env::temp_dir().join(format!(
        "runtide-partition-dryrun-{}.json",
        uuid::Uuid::now_v7().simple()
    ));

    let output = Command::new("python3")
        .arg(&script)
        .arg("--admin-url")
        .arg(database_url())
        .arg("--report")
        .arg(&report_path)
        .output()
        .expect("run partition dry-run script");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "dry-run exited {}:\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );

    let raw = fs::read_to_string(&report_path).expect("read dry-run report");
    let _ = fs::remove_file(&report_path);
    let report: Value = serde_json::from_str(&raw).expect("parse dry-run report");

    assert_eq!(
        field(&report, "/format").as_str(),
        Some("runtide.partition-dryrun.v1")
    );
    assert_eq!(field(&report, "/overall").as_str(), Some("pass"));
    assert_eq!(
        field(&report, "/isolation/production_tables_modified"),
        &Value::Bool(false)
    );
    assert_true(
        &report,
        &[
            "/isolation/temporary_database",
            "/isolation/temporary_resources_dropped",
            "/isolation/cleanup_verification/temporary_resources_dropped",
            "/acl/acl_reapplied_verified",
            "/acl/shadow_parent_and_partitions_match_source",
            "/data/backfill_digest_matches",
            "/schema_compatibility/columns_match",
            "/schema_compatibility/session_events_constraints_match",
            "/schema_compatibility/session_events_indexes_match",
            "/schema_compatibility/usage_ledger_secondary_indexes_match",
            "/rls/parent_scoped_visibility",
            "/rls/direct_partition_scoped",
            "/rls/unset_context_returns_empty",
            "/rls/cross_workspace_write_rejected",
            "/foreign_keys_and_conflicts/session_delete_cascades_events",
            "/foreign_keys_and_conflicts/workspace_delete_cascades_usage",
            "/foreign_keys_and_conflicts/workspace_attempt_conflict_supported",
            "/foreign_keys_and_conflicts/legacy_on_conflict_attempt_id_rejected",
            "/partition_maintenance/overlapping_partition_rejected",
            "/backup_restore/restore_verified",
            "/backup_restore/restored_row_digest_matches",
            "/backup_restore/restored_acl_preserved",
            "/cutover_rollback/transactional_rollback_verified",
            "/committed_cutover/committed_cutover_verified",
            "/committed_cutover/sequence_preserved",
            "/committed_cutover/acl_preserved_after_cutover",
            "/reverse_migration_rollback/reverse_migration_verified",
            "/reverse_migration_rollback/schema_matches_original_catalog",
            "/reverse_migration_rollback/sequence_state_preserved",
            "/reverse_migration_rollback/acl_restored",
        ],
    );

    assert_eq!(
        field(&report, "/design/session_events/partition_key").as_str(),
        Some("HASH (session_id)")
    );
    assert_eq!(
        field(&report, "/design/usage_ledger/partition_key").as_str(),
        Some("HASH (workspace_id)")
    );
    let unique_constraints = field(&report, "/design/usage_ledger/unique_constraints")
        .as_array()
        .expect("usage_ledger unique constraints");
    assert!(
        unique_constraints.contains(&json!(["workspace_id", "attempt_id"])),
        "usage_ledger unique constraints: {unique_constraints:?}"
    );

    assert_eq!(
        field(
            &report,
            "/schema_compatibility/partitioned_tables/session_events/key",
        )
        .as_str(),
        Some("HASH (session_id)")
    );
    assert_eq!(
        field(
            &report,
            "/schema_compatibility/partitioned_tables/usage_ledger/key",
        )
        .as_str(),
        Some("HASH (workspace_id)")
    );

    // The seed advances usage_ledger_id_seq 37 past max(id) = 600, so sequence
    // preservation is proven beyond the highest copied row.
    let source_last = number(&report, "/backfill/source_sequence_last_value");
    assert_eq!(source_last, 637, "backfill.source_sequence_last_value");
    assert_eq!(
        number(&report, "/backfill/shadow_sequence_last_value"),
        source_last,
        "shadow sequence must continue from the source sequence"
    );
    assert_eq!(
        number(&report, "/committed_cutover/source_sequence_last_value"),
        source_last,
        "cutover must carry the backfill sequence baseline"
    );
    let cutover_last = number(&report, "/committed_cutover/cutover_sequence_last_value");
    assert!(
        cutover_last >= source_last,
        "cutover sequence last_value {cutover_last} regressed below source {source_last}"
    );
    assert_eq!(
        number(&report, "/committed_cutover/next_id_after_cutover"),
        cutover_last + 1,
        "next id after cutover must follow the preserved sequence"
    );

    let applied = field(&report, "/migrations/applied")
        .as_i64()
        .expect("migrations.applied is a number");
    assert!(applied >= 46, "migrations.applied = {applied}");
    assert_count(&report, "/data/session_events_rows", 800);
    assert_count(&report, "/data/usage_ledger_rows", 600);
    assert_count(
        &report,
        "/query_plans/session_events_replay_generic/subplans_removed",
        15,
    );
    assert_count(
        &report,
        "/query_plans/usage_workspace_window_generic/subplans_removed",
        15,
    );
    assert!(
        field(&report, "/post_cutover_query_plans").is_object(),
        "post-cutover query plans missing from the report"
    );
    assert_count(
        &report,
        "/post_cutover_query_plans/session_events_replay_generic/subplans_removed",
        15,
    );
}
