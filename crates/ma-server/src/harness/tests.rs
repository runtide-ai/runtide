// SPDX-License-Identifier: Apache-2.0

//! Harness unit tests: runtime error mapping plus the interrupt hub and the
//! single-task dispatcher collaborators.

mod dispatcher;
mod interrupt_hub;
mod web_runtime;

use super::HarnessError;
use ma_store::StoreError;

#[test]
fn store_errors_convert_to_harness_errors() {
    let error = HarnessError::from(StoreError::Conflict("conflict".to_owned()));
    match &error {
        HarnessError::Store(StoreError::Conflict(message)) => assert_eq!(message, "conflict"),
        other => panic!("unexpected error variant: {other:?}"),
    }
    assert_eq!(error.to_string(), "conflict");
}

#[test]
fn lease_lost_errors_preserve_display_message() {
    let error = HarnessError::LeaseLost {
        stage: "while streaming",
    };
    assert_eq!(error.to_string(), "harness lease lost while streaming");
}

#[test]
fn add_usage_accumulates_compaction_and_turn_usage() {
    let initial = serde_json::json!({
        "input_tokens": 10,
        "output_tokens": 5,
        "cache_read_input_tokens": 2,
    });
    let compaction = ma_harness::model::ModelUsage {
        input_tokens: Some(900),
        output_tokens: Some(42),
        cache_read_input_tokens: Some(100),
        cache_write_input_tokens: Some(50),
    };
    let after_compaction = super::support::add_usage(&initial, Some(&compaction));
    let turn = ma_harness::model::ModelUsage {
        input_tokens: Some(6),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(4),
        cache_write_input_tokens: Some(7),
    };
    let final_usage = super::support::add_usage(&after_compaction, Some(&turn));
    assert_eq!(final_usage["input_tokens"], 916);
    assert_eq!(final_usage["output_tokens"], 50);
    assert_eq!(final_usage["cache_read_input_tokens"], 106);
    assert_eq!(
        final_usage["cache_creation"]["ephemeral_5m_input_tokens"],
        57
    );
}
