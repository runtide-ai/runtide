// SPDX-License-Identifier: Apache-2.0

//! Outbox helper unit tests.

use super::*;

#[test]
fn retry_delay_is_bounded_exponential() {
    assert_eq!(retry_delay_seconds(1), 10);
    assert_eq!(retry_delay_seconds(2), 20);
    assert_eq!(retry_delay_seconds(6), 300);
    assert_eq!(retry_delay_seconds(100), 300);
}

#[test]
fn error_truncation_is_bounded() {
    let long = "x".repeat(5000);
    assert_eq!(truncate_error(&long).chars().count(), MAX_ERROR_BYTES);
}
