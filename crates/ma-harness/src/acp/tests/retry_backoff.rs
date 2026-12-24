// SPDX-License-Identifier: Apache-2.0

//! Retry-backoff boundaries: interrupts and lease renewal observed while the driver waits
//! between attempts, not only while it streams a turn.

use std::sync::Arc;
use std::time::Duration;

use super::driver::{MockHost, RetryableTransport, step_input, transport_probe_config, user_event};
use crate::acp::AcpBridgeDriver;
use crate::driver::{DriverError, DriverStepOutcome, HarnessDriver};

const STEP_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn interrupt_during_retry_backoff_stops_before_the_next_attempt() {
    let config = transport_probe_config("acp-retry-interrupt", "retry backoff interrupt test");
    let driver = AcpBridgeDriver::with_transport(config, Arc::new(RetryableTransport));
    // Check #1 is the pre-attempt poll; check #2 is the poll taken inside the backoff wait.
    let host = MockHost {
        interrupt_after: Some(2),
        ..MockHost::new()
    };
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 3;
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::InterruptedBeforeAttempt = outcome else {
        panic!("expected an interrupt during backoff, got {outcome:?}");
    };
    assert_eq!(
        *host.interrupt_checks.lock().expect("interrupt checks"),
        2,
        "the backoff wait must poll interrupts, not sleep blindly"
    );
    assert_eq!(
        host.attempts.lock().expect("attempts").len(),
        1,
        "an interrupt during backoff starts no second attempt"
    );
    assert_eq!(
        host.retries.lock().expect("retries").len(),
        1,
        "the failed attempt is durably recorded before the backoff"
    );
}

#[tokio::test]
async fn lease_loss_during_retry_backoff_aborts_the_step() {
    let config = transport_probe_config("acp-retry-lease", "retry backoff lease test");
    let driver = AcpBridgeDriver::with_transport(config, Arc::new(RetryableTransport));
    let host = MockHost {
        renew_ok: false,
        lease_interval: Duration::from_millis(10),
        ..MockHost::new()
    };
    let mut input = step_input(vec![user_event()], STEP_TIMEOUT);
    input.max_attempts = 3;
    let error = driver
        .execute_step(&host, &input)
        .await
        .expect_err("lease loss during backoff must abort the step");
    let DriverError::LeaseLost { stage, .. } = error else {
        panic!("expected lease loss, got {error:?}");
    };
    assert!(
        stage.contains("retry"),
        "lease renewal must run inside the backoff wait, got stage {stage}"
    );
    assert_eq!(host.attempts.lock().expect("attempts").len(), 1);
    assert_eq!(
        host.retries.lock().expect("retries").len(),
        1,
        "the step reached the backoff stage before losing the lease"
    );
}
