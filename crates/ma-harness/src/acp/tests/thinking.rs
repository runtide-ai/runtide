// SPDX-License-Identifier: Apache-2.0

//! ACP driver wiring for the optional `runtide.thinking` policy snapshot.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};

use super::{MockHost, stdio_config, step_input, user_event};
use crate::acp::{AcpBridgeDriver, AcpPermissionMode};
use crate::driver::{
    AttemptStartOutcome, DriverAttemptRetry, DriverAttemptStart, DriverError, DriverStepOutcome,
    HarnessDriver, HarnessHost,
};
use crate::events::RUNTIDE_THINKING_EVENT_TYPE;
use crate::provider::{ModelProviderRoute, ProviderFailure};
use crate::thinking::ThinkingContentPolicy;

struct PolicyHost {
    inner: MockHost,
    policy: ThinkingContentPolicy,
}

#[async_trait]
impl HarnessHost for PolicyHost {
    fn resolve_model(&self, model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        self.inner.resolve_model(model)
    }

    async fn check_interrupt(&self) -> Result<bool, DriverError> {
        self.inner.check_interrupt().await
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        self.inner.renew_lease().await
    }

    fn lease_renew_interval(&self) -> Duration {
        self.inner.lease_renew_interval()
    }

    fn thinking_content_policy(&self) -> ThinkingContentPolicy {
        self.policy
    }

    async fn emit_preview(&self, event: &str, data: Value) {
        self.inner.emit_preview(event, data).await;
    }

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        self.inner.begin_attempt(start).await
    }

    async fn record_attempt_retry(&self, retry: DriverAttemptRetry) -> Result<(), DriverError> {
        self.inner.record_attempt_retry(retry).await
    }
}

#[tokio::test]
async fn stdio_thought_extension_follows_attempt_policy() {
    let driver =
        AcpBridgeDriver::new(stdio_config("standard", AcpPermissionMode::Deny)).expect("driver");
    let host = PolicyHost {
        inner: MockHost::new(),
        policy: ThinkingContentPolicy {
            enabled: true,
            max_bytes: 1024,
        },
    };
    let input = step_input(vec![user_event()], Duration::from_secs(5));
    let outcome = driver.execute_step(&host, &input).await.expect("step");
    let DriverStepOutcome::Completed(completed) = outcome else {
        panic!("expected completed outcome");
    };
    assert!(completed.output.has_reasoning);
    assert_eq!(completed.thinking_blocks.len(), 1);
    assert_eq!(completed.thinking_blocks[0].text, "thinking");
    assert!(!completed.thinking_blocks[0].truncated);

    let previews = host.inner.previews.lock().expect("previews");
    let official_id = previews
        .iter()
        .find(|(_, data)| data["event"]["type"] == "agent.thinking")
        .and_then(|(_, data)| data["event"]["id"].as_str())
        .expect("official start")
        .to_owned();
    let extension_id = previews
        .iter()
        .find(|(_, data)| data["event"]["type"] == RUNTIDE_THINKING_EVENT_TYPE)
        .and_then(|(_, data)| data["event"]["id"].as_str())
        .expect("extension start")
        .to_owned();
    assert_eq!(completed.thinking_blocks[0].event_id, extension_id);
    assert!(
        previews
            .iter()
            .all(|(event, data)| !(event == "event_delta"
                && data["event_id"] == official_id.as_str())),
        "official agent.thinking stays start-only: {previews:?}"
    );
    assert!(previews.iter().any(|(event, data)| event == "event_delta"
        && data["event_id"] == extension_id.as_str()
        && data["delta"]["content"] == json!({"type": "thinking", "text": "thinking"})));
}
