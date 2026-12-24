// SPDX-License-Identifier: Apache-2.0

//! `InMemoryHost` lock-poison recovery across event, attempt, and usage paths.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;

use crate::driver::{AttemptStartOutcome, DriverAttemptRef, DriverAttemptStart, HarnessHost};
use crate::events;
use crate::local_runner::InMemoryHost;
use crate::model::{AssistantMessage, FinishDetails, FinishReason, ModelEventStream, ModelUsage};
use crate::provider::{ModelOutput, ModelProviderRoute, ModelRequest, ProviderFailure};

struct UnusedRoute;

#[async_trait]
impl ModelProviderRoute for UnusedRoute {
    fn provider_id(&self) -> &str {
        "test"
    }

    fn route(&self) -> &str {
        "test://local"
    }

    fn wire_model(&self) -> &str {
        "test-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        Err(ProviderFailure {
            message: "unused test route".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })
    }
}

fn sample_output() -> ModelOutput {
    ModelOutput {
        texts: Vec::new(),
        has_reasoning: false,
        tool_calls: Vec::new(),
        provider_message: AssistantMessage::default(),
        usage: Some(ModelUsage::default()),
        finish: FinishDetails::new(FinishReason::Stop),
    }
}

#[tokio::test]
async fn poisoned_locks_preserve_state_across_read_and_write_paths() {
    let host = InMemoryHost::new(Arc::new(UnusedRoute));
    let started = host
        .begin_attempt(DriverAttemptStart {
            provider_id: "test".to_owned(),
            wire_model: "test-model".to_owned(),
            system_prompt: String::new(),
            message_count: 1,
            tool_count: 0,
            tools_sha256: crate::manifest::tools_sha256(&[]),
        })
        .await
        .expect("begin attempt");
    assert!(matches!(started, AttemptStartOutcome::Started(_)));
    host.append_draft(events::agent_message(
        &["kept".to_owned()],
        "2026-01-01T00:00:00.000Z",
    ));

    let inner_poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = host.inner.lock().expect("inner lock");
        panic!("poison inner lock");
    }));
    assert!(inner_poisoned.is_err());
    assert!(host.inner.is_poisoned());

    assert_eq!(host.events().len(), 3, "read view keeps stored events");
    assert_eq!(host.attempts().len(), 1, "read view keeps attempts");
    let appended = host.append_draft(events::status_idle(
        events::stop_reason("end_turn"),
        "2026-01-01T00:00:01.000Z",
    ));
    assert_eq!(appended.seq, 4);
    let completed = DriverAttemptRef {
        start_id: "sevt_completed".to_owned(),
        attempt_id: "matt_completed".to_owned(),
        provider_id: "test".to_owned(),
        wire_model: "test-model".to_owned(),
        manifest: json!({}),
    };
    host.complete_attempt(&completed, &sample_output());
    assert!(host.attempts().contains_key("sevt_completed"));
    assert_eq!(host.usage_ledger().len(), 1);

    let usage_poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = host.usage_ledger.lock().expect("usage lock");
        panic!("poison usage lock");
    }));
    assert!(usage_poisoned.is_err());
    assert!(host.usage_ledger.is_poisoned());
    assert_eq!(
        host.usage_ledger().len(),
        1,
        "read view keeps usage entries"
    );
    host.complete_attempt(&completed, &sample_output());
    assert_eq!(host.usage_ledger().len(), 2);

    let restart = host
        .begin_attempt(DriverAttemptStart {
            provider_id: "test".to_owned(),
            wire_model: "test-model".to_owned(),
            system_prompt: String::new(),
            message_count: 1,
            tool_count: 0,
            tools_sha256: crate::manifest::tools_sha256(&[]),
        })
        .await
        .expect("begin attempt after poison");
    assert!(matches!(restart, AttemptStartOutcome::Started(_)));
    let events = host.events();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "session.status_running")
            .count(),
        2,
        "idle transition reopens the session before the next attempt"
    );
}
