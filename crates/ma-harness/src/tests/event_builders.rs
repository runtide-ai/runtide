// SPDX-License-Identifier: Apache-2.0

use crate::events;
use crate::model::{FinishDetails, FinishReason};
use serde_json::json;

#[test]
fn session_usage_and_refusal_stop_reason_match_wire_contract() {
    let ts = "2026-01-02T03:04:05.678Z";
    let usage = events::session_usage(&json!({"input_tokens": 10, "output_tokens": 5}), ts);
    assert_eq!(usage.event_type, "session.usage");
    assert_eq!(usage.payload["type"], "session.usage");
    assert_eq!(usage.payload["processed_at"], ts);
    assert_eq!(usage.payload["usage"]["input_tokens"], 10);

    assert_eq!(
        events::stop_reason_for_finish(&FinishDetails::new(FinishReason::ContentFilter)),
        json!({"type": "refusal"})
    );
    assert_eq!(
        events::stop_reason_for_finish(&FinishDetails::new(FinishReason::Other("refusal".into()))),
        json!({"type": "refusal"})
    );
    assert_eq!(
        events::stop_reason_for_finish(&FinishDetails::new(FinishReason::Other("Refusal".into()))),
        json!({"type": "refusal"})
    );
    assert_eq!(
        events::stop_reason_for_finish(&FinishDetails {
            reason: FinishReason::Stop,
            raw: Some("refusal".to_owned()),
        }),
        json!({"type": "refusal"})
    );
    assert_eq!(
        events::stop_reason_for_finish(&FinishDetails::new(FinishReason::Stop)),
        json!({"type": "end_turn"})
    );
}
