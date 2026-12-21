// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use ma_harness::model::Message;
use ma_harness::provider::{CacheBreakpoints, ModelRequest};
use serde_json::{Value, json};

use super::{CapturedRequest, capture_sse, mock_messages_endpoint};

const BASELINE_BETA: &str = "interleaved-thinking-2025-05-14";
const FAST_MODE_BETA: &str = "fast-mode-2026-02-01";

fn plain_request() -> ModelRequest {
    ModelRequest {
        system: "sys".to_owned(),
        messages: vec![Message::user("hi")],
        tools: Vec::new(),
        max_tokens: Some(32),
        session_id: None,
        cache: CacheBreakpoints::default(),
    }
}

async fn capture(model: &Value) -> CapturedRequest {
    let (base_url, captured) =
        mock_messages_endpoint(capture_sse("{\"input_tokens\":10,\"output_tokens\":0}")).await;
    let router = crate::ProviderRouter::new(crate::ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some(base_url),
    ));
    let route = router.resolve(model).expect("route");
    let stream = route
        .stream(Arc::new(plain_request()))
        .await
        .expect("stream");
    stream.collect_response().await.expect("response");
    let captured = captured.lock().expect("capture");
    captured.first().expect("captured request").clone()
}

fn beta_header(captured: &CapturedRequest) -> String {
    captured
        .headers
        .get("anthropic-beta")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn effort_levels_and_object_form_forward_to_output_config() {
    for level in ["low", "medium", "high", "xhigh", "max"] {
        for effort in [json!(level), json!({"type": level})] {
            let captured = capture(&json!({
                "id": "claude-sonnet-4-6",
                "effort": effort,
            }))
            .await;
            assert_eq!(
                captured.body["output_config"],
                json!({"effort": level}),
                "level={level} effort={effort}: {}",
                captured.body
            );
            assert!(
                captured.body.get("speed").is_none(),
                "effort alone must not add speed: {}",
                captured.body
            );
            let beta = beta_header(&captured);
            assert!(!beta.contains(FAST_MODE_BETA), "{beta}");
            assert!(beta.split(',').any(|part| part == BASELINE_BETA), "{beta}");
        }
    }
}

#[tokio::test]
async fn speed_standard_and_fast_forward_with_fast_mode_beta_header() {
    for speed in ["standard", "fast"] {
        let captured = capture(&json!({
            "id": "claude-sonnet-4-6",
            "speed": speed,
        }))
        .await;
        assert_eq!(
            captured.body["speed"],
            json!(speed),
            "speed={speed}: {}",
            captured.body
        );
        assert!(
            captured.body.get("output_config").is_none(),
            "speed alone must not add output_config: {}",
            captured.body
        );
        let beta = beta_header(&captured);
        assert!(
            beta.split(',').any(|part| part == FAST_MODE_BETA),
            "speed={speed} beta={beta}"
        );
        assert!(beta.split(',').any(|part| part == BASELINE_BETA), "{beta}");
    }
}

#[tokio::test]
async fn effort_and_speed_combine_on_one_provider_request() {
    let captured = capture(&json!({
        "id": "claude-sonnet-4-6",
        "effort": {"type": "xhigh"},
        "speed": "fast",
    }))
    .await;
    assert_eq!(
        captured.body["output_config"],
        json!({"effort": "xhigh"}),
        "{}",
        captured.body
    );
    assert_eq!(captured.body["speed"], "fast", "{}", captured.body);
    let beta = beta_header(&captured);
    assert!(beta.split(',').any(|part| part == FAST_MODE_BETA), "{beta}");
}

#[tokio::test]
async fn absent_or_null_options_preserve_baseline_request_shape() {
    let bare = capture(&json!("claude-sonnet-4-6")).await;
    let absent = capture(&json!({"id": "claude-sonnet-4-6"})).await;
    let nulls = capture(&json!({
        "id": "claude-sonnet-4-6",
        "effort": null,
        "speed": null,
    }))
    .await;

    for captured in [&bare, &absent, &nulls] {
        assert!(
            captured.body.get("output_config").is_none(),
            "absent/default request must not add output_config: {}",
            captured.body
        );
        assert!(
            captured.body.get("speed").is_none(),
            "absent/default request must not add speed: {}",
            captured.body
        );
        assert_eq!(
            beta_header(captured),
            BASELINE_BETA,
            "absent/default request must not add fast-mode beta"
        );
    }
    assert_eq!(absent.body, bare.body);
    assert_eq!(nulls.body, bare.body);
}

#[test]
fn absent_options_leave_provider_options_unset() {
    let model = super::test_model();
    let request = plain_request();
    let options = crate::request::parse_model_options(&json!({
        "id": "claude-sonnet-4-6",
        "effort": null,
        "speed": null,
    }))
    .expect("options");
    let built = crate::request::build_provider_request(&model, &request, true, &options);
    assert!(built.provider_options.is_none());
    assert!(built.reasoning_effort.is_none());
}

#[test]
fn invalid_model_options_fail_resolution_explicitly() {
    let router = crate::ProviderRouter::new(crate::ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some("https://api.anthropic.com".to_owned()),
    ));
    let cases = [
        (
            json!({"id": "claude-sonnet-4-6", "effort": "none"}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": "minimal"}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": "HIGH"}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": 7}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": {}}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": {"type": "ultra"}}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": {"type": "high", "extra": true}}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "effort": {"type": 5}}),
            "model.effort",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "speed": "turbo"}),
            "model.speed",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "speed": true}),
            "model.speed",
        ),
        (
            json!({"id": "claude-sonnet-4-6", "speed": {"value": "fast"}}),
            "model.speed",
        ),
    ];
    for (model, needle) in cases {
        let error = router
            .resolve(&model)
            .err()
            .unwrap_or_else(|| panic!("expected failure for {model}"));
        assert!(!error.retryable, "{model}: {error:?}");
        assert_eq!(error.error_type, "model_request_failed_error", "{model}");
        assert!(error.message.contains(needle), "{model}: {}", error.message);
    }
}
