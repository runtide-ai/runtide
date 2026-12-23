// SPDX-License-Identifier: Apache-2.0

//! Redacted upstream Anthropic Messages fixtures replayed through the provider
//! adapter: normal results, optional/unknown fields, upstream error frames, and
//! malformed frames. Fixtures live in `tests/fixtures/`.

use ma_harness::model::{AssistantContentPart, FinishReason, ModelStreamEvent};

use super::support::*;

#[tokio::test]
async fn decodes_recorded_normal_stream() {
    let mock = MockProvider::start(vec![MockResponse::sse(basic_stream())]).await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let response = stream_response(&route, plain_request())
        .await
        .expect("recorded normal stream");
    assert_eq!(response.message.text(), "Mocked response");
    assert_eq!(response.finish.reason, FinishReason::Stop);
    let usage = response.usage.expect("usage");
    assert_eq!(usage.input_tokens, Some(10));
    assert_eq!(usage.output_tokens, Some(3));
    assert_eq!(
        mock.requests()[0].body["stream"],
        serde_json::Value::Bool(true),
        "the adapter always requests a streamed response"
    );
}

#[tokio::test]
async fn decodes_optional_fields_and_unknown_extensions() {
    let mock = MockProvider::start(vec![MockResponse::sse(extended_stream())]).await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let response = stream_response(&route, plain_request())
        .await
        .expect("optional thinking blocks and unknown delta fields must not break decoding");
    assert_eq!(response.message.text(), "Extended response");
    assert!(
        response.message.content.iter().any(|part| matches!(
            part,
            AssistantContentPart::Reasoning(reasoning)
                if reasoning.text == "checking the request"
        )),
        "recorded thinking block is preserved: {:?}",
        response.message.content
    );
    let usage = response.usage.expect("usage");
    // Anthropic reports non-cached input tokens plus cache counts separately;
    // the adapter keeps that non-cached count in ModelUsage.input_tokens.
    assert_eq!(usage.input_tokens, Some(4));
    assert_eq!(usage.cache_read_input_tokens, Some(5));
    assert_eq!(usage.cache_write_input_tokens, Some(7));
    assert_eq!(usage.output_tokens, Some(6));
}

#[tokio::test]
async fn surfaces_upstream_error_frames_as_classified_failures() {
    let mock = MockProvider::start(vec![MockResponse::sse(upstream_error_stream())]).await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let stream = route.stream(std::sync::Arc::new(plain_request())).await;
    let mut stream = match stream {
        Ok(stream) => stream,
        Err(error) => panic!("the error frame arrives mid-stream, not at open: {error:?}"),
    };
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event);
    }
    let text: String = events
        .iter()
        .filter_map(|event| match event {
            Ok(ModelStreamEvent::TextDelta(delta)) => Some(delta.text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Partial", "events before the error still decode");
    assert!(
        !events.iter().any(|event| matches!(
            event,
            Ok(ModelStreamEvent::Finish(_)) | Ok(ModelStreamEvent::StepFinish(_))
        )),
        "an errored stream must not report a terminal finish: {events:?}"
    );
    let error = events
        .iter()
        .find_map(|event| match event {
            Err(error) => Some(error.clone()),
            Ok(_) => None,
        })
        .expect("upstream error frame is classified");
    assert_eq!(error.error_type, "model_request_failed_error");
    assert_no_leaks(&error.message, &mock);
}

#[tokio::test]
async fn malformed_frames_fail_the_stream_instead_of_truncating_it() {
    let mock = MockProvider::start(vec![MockResponse::sse(malformed_stream())]).await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let error = stream_response(&route, plain_request())
        .await
        .expect_err("a truncated data frame must not look like a complete response");
    assert_eq!(error.error_type, "model_request_failed_error");
    assert_no_leaks(&error.message, &mock);
}
