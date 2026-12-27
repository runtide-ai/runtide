// SPDX-License-Identifier: Apache-2.0

//! Compaction safety guards: the single-compaction allowance per step, fail-closed behavior when
//! no transcript chunk fits the context window, and UTF-8-safe chunking of multibyte transcripts.
//! Reuses the route/host doubles from [`super::compaction_driver`].

use std::sync::Arc;

use super::compaction::{WINDOW, filler, text_of, turn_at, user_event};
use super::compaction_driver::{
    MockHost, ScriptedReply, ScriptedRoute, TIMEOUT, assert_request_fits, conversation_body,
    drive_step, failed, overflow_reply, provider_failure, scripted_route, summary_reply,
};
use crate::StoredEvent;
use crate::compaction::{COMPACTION_SYSTEM_PROMPT, CompactionRun, run_compaction};
use crate::driver::CompactionTrigger;

/// Four-byte multibyte sequence used to prove chunk cuts stay on character boundaries.
const GLYPH: &str = "😀";

fn glyph_text(count: usize) -> String {
    GLYPH.repeat(count)
}

/// Runs `run_compaction` over `events` with the threshold trigger.
async fn compact(host: &MockHost, route: &ScriptedRoute, events: &[StoredEvent]) -> CompactionRun {
    run_compaction(
        host,
        route,
        events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        6_700,
        TIMEOUT,
    )
    .await
    .expect("compaction")
}

#[tokio::test]
async fn driver_fails_closed_when_overflow_follows_failed_threshold_compaction() {
    let route = scripted_route(vec![
        ScriptedReply::Fail(provider_failure("summarizer unavailable", false)),
        overflow_reply(),
    ]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    // The trigger fires while the uncompacted prompt still fits the window, so the step
    // reaches the provider and the provider answers with a context overflow.
    let mut events = turn_at(0, "a", &filler(10_000), "noted");
    events.push(user_event(5, "u2", "what changed?"));

    let failure = failed(drive_step(&host, events).await);
    assert!(failure.failure.context_overflow, "{:?}", failure.failure);
    assert_eq!(failure.failure.message, "prompt is too long");
    assert!(!failure.failure.retryable);
    assert!(
        failure.attempt.is_some(),
        "the provider rejection arrives on an open attempt"
    );

    assert_eq!(
        route.calls(),
        2,
        "one failed summarizer call plus the overflowing main request"
    );
    assert!(
        host.commits().is_empty(),
        "a failed compaction commits nothing"
    );
    assert_eq!(host.attempts(), 1);
    assert_eq!(
        host.retries(),
        0,
        "the overflow is terminal because the compaction allowance is spent"
    );

    let captured = route.requests();
    assert_eq!(captured.len(), 2);
    assert_eq!(
        captured[0].system, COMPACTION_SYSTEM_PROMPT,
        "the first request is the threshold summarizer call"
    );
    assert_eq!(
        captured[1].system, "be helpful",
        "a second compaction must not run in the same step"
    );
}

#[tokio::test]
async fn run_compaction_fails_closed_when_no_chunk_fits_the_window() {
    let route = scripted_route(Vec::new());
    // The summarization output floor (256) plus the compaction system prompt already exceeds a
    // 64 token window, so no transcript prefix, not even a single character, is summarizable.
    let host = MockHost::new(Arc::clone(&route), Some(64));
    let mut events = turn_at(0, "a", "first question", "noted");
    events.push(user_event(5, "u2", "second question"));

    let run = compact(&host, &route, &events).await;
    match run {
        CompactionRun::Failed(failure) => {
            assert!(failure.context_overflow, "{failure:?}");
            assert!(!failure.retryable);
            assert!(failure.message.contains("too small"), "{}", failure.message);
        }
        other => panic!("expected a fail-closed run, got {other:?}"),
    }
    assert_eq!(route.calls(), 0, "an over-window chunk is never sent");
    assert!(host.commits().is_empty());
}

#[tokio::test]
async fn run_compaction_splits_multibyte_transcript_on_char_boundaries() {
    let summaries: Vec<String> = (1..=4)
        .map(|index| format!("## Goal\nhandoff {index}"))
        .collect();
    let replies = summaries.iter().map(|text| summary_reply(text)).collect();
    let route = scripted_route(replies);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    // 9 000 four-byte characters: the estimated transcript alone is larger than the input
    // room left inside an 8k summarization window, so the prefix must be split.
    let mut events = turn_at(0, "a", &glyph_text(6_000), &glyph_text(3_000));
    events.push(user_event(5, "u2", "next question"));

    let run = compact(&host, &route, &events).await;
    let captured = route.requests();
    let calls = captured.len();
    assert!(
        calls > 1,
        "the multibyte transcript must span several summarizer calls, got {calls}"
    );
    assert!(
        calls <= summaries.len(),
        "the transcript needs {calls} chunks, queue more summaries"
    );

    let plan = match run {
        CompactionRun::Summarized {
            summary,
            usage,
            plan,
        } => {
            assert_eq!(
                summary,
                summaries[calls - 1],
                "the newest chunk summary is the final summary"
            );
            assert_eq!(
                usage.input_tokens,
                Some(900 * calls as u64),
                "input usage aggregates every summarizer call"
            );
            assert_eq!(
                usage.output_tokens,
                Some(32 * calls as u64),
                "output usage aggregates every summarizer call"
            );
            assert_eq!(plan.boundary_seq, 4);
            assert!(plan.transcript.contains(&glyph_text(64)));
            plan
        }
        other => panic!("expected summarized run, got {other:?}"),
    };

    // Every chunk is a character-boundary slice and the chunks cover the transcript whole.
    let chunks: Vec<String> = captured
        .iter()
        .map(|request| conversation_body(&text_of(&request.messages[0])).to_owned())
        .collect();
    let mut covered = 0_usize;
    for chunk in &chunks {
        assert!(!chunk.is_empty());
        assert!(
            plan.transcript[covered..].starts_with(chunk.as_str()),
            "chunk {:?} is not the next transcript slice",
            chunk.chars().take(12).collect::<String>()
        );
        covered += chunk.len();
        while plan.transcript[covered..].starts_with('\n') {
            covered += 1;
        }
    }
    assert_eq!(covered, plan.transcript.len(), "chunks lost transcript");
    assert!(
        chunks[0].ends_with(GLYPH),
        "the first chunk cut lands inside the multibyte run"
    );
    assert!(
        chunks[1].starts_with(GLYPH),
        "the next chunk resumes the multibyte run whole"
    );
    let chunked_glyphs = chunks
        .iter()
        .map(|chunk| chunk.matches(GLYPH).count())
        .sum::<usize>();
    let planned_glyphs = plan.transcript.matches(GLYPH).count();
    assert_eq!(
        chunked_glyphs, planned_glyphs,
        "a multibyte character was split, dropped, or duplicated"
    );

    for (index, request) in captured.iter().enumerate() {
        assert_eq!(request.system, COMPACTION_SYSTEM_PROMPT);
        assert!(request.tools.is_empty());
        assert_request_fits(request, WINDOW);
        let prompt = text_of(&request.messages[0]);
        if index == 0 {
            assert!(!prompt.contains("<previous-summary>"));
        } else {
            assert!(
                prompt.starts_with(&format!(
                    "<previous-summary>\n{}\n</previous-summary>\n\n",
                    summaries[index - 1]
                )),
                "chunk {index} must build on the previous chunk's summary"
            );
        }
    }
}

struct RawStreamRoute {
    events: std::sync::Mutex<
        Vec<Result<crate::model::ModelStreamEvent, crate::provider::ProviderFailure>>,
    >,
}

impl RawStreamRoute {
    fn new(
        events: Vec<Result<crate::model::ModelStreamEvent, crate::provider::ProviderFailure>>,
    ) -> Self {
        Self {
            events: std::sync::Mutex::new(events),
        }
    }
}

#[async_trait::async_trait]
impl crate::provider::ModelProviderRoute for RawStreamRoute {
    fn provider_id(&self) -> &str {
        "anthropic"
    }

    fn route(&self) -> &str {
        "mock://raw-compaction"
    }

    fn wire_model(&self) -> &str {
        "claude-sonnet-4-6"
    }

    async fn stream(
        &self,
        _request: Arc<crate::provider::ModelRequest>,
    ) -> Result<crate::model::ModelEventStream, crate::provider::ProviderFailure> {
        let items = std::mem::take(&mut *self.events.lock().expect("raw stream lock"));
        Ok(crate::model::ModelEventStream::new(
            futures_util::stream::iter(items),
        ))
    }
}

#[tokio::test]
async fn run_compaction_handles_stream_accumulator_edge_cases() {
    use crate::model::{
        AssistantContentPart, AssistantMessage, FinishDetails, FinishEvent, FinishReason,
        ModelStreamEvent, ModelUsage, StepFinishEvent, TextDeltaEvent, TextEndEvent, TextPart,
        TextStartEvent,
    };

    let dummy_route = scripted_route(vec![]);
    let host = MockHost::new(dummy_route, Some(WINDOW));
    let mut events = turn_at(0, "t", "hello", "world");
    events.push(user_event(5, "u2", "follow up"));

    // 1. Stream ends without Finish event.
    let no_finish = RawStreamRoute::new(vec![
        Ok(ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        })),
        Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: "partial".to_owned(),
            native: None,
        })),
    ]);
    let run = run_compaction(
        &host,
        &no_finish,
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        1_000,
        TIMEOUT,
    )
    .await
    .expect("no-finish");
    assert!(
        matches!(run, CompactionRun::Failed(ref failure) if failure.message.contains("without terminal finish")),
        "got {run:?}"
    );

    // 2. Stream ends with FinishReason::Length (incomplete summary).
    let truncated = RawStreamRoute::new(vec![
        Ok(ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t1".to_owned(),
            text: Some("cut off".to_owned()),
            native: None,
        })),
        Ok(ModelStreamEvent::StepFinish(StepFinishEvent {
            usage: Some(ModelUsage {
                input_tokens: Some(10),
                output_tokens: Some(5),
                ..ModelUsage::default()
            }),
        })),
        Ok(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(FinishReason::Length),
            usage: None,
            message: None,
            native: None,
        })),
    ]);
    let run = run_compaction(
        &host,
        &truncated,
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        1_000,
        TIMEOUT,
    )
    .await
    .expect("length-limit");
    assert!(
        matches!(run, CompactionRun::Failed(ref failure) if failure.message.contains("incomplete")),
        "got {run:?}"
    );

    // 3. Empty summary returns failure; message fallback succeeds when blocks are empty.
    let empty_summary = RawStreamRoute::new(vec![Ok(ModelStreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(FinishReason::Stop),
        usage: None,
        message: None,
        native: None,
    }))]);
    let run = run_compaction(
        &host,
        &empty_summary,
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        1_000,
        TIMEOUT,
    )
    .await
    .expect("empty-summary");
    assert!(
        matches!(run, CompactionRun::Failed(ref failure) if failure.message.contains("empty summary")),
        "got {run:?}"
    );

    let fallback_msg = RawStreamRoute::new(vec![
        Ok(ModelStreamEvent::StepFinish(StepFinishEvent {
            usage: Some(ModelUsage {
                input_tokens: Some(42),
                output_tokens: Some(12),
                ..ModelUsage::default()
            }),
        })),
        Ok(ModelStreamEvent::Finish(FinishEvent {
            finish: FinishDetails::new(FinishReason::Stop),
            usage: None,
            message: Some(AssistantMessage::new(vec![AssistantContentPart::Text(
                TextPart::new("summary from finish message"),
            )])),
            native: None,
        })),
    ]);
    let run = run_compaction(
        &host,
        &fallback_msg,
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        1_000,
        TIMEOUT,
    )
    .await
    .expect("fallback-msg");
    assert!(
        matches!(run, CompactionRun::Summarized { ref summary, .. } if summary == "summary from finish message"),
        "got {run:?}"
    );

    // 4. Mid-stream provider error propagates as Failed.
    let stream_err = RawStreamRoute::new(vec![Err(provider_failure("stream reset", true))]);
    let run = run_compaction(
        &host,
        &stream_err,
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        1_000,
        TIMEOUT,
    )
    .await
    .expect("stream-err");
    assert!(
        matches!(run, CompactionRun::Failed(ref failure) if failure.message == "stream reset"),
        "got {run:?}"
    );
}

#[test]
fn transcript_serialization_and_boundary_handle_mcp_system_and_unmatched_spans() {
    use crate::compaction::{is_complete_turn_boundary, serialize_transcript};
    use serde_json::json;

    let make = |seq: i64, id: &str, event_type: &str, data: serde_json::Value| StoredEvent {
        seq,
        id: id.to_owned(),
        event_type: event_type.to_owned(),
        thread_id: Some("thread_1".to_owned()),
        data,
    };

    let sys = make(
        1,
        "ev_1",
        "system.message",
        json!({ "content": [{ "type": "text", "text": "system note" }] }),
    );
    let empty_user = make(2, "ev_2", "user.message", json!({ "content": [] }));
    let mcp_use = make(
        3,
        "ev_3",
        "agent.mcp_tool_use",
        json!({ "name": "search", "mcp_server_name": "docs", "input": { "q": "rust" } }),
    );
    let mcp_res = make(
        4,
        "ev_4",
        "agent.mcp_tool_result",
        json!({
            "mcp_tool_use_id": "ev_3",
            "is_error": true,
            "content": [{ "type": "text", "text": "timeout" }]
        }),
    );
    let user_res = make(
        5,
        "ev_5",
        "user.tool_result",
        json!({ "tool_use_id": "tu_1", "content": [{ "type": "text", "text": "ok" }] }),
    );
    let custom_res = make(
        6,
        "ev_6",
        "user.custom_tool_result",
        json!({ "custom_tool_use_id": "ct_1", "content": [{ "type": "text", "text": "done" }] }),
    );

    let refs = [
        &sys,
        &empty_user,
        &mcp_use,
        &mcp_res,
        &user_res,
        &custom_res,
    ];
    let rendered = serialize_transcript(&refs);
    assert!(rendered.contains("[System]: system note"));
    assert!(rendered.contains("[Tool Call]: docs_search("));
    assert!(rendered.contains("[Tool Result]: error: timeout"));
    assert!(rendered.contains("[Tool Result]: ok"));
    assert!(rendered.contains("[Tool Result]: done"));
    assert!(is_complete_turn_boundary(&refs));

    // Orphan span_end without model_request_start_id or mismatched start id is rejected.
    let bad_end_missing = make(7, "ev_7", "span.model_request_end", json!({}));
    assert!(!is_complete_turn_boundary(&[&bad_end_missing]));
    let bad_end_mismatch = make(
        8,
        "ev_8",
        "span.model_request_end",
        json!({ "model_request_start_id": "unknown_start" }),
    );
    assert!(!is_complete_turn_boundary(&[&bad_end_mismatch]));
}
