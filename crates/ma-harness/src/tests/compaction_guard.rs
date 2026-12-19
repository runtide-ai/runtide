// SPDX-License-Identifier: Apache-2.0

//! Compaction safety guards: the single-compaction allowance per step, fail-closed behavior when
//! no transcript chunk fits the context window, and UTF-8-safe chunking of multibyte transcripts.
//! Reuses the route/host doubles from [`super::compaction_driver`].

use std::sync::Arc;

use super::compaction::{WINDOW, filler, text_of, turn_at, user_event};
use super::compaction_driver::{
    MockHost, Reply, ScriptedRoute, TIMEOUT, assert_request_fits, conversation_body, drive_step,
    failed, provider_failure,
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
    let route = ScriptedRoute::new(vec![
        Reply::Fail(provider_failure("summarizer unavailable", false)),
        Reply::overflow(),
    ]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    // The trigger fires while the uncompacted prompt still fits the window, so the step
    // reaches the provider and the provider answers with a context overflow.
    let mut events = turn_at(0, "a", &filler(11_000), "noted");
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
    let route = ScriptedRoute::new(Vec::new());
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
    let replies = summaries.iter().map(|text| Reply::summary(text)).collect();
    let route = ScriptedRoute::new(replies);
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
