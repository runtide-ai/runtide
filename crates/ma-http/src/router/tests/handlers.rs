// SPDX-License-Identifier: Apache-2.0

use axum::http::HeaderMap;
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE};

use crate::handlers::files::apply_content_headers;
use crate::handlers::memory::params::{
    MemoryView, memory_list_limit, parse_memory_list_view, parse_memory_view,
};

fn content_headers(mime_type: &str, filename: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    apply_content_headers(&mut headers, mime_type, filename);
    headers
}

#[test]
fn file_content_type_only_allows_safe_inline_media_types() {
    for (mime_type, expected) in [
        ("text/plain", "text/plain"),
        ("text/plain; charset=utf-8", "text/plain"),
        ("IMAGE/PNG", "image/png"),
        ("application/pdf", "application/pdf"),
        ("text/html", "application/octet-stream"),
        ("image/svg+xml", "application/octet-stream"),
        ("text/html\r\nx-injected: 1", "application/octet-stream"),
        ("not-a-media-type", "application/octet-stream"),
    ] {
        let headers = content_headers(mime_type, "file.txt");
        assert_eq!(headers[CONTENT_TYPE], expected, "{mime_type}");
    }
}

#[test]
fn file_content_headers_force_attachment_and_nosniff() {
    let headers = content_headers("text/html", "..\\report\"\r\n<script>.txt");
    assert_eq!(headers[CONTENT_TYPE], "application/octet-stream");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    let disposition = headers[CONTENT_DISPOSITION].to_str().expect("header value");
    assert_eq!(
        disposition,
        "attachment; filename=\"report____script_.txt\""
    );
    assert!(!disposition.contains('\r'));
    assert!(!disposition.contains('\n'));
    assert_eq!(disposition.matches('"').count(), 2);
}

#[test]
fn file_content_disposition_falls_back_for_empty_or_non_ascii_filenames() {
    let empty = content_headers("text/plain", " . ");
    assert_eq!(
        empty[CONTENT_DISPOSITION],
        "attachment; filename=\"download\""
    );
    let non_ascii = content_headers("text/plain", "caf\u{e9}.txt");
    assert_eq!(
        non_ascii[CONTENT_DISPOSITION],
        "attachment; filename=\"caf_.txt\""
    );
}

#[test]
fn memory_list_view_defaults_to_basic_while_single_resource_defaults_to_full() {
    assert_eq!(parse_memory_view(None).expect("view"), MemoryView::Full);
    assert_eq!(
        parse_memory_list_view(None).expect("view"),
        MemoryView::Basic
    );
    assert_eq!(
        parse_memory_list_view(Some("basic")).expect("view"),
        MemoryView::Basic
    );
    assert_eq!(
        parse_memory_list_view(Some("full")).expect("view"),
        MemoryView::Full
    );
    assert!(parse_memory_list_view(Some("terse")).is_err());
}

#[test]
fn bounded_page_limit_rejects_values_above_the_declared_maximum() {
    use crate::handlers::bounded_page_limit;
    use ma_api::ApiError;

    assert_eq!(bounded_page_limit(None, 20, 1000).expect("default"), 20);
    assert_eq!(
        bounded_page_limit(Some(1000), 20, 1000).expect("maximum"),
        1000
    );
    let zero = bounded_page_limit(Some(0), 20, 1000).expect_err("zero");
    assert!(
        matches!(zero, crate::error::ApiFailure(ApiError::InvalidRequest(message)) if message == "limit must be at least 1")
    );
    let oversized = bounded_page_limit(Some(1001), 20, 1000).expect_err("oversized");
    assert!(
        matches!(oversized, crate::error::ApiFailure(ApiError::InvalidRequest(message)) if message == "limit must be at most 1000")
    );
}

#[test]
fn sessions_list_envelope_emits_pinned_prev_page_field() {
    let body = crate::handlers::list_body_nullable_next_with_prev(
        vec![serde_json::json!({"id": "ses_1"})],
        Some("next-cursor".to_owned()),
    );
    assert_eq!(body["data"][0]["id"], "ses_1");
    assert_eq!(body["next_page"], "next-cursor");
    assert_eq!(body.get("prev_page"), Some(&serde_json::Value::Null));
}

#[test]
fn memory_full_list_view_caps_limit_at_twenty() {
    assert_eq!(memory_list_limit(None, MemoryView::Full), 20);
    assert_eq!(memory_list_limit(Some(100), MemoryView::Full), 20);
    assert_eq!(memory_list_limit(Some(5), MemoryView::Full), 5);
    assert_eq!(memory_list_limit(None, MemoryView::Basic), 20);
    assert_eq!(memory_list_limit(Some(100), MemoryView::Basic), 100);
}
