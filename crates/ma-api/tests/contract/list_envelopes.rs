// SPDX-License-Identifier: Apache-2.0

//! Cross-route consistency for the paginated list envelopes.
//!
//! Every collection endpoint answers with `data` plus an optional `next_page`
//! cursor. Which page-terminal encoding a route emits (`null` or an omitted
//! key) differs today; what must never differ is how a client reads them.

use ma_api::ListResponse;
use ma_api::pagination::PageLimit;
use ma_api::resources::{
    DreamListResponse, TunnelCertificateListResponse, TunnelListResponse, UserProfileListResponse,
};
use serde_json::{Value, json};

/// One collection route's page wire shape.
trait Page {
    /// Route the envelope is served by.
    const ROUTE: &'static str;

    /// Serializes an empty page with the given cursor.
    fn build(next_page: Option<String>) -> Value;

    /// Reads the cursor back out of a response body.
    fn cursor(body: &Value) -> Result<Option<String>, String>;
}

struct SharedPage;
struct DreamPage;
struct TunnelPage;
struct CertificatePage;
struct ProfilePage;

impl Page for SharedPage {
    const ROUTE: &'static str = "GET /agents";

    fn build(next_page: Option<String>) -> Value {
        serde_json::to_value(ListResponse::<String> {
            data: Vec::new(),
            next_page,
        })
        .expect("serialize shared page")
    }

    fn cursor(body: &Value) -> Result<Option<String>, String> {
        serde_json::from_value::<ListResponse<String>>(body.clone())
            .map(|page| page.next_page)
            .map_err(|error| error.to_string())
    }
}

impl Page for DreamPage {
    const ROUTE: &'static str = "GET /dreams";

    fn build(next_page: Option<String>) -> Value {
        serde_json::to_value(DreamListResponse {
            data: Vec::new(),
            next_page,
        })
        .expect("serialize dream page")
    }

    fn cursor(body: &Value) -> Result<Option<String>, String> {
        serde_json::from_value::<DreamListResponse>(body.clone())
            .map(|page| page.next_page)
            .map_err(|error| error.to_string())
    }
}

impl Page for TunnelPage {
    const ROUTE: &'static str = "GET /tunnels";

    fn build(next_page: Option<String>) -> Value {
        serde_json::to_value(TunnelListResponse {
            data: Vec::new(),
            next_page,
        })
        .expect("serialize tunnel page")
    }

    fn cursor(body: &Value) -> Result<Option<String>, String> {
        serde_json::from_value::<TunnelListResponse>(body.clone())
            .map(|page| page.next_page)
            .map_err(|error| error.to_string())
    }
}

impl Page for CertificatePage {
    const ROUTE: &'static str = "GET /tunnels/{id}/certificates";

    fn build(next_page: Option<String>) -> Value {
        serde_json::to_value(TunnelCertificateListResponse {
            data: Vec::new(),
            next_page,
        })
        .expect("serialize certificate page")
    }

    fn cursor(body: &Value) -> Result<Option<String>, String> {
        serde_json::from_value::<TunnelCertificateListResponse>(body.clone())
            .map(|page| page.next_page)
            .map_err(|error| error.to_string())
    }
}

impl Page for ProfilePage {
    const ROUTE: &'static str = "GET /user_profiles";

    fn build(next_page: Option<String>) -> Value {
        serde_json::to_value(UserProfileListResponse {
            data: Vec::new(),
            next_page,
        })
        .expect("serialize profile page")
    }

    fn cursor(body: &Value) -> Result<Option<String>, String> {
        serde_json::from_value::<UserProfileListResponse>(body.clone())
            .map(|page| page.next_page)
            .map_err(|error| error.to_string())
    }
}

#[test]
fn every_list_route_serializes_data_and_a_string_cursor() {
    fn check<P: Page>() {
        let empty = P::build(None);
        assert_eq!(
            empty.get("data"),
            Some(&json!([])),
            "{}: an empty page still answers with `data`",
            P::ROUTE,
        );
        let keyed = P::build(Some("cursor_2".to_owned()));
        assert_eq!(
            keyed["next_page"],
            json!("cursor_2"),
            "{}: a cursor is always a string",
            P::ROUTE,
        );
        assert_eq!(
            P::cursor(&keyed),
            Ok(Some("cursor_2".to_owned())),
            "{}: the cursor must round-trip through the same route",
            P::ROUTE,
        );
    }
    check::<SharedPage>();
    check::<DreamPage>();
    check::<TunnelPage>();
    check::<CertificatePage>();
    check::<ProfilePage>();
}

#[test]
fn both_terminal_cursor_encodings_end_the_collection_on_every_route() {
    // A client that stops on either `null` or a missing `next_page` must stop
    // on every route, including on the body that route emits itself.
    fn check<P: Page>() {
        for (label, body) in [
            ("its own last page", P::build(None)),
            ("a null cursor", json!({"data": [], "next_page": null})),
            ("an absent cursor", json!({"data": []})),
        ] {
            assert_eq!(
                P::cursor(&body),
                Ok(None),
                "{}: {label} must decode as the end of the collection",
                P::ROUTE,
            );
        }
    }
    check::<SharedPage>();
    check::<DreamPage>();
    check::<TunnelPage>();
    check::<CertificatePage>();
    check::<ProfilePage>();
}

#[test]
fn page_limit_bounds_are_preserved_per_endpoint() {
    // Standard collection/audit bounds: default 20, clamp to 1..=100.
    assert_eq!(PageLimit::STANDARD.clamp(None), 20);
    assert_eq!(PageLimit::STANDARD.clamp(Some(0)), 1);
    assert_eq!(PageLimit::STANDARD.clamp(Some(1)), 1);
    assert_eq!(PageLimit::STANDARD.clamp(Some(100)), 100);
    assert_eq!(PageLimit::STANDARD.clamp(Some(101)), 100);
    assert_eq!(PageLimit::STANDARD.clamp(Some(5000)), 100);
    assert_eq!(PageLimit::STANDARD.parse("42").expect("valid limit"), 42);
    assert_eq!(PageLimit::STANDARD.parse("5000").expect("clamped"), 100);
    for (raw, message) in [("0", "limit must be at least 1"), ("x", "invalid limit")] {
        let error = PageLimit::STANDARD
            .parse(raw)
            .expect_err("limit must be rejected");
        assert_eq!(error.message(), message, "{raw}");
        assert_eq!(error.status_code(), 400);
    }

    // Environment work-queue bounds: default 20, clamp to 1..=1000.
    assert_eq!(PageLimit::WORK.clamp(None), 20);
    assert_eq!(PageLimit::WORK.clamp(Some(0)), 1);
    assert_eq!(PageLimit::WORK.clamp(Some(1)), 1);
    assert_eq!(PageLimit::WORK.clamp(Some(1000)), 1000);
    assert_eq!(PageLimit::WORK.clamp(Some(1001)), 1000);
    assert_eq!(PageLimit::WORK.parse("41").expect("valid limit"), 41);
    assert_eq!(PageLimit::WORK.parse("5000").expect("clamped"), 1000);
    for (raw, message) in [("0", "limit must be at least 1"), ("x", "invalid limit")] {
        let error = PageLimit::WORK
            .parse(raw)
            .expect_err("limit must be rejected");
        assert_eq!(error.message(), message, "{raw}");
        assert_eq!(error.status_code(), 400);
    }
}

#[test]
fn malformed_pages_are_rejected_on_every_route() {
    fn check<P: Page>() {
        for body in [
            json!({"next_page": null}),
            json!({"data": {}, "next_page": null}),
            json!({"data": [], "next_page": 7}),
            json!({"data": "agent_1", "next_page": null}),
        ] {
            assert!(
                P::cursor(&body).is_err(),
                "{}: {body} must not decode as a page",
                P::ROUTE,
            );
        }
    }
    check::<SharedPage>();
    check::<DreamPage>();
    check::<TunnelPage>();
    check::<CertificatePage>();
    check::<ProfilePage>();
}
