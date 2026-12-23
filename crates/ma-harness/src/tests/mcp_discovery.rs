// SPDX-License-Identifier: Apache-2.0

//! Bounded MCP discovery tests (ADR 0053 Phase 1).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::mcp::{self, McpDiscoveryLimits};

#[derive(Debug, Clone)]
struct PageSpec {
    tools: Vec<Value>,
    next_cursor: Option<String>,
}

impl PageSpec {
    fn new(tools: Vec<Value>, next_cursor: Option<String>) -> Self {
        Self { tools, next_cursor }
    }
}

#[derive(Debug)]
struct MockDiscoveryState {
    pages: Vec<PageSpec>,
    hold_list: bool,
    release: watch::Sender<bool>,
    list_calls: AtomicUsize,
    received_cursors: Mutex<Vec<Option<String>>>,
}

struct MockDiscovery {
    url: String,
    state: Arc<MockDiscoveryState>,
    task: tokio::task::JoinHandle<()>,
}

impl MockDiscovery {
    async fn start(pages: Vec<PageSpec>) -> Self {
        Self::start_inner(pages, false).await
    }

    async fn start_holding(pages: Vec<PageSpec>) -> Self {
        Self::start_inner(pages, true).await
    }

    async fn start_inner(pages: Vec<PageSpec>, hold_list: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (release, _) = watch::channel(false);
        let state = Arc::new(MockDiscoveryState {
            pages,
            hold_list,
            release,
            list_calls: AtomicUsize::new(0),
            received_cursors: Mutex::new(Vec::new()),
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&accept_state);
                tokio::spawn(async move { handle_connection(stream, state).await });
            }
        });
        Self {
            url: format!("http://{addr}/mcp"),
            state,
            task,
        }
    }

    fn list_calls(&self) -> usize {
        self.state.list_calls.load(Ordering::SeqCst)
    }

    fn received_cursors(&self) -> Vec<Option<String>> {
        self.state.received_cursors.lock().expect("cursors").clone()
    }
}

impl Drop for MockDiscovery {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn tool(name: &str, description: &str, schema: Value) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": schema
    })
}

fn simple_tool(name: &str) -> Value {
    tool(name, "description", json!({"type": "object"}))
}

fn page_index(pages: &[PageSpec], cursor: &Option<String>) -> usize {
    let Some(cursor) = cursor else {
        return 0;
    };
    pages
        .iter()
        .position(|page| page.next_cursor.as_deref() == Some(cursor.as_str()))
        .map(|index| index + 1)
        .unwrap_or(pages.len())
}

fn tools_list_result(page: &PageSpec) -> Value {
    let mut result = Map::new();
    result.insert("tools".to_owned(), Value::Array(page.tools.clone()));
    if let Some(cursor) = &page.next_cursor {
        result.insert("nextCursor".to_owned(), Value::String(cursor.clone()));
    }
    Value::Object(result)
}

async fn handle_connection(mut stream: tokio::net::TcpStream, state: Arc<MockDiscoveryState>) {
    let mut buffer = Vec::new();
    let mut header_end = None;
    let mut chunk = [0u8; 4096];
    while header_end.is_none() {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
    }
    let Some(header_end) = header_end else {
        return;
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let content_length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = &buffer[body_start..(body_start + content_length).min(buffer.len())];
    let request: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let response_body = if head.starts_with("GET ") {
        None
    } else if method == "initialize" {
        let protocol = request
            .pointer("/params/protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or("2025-11-25");
        Some(json!({
            "jsonrpc": "2.0",
            "id": request.get("id").cloned().unwrap_or(Value::Null),
            "result": {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mock-discovery", "version": "1.0"}
            }
        }))
    } else if method == "tools/list" {
        state.list_calls.fetch_add(1, Ordering::SeqCst);
        let cursor = request
            .pointer("/params/cursor")
            .and_then(Value::as_str)
            .map(str::to_owned);
        state
            .received_cursors
            .lock()
            .expect("cursors")
            .push(cursor.clone());
        if state.hold_list {
            let mut release = state.release.subscribe();
            let _ = release.wait_for(|released| *released).await;
        }
        let index = page_index(&state.pages, &cursor);
        let page = state.pages.get(index);
        Some(match page {
            Some(page) => json!({
                "jsonrpc": "2.0",
                "id": request.get("id").cloned().unwrap_or(Value::Null),
                "result": tools_list_result(page)
            }),
            None => json!({
                "jsonrpc": "2.0",
                "id": request.get("id").cloned().unwrap_or(Value::Null),
                "error": {"code": -32602, "message": "unknown cursor"}
            }),
        })
    } else {
        None
    };
    let response = if let Some(body) = response_body {
        let body = body.to_string();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    } else if head.starts_with("GET ") {
        "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_owned()
    } else {
        "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
    };
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn discover(
    server: &MockDiscovery,
    limits: McpDiscoveryLimits,
) -> Result<Vec<mcp::McpDiscoveredTool>, mcp::McpError> {
    mcp::list_tools_with_limits(&server.url, None, false, &[], &limits).await
}

#[tokio::test]
async fn discovery_follows_pagination_and_sanitizes_descriptions() {
    let schema = json!({"type": "object", "properties": {"text": {"type": "string"}}});
    let server = MockDiscovery::start(vec![
        PageSpec::new(
            vec![tool(
                "alpha",
                "  Hello\u{E0001}\u{200B} world\t\n\nagain\u{0007} \u{FEFF}",
                schema.clone(),
            )],
            Some("page-2".to_owned()),
        ),
        PageSpec::new(vec![tool("beta", "second page", schema.clone())], None),
    ])
    .await;
    let tools = discover(&server, McpDiscoveryLimits::default())
        .await
        .expect("bounded discovery");
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0].name, "alpha");
    assert_eq!(tools[0].description, "Hello world again");
    assert_eq!(tools[0].input_schema, schema);
    assert_eq!(tools[1].name, "beta");
    assert_eq!(tools[1].description, "second page");
    assert_eq!(server.list_calls(), 2);
    assert_eq!(
        server.received_cursors(),
        vec![None, Some("page-2".to_owned())]
    );
}

#[tokio::test]
async fn discovery_truncates_descriptions_without_splitting_utf8() {
    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![
            tool("emoji", "😀😀😀😀😀😀", json!({"type": "object"})),
            tool(
                "whitespace",
                "  a\u{E0001}\n\tb   c  ",
                json!({"type": "object"}),
            ),
        ],
        None,
    )])
    .await;
    let limits = McpDiscoveryLimits {
        max_description_chars: 4,
        ..McpDiscoveryLimits::default()
    };
    let tools = discover(&server, limits).await.expect("discovery");
    assert_eq!(tools[0].description, "😀😀😀😀");
    assert_eq!(tools[0].description.chars().count(), 4);
    assert_eq!(tools[1].description, "a b");
}

#[tokio::test]
async fn discovery_allows_64_pages_and_rejects_page_65_before_requesting_it() {
    let pages = |count: usize| {
        (0..count)
            .map(|index| {
                PageSpec::new(
                    vec![simple_tool(&format!("tool-{index}"))],
                    (index + 1 < count).then(|| format!("cursor-{index}")),
                )
            })
            .collect::<Vec<_>>()
    };
    let allowed = MockDiscovery::start(pages(64)).await;
    let tools = discover(&allowed, McpDiscoveryLimits::default())
        .await
        .expect("64 pages allowed");
    assert_eq!(tools.len(), 64);
    assert_eq!(allowed.list_calls(), 64);

    let rejected = MockDiscovery::start(pages(65)).await;
    let error = discover(&rejected, McpDiscoveryLimits::default())
        .await
        .expect_err("65th page must fail");
    assert_eq!(error.kind, mcp::McpErrorKind::Connection);
    assert!(!error.is_discovery_transient(), "{error}");
    assert!(
        error.message.contains("MA_MCP_MAX_LIST_PAGES (64)"),
        "{error}"
    );
    assert!(error.message.contains("page 65"), "{error}");
    assert_eq!(
        rejected.list_calls(),
        64,
        "the page beyond the cap must never be requested"
    );
}

#[tokio::test]
async fn discovery_rejects_tool_2049_before_accepting_it() {
    let tools = (0..=2048)
        .map(|index| simple_tool(&format!("t{index}")))
        .collect::<Vec<_>>();
    let server = MockDiscovery::start(vec![PageSpec::new(tools, None)]).await;
    let error = discover(&server, McpDiscoveryLimits::default())
        .await
        .expect_err("2049 tools must fail");
    assert!(error.message.contains("MA_MCP_MAX_TOOLS (2048)"), "{error}");
    assert!(error.message.contains("2049"), "{error}");
}

#[tokio::test]
async fn discovery_rejects_oversized_cursor_name_schema_and_catalog() {
    let schema = json!({
        "type": "object",
        "properties": {"text": {"type": "string"}}
    });

    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![simple_tool("echo")],
        Some("12345".to_owned()),
    )])
    .await;
    let error = discover(
        &server,
        McpDiscoveryLimits {
            max_cursor_bytes: 4,
            ..McpDiscoveryLimits::default()
        },
    )
    .await
    .expect_err("oversized cursor");
    assert!(
        error.message.contains("MA_MCP_MAX_CURSOR_BYTES (4)"),
        "{error}"
    );
    assert!(error.message.contains("5 bytes"), "{error}");

    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![tool("tool5", "desc", schema.clone())],
        None,
    )])
    .await;
    let error = discover(
        &server,
        McpDiscoveryLimits {
            max_tool_name_bytes: 4,
            ..McpDiscoveryLimits::default()
        },
    )
    .await
    .expect_err("oversized name");
    assert!(
        error.message.contains("MA_MCP_MAX_TOOL_NAME_BYTES (4)"),
        "{error}"
    );
    assert!(error.message.contains("5 bytes"), "{error}");

    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![tool("echo", "desc", schema.clone())],
        None,
    )])
    .await;
    let error = discover(
        &server,
        McpDiscoveryLimits {
            max_tool_schema_bytes: 16,
            ..McpDiscoveryLimits::default()
        },
    )
    .await
    .expect_err("oversized schema");
    assert!(
        error.message.contains("MA_MCP_MAX_TOOL_SCHEMA_BYTES (16)"),
        "{error}"
    );

    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![tool(
            "echo",
            &"description ".repeat(10),
            json!({"type": "object"}),
        )],
        None,
    )])
    .await;
    let error = discover(
        &server,
        McpDiscoveryLimits {
            max_catalog_bytes: 64,
            max_page_response_bytes: 1024,
            ..McpDiscoveryLimits::default()
        },
    )
    .await
    .expect_err("oversized catalog");
    assert!(
        error.message.contains("MA_MCP_MAX_CATALOG_BYTES (64)"),
        "{error}"
    );
    assert!(error.message.contains("catalog reached"), "{error}");
}

#[tokio::test]
async fn discovery_enforces_page_response_cap_before_parsing() {
    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![tool("echo", &"x".repeat(2048), json!({"type": "object"}))],
        None,
    )])
    .await;
    let limits = McpDiscoveryLimits {
        max_description_chars: 10,
        max_catalog_bytes: 512,
        max_page_response_bytes: 1024,
        ..McpDiscoveryLimits::default()
    };
    let error = discover(&server, limits)
        .await
        .expect_err("raw page above effective cap must fail");
    assert_eq!(error.kind, mcp::McpErrorKind::Connection);
    assert!(!error.is_discovery_transient(), "{error}");
    assert!(
        error
            .message
            .contains("MA_MCP_MAX_PAGE_RESPONSE_BYTES (1024)"),
        "{error}"
    );
    assert!(
        error.message.contains("effective page cap of 1024 bytes"),
        "{error}"
    );

    let server = MockDiscovery::start(vec![PageSpec::new(
        vec![tool("echo", &"x".repeat(3000), json!({"type": "object"}))],
        None,
    )])
    .await;
    let limits = McpDiscoveryLimits {
        max_description_chars: 10,
        max_catalog_bytes: 1024,
        max_page_response_bytes: 1024,
        ..McpDiscoveryLimits::default()
    };
    let error = discover(&server, limits)
        .await
        .expect_err("effective cap doubles a larger catalog cap");
    assert!(
        error
            .message
            .contains("MA_MCP_MAX_PAGE_RESPONSE_BYTES (1024)"),
        "{error}"
    );
    assert!(
        error.message.contains("effective page cap of 2048 bytes"),
        "{error}"
    );
}

#[tokio::test]
async fn discovery_deadline_covers_connection_and_pages() {
    let server =
        MockDiscovery::start_holding(vec![PageSpec::new(vec![simple_tool("echo")], None)]).await;
    let limits = McpDiscoveryLimits {
        timeout: Duration::from_millis(300),
        ..McpDiscoveryLimits::default()
    };
    let error = discover(&server, limits)
        .await
        .expect_err("held page must time out");
    assert_eq!(error.kind, mcp::McpErrorKind::Connection);
    assert!(error.is_discovery_transient(), "{error}");
    assert!(
        error.message.contains("MA_MCP_DISCOVERY_TIMEOUT_SECONDS"),
        "{error}"
    );
    assert!(error.message.contains("timed out"), "{error}");
}

#[tokio::test]
async fn discovery_failure_classification_separates_transient_and_permanent() {
    let policy = mcp::list_tools_with_limits(
        "ssh://example.com/mcp",
        None,
        false,
        &[],
        &McpDiscoveryLimits::default(),
    )
    .await
    .expect_err("unsupported scheme is rejected");
    assert_eq!(policy.kind, mcp::McpErrorKind::Connection);
    assert!(!policy.is_discovery_transient(), "{policy}");

    let private = mcp::list_tools_with_limits(
        "https://169.254.169.254/mcp",
        None,
        true,
        &[],
        &McpDiscoveryLimits::default(),
    )
    .await
    .expect_err("non-global production target is rejected");
    assert!(!private.is_discovery_transient(), "{private}");

    let limit_tools = (0..=2048)
        .map(|index| simple_tool(&format!("t{index}")))
        .collect::<Vec<_>>();
    let server = MockDiscovery::start(vec![PageSpec::new(limit_tools, None)]).await;
    let limit_error = discover(&server, McpDiscoveryLimits::default())
        .await
        .expect_err("over-limit catalog is permanent");
    assert!(!limit_error.is_discovery_transient(), "{limit_error}");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    let refused = mcp::list_tools_with_limits(
        &format!("http://{addr}/mcp"),
        None,
        false,
        &[],
        &McpDiscoveryLimits {
            timeout: Duration::from_secs(2),
            ..McpDiscoveryLimits::default()
        },
    )
    .await
    .expect_err("refused connection is transient");
    assert_eq!(refused.kind, mcp::McpErrorKind::Connection);
    assert!(refused.is_discovery_transient(), "{refused}");
}
