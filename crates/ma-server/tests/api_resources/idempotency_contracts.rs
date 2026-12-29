// SPDX-License-Identifier: Apache-2.0

//! Idempotency middleware contracts beyond replay/mismatch: a 5xx must not be
//! recorded (so the retry really executes), concurrent requests sharing a key
//! must execute once, and keys are scoped per workspace.

use common::Auth;
use ma_store::Store;

use super::*;

const CREATE_STORE_BODY: &str = "/v1/memory_stores";
/// Path recorded by idempotency storage after the `/v1` router prefix is stripped.
const STORE_CLAIM_PATH: &str = "/memory_stores";

async fn setup_with_store() -> (Router, Store, String, String) {
    let context = common::TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let router = ma_server::build_router(context.state());
    (
        router,
        context.store,
        context.workspace_id,
        context.admin_key,
    )
}

async fn idempotency_rows(store: &Store, workspace_id: &str, key: &str) -> Vec<(i32, Value)> {
    let rows = sqlx::query_as::<_, (i16, Value)>(
        "SELECT status_code, response_body FROM idempotency_keys \
         WHERE workspace_id = $1 AND key = $2",
    )
    .bind(workspace_id)
    .bind(key)
    .fetch_all(store.pool())
    .await
    .expect("read idempotency records");
    rows.into_iter()
        .map(|(status, body)| (i32::from(status), body))
        .collect()
}

async fn admin_principal_key(store: &Store, workspace_id: &str) -> String {
    let principal_id: String =
        sqlx::query_scalar("SELECT principal_id FROM api_keys WHERE workspace_id = $1 LIMIT 1")
            .bind(workspace_id)
            .fetch_one(store.pool())
            .await
            .expect("admin principal id");
    format!("principal:{principal_id}")
}

async fn count(store: &Store, table: &str, workspace_id: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {table} WHERE workspace_id = $1"
    ))
    .bind(workspace_id)
    .fetch_one(store.pool())
    .await
    .unwrap_or_else(|error| panic!("count {table}: {error}"))
}

#[tokio::test]
async fn a_server_error_is_not_recorded_so_the_retry_executes_the_request() {
    let storage = blob_failure_contracts::setup_fault_storage("idempotent-5xx").await;
    let request = || {
        with_idempotency_key(
            multipart_request(
                "/v1/files",
                &storage.key,
                "idempotentupload",
                &[("file", Some("retry.txt"), "text/plain", b"retry payload")],
            ),
            "upload-retry-key",
        )
    };

    storage.blob.set_fail_put(true);
    let failing = storage
        .router
        .clone()
        .oneshot(request())
        .await
        .expect("response");
    let status = failing.status();
    let bytes = axum::body::to_bytes(failing.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    common::assert_error(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        &body,
        "api_error",
        "storage unavailable",
    );
    assert_eq!(
        idempotency_rows(&storage.store, &storage.workspace_id, "upload-retry-key").await,
        Vec::new(),
        "a 5xx must not be recorded for replay"
    );
    assert_eq!(
        count(&storage.store, "files", &storage.workspace_id).await,
        0,
        "the failed upload must not leave a file row"
    );

    storage.blob.set_fail_put(false);
    let retried = storage
        .router
        .clone()
        .oneshot(request())
        .await
        .expect("response");
    let status = retried.status();
    let bytes = axum::body::to_bytes(retried.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let created: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(status, StatusCode::OK, "{created}");
    let file_id = created["id"].as_str().expect("file id").to_owned();
    assert_eq!(
        count(&storage.store, "files", &storage.workspace_id).await,
        1,
        "the retry must really execute"
    );
    let recorded =
        idempotency_rows(&storage.store, &storage.workspace_id, "upload-retry-key").await;
    assert_eq!(recorded.len(), 1, "only the executed attempt is stored");
    assert_eq!(recorded[0].0, 200);
    assert_eq!(recorded[0].1["id"], file_id, "{:?}", recorded[0].1);

    // A third attempt replays the recorded response without executing again.
    let replayed = storage
        .router
        .clone()
        .oneshot(request())
        .await
        .expect("response");
    let status = replayed.status();
    let bytes = axum::body::to_bytes(replayed.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let replay_body: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(status, StatusCode::OK, "{replay_body}");
    assert_eq!(replay_body, created, "replay must be byte-identical");
    assert_eq!(
        count(&storage.store, "files", &storage.workspace_id).await,
        1,
        "replay must not execute the handler again"
    );
}

#[tokio::test]
async fn expired_in_progress_claim_is_replaced_by_the_next_request() {
    let (router, store, workspace_id, key) = setup_with_store().await;
    let principal_key = admin_principal_key(&store, &workspace_id).await;
    sqlx::query(
        "INSERT INTO idempotency_keys \
         (workspace_id, principal_key, key, method, path, request_hash, status_code, response_body, expires_at) \
         VALUES ($1, $2, 'expired-in-progress', 'POST', $3, $4, 0, $5, now() - interval '1 second')",
    )
    .bind(&workspace_id)
    .bind(&principal_key)
    .bind(STORE_CLAIM_PATH)
    .bind(b"stale-request-hash".as_slice())
    .bind(json!("stale-claim-token"))
    .execute(store.pool())
    .await
    .expect("insert expired in-progress claim");

    let (status, created) = common::send(
        &router,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&key),
        Some(json!({"name": "after-expired-claim"})),
        &[("idempotency-key", "expired-in-progress")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(count(&store, "memory_stores", &workspace_id).await, 1);
    let recorded = idempotency_rows(&store, &workspace_id, "expired-in-progress").await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, 200);
    assert_eq!(recorded[0].1["id"], created["id"]);
}

#[tokio::test]
async fn live_in_progress_claim_rejects_a_different_payload() {
    let (router, store, workspace_id, key) = setup_with_store().await;
    let principal_key = admin_principal_key(&store, &workspace_id).await;
    sqlx::query(
        "INSERT INTO idempotency_keys \
         (workspace_id, principal_key, key, method, path, request_hash, status_code, response_body, expires_at) \
         VALUES ($1, $2, 'live-in-progress', 'POST', $3, $4, 0, $5, now() + interval '60 seconds')",
    )
    .bind(&workspace_id)
    .bind(&principal_key)
    .bind(STORE_CLAIM_PATH)
    .bind(b"in-flight-request-hash".as_slice())
    .bind(json!("live-claim-token"))
    .execute(store.pool())
    .await
    .expect("insert live in-progress claim");

    let (status, body) = common::send(
        &router,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&key),
        Some(json!({"name": "different-payload"})),
        &[("idempotency-key", "live-in-progress")],
    )
    .await;
    common::assert_error(
        status,
        StatusCode::CONFLICT,
        &body,
        "conflict_error",
        "idempotency key reused with a different request",
    );
    assert_eq!(
        count(&store, "memory_stores", &workspace_id).await,
        0,
        "a conflicting payload must not execute the handler"
    );
}

/// Attaches an `Idempotency-Key` header to a prebuilt request.
fn with_idempotency_key(request: Request<Body>, key: &str) -> Request<Body> {
    let (mut parts, body) = request.into_parts();
    parts.headers.insert(
        "idempotency-key",
        key.parse().expect("idempotency key header"),
    );
    Request::from_parts(parts, body)
}

#[tokio::test]
async fn concurrent_requests_sharing_one_idempotency_key_execute_once() {
    let (router, store, workspace_id, key) = setup_with_store().await;
    let body = json!({"name": "single-flight-store"});
    let mut tasks = Vec::new();
    for _ in 0..3 {
        let router = router.clone();
        let key = key.clone();
        let body = body.clone();
        tasks.push(tokio::spawn(async move {
            common::send(
                &router,
                "POST",
                CREATE_STORE_BODY,
                Auth::ApiKey(&key),
                Some(body),
                &[("idempotency-key", "concurrent-create-store")],
            )
            .await
        }));
    }
    let mut responses = Vec::new();
    for task in tasks {
        responses.push(task.await.expect("idempotent request task"));
    }

    let ids: Vec<&str> = responses
        .iter()
        .map(|(_, body)| body["id"].as_str().unwrap_or_default())
        .collect();
    for (status, body) in &responses {
        assert_eq!(*status, StatusCode::OK, "{body}");
    }
    assert!(
        ids.windows(2).all(|pair| pair[0] == pair[1]),
        "every caller must observe the one created resource: {ids:?}"
    );
    assert_eq!(
        count(&store, "memory_stores", &workspace_id).await,
        1,
        "the create must execute exactly once"
    );
    let recorded = idempotency_rows(&store, &workspace_id, "concurrent-create-store").await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].1["id"], ids[0], "{:?}", recorded[0].1);
}

#[tokio::test]
async fn idempotency_keys_are_scoped_to_their_workspace() {
    let (router_a, store_a, workspace_a, key_a) = setup_with_store().await;
    let (router_b, store_b, workspace_b, key_b) = setup_with_store().await;
    let body = json!({"name": "shared-key-store"});

    // The same key and payload in two workspaces must not look like a reuse
    // conflict, and each workspace must replay its own resource.
    let mut created_ids = Vec::new();
    for (router, key) in [(&router_a, &key_a), (&router_b, &key_b)] {
        let (status, created) = common::send(
            router,
            "POST",
            CREATE_STORE_BODY,
            Auth::ApiKey(key),
            Some(body.clone()),
            &[("idempotency-key", "cross-workspace-key")],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        created_ids.push(created["id"].as_str().expect("id").to_owned());
    }
    assert_ne!(
        created_ids[0], created_ids[1],
        "each workspace creates its own resource"
    );

    for (router, store, workspace, key, expected_id) in [
        (&router_a, &store_a, &workspace_a, &key_a, &created_ids[0]),
        (&router_b, &store_b, &workspace_b, &key_b, &created_ids[1]),
    ] {
        let (status, replay) = common::send(
            router,
            "POST",
            CREATE_STORE_BODY,
            Auth::ApiKey(key),
            Some(body.clone()),
            &[("idempotency-key", "cross-workspace-key")],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(
            &replay["id"], expected_id,
            "replay must return its own record"
        );
        assert_eq!(
            idempotency_rows(store, workspace, "cross-workspace-key")
                .await
                .len(),
            1,
            "one record per workspace"
        );
    }
    assert_eq!(count(&store_a, "memory_stores", &workspace_a).await, 1);
    assert_eq!(count(&store_b, "memory_stores", &workspace_b).await, 1);

    // The other workspace's key is invisible: an unrelated key on the same route
    // still executes, and the same payload under a fresh key creates again.
    let (status, second) = common::send(
        &router_a,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&key_a),
        Some(body.clone()),
        &[("idempotency-key", "fresh-key-in-same-workspace")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_ne!(second["id"], created_ids[0], "{second}");
    assert_eq!(count(&store_a, "memory_stores", &workspace_a).await, 2);
}

#[tokio::test]
async fn idempotency_keys_are_scoped_to_their_principal() {
    let (router, store, workspace_id, admin_key) = setup_with_store().await;
    let (status, issued) = common::send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let other_key = issued["key"].as_str().expect("issued key").to_owned();
    let body = json!({"name": "principal-scoped-store"});

    // Same key and byte-identical body from another principal must execute,
    // not replay the first principal's response.
    let (status, first) = common::send(
        &router,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&admin_key),
        Some(body.clone()),
        &[("idempotency-key", "same-key-across-principals")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, second) = common::send(
        &router,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&other_key),
        Some(body.clone()),
        &[("idempotency-key", "same-key-across-principals")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_ne!(
        first["id"], second["id"],
        "another principal must not replay the first response"
    );
    assert_eq!(
        count(&store, "memory_stores", &workspace_id).await,
        2,
        "each principal creates its own resource"
    );

    // Same key with a different body from another principal must execute, not
    // fail with a reuse conflict against the first principal's record.
    let (status, third) = common::send(
        &router,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "first-principal"})),
        &[("idempotency-key", "different-body-across-principals")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{third}");
    let (status, fourth) = common::send(
        &router,
        "POST",
        CREATE_STORE_BODY,
        Auth::ApiKey(&other_key),
        Some(json!({"name": "second-principal"})),
        &[("idempotency-key", "different-body-across-principals")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fourth}");
    assert_ne!(third["id"], fourth["id"]);
    assert_eq!(count(&store, "memory_stores", &workspace_id).await, 4);

    // Each principal still replays its own record.
    for (key, expected) in [(&admin_key, &first), (&other_key, &second)] {
        let (status, replay) = common::send(
            &router,
            "POST",
            CREATE_STORE_BODY,
            Auth::ApiKey(key),
            Some(body.clone()),
            &[("idempotency-key", "same-key-across-principals")],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(
            replay["id"], expected["id"],
            "same principal retry must replay its own response"
        );
    }
    assert_eq!(
        count(&store, "memory_stores", &workspace_id).await,
        4,
        "replays must not execute again"
    );
    assert_eq!(
        idempotency_rows(&store, &workspace_id, "same-key-across-principals")
            .await
            .len(),
        2,
        "one record per principal"
    );
    assert_eq!(
        idempotency_rows(&store, &workspace_id, "different-body-across-principals")
            .await
            .len(),
        2,
        "one record per principal"
    );
}
