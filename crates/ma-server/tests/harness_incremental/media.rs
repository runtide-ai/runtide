// SPDX-License-Identifier: Apache-2.0

//! Multimodal projection end-to-end: workspace file resolution, canonical event
//! preservation, and rich tool-result materialization into model requests.

use super::*;
use ma_harness::model::{MediaSource, Message, ToolResultValue, UserContentPart};
use ma_store::blob::{BlobStore, LocalBlobStore};
use sha2::Digest;

async fn create_file(
    store: &Store,
    blob: &Arc<dyn BlobStore>,
    workspace_id: &str,
    filename: &str,
    mime_type: &str,
    bytes: &[u8],
) -> String {
    let id = new_id(IdPrefix::File);
    let blob_key = format!("{workspace_id}/{id}");
    blob.put(&blob_key, bytes::Bytes::copy_from_slice(bytes))
        .await
        .expect("store blob");
    let digest = hex::encode(sha2::Sha256::digest(bytes));
    store
        .create_file(
            &id,
            workspace_id,
            filename,
            mime_type,
            i64::try_from(bytes.len()).expect("size"),
            &digest,
            &blob_key,
            "test",
        )
        .await
        .expect("create file");
    id
}

#[tokio::test]
async fn media_and_workspace_files_reach_model_requests_without_loss() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;

    let blob_dir =
        std::env::temp_dir().join(format!("runtide-media-{}", new_id(IdPrefix::Workspace)));
    std::fs::create_dir_all(&blob_dir).expect("blob dir");
    let blob: Arc<dyn BlobStore> = Arc::new(LocalBlobStore::new(&blob_dir));
    let file_id = create_file(
        &store,
        &blob,
        &workspace_id,
        "image.png",
        "image/png",
        b"file image bytes",
    )
    .await;
    let document_file_id = create_file(
        &store,
        &blob,
        &workspace_id,
        "spec.pdf",
        "application/pdf",
        b"%PDF-1.4 doc",
    )
    .await;
    let other_workspace = new_id(IdPrefix::Workspace);
    store
        .bootstrap_workspace(
            &other_workspace,
            &new_id(IdPrefix::ApiKey),
            &other_workspace,
            false,
        )
        .await
        .expect("bootstrap other workspace");
    let foreign_file_id = create_file(
        &store,
        &blob,
        &other_workspace,
        "foreign.png",
        "image/png",
        b"other workspace",
    )
    .await;
    let missing_file_id = new_id(IdPrefix::File);

    let original_content = json!([
        {"type": "text", "text": "describe"},
        {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}},
        {
            "type": "document",
            "source": {"type": "text", "data": "doc body", "media_type": "text/plain"},
            "title": "notes.txt",
            "context": "document context"
        },
        {"type": "image", "source": {"type": "file", "file_id": file_id}},
        {
            "type": "document",
            "source": {"type": "file", "file_id": document_file_id},
            "title": "spec.pdf"
        },
        {"type": "image", "source": {"type": "file", "file_id": foreign_file_id}},
        {"type": "image", "source": {"type": "file", "file_id": missing_file_id}}
    ]);
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": original_content}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("ok".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route).with_blob(blob.clone());
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("media turn")
    );

    let listing = events(&router, &admin_key, &session_id).await;
    let user_event = listing
        .iter()
        .find(|event| event["type"] == "user.message")
        .expect("user message event");
    assert_eq!(
        user_event["content"], original_content,
        "canonical user content must preserve original blocks verbatim"
    );

    let requests = route.requests();
    let request = requests.first().expect("model request");
    let Message::User(user) = &request.messages[0] else {
        panic!("expected user message, got {:?}", request.messages);
    };
    let expected_image = base64::engine::general_purpose::STANDARD.encode(b"file image bytes");
    let expected_doc = base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 doc");
    assert_eq!(user.content.len(), 7, "{:?}", user.content);
    assert!(matches!(&user.content[0], UserContentPart::Text(part) if part.text == "describe"));
    assert!(matches!(
        &user.content[1],
        UserContentPart::Image(image)
            if matches!(&image.source, MediaSource::Base64 { data, media_type } if data == "aGk=" && media_type == "image/png")
    ));
    assert!(matches!(
        &user.content[2],
        UserContentPart::Document(document)
            if matches!(&document.source, MediaSource::Text { data, .. } if data == "doc body")
                && document.title.as_deref() == Some("notes.txt")
                && document.context.as_deref() == Some("document context")
    ));
    assert!(matches!(
        &user.content[3],
        UserContentPart::Image(image)
            if matches!(&image.source, MediaSource::Base64 { data, media_type } if data == &expected_image && media_type == "image/png")
    ));
    assert!(matches!(
        &user.content[4],
        UserContentPart::Document(document)
            if matches!(&document.source, MediaSource::Base64 { data, media_type } if data == &expected_doc && media_type == "application/pdf")
                && document.title.as_deref() == Some("spec.pdf")
    ));
    assert!(matches!(
        &user.content[5],
        UserContentPart::Text(text)
            if text.text == format!("[image: file {foreign_file_id} unavailable]")
    ));
    assert!(matches!(
        &user.content[6],
        UserContentPart::Text(text)
            if text.text == format!("[image: file {missing_file_id} unavailable]")
    ));

    let _ = std::fs::remove_dir_all(&blob_dir);
}

#[tokio::test]
async fn rich_tool_result_content_is_materialized_and_projected_in_order() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "emit media"}),
            },
            ScriptedReply::Text("done".to_owned()),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("dispatch tool")
    );
    let listing = events(&router, &admin_key, &session_id).await;
    let tool_use_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("tool use id")
        .to_owned();
    let (_work_id, token) = claim_work(&router, &env_key, &env_id, "worker-media").await;
    let result_content = json!([
        {"type": "text", "text": "before"},
        {"type": "image", "source": {"type": "base64", "data": "aGk=", "media_type": "image/png"}},
        {
            "type": "document",
            "source": {"type": "text", "data": "tool doc", "media_type": "text/plain"},
            "title": "out.txt",
            "context": "tool ctx"
        }
    ]);
    let (status, accepted) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{
            "type": "user.tool_result",
            "tool_use_id": tool_use_id,
            "content": result_content,
            "is_error": false
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("settle rich tool result")
    );

    let listing = events(&router, &admin_key, &session_id).await;
    let canonical = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("canonical tool result");
    assert_eq!(canonical["content"], result_content);
    let user_result = listing
        .iter()
        .find(|event| event["type"] == "user.tool_result")
        .expect("user tool result");
    assert_eq!(user_result["content"], result_content);

    let requests = route.requests();
    let mut found = false;
    for request in requests {
        for message in request.messages {
            let Message::Tool(tool) = message else {
                continue;
            };
            let ToolResultValue::Content { content } = &tool.content[0].value else {
                panic!("expected rich tool value, got {:?}", tool.content[0].value);
            };
            assert!(matches!(&content[0], UserContentPart::Text(text) if text.text == "before"));
            assert!(matches!(
                &content[1],
                UserContentPart::Image(image)
                    if matches!(&image.source, MediaSource::Base64 { data, media_type } if data == "aGk=" && media_type == "image/png")
            ));
            assert!(matches!(
                &content[2],
                UserContentPart::Document(document)
                    if matches!(&document.source, MediaSource::Text { data, .. } if data == "tool doc")
                        && document.title.as_deref() == Some("out.txt")
                        && document.context.as_deref() == Some("tool ctx")
            ));
            found = true;
        }
    }
    assert!(found, "rich tool result never reached a model request");
}
