// SPDX-License-Identifier: Apache-2.0

//! Vault and credential CRUD branch coverage tests against Postgres.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use axum::http::StatusCode;
use common::{SetupOptions, TestServer, srv_send};
use serde_json::json;

async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await
}

#[tokio::test]
async fn vault_and_credential_crud_validation_and_pagination() {
    let server = setup().await;
    let (status, body) = srv_send(
        &server,
        "POST",
        "/v1/vaults",
        Some(json!({"display_name": ""})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, first) = srv_send(
        &server,
        "POST",
        "/v1/vaults",
        Some(json!({"display_name": "primary", "metadata": {"team": "ops"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let vault_id = first["id"].as_str().expect("vault id").to_owned();
    let (status, second) = srv_send(
        &server,
        "POST",
        "/v1/vaults",
        Some(json!({"display_name": "secondary"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let (status, listed) = srv_send(&server, "GET", "/v1/vaults?limit=1&beta=true", None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
    let next = listed["next_page"].as_str().expect("next page").to_owned();
    let (status, page_two) = srv_send(
        &server,
        "GET",
        &format!("/v1/vaults?limit=1&page={next}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("data").len(), 1);
    let (status, fetched) = srv_send(&server, "GET", &format!("/v1/vaults/{vault_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    let (status, updated) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}"),
        Some(json!({"display_name": "renamed"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["display_name"], "renamed");

    let (status, invalid) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Some(json!({"display_name": "bad", "auth": {"type": "not_supported"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");

    let (status, static_cred) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Some(json!({
            "display_name": "static",
            "auth": {
                "type": "static_bearer",
                "mcp_server_url": "https://mcp.example.com/mcp",
                "token": "static-token"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{static_cred}");
    let static_id = static_cred["id"]
        .as_str()
        .expect("credential id")
        .to_owned();
    let (status, env_cred) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Some(json!({
            "display_name": "env",
            "auth": {
                "type": "environment_variable",
                "secret_name": "API_TOKEN",
                "secret_value": "env-secret",
                "networking": {"type": "unrestricted"},
                "injection_location": {"header": false}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env_cred}");
    assert_eq!(env_cred["auth"]["injection_location"]["header"], false);
    assert_eq!(env_cred["auth"]["injection_location"]["body"], true);
    assert!(!env_cred.to_string().contains("env-secret"));
    let env_id = env_cred["id"].as_str().expect("credential id").to_owned();

    let (status, credentials) = srv_send(
        &server,
        "GET",
        &format!("/v1/vaults/{vault_id}/credentials?limit=1"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credentials}");
    let next = credentials["next_page"]
        .as_str()
        .expect("credential next page")
        .to_owned();
    let (status, credentials_two) = srv_send(
        &server,
        "GET",
        &format!("/v1/vaults/{vault_id}/credentials?limit=1&page={next}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credentials_two}");
    let (status, fetched_cred) = srv_send(
        &server,
        "GET",
        &format!("/v1/vaults/{vault_id}/credentials/{static_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched_cred}");
    assert_eq!(fetched_cred["display_name"], "static");

    let (status, updated_cred) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{static_id}"),
        Some(json!({"display_name": "static-renamed"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_cred}");
    let (status, updated_env) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{env_id}"),
        Some(json!({"auth": {"type": "environment_variable", "secret_value": "new-env-secret"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_env}");

    let (status, invalid_validate) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{static_id}/mcp_oauth_validate"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid_validate}");

    let (status, deleted_cred) = srv_send(
        &server,
        "DELETE",
        &format!("/v1/vaults/{vault_id}/credentials/{static_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted_cred}");
    let (status, archived_cred) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{env_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_cred}");

    let (status, archived) = srv_send(
        &server,
        "POST",
        &format!("/v1/vaults/{vault_id}/archive"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let (status, deleted) =
        srv_send(&server, "DELETE", &format!("/v1/vaults/{vault_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
}
