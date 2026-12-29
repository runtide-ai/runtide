// SPDX-License-Identifier: Apache-2.0

//! Rejects malformed MCP credential URLs at the API boundary.

use super::*;

pub(super) async fn reject_malformed_credential_url(server: &TestServer, token: &str) -> Value {
    let (status, vault) = key_send(
        &server.router,
        "POST",
        "/v1/vaults",
        &server.admin_key,
        Some(json!({"display_name": "bad-mcp-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let bad_vault_id = vault["id"].as_str().expect("vault id");
    let (status, rejected) = key_send(
        &server.router,
        "POST",
        &format!("/v1/vaults/{bad_vault_id}/credentials"),
        &server.admin_key,
        Some(json!({
            "display_name": "bad-mcp-credential",
            "auth": {
                "type": "static_bearer",
                "token": token,
                "mcp_server_url": "not a valid url"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    rejected
}
