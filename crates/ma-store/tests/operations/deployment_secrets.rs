// SPDX-License-Identifier: Apache-2.0

//! Store-level deployment resource-secret creation, rotation, and failure tests
//! against real Postgres.

use std::collections::HashMap;

use ma_domain::authorization::{AuthorizationContext, CredentialKind};
use ma_store::Store;
use ma_store::StoreError;
use ma_store::deployments::{DeploymentResourceSecretInput, DeploymentUpdate};
use ma_store::kms::{LocalKms, field_aad, seal};
use serde_json::{Map, json};

use super::connect_migrated;
use super::deployment_lifecycle::{
    access_for, attribution, new_deployment, seed_principal, seed_workspace, subject_context,
};
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[tokio::test]
async fn deployment_updates_rotate_secrets_and_load_rejects_unsupported_versions() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_depl_secret").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_depl_secret");
        seed_workspace(&store, &workspace).await?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        let kms = LocalKms::new("depl-secret-test");
        let deployment_id = unique("depl");
        let resources =
            json!([{"type": "github_repository", "url": "https://github.com/example/repo.git"}]);
        store
            .create_deployment(
                &deployment_id,
                &workspace,
                &new_deployment(
                    "agent_x",
                    "env_x",
                    Vec::new(),
                    resources.clone(),
                    vec![
                        DeploymentResourceSecretInput {
                            resource_index: 0,
                            token: "ghp_initial".to_owned(),
                        },
                        DeploymentResourceSecretInput {
                            resource_index: 9,
                            token: "ghp_second".to_owned(),
                        },
                    ],
                ),
                &kms,
                attribution("prin_alice"),
            )
            .await
            .map_err(|error| format!("create deployment: {error}"))?;

        let initial = store
            .load_deployment_resource_secrets(&workspace, &deployment_id, &kms)
            .await
            .map_err(|error| format!("load initial secrets: {error}"))?;
        assert_eq!(
            initial,
            HashMap::from([(0, "ghp_initial".to_owned()), (9, "ghp_second".to_owned()),])
        );

        sqlx::query(
            "UPDATE deployment_resource_secrets SET token_encryption_version = 2 \
             WHERE workspace_id = $1 AND deployment_id = $2 AND resource_index = 0",
        )
        .bind(&workspace)
        .bind(&deployment_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("set unsupported version: {error}"))?;
        match store
            .load_deployment_resource_secrets(&workspace, &deployment_id, &kms)
            .await
        {
            Err(StoreError::Crypto(message)) => {
                assert!(
                    message.contains("unsupported encryption version 2"),
                    "{message}"
                );
            }
            other => {
                return Err(format!(
                    "unsupported version must fail crypto, got {other:?}"
                ));
            }
        }
        sqlx::query(
            "UPDATE deployment_resource_secrets SET token_encryption_version = 1 \
             WHERE workspace_id = $1 AND deployment_id = $2 AND resource_index = 0",
        )
        .bind(&workspace)
        .bind(&deployment_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("reset encryption version: {error}"))?;

        let dek = store
            .get_or_create_active_dek(&workspace, &kms)
            .await
            .map_err(|error| format!("active dek: {error}"))?;
        let aad = field_aad(&workspace, &deployment_id, "deployment_github_token:9");
        let (nonce, ciphertext) = seal(&dek.key, &aad, &[0xff, 0xfe])
            .map_err(|error| format!("seal invalid utf8 token: {error}"))?;
        sqlx::query(
            "UPDATE deployment_resource_secrets \
             SET token_nonce = $3, token_ciphertext = $4, token_dek_version = $5 \
             WHERE workspace_id = $1 AND deployment_id = $2 AND resource_index = 9",
        )
        .bind(&workspace)
        .bind(&deployment_id)
        .bind(&nonce)
        .bind(&ciphertext)
        .bind(dek.version)
        .execute(store.pool())
        .await
        .map_err(|error| format!("store invalid utf8 token: {error}"))?;
        match store
            .load_deployment_resource_secrets(&workspace, &deployment_id, &kms)
            .await
        {
            Err(StoreError::Crypto(message)) => {
                assert!(
                    message.contains("deployment token is not UTF-8"),
                    "{message}"
                );
            }
            other => return Err(format!("invalid utf8 token must fail, got {other:?}")),
        }

        let subject = subject_context(&workspace, "prin_alice");
        let context = AuthorizationContext {
            credential: CredentialKind::HumanBoundKey,
            request_id: Some("req_depl_secret".to_owned()),
        };
        let access = access_for(&subject, &context);
        let updated = store
            .authorized_update_deployment(
                &access,
                &deployment_id,
                &DeploymentUpdate {
                    description: Some(Some(String::new())),
                    metadata: Some(None),
                    resources: Some((
                        resources.clone(),
                        vec![DeploymentResourceSecretInput {
                            resource_index: 0,
                            token: "ghp_updated".to_owned(),
                        }],
                    )),
                    ..DeploymentUpdate::default()
                },
                &[],
                &kms,
            )
            .await
            .map_err(|error| format!("authorized update with secrets: {error}"))?;
        assert_eq!(updated.description, None);
        assert_eq!(
            store
                .load_deployment_resource_secrets(&workspace, &deployment_id, &kms)
                .await
                .map_err(|error| format!("load updated secrets: {error}"))?,
            HashMap::from([(0, "ghp_updated".to_owned())])
        );

        let described = store
            .authorized_update_deployment(
                &access,
                &deployment_id,
                &DeploymentUpdate {
                    description: Some(Some("kept description".to_owned())),
                    ..DeploymentUpdate::default()
                },
                &[],
                &kms,
            )
            .await
            .map_err(|error| format!("authorized description update: {error}"))?;
        assert_eq!(described.description.as_deref(), Some("kept description"));

        let mut metadata = Map::new();
        for index in 0..17 {
            metadata.insert(format!("key_{index}"), json!(index));
        }
        match store
            .authorized_update_deployment(
                &access,
                &deployment_id,
                &DeploymentUpdate {
                    metadata: Some(Some(metadata)),
                    ..DeploymentUpdate::default()
                },
                &[],
                &kms,
            )
            .await
        {
            Err(StoreError::Invalid(message)) => {
                assert!(message.contains("at most 16 pairs"), "{message}");
            }
            other => return Err(format!("oversized metadata must be invalid, got {other:?}")),
        }

        match store
            .create_deployment(
                &deployment_id,
                &workspace,
                &new_deployment("agent_x", "env_x", Vec::new(), json!([]), Vec::new()),
                &kms,
                attribution("prin_alice"),
            )
            .await
        {
            Err(StoreError::Conflict(message)) => {
                assert!(message.contains("deployment already exists"), "{message}");
            }
            other => return Err(format!("duplicate deployment must conflict, got {other:?}")),
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("deployment secret rotation scenarios");
}
