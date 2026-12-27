// SPDX-License-Identifier: Apache-2.0

//! Deployment resource secret loading and decryption.

use std::collections::HashMap;

use sqlx::FromRow;
use zeroize::Zeroizing;

use crate::Store;
use crate::StoreError;
use crate::kms::{Kms, field_aad, open};

impl Store {
    /// Loads and decrypts deployment GitHub resource tokens by resource index.
    pub async fn load_deployment_resource_secrets(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        kms: &dyn Kms,
    ) -> Result<HashMap<i32, String>, StoreError> {
        #[derive(FromRow)]
        struct StoredDeploymentSecret {
            resource_index: i32,
            token_nonce: Vec<u8>,
            token_ciphertext: Vec<u8>,
            token_encryption_version: i16,
            token_dek_version: i32,
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows: Vec<StoredDeploymentSecret> = sqlx::query_as(
            "SELECT resource_index, token_nonce, token_ciphertext, token_encryption_version, \
                    token_dek_version \
             FROM deployment_resource_secrets \
             WHERE workspace_id = $1 AND deployment_id = $2 ORDER BY resource_index",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .fetch_all(&mut *conn)
        .await?;
        drop(conn);
        if rows.is_empty() {
            return Ok(HashMap::new());
        }
        let mut secrets = HashMap::with_capacity(rows.len());
        for row in rows {
            if row.token_encryption_version != 1 {
                return Err(StoreError::Crypto(format!(
                    "unsupported encryption version {}",
                    row.token_encryption_version
                )));
            }
            let dek = self
                .get_dek_version(workspace_id, row.token_dek_version, kms)
                .await?;
            let aad = field_aad(
                workspace_id,
                deployment_id,
                &format!("deployment_github_token:{}", row.resource_index),
            );
            let plaintext =
                Zeroizing::new(open(&dek, &aad, &row.token_nonce, &row.token_ciphertext)?);
            let token = String::from_utf8(plaintext.to_vec())
                .map_err(|_| StoreError::Crypto("deployment token is not UTF-8".to_owned()))?;
            secrets.insert(row.resource_index, token);
        }
        Ok(secrets)
    }
}
