// SPDX-License-Identifier: Apache-2.0

//! OIDC cutover migration 0056 coverage: legacy OIDC JIT helper removal and
//! preservation of the security-definer identity helpers.

use crate::support::db::{connect_migrated, with_temp_database};

#[tokio::test]
async fn fresh_database_0056_drops_legacy_oidc_jit_helper() {
    with_temp_database("runtide_0056_fresh", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let legacy_exists: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NOT NULL",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if legacy_exists {
            return Err("fresh database must not keep runtide_oidc_principal".to_owned());
        }
        let call = sqlx::query_scalar::<_, String>(
            "SELECT principal_id \
             FROM runtide_oidc_principal('prin_x', 'ws_x', 'https://issuer.example', 'alice', 'Alice')",
        )
        .fetch_optional(store.pool())
        .await;
        if call.is_ok() {
            return Err("dropped legacy OIDC JIT helper must be uncallable".to_owned());
        }
        for signature in [
            "runtide_identity_resolve(text,text,text)",
            "runtide_normalize_oidc_issuer(text)",
            "runtide_normalize_oidc_subject(text)",
            "runtide_derive_user_id(text,text)",
            "runtide_workspace_member_list()",
            "runtide_workspace_membership_list(text)",
            "runtide_invitation_lookup(bytea)",
        ] {
            let exists: bool = sqlx::query_scalar("SELECT to_regprocedure($1) IS NOT NULL")
                .bind(signature)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
            if !exists {
                return Err(format!("OIDC cutover must preserve security helper {signature}"));
            }
        }
        Ok(())
    })
    .await;
}
