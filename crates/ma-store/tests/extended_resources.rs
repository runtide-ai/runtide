// SPDX-License-Identifier: Apache-2.0

//! Extended resource table RLS isolation and tunnel-token secret-at-rest tests.
//! Requires `MA_DATABASE_URL` and a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;
use ma_store::kms::LocalKms;
use ma_store::tunnels::{NewTunnelCertificate, generate_tunnel_token};

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};
use support::rls;

#[tokio::test]
async fn extended_resource_tables_enforce_workspace_rls_under_application_role() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) =
        create_temp_database(&base_admin, "runtide_extended_resources_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_extended_resources_app");
    let outcome = support::db::guard::<(), String, _>(async {
        let temp_admin = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        // Isolation is asserted behaviorally below (no-context invisibility,
        // per-workspace visibility, rejected cross-workspace writes, and
        // no-op cross-workspace updates) instead of probing policy metadata.
        let ws_a = unique("ws_extended_resources_rls_a");
        let ws_b = unique("ws_extended_resources_rls_b");
        for workspace_id in [&ws_a, &ws_b] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
                .bind(workspace_id)
                .execute(temp_admin.pool())
                .await
                .map_err(|error| format!("seed workspace: {error}"))?;
        }
        temp_admin.pool().close().await;
        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;

        let profile_a = unique("uprof_a");
        let profile_b = unique("uprof_b");
        let tunnel_a = unique("tnl_a");
        let tunnel_b = unique("tnl_b");
        let cert_a = unique("tcrt_a");
        let dream_a = unique("drm_a");
        app_store
            .with_workspace_context(ws_a.as_str(), async {
                sqlx::query(
                    "INSERT INTO user_profiles (id, workspace_id, relationship) \
                     VALUES ($1, $2, 'external')",
                )
                .bind(&profile_a)
                .bind(&ws_a)
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO user_profile_enrollment_urls \
                     (id, workspace_id, user_profile_id, token_hash, expires_at) \
                     VALUES ($1, $2, $3, $4, now() + interval '1 day')",
                )
                .bind(unique("upe_a"))
                .bind(&ws_a)
                .bind(&profile_a)
                .bind(unique("hash_a").as_bytes())
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO tunnels \
                     (id, workspace_id, domain, token_id, token_nonce, token_ciphertext) \
                     VALUES ($1, $2, $3, 'ttok_a', '\\x01'::bytea, '\\x0203'::bytea)",
                )
                .bind(&tunnel_a)
                .bind(&ws_a)
                .bind(unique("a.tunnels.runtide.internal"))
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO tunnel_certificates \
                     (id, workspace_id, tunnel_id, fingerprint, certificate_pem) \
                     VALUES ($1, $2, $3, $4, 'pem')",
                )
                .bind(&cert_a)
                .bind(&ws_a)
                .bind(&tunnel_a)
                .bind("a".repeat(64))
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO dreams (id, workspace_id, inputs, model) \
                     VALUES ($1, $2, '[]'::jsonb, '{}'::jsonb)",
                )
                .bind(&dream_a)
                .bind(&ws_a)
                .execute(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>(())
            })
            .await
            .map_err(|error| format!("insert workspace A rows: {error}"))?;

        app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query(
                    "INSERT INTO user_profiles (id, workspace_id, relationship) \
                     VALUES ($1, $2, 'external')",
                )
                .bind(&profile_b)
                .bind(&ws_b)
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO tunnels \
                     (id, workspace_id, domain, token_id, token_nonce, token_ciphertext) \
                     VALUES ($1, $2, $3, 'ttok_b', '\\x04'::bytea, '\\x0506'::bytea)",
                )
                .bind(&tunnel_b)
                .bind(&ws_b)
                .bind(unique("b.tunnels.runtide.internal"))
                .execute(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>(())
            })
            .await
            .map_err(|error| format!("insert workspace B rows: {error}"))?;

        let no_context: (i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM user_profiles), \
                    (SELECT count(*) FROM user_profile_enrollment_urls), \
                    (SELECT count(*) FROM tunnels), \
                    (SELECT count(*) FROM tunnel_certificates), \
                    (SELECT count(*) FROM dreams)",
        )
        .fetch_one(app_store.pool())
        .await
        .map_err(|error| format!("no-context counts: {error}"))?;
        if no_context != (0, 0, 0, 0, 0) {
            return Err(format!("unset context must match no rows: {no_context:?}"));
        }

        let visible: (i64, i64, i64, i64, i64) = app_store
            .with_workspace_context(ws_a.as_str(), async {
                let profiles: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM user_profiles WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .fetch_one(app_store.pool())
                .await?;
                let enrollments: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM user_profile_enrollment_urls WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .fetch_one(app_store.pool())
                .await?;
                let tunnels: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM tunnels WHERE workspace_id = $1")
                        .bind(&ws_a)
                        .fetch_one(app_store.pool())
                        .await?;
                let certificates: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM tunnel_certificates WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .fetch_one(app_store.pool())
                .await?;
                let dreams: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM dreams WHERE workspace_id = $1")
                        .bind(&ws_a)
                        .fetch_one(app_store.pool())
                        .await?;
                let foreign: i64 = sqlx::query_scalar("SELECT count(*) FROM tunnels WHERE id = $1")
                    .bind(&tunnel_b)
                    .fetch_one(app_store.pool())
                    .await?;
                if foreign != 0 {
                    return Err(sqlx::Error::Protocol(
                        "workspace A saw workspace B tunnel".to_owned(),
                    ));
                }
                Ok::<_, sqlx::Error>((profiles, enrollments, tunnels, certificates, dreams))
            })
            .await
            .map_err(|error| format!("workspace A visibility: {error}"))?;
        if visible != (1, 1, 1, 1, 1) {
            return Err(format!("unexpected workspace A visibility: {visible:?}"));
        }

        for statement in [
            (
                "INSERT INTO user_profiles (id, workspace_id, relationship) \
                 VALUES ($1, $2, 'external')",
                unique("uprof_cross"),
                ws_b.clone(),
            ),
            (
                "INSERT INTO tunnels \
                 (id, workspace_id, domain, token_id, token_nonce, token_ciphertext) \
                 VALUES ($1, $2, $3, 'ttok_cross', '\\x07'::bytea, '\\x0809'::bytea)",
                unique("tnl_cross"),
                ws_b.clone(),
            ),
            (
                "INSERT INTO dreams (id, workspace_id, inputs, model) \
                 VALUES ($1, $2, '[]'::jsonb, '{}'::jsonb)",
                unique("drm_cross"),
                ws_b.clone(),
            ),
        ] {
            let cross = app_store
                .with_workspace_context(ws_a.as_str(), async {
                    let mut query = sqlx::query(statement.0);
                    query = match statement.0 {
                        s if s.starts_with("INSERT INTO tunnels") => query
                            .bind(&statement.1)
                            .bind(&statement.2)
                            .bind(unique("cross.tunnels.runtide.internal")),
                        _ => query.bind(&statement.1).bind(&statement.2),
                    };
                    query.execute(app_store.pool()).await
                })
                .await
                .expect_err("cross-workspace insert must fail RLS");
            if !rls::is_rls_violation(&cross) {
                return Err(format!("expected RLS violation, got {cross:?}"));
            }
        }

        let cross_update = app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query("UPDATE tunnels SET display_name = 'hacked' WHERE id = $1")
                    .bind(&tunnel_a)
                    .execute(app_store.pool())
                    .await
            })
            .await
            .map_err(|error| format!("cross update: {error}"))?;
        if cross_update.rows_affected() != 0 {
            return Err("workspace B cross-updated workspace A tunnel".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("extended resource RLS behavior");
}

#[tokio::test]
async fn tunnel_tokens_are_encrypted_rotate_with_dek_and_certificates_enforce_cap() {
    let database_url = database_url();
    let store = Store::connect(&database_url).await.expect("connect");
    store.migrate().await.expect("migrate");
    let workspace_id = unique("ws_extended_resources_tunnel");
    let workspace_name = workspace_id.clone();
    store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
                .bind(&workspace_id)
                .bind(&workspace_name)
                .execute(store.pool())
                .await
        })
        .await
        .expect("insert workspace");
    let kms = LocalKms::new("extended-resource-test-master-key");
    let tunnel_id = unique("tnl");
    let token_id = unique("ttok");
    let token = generate_tunnel_token().expect("token");
    store
        .with_workspace_context(workspace_id.as_str(), async {
            store
                .create_tunnel(
                    &tunnel_id,
                    &workspace_id,
                    &format!("{}.tunnels.runtide.internal", unique("domain")),
                    Some("Primary"),
                    &token_id,
                    &token,
                    &kms,
                    "test",
                )
                .await
                .expect("create tunnel");
            let (nonce, ciphertext): (Vec<u8>, Vec<u8>) = sqlx::query_as(
                "SELECT token_nonce, token_ciphertext FROM tunnels \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&tunnel_id)
            .fetch_one(store.pool())
            .await
            .expect("load ciphertext");
            assert_eq!(nonce.len(), 12);
            assert!(
                !ciphertext.windows(token.len()).any(|window| window == token.as_bytes()),
                "stored tunnel token ciphertext must not contain plaintext"
            );
            assert_ne!(ciphertext, token.as_bytes());

            let revealed = store
                .reveal_tunnel_token(&workspace_id, &tunnel_id, &kms, "test")
                .await
                .expect("reveal");
            assert_eq!(revealed.id, token_id);
            assert_eq!(revealed.token, token);

            let metadata = store
                .rotate_workspace_dek(&workspace_id, &kms)
                .await
                .expect("rotate DEK");
            assert_eq!(metadata.dek_version, 2);
            let (rotated_nonce, rotated_ciphertext): (Vec<u8>, Vec<u8>) = sqlx::query_as(
                "SELECT token_nonce, token_ciphertext FROM tunnels \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&workspace_id)
            .bind(&tunnel_id)
            .fetch_one(store.pool())
            .await
            .expect("load rotated ciphertext");
            assert_ne!(rotated_nonce, nonce);
            assert_ne!(rotated_ciphertext, ciphertext);
            let revealed_after = store
                .reveal_tunnel_token(&workspace_id, &tunnel_id, &kms, "test")
                .await
                .expect("reveal after DEK rotation");
            assert_eq!(revealed_after.token, token);

            let rotated_id = unique("ttok");
            let rotated_token = generate_tunnel_token().expect("rotated token");
            let secret = store
                .rotate_tunnel_token(
                    &workspace_id,
                    &tunnel_id,
                    &rotated_id,
                    &rotated_token,
                    Some("scheduled rotation"),
                    &kms,
                    "test",
                )
                .await
                .expect("rotate token");
            assert_eq!(secret.id, rotated_id);
            assert_eq!(secret.token, rotated_token);
            let revealed = store
                .reveal_tunnel_token(&workspace_id, &tunnel_id, &kms, "test")
                .await
                .expect("reveal rotated");
            assert_eq!(revealed.id, rotated_id);
            assert_eq!(revealed.token, rotated_token);
            let audit_reason: Option<String> = sqlx::query_scalar(
                "SELECT details->>'reason' FROM audit_log \
                 WHERE workspace_id = $1 AND action = 'tunnel.rotate_token' \
                 ORDER BY id DESC LIMIT 1",
            )
            .bind(&workspace_id)
            .fetch_one(store.pool())
            .await
            .expect("audit reason");
            assert_eq!(audit_reason.as_deref(), Some("scheduled rotation"));

            let fingerprint = "b".repeat(64);
            for index in 0..2 {
                store
                    .create_tunnel_certificate(
                        &unique("tcrt"),
                        &workspace_id,
                        &tunnel_id,
                        &NewTunnelCertificate {
                            ca_certificate_pem: "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----",
                            fingerprint: &fingerprint,
                            expires_at: None,
                        },
                        "test",
                    )
                    .await
                    .unwrap_or_else(|error| panic!("create certificate {index}: {error}"));
            }
            let third = store
                .create_tunnel_certificate(
                    &unique("tcrt"),
                    &workspace_id,
                    &tunnel_id,
                    &NewTunnelCertificate {
                        ca_certificate_pem: "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----",
                        fingerprint: &fingerprint,
                        expires_at: None,
                    },
                    "test",
                )
                .await;
            assert!(matches!(third, Err(ma_store::StoreError::Conflict(_))));

            let archived = store
                .archive_tunnel(&workspace_id, &tunnel_id, "test")
                .await
                .expect("archive tunnel");
            assert!(archived.archived_at.is_some());
            let active_certificates: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM tunnel_certificates \
                 WHERE workspace_id = $1 AND tunnel_id = $2 AND archived_at IS NULL",
            )
            .bind(&workspace_id)
            .bind(&tunnel_id)
            .fetch_one(store.pool())
            .await
            .expect("count active certificates");
            assert_eq!(active_certificates, 0);
            let reveal_archived = store
                .reveal_tunnel_token(&workspace_id, &tunnel_id, &kms, "test")
                .await;
            assert!(matches!(
                reveal_archived,
                Err(ma_store::StoreError::Conflict(_))
            ));
        })
        .await;
}

#[tokio::test]
async fn enrollment_functions_resolve_by_hash_under_application_role() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_enroll_app").await;
    let (role_name, role_password) = rls::role_identity("runtide_enroll_app");
    let outcome = support::db::guard::<(), String, _>(async {
        let temp_admin = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let workspace_id = unique("ws_enroll");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace_id)
            .execute(temp_admin.pool())
            .await
            .map_err(|error| format!("seed workspace: {error}"))?;
        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;
        let profile_id = unique("uprof_enroll");
        let token_hash = vec![0x5A_u8; 32];
        app_store
            .with_workspace_context(workspace_id.as_str(), async {
                sqlx::query(
                    "INSERT INTO user_profiles \
                     (id, workspace_id, external_id, name, relationship, metadata) \
                     VALUES ($1, $2, 'ext_enroll', 'Enroll User', 'external', \
                             '{\"team\":\"ops\"}'::jsonb)",
                )
                .bind(&profile_id)
                .bind(&workspace_id)
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO user_profile_enrollment_urls \
                     (id, workspace_id, user_profile_id, token_hash, expires_at) \
                     VALUES ($1, $2, $3, $4, now() + interval '1 hour')",
                )
                .bind(unique("upe_enroll"))
                .bind(&workspace_id)
                .bind(&profile_id)
                .bind(&token_hash)
                .execute(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>(())
            })
            .await
            .map_err(|error| format!("seed enrollment under app role: {error}"))?;

        let direct: i64 = sqlx::query_scalar("SELECT count(*) FROM user_profile_enrollment_urls")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| format!("no-context count: {error}"))?;
        if direct != 0 {
            return Err(format!("unset RLS context saw {direct} enrollment rows"));
        }

        let pending = app_store
            .lookup_user_profile_enrollment(&token_hash)
            .await
            .map_err(|error| format!("lookup under app role: {error}"))?;
        if pending.user_profile_id != profile_id
            || pending.external_id.as_deref() != Some("ext_enroll")
            || pending.relationship != "external"
        {
            return Err(format!("unexpected pending enrollment: {pending:?}"));
        }

        let completed = app_store
            .complete_user_profile_enrollment(&token_hash)
            .await
            .map_err(|error| format!("complete under app role: {error}"))?;
        if completed.user_profile_id != profile_id {
            return Err(format!("unexpected completion: {completed:?}"));
        }
        let repeated = app_store
            .complete_user_profile_enrollment(&token_hash)
            .await;
        if !matches!(repeated, Err(ma_store::StoreError::NotFound)) {
            return Err(format!("repeat completion must be not found: {repeated:?}"));
        }
        let audit_count: i64 = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM audit_log \
             WHERE workspace_id = $1 AND action = 'user_profile.enrollment.complete'",
        )
        .bind(&workspace_id)
        .fetch_one(temp_admin.pool())
        .await
        .map_err(|error| format!("audit count: {error}"))?;
        if audit_count != 1 {
            return Err(format!(
                "expected one completion audit row, got {audit_count}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("enrollment functions under application role");
}
