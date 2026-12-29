// SPDX-License-Identifier: Apache-2.0

use ma_store::identity_global::derive_user_id;
use ma_store::{Store, StoreError};

use super::{
    FIXTURE_ISSUER, FIXTURE_SUBJECT, FIXTURE_USER_ID, LegacyPrincipal, assert_pg_message,
    insert_invitation, insert_legacy_workspace, insert_membership, insert_principal, insert_role,
    insert_workspace,
};
use crate::support::db::{
    connect_migrated, create_temp_database, database_url, drop_temp_database, unique,
    with_temp_database,
};
use crate::support::rls;

const T1: &str = "2026-01-01T00:00:00Z";
const T2: &str = "2026-01-02T00:00:00Z";
const T3: &str = "2026-01-03T00:00:00Z";
const T4: &str = "2026-01-04T00:00:00Z";

#[tokio::test]
async fn identity_resolution_creates_only_global_user_and_rejects_collisions() {
    with_temp_database("runtide_identity_resolve", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let workspace = unique("ws_resolve");
        insert_workspace(&store, &workspace).await?;

        let resolved = store
            .resolve_oidc_identity(
                "  https://issuer.example///  ",
                FIXTURE_SUBJECT,
                "Alice Example",
            )
            .await
            .map_err(|error| error.to_string())?;
        if resolved.user_id != FIXTURE_USER_ID || resolved.display_name != "Alice Example" {
            return Err(format!("unexpected resolved identity: {resolved:?}"));
        }
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM users), (SELECT count(*) FROM user_identities), \
                    (SELECT count(*) FROM workspace_memberships), \
                    (SELECT count(*) FROM principals)",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if counts != (1, 1, 0, 0) {
            return Err(format!(
                "first identity resolution must not create workspace state: {counts:?}"
            ));
        }
        let audit_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log")
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if audit_rows != 0 {
            return Err("global identity resolution must not write audit_log".to_owned());
        }

        let again = store
            .resolve_oidc_identity(FIXTURE_ISSUER, FIXTURE_SUBJECT, "Another Name")
            .await
            .map_err(|error| error.to_string())?;
        if again.user_id != FIXTURE_USER_ID || again.display_name != "Alice Example" {
            return Err(format!(
                "existing identity mapping was not trusted: {again:?}"
            ));
        }

        for (issuer, subject) in [
            (
                format!("https://issuer.example{}", '\u{1}'),
                "alice".to_owned(),
            ),
            (FIXTURE_ISSUER.to_owned(), "   ".to_owned()),
        ] {
            match store
                .resolve_oidc_identity(&issuer, &subject, "Invalid")
                .await
            {
                Err(StoreError::Invalid(_)) => {}
                other => return Err(format!("invalid identity input must be Invalid: {other:?}")),
            }
        }

        let custom_user = unique("usr_seeded");
        sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'Seeded Eve')")
            .bind(&custom_user)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "INSERT INTO user_identities (user_id, issuer, subject) \
             VALUES ($1, 'https://issuer.example', 'eve')",
        )
        .bind(&custom_user)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let eve = store
            .resolve_oidc_identity("https://issuer.example", "eve", "Ignored")
            .await
            .map_err(|error| error.to_string())?;
        if eve.user_id != custom_user || eve.display_name != "Seeded Eve" {
            return Err(format!(
                "stored mapping must be trusted over derivation: {eve:?}"
            ));
        }

        let orphan_issuer = "https://orphan.example";
        let orphan_subject = "bob";
        let orphan_id = derive_user_id(orphan_issuer, orphan_subject);
        sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'Seeded Orphan')")
            .bind(&orphan_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        match store
            .resolve_oidc_identity(orphan_issuer, orphan_subject, "Bob")
            .await
        {
            Err(StoreError::Conflict(message)) if message.contains("collides") => {}
            other => return Err(format!("orphan user row must fail loudly: {other:?}")),
        }

        let collision_issuer = "https://collision.example";
        let collision_subject = "carol";
        let collision_id = derive_user_id(collision_issuer, collision_subject);
        sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'Owned Elsewhere')")
            .bind(&collision_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "INSERT INTO user_identities (user_id, issuer, subject) \
             VALUES ($1, 'https://other.example', 'other-subject')",
        )
        .bind(&collision_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        match store
            .resolve_oidc_identity(collision_issuer, collision_subject, "Carol")
            .await
        {
            Err(StoreError::Conflict(message)) if message.contains("collides") => {}
            other => return Err(format!("derived-id collision must fail loudly: {other:?}")),
        }
        let failed_identities: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM user_identities \
             WHERE issuer IN ('https://orphan.example', 'https://collision.example')",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if failed_identities != 0 {
            return Err("failed identity resolution must not persist mappings".to_owned());
        }
        let memberships: i64 = sqlx::query_scalar("SELECT count(*) FROM workspace_memberships")
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if memberships != 0 {
            return Err("identity resolution must never create memberships".to_owned());
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn concurrent_identity_resolution_converges_on_one_user() {
    with_temp_database("runtide_identity_concurrent", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let (first, second) = tokio::join!(
            store.resolve_oidc_identity(" https://issuer.example/ ", FIXTURE_SUBJECT, "Alice"),
            store.resolve_oidc_identity(FIXTURE_ISSUER, FIXTURE_SUBJECT, "Alice"),
        );
        let first = first.map_err(|error| format!("first resolve: {error}"))?;
        let second = second.map_err(|error| format!("second resolve: {error}"))?;
        if first.user_id != FIXTURE_USER_ID || second.user_id != FIXTURE_USER_ID {
            return Err(format!(
                "concurrent resolutions diverged: {first:?} {second:?}"
            ));
        }
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM users), (SELECT count(*) FROM user_identities), \
                    (SELECT count(*) FROM workspace_memberships)",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if counts != (1, 1, 0) {
            return Err(format!(
                "concurrent identity resolution counts wrong: {counts:?}"
            ));
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn member_list_uses_only_the_rls_guc_and_returns_active_members() {
    with_temp_database("runtide_member_list", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let ws_a = unique("ws_members_a");
        let ws_b = unique("ws_members_b");
        insert_workspace(&store, &ws_a).await?;
        insert_workspace(&store, &ws_b).await?;
        let alice = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "alice", "Alice Global")
            .await
            .map_err(|error| error.to_string())?;
        let bob = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "bob", "Bob Global")
            .await
            .map_err(|error| error.to_string())?;
        let carol = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "carol", "Carol Global")
            .await
            .map_err(|error| error.to_string())?;
        let dave = store
            .resolve_oidc_identity(FIXTURE_ISSUER, "dave", "Dave Global")
            .await
            .map_err(|error| error.to_string())?;

        let prin_alice = unique("prin_members_alice");
        let prin_bob = unique("prin_members_bob");
        let prin_carol = unique("prin_members_carol");
        let prin_dave = unique("prin_members_dave");
        let prin_alice_b = unique("prin_members_alice_b");
        for (id, workspace, subject, display, disabled_at, roles) in [
            (
                &prin_alice,
                &ws_a,
                "alice",
                "Principal Alice",
                None,
                vec!["developer"],
            ),
            (
                &prin_bob,
                &ws_a,
                "bob",
                "Principal Bob",
                None,
                vec!["admin", "viewer"],
            ),
            (
                &prin_carol,
                &ws_a,
                "carol",
                "Principal Carol",
                None,
                vec!["viewer"],
            ),
            (
                &prin_dave,
                &ws_a,
                "dave",
                "Principal Dave",
                Some(T4),
                vec!["viewer"],
            ),
            (
                &prin_alice_b,
                &ws_b,
                "alice",
                "Principal Alice B",
                None,
                vec!["viewer"],
            ),
        ] {
            insert_principal(
                &store,
                LegacyPrincipal {
                    id,
                    workspace_id: workspace,
                    kind: "user",
                    display_name: display,
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: Some(subject),
                    created_at: Some(T1),
                    disabled_at,
                },
            )
            .await?;
            for role in roles {
                insert_role(&store, workspace, id, role).await?;
            }
        }
        for (workspace, user_id, principal_id, created, joined, removed) in [
            (&ws_a, &alice.user_id, &prin_alice, T1, T1, None),
            (&ws_a, &bob.user_id, &prin_bob, T1, T2, None),
            (&ws_a, &carol.user_id, &prin_carol, T1, T1, Some(T3)),
            (&ws_a, &dave.user_id, &prin_dave, T1, T1, None),
            (&ws_b, &alice.user_id, &prin_alice_b, T1, T1, None),
        ] {
            insert_membership(
                &store,
                workspace,
                user_id,
                principal_id,
                Some(created),
                Some(joined),
                removed,
            )
            .await?;
        }

        let members_a = store
            .list_workspace_members(&ws_a)
            .await
            .map_err(|error| error.to_string())?;
        if members_a.len() != 2 {
            return Err(format!(
                "expected two active ws_a members, got {members_a:?}"
            ));
        }
        let first = &members_a[0];
        let second = &members_a[1];
        if first.user_id != alice.user_id
            || first.principal_id != prin_alice
            || first.display_name != "Alice Global"
            || first.email.is_some()
            || first.roles != vec!["developer".to_owned()]
            || first.status != "active"
            || first.created_at != first.joined_at
        {
            return Err(format!("unexpected first member row: {first:?}"));
        }
        if second.user_id != bob.user_id
            || second.principal_id != prin_bob
            || second.display_name != "Bob Global"
            || second.roles != vec!["admin".to_owned(), "viewer".to_owned()]
            || second.created_at == second.joined_at
            || first.joined_at >= second.joined_at
        {
            return Err(format!("unexpected second member row: {second:?}"));
        }

        let members_b = store
            .list_workspace_members(&ws_b)
            .await
            .map_err(|error| error.to_string())?;
        if members_b.len() != 1
            || members_b[0].user_id != alice.user_id
            || members_b[0].principal_id != prin_alice_b
            || members_b[0].roles != vec!["viewer".to_owned()]
        {
            return Err(format!("unexpected ws_b members: {members_b:?}"));
        }

        let pronargs: i16 = sqlx::query_scalar(
            "SELECT pronargs FROM pg_proc \
             WHERE oid = to_regprocedure('runtide_workspace_member_list()')",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if pronargs != 0 {
            return Err("member-list projection must take no workspace argument".to_owned());
        }
        assert_pg_message(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM runtide_workspace_member_list()")
                .fetch_one(store.pool())
                .await,
            "workspace context is required",
            "member list without GUC",
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn new_tables_isolate_workspaces_under_application_role() {
    let base_admin = Store::connect(&database_url())
        .await
        .expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_identity_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_identity_rls_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let admin = connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        rls::create_role(
            &admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let ws_a = unique("ws_identity_rls_a");
        let ws_b = unique("ws_identity_rls_b");
        let ws_c = unique("ws_identity_rls_c");
        let canon_a = insert_legacy_workspace(&admin, &ws_a, &["owner"]).await?;
        let canon_b = insert_legacy_workspace(&admin, &ws_b, &["owner"]).await?;
        let canon_c = insert_legacy_workspace(&admin, &ws_c, &["owner"]).await?;
        let alice = admin
            .resolve_oidc_identity(FIXTURE_ISSUER, "alice", "Alice RLS")
            .await
            .map_err(|error| error.to_string())?;
        let prin_a = unique("prin_identity_rls_a");
        let prin_b = unique("prin_identity_rls_b");
        for (id, workspace) in [(&prin_a, &ws_a), (&prin_b, &ws_b)] {
            insert_principal(
                &admin,
                LegacyPrincipal {
                    id,
                    workspace_id: workspace,
                    kind: "user",
                    display_name: "Alice RLS",
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: Some("alice"),
                    created_at: Some(T1),
                    disabled_at: None,
                },
            )
            .await?;
            insert_role(&admin, workspace, id, "developer").await?;
            insert_membership(&admin, workspace, &alice.user_id, id, Some(T1), Some(T1), None)
                .await?;
        }
        let invt_a = unique("invt_identity_rls_a");
        let invt_b = unique("invt_identity_rls_b");
        insert_invitation(
            &admin,
            &invt_a,
            &ws_a,
            "developer",
            &canon_a,
            &unique("hash_rls_a").into_bytes(),
        )
        .await?;
        insert_invitation(
            &admin,
            &invt_b,
            &ws_b,
            "developer",
            &canon_b,
            &unique("hash_rls_b").into_bytes(),
        )
        .await?;
        admin.pool().close().await;

        let app_store = rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?)
            .await?;
        let blind: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM workspace_memberships), \
                    (SELECT count(*) FROM workspace_invitations)",
        )
        .fetch_one(app_store.pool())
        .await
        .map_err(|error| format!("blind app counts: {error}"))?;
        if blind != (0, 0) {
            return Err(format!("unset context must match no rows, got {blind:?}"));
        }

        for (own, foreign_principal, foreign_invitation) in [
            (&ws_a, &prin_b, &invt_b),
            (&ws_b, &prin_a, &invt_a),
        ] {
            let visible: (i64, i64, i64) = app_store
                .with_workspace_context(own.as_str(), async {
                    let counts: (i64, i64, i64) = sqlx::query_as(
                        "SELECT (SELECT count(*) FROM workspace_memberships), \
                                (SELECT count(*) FROM workspace_invitations), \
                                (SELECT count(*) FROM workspace_memberships WHERE principal_id = $1)",
                    )
                    .bind(foreign_principal)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    Ok::<_, String>(counts)
                })
                .await?;
            if visible != (1, 1, 0) || visible.2 != 0 {
                return Err(format!("workspace {own} saw foreign rows: {visible:?}"));
            }
            let foreign_invitation_visible: i64 = app_store
                .with_workspace_context(own.as_str(), async {
                    sqlx::query_scalar(
                        "SELECT count(*) FROM workspace_invitations WHERE id = $1",
                    )
                    .bind(foreign_invitation)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())
                })
                .await?;
            if foreign_invitation_visible != 0 {
                return Err("foreign invitation was visible under another workspace".to_owned());
            }
        }

        let cross_membership = app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query(
                    "INSERT INTO workspace_memberships \
                     (workspace_id, user_id, principal_id) VALUES ($1, $2, $3)",
                )
                .bind(&ws_c)
                .bind(&alice.user_id)
                .bind(&canon_c)
                .execute(app_store.pool())
                .await
            })
            .await;
        match cross_membership {
            Err(error) if rls::is_rls_violation(&error) => {}
            other => {
                return Err(format!(
                    "cross-workspace membership insert must violate RLS, got {other:?}"
                ));
            }
        }
        let cross_invitation = app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query(
                    "INSERT INTO workspace_invitations \
                     (id, workspace_id, role, token_hash, created_by_principal_id, \
                      created_by_display_name, expires_at) \
                     VALUES ($1, $2, 'developer', $3, $4, 'Cross', now())",
                )
                .bind(unique("invt_cross_rls"))
                .bind(&ws_c)
                .bind(unique("hash_cross_rls").into_bytes())
                .bind(&canon_c)
                .execute(app_store.pool())
                .await
            })
            .await;
        match cross_invitation {
            Err(error) if rls::is_rls_violation(&error) => {}
            other => {
                return Err(format!(
                    "cross-workspace invitation insert must violate RLS, got {other:?}"
                ));
            }
        }

        let members = app_store
            .list_workspace_members(&ws_a)
            .await
            .map_err(|error| format!("app member list: {error}"))?;
        if members.len() != 1 || members[0].principal_id != prin_a {
            return Err(format!("app role member-list projection wrong: {members:?}"));
        }
        app_store.pool().close().await;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    let _ = sqlx::query(&format!("DROP ROLE \"{role_name}\""))
        .execute(base_admin.pool())
        .await;
    outcome.expect("new workspace table RLS isolation");
}
