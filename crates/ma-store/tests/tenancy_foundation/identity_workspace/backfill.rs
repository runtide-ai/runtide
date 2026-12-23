// SPDX-License-Identifier: Apache-2.0

use ma_store::Store;
use ma_store::identity_global::derive_user_id;

use super::fixtures::insert_api_key;
use super::{
    FIXTURE_ISSUER, FIXTURE_SUBJECT, FIXTURE_USER_ID, LegacyPrincipal, insert_legacy_workspace,
    insert_principal, insert_role,
};
use crate::support::db::{apply_migration, apply_migrations_through, unique, with_temp_database};

const T1: &str = "2026-01-01T00:00:00Z";
const T2: &str = "2026-01-02T00:00:00Z";
const T4: &str = "2026-01-04T00:00:00Z";

/// Fixture helper: calls the pre-0056 legacy JIT helper to simulate a mapped
/// human principal created between migrations 0054/0055 and the 0056 cutover.
async fn call_legacy_jit(
    store: &Store,
    new_principal_id: &str,
    workspace_id: &str,
    issuer: &str,
    subject: &str,
    display_name: &str,
) -> Result<Option<(String, String, String)>, String> {
    sqlx::query_as(
        "SELECT principal_id, display_name, role \
         FROM runtide_oidc_principal($1, $2, $3, $4, $5)",
    )
    .bind(new_principal_id)
    .bind(workspace_id)
    .bind(issuer)
    .bind(subject)
    .bind(display_name)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())
}

#[tokio::test]
async fn migration_0054_backfills_global_identity_memberships_and_canonical_owner() {
    with_temp_database("runtide_0054_backfill", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 53).await?;

        let ws_a = unique("ws_legacy_a");
        let ws_b = unique("ws_legacy_b");
        let ws_c = unique("ws_legacy_c");
        let canon_a = insert_legacy_workspace(&store, &ws_a, &["developer"]).await?;
        let canon_b = insert_legacy_workspace(&store, &ws_b, &["owner"]).await?;
        let canon_c = insert_legacy_workspace(&store, &ws_c, &["owner"]).await?;

        let prin_a = unique("prin_legacy_a");
        let prin_b = unique("prin_legacy_b");
        let prin_unmapped = unique("prin_legacy_unmapped");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &prin_a,
                workspace_id: &ws_a,
                kind: "user",
                display_name: "Alice A",
                identity_provider: Some("  https://issuer.example/ "),
                external_subject: Some(" alice "),
                created_at: Some(T1),
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &ws_a, &prin_a, "developer").await?;
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &prin_b,
                workspace_id: &ws_b,
                kind: "user",
                display_name: "Alice Latest B",
                identity_provider: Some(FIXTURE_ISSUER),
                external_subject: Some(FIXTURE_SUBJECT),
                created_at: Some(T2),
                disabled_at: Some(T4),
            },
        )
        .await?;
        insert_role(&store, &ws_b, &prin_b, "admin").await?;
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &prin_unmapped,
                workspace_id: &ws_c,
                kind: "user",
                display_name: "Legacy Unmapped",
                identity_provider: None,
                external_subject: None,
                created_at: Some(T1),
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &ws_c, &prin_unmapped, "viewer").await?;

        let key_a = unique("key_legacy_a");
        let key_unmapped = unique("key_legacy_unmapped");
        insert_api_key(&store, &key_a, &ws_a, &prin_a).await?;
        insert_api_key(&store, &key_unmapped, &ws_c, &prin_unmapped).await?;
        sqlx::query(
            "INSERT INTO audit_log \
             (workspace_id, actor, action, resource_type, resource_id, outcome) \
             VALUES ($1, $2, 'principal.create', 'principal', $2, 'success')",
        )
        .bind(&ws_c)
        .bind(&prin_unmapped)
        .execute(store.pool())
        .await
        .map_err(|error| format!("insert legacy audit: {error}"))?;

        apply_migration(&store, 54).await?;
        verify_backfill(
            &store,
            &BackfillFixture {
                ws_a,
                ws_b,
                ws_c,
                canon_a,
                canon_b,
                canon_c,
                prin_a,
                prin_b,
                prin_unmapped,
                key_a,
                key_unmapped,
            },
        )
        .await
    })
    .await;
}

struct BackfillFixture {
    ws_a: String,
    ws_b: String,
    ws_c: String,
    canon_a: String,
    canon_b: String,
    canon_c: String,
    prin_a: String,
    prin_b: String,
    prin_unmapped: String,
    key_a: String,
    key_unmapped: String,
}

async fn verify_backfill(store: &Store, fixture: &BackfillFixture) -> Result<(), String> {
    if derive_user_id(FIXTURE_ISSUER, FIXTURE_SUBJECT) != FIXTURE_USER_ID {
        return Err("Rust/SQL fixture constant drift".to_owned());
    }
    let user: Option<(String, Option<String>, bool, bool)> = sqlx::query_as(
        "SELECT display_name, email, \
                created_at = $2::timestamptz, updated_at = $3::timestamptz \
         FROM users WHERE id = $1",
    )
    .bind(FIXTURE_USER_ID)
    .bind(T1)
    .bind(T2)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if user != Some(("Alice Latest B".to_owned(), None, true, true)) {
        return Err(format!("unexpected global user backfill: {user:?}"));
    }
    let users_count: i64 = sqlx::query_scalar("SELECT count(*) FROM users")
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    if users_count != 1 {
        return Err(format!("expected one global user, got {users_count}"));
    }
    let identity: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT user_id, issuer, subject FROM user_identities ORDER BY issuer, subject",
    )
    .fetch_all(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if identity
        != vec![(
            FIXTURE_USER_ID.to_owned(),
            FIXTURE_ISSUER.to_owned(),
            FIXTURE_SUBJECT.to_owned(),
        )]
    {
        return Err(format!("unexpected identity mapping: {identity:?}"));
    }
    let issuers = store
        .list_user_identity_issuers()
        .await
        .map_err(|error| error.to_string())?;
    if issuers != vec![FIXTURE_ISSUER.to_owned()] {
        return Err(format!("unexpected migrated issuer list: {issuers:?}"));
    }

    let principal_a: (String, Option<String>, Option<String>, bool) = sqlx::query_as(
        "SELECT kind, identity_provider, external_subject, disabled_at IS NULL \
         FROM principals WHERE id = $1",
    )
    .bind(&fixture.prin_a)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if principal_a
        != (
            "user".to_owned(),
            Some(FIXTURE_ISSUER.to_owned()),
            Some(FIXTURE_SUBJECT.to_owned()),
            true,
        )
    {
        return Err(format!(
            "unexpected normalized principal A: {principal_a:?}"
        ));
    }
    let principal_b: (String, Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT kind, identity_provider, external_subject, disabled_at::text \
         FROM principals WHERE id = $1",
    )
    .bind(&fixture.prin_b)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if principal_b.0 != "user"
        || principal_b.1.as_deref() != Some(FIXTURE_ISSUER)
        || principal_b.2.as_deref() != Some(FIXTURE_SUBJECT)
        || principal_b.3.is_none()
    {
        return Err(format!("unexpected disabled principal B: {principal_b:?}"));
    }
    let unmapped: (String, bool, bool) = sqlx::query_as(
        "SELECT kind, identity_provider IS NULL, external_subject IS NULL \
         FROM principals WHERE id = $1",
    )
    .bind(&fixture.prin_unmapped)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if unmapped != ("service_account".to_owned(), true, true) {
        return Err(format!(
            "unmapped kind=user must normalize to service_account: {unmapped:?}"
        ));
    }

    let membership_a: Option<(String, bool, bool, bool)> = sqlx::query_as(
        "SELECT principal_id, \
                created_at = $3::timestamptz, joined_at = $3::timestamptz, \
                removed_at IS NULL \
         FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2",
    )
    .bind(&fixture.ws_a)
    .bind(FIXTURE_USER_ID)
    .bind(T1)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if membership_a != Some((fixture.prin_a.clone(), true, true, true)) {
        return Err(format!("unexpected active membership A: {membership_a:?}"));
    }
    let membership_b: Option<(String, bool, bool, bool)> = sqlx::query_as(
        "SELECT principal_id, \
                created_at = $3::timestamptz, joined_at = $3::timestamptz, \
                removed_at = $4::timestamptz \
         FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2",
    )
    .bind(&fixture.ws_b)
    .bind(FIXTURE_USER_ID)
    .bind(T2)
    .bind(T4)
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if membership_b != Some((fixture.prin_b.clone(), true, true, true)) {
        return Err(format!(
            "unexpected disabled membership B: {membership_b:?}"
        ));
    }
    let ws_c_memberships: i64 =
        sqlx::query_scalar("SELECT count(*) FROM workspace_memberships WHERE workspace_id = $1")
            .bind(&fixture.ws_c)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
    if ws_c_memberships != 0 {
        return Err("unmapped legacy user must not create a membership".to_owned());
    }
    let ws_a_human_owners: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM workspace_memberships m \
         JOIN principals p \
           ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
         JOIN principal_roles r \
           ON r.workspace_id = m.workspace_id AND r.principal_id = p.id \
         WHERE m.workspace_id = $1 AND m.removed_at IS NULL \
           AND p.kind = 'user' AND p.disabled_at IS NULL AND r.role = 'owner'",
    )
    .bind(&fixture.ws_a)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if ws_a_human_owners != 0 {
        return Err(
            "legacy zero-human-owner workspace must migrate without inventing owners".to_owned(),
        );
    }

    for (workspace, principal, canonical, expected_roles) in [
        (
            &fixture.ws_a,
            &fixture.prin_a,
            &fixture.canon_a,
            vec!["developer", "owner"],
        ),
        (
            &fixture.ws_b,
            &fixture.prin_b,
            &fixture.canon_b,
            vec!["owner"],
        ),
        (
            &fixture.ws_c,
            &fixture.prin_unmapped,
            &fixture.canon_c,
            vec!["owner"],
        ),
    ] {
        let principal_roles: Vec<String> = sqlx::query_scalar(
            "SELECT role FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 ORDER BY role",
        )
        .bind(workspace)
        .bind(principal)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let canonical_roles: Vec<String> = sqlx::query_scalar(
            "SELECT role FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 ORDER BY role",
        )
        .bind(workspace)
        .bind(canonical)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let expected_canonical: Vec<String> = expected_roles
            .iter()
            .map(|role| (*role).to_owned())
            .collect();
        if canonical_roles != expected_canonical {
            return Err(format!(
                "unexpected canonical roles for workspace {workspace}: {canonical_roles:?}"
            ));
        }
        if workspace == &fixture.ws_a {
            if principal_roles != vec!["developer".to_owned()] {
                return Err(format!(
                    "legacy principal roles changed: {principal_roles:?}"
                ));
            }
        } else if workspace == &fixture.ws_b {
            if principal_roles != vec!["admin".to_owned()] {
                return Err(format!(
                    "legacy principal roles changed: {principal_roles:?}"
                ));
            }
        } else if principal_roles != vec!["viewer".to_owned()] {
            return Err(format!(
                "legacy unmapped roles changed: {principal_roles:?}"
            ));
        }
    }
    for (key_id, workspace, principal) in [
        (&fixture.key_a, &fixture.ws_a, &fixture.prin_a),
        (&fixture.key_unmapped, &fixture.ws_c, &fixture.prin_unmapped),
    ] {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM api_keys \
             WHERE id = $1 AND workspace_id = $2 AND principal_id = $3",
        )
        .bind(key_id)
        .bind(workspace)
        .bind(principal)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if count != 1 {
            return Err(format!("legacy api key {key_id} was not preserved"));
        }
    }
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_log \
         WHERE workspace_id = $1 AND actor = $2 \
           AND resource_type = 'principal' AND resource_id = $2",
    )
    .bind(&fixture.ws_c)
    .bind(&fixture.prin_unmapped)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if audit_count != 1 {
        return Err("legacy audit attribution was not preserved".to_owned());
    }
    Ok(())
}

#[tokio::test]
async fn migration_0056_rebackfills_post_0054_jit_principal_and_drops_legacy_jit() {
    with_temp_database("runtide_0056_legacy_jit", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 53).await?;

        let workspace = unique("ws_legacy_jit");
        insert_legacy_workspace(&store, &workspace, &["owner"]).await?;
        let legacy_principal = unique("prin_legacy_jit");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &legacy_principal,
                workspace_id: &workspace,
                kind: "user",
                display_name: "Legacy Alice",
                identity_provider: Some("  https://issuer.example/ "),
                external_subject: Some(" alice "),
                created_at: Some(T1),
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &workspace, &legacy_principal, "developer").await?;

        apply_migration(&store, 54).await?;
        apply_migration(&store, 55).await?;

        let ignored_new_id = unique("prin_jit_should_not_insert");
        let matched = call_legacy_jit(
            &store,
            &ignored_new_id,
            &workspace,
            "  https://issuer.example///  ",
            " alice ",
            "Ignored JIT Name",
        )
        .await?;
        if matched
            != Some((
                legacy_principal.clone(),
                "Legacy Alice".to_owned(),
                "developer".to_owned(),
            ))
        {
            return Err(format!(
                "legacy JIT must hit the normalized backfilled principal: {matched:?}"
            ));
        }
        let human_principals: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM principals WHERE workspace_id = $1 AND kind = 'user'",
        )
        .bind(&workspace)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if human_principals != 1 {
            return Err(format!(
                "legacy JIT created a duplicate human principal: {human_principals}"
            ));
        }

        let fresh_principal = unique("prin_jit_new");
        let provisioned = call_legacy_jit(
            &store,
            &fresh_principal,
            &workspace,
            "  https://issuer.example/  ",
            " bob ",
            "Bob JIT",
        )
        .await?;
        if provisioned
            != Some((
                fresh_principal.clone(),
                "Bob JIT".to_owned(),
                "viewer".to_owned(),
            ))
        {
            return Err(format!(
                "legacy JIT provisioning response wrong: {provisioned:?}"
            ));
        }
        let stored: (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT identity_provider, external_subject FROM principals WHERE id = $1",
        )
        .bind(&fresh_principal)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if stored != (Some(FIXTURE_ISSUER.to_owned()), Some("bob".to_owned())) {
            return Err(format!(
                "legacy JIT must store normalized identity values: {stored:?}"
            ));
        }
        let repeated = call_legacy_jit(
            &store,
            &unique("prin_jit_repeat"),
            &workspace,
            "https://issuer.example/",
            "bob",
            "Bob JIT",
        )
        .await?;
        if repeated.as_ref().map(|row| row.0.as_str()) != Some(fresh_principal.as_str()) {
            return Err(format!(
                "repeated normalized legacy JIT lookup diverged: {repeated:?}"
            ));
        }

        // Applying 0056 re-backfills the post-0054 JIT principal into the
        // global identity model and removes the legacy JIT helper.
        apply_migration(&store, 56).await?;
        let legacy_jit_exists: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NOT NULL",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if legacy_jit_exists {
            return Err("migration 0056 must drop the legacy OIDC JIT helper".to_owned());
        }
        if call_legacy_jit(
            &store,
            &unique("prin_after_drop"),
            &workspace,
            FIXTURE_ISSUER,
            "bob",
            "After Drop",
        )
        .await
        .is_ok()
        {
            return Err("dropped legacy OIDC JIT helper must be uncallable".to_owned());
        }
        let bob_user = derive_user_id(FIXTURE_ISSUER, "bob");
        let bob_membership: Option<(String, String, bool, bool)> = sqlx::query_as(
            "SELECT m.principal_id, m.user_id, m.removed_at IS NULL, p.disabled_at IS NULL \
             FROM workspace_memberships m \
             JOIN principals p \
               ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
             WHERE m.workspace_id = $1 AND m.user_id = $2",
        )
        .bind(&workspace)
        .bind(&bob_user)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if bob_membership != Some((fresh_principal.clone(), bob_user.clone(), true, true)) {
            return Err(format!(
                "post-0054 JIT principal was not re-backfilled: {bob_membership:?}"
            ));
        }
        let bob_identity: Option<String> = sqlx::query_scalar(
            "SELECT user_id FROM user_identities WHERE issuer = $1 AND subject = 'bob'",
        )
        .bind(FIXTURE_ISSUER)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if bob_identity.as_deref() != Some(bob_user.as_str()) {
            return Err(format!(
                "post-0054 JIT identity mapping missing: {bob_identity:?}"
            ));
        }
        let bob_roles: Vec<String> = sqlx::query_scalar(
            "SELECT role FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 ORDER BY role",
        )
        .bind(&workspace)
        .bind(&fresh_principal)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if bob_roles != vec!["viewer".to_owned()] {
            return Err(format!(
                "post-0054 JIT principal roles were not preserved: {bob_roles:?}"
            ));
        }
        let legacy_membership: Option<(String, String)> = sqlx::query_as(
            "SELECT principal_id, user_id FROM workspace_memberships \
             WHERE workspace_id = $1 AND principal_id = $2",
        )
        .bind(&workspace)
        .bind(&legacy_principal)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if legacy_membership.as_ref().map(|row| row.0.as_str()) != Some(legacy_principal.as_str())
            || legacy_membership
                .as_ref()
                .map(|row| row.1.as_str())
                != Some(FIXTURE_USER_ID)
        {
            return Err(format!(
                "0054 backfilled membership changed during 0056: {legacy_membership:?}"
            ));
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn migration_0056_reconciles_disabled_history_and_active_membership() {
    with_temp_database("runtide_0056_disabled_history", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 53).await?;
        let workspace = unique("ws_legacy_jit_priority");
        insert_legacy_workspace(&store, &workspace, &["owner"]).await?;
        let disabled_only_workspace = unique("ws_legacy_jit_disabled_only");
        insert_legacy_workspace(&store, &disabled_only_workspace, &["owner"]).await?;
        apply_migration(&store, 54).await?;
        apply_migration(&store, 55).await?;

        let disabled_old = unique("prin_jit_disabled_old");
        let disabled_latest = unique("prin_jit_disabled_latest");
        let active = unique("prin_jit_active");
        for (id, display_name, created_at, disabled_at, role) in [
            (
                disabled_old.as_str(),
                "Disabled Alice Old",
                T1,
                Some(T2),
                "viewer",
            ),
            (
                disabled_latest.as_str(),
                "Disabled Alice Latest",
                T2,
                Some(T4),
                "admin",
            ),
            (
                active.as_str(),
                "Active Alice",
                "2026-01-03T00:00:00Z",
                None,
                "developer",
            ),
        ] {
            insert_principal(
                &store,
                LegacyPrincipal {
                    id,
                    workspace_id: &workspace,
                    kind: "user",
                    display_name,
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: Some(FIXTURE_SUBJECT),
                    created_at: Some(created_at),
                    disabled_at,
                },
            )
            .await?;
            insert_role(&store, &workspace, id, role).await?;
        }

        let active_state: (String, Option<String>, Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT display_name, identity_provider, external_subject, disabled_at::text \
                 FROM principals WHERE id = $1",
            )
            .bind(&active)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if active_state
            != (
                "Active Alice".to_owned(),
                Some(FIXTURE_ISSUER.to_owned()),
                Some(FIXTURE_SUBJECT.to_owned()),
                None,
            )
        {
            return Err(format!(
                "active principal changed during legacy JIT lookup: {active_state:?}"
            ));
        }
        let active_roles: Vec<String> = sqlx::query_scalar(
            "SELECT role FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 ORDER BY role",
        )
        .bind(&workspace)
        .bind(&active)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if active_roles != vec!["developer".to_owned()] {
            return Err(format!(
                "active principal roles changed during legacy JIT lookup: {active_roles:?}"
            ));
        }
        for (disabled_id, expected_role) in
            [(&disabled_old, "viewer"), (&disabled_latest, "admin")]
        {
            let disabled_state: (bool, Vec<String>) = sqlx::query_as(
                "SELECT p.disabled_at IS NOT NULL, \
                        ARRAY(SELECT r.role FROM principal_roles r \
                               WHERE r.workspace_id = p.workspace_id \
                                 AND r.principal_id = p.id \
                               ORDER BY r.role) \
                 FROM principals p WHERE p.id = $1",
            )
            .bind(disabled_id)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if disabled_state != (true, vec![expected_role.to_owned()]) {
                return Err(format!(
                    "disabled principal {disabled_id} changed during legacy JIT lookup: {disabled_state:?}"
                ));
            }
        }

        let disabled_only = unique("prin_disabled_only");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &disabled_only,
                workspace_id: &disabled_only_workspace,
                kind: "user",
                display_name: "Only Disabled",
                identity_provider: Some(FIXTURE_ISSUER),
                external_subject: Some(FIXTURE_SUBJECT),
                created_at: Some(T2),
                disabled_at: Some(T4),
            },
        )
        .await?;
        insert_role(&store, &disabled_only_workspace, &disabled_only, "viewer").await?;

        apply_migration(&store, 56).await?;
        let legacy_jit_exists: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NOT NULL",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if legacy_jit_exists {
            return Err("migration 0056 must drop the legacy OIDC JIT helper".to_owned());
        }
        let active_membership: Option<(String, String, bool)> = sqlx::query_as(
            "SELECT principal_id, user_id, removed_at IS NULL \
             FROM workspace_memberships WHERE workspace_id = $1 AND principal_id = $2",
        )
        .bind(&workspace)
        .bind(&active)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let expected_user = derive_user_id(FIXTURE_ISSUER, FIXTURE_SUBJECT);
        if active_membership != Some((active.clone(), expected_user.clone(), true)) {
            return Err(format!(
                "active principal membership not reconciled: {active_membership:?}"
            ));
        }
        let disabled_membership: Option<(String, String, bool)> = sqlx::query_as(
            "SELECT principal_id, user_id, removed_at = $3::timestamptz \
             FROM workspace_memberships WHERE workspace_id = $1 AND principal_id = $2",
        )
        .bind(&disabled_only_workspace)
        .bind(&disabled_only)
        .bind(T4)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if disabled_membership != Some((disabled_only.clone(), expected_user, true)) {
            return Err(format!(
                "disabled principal membership not reconciled: {disabled_membership:?}"
            ));
        }
        Ok(())
    })
    .await;
}
