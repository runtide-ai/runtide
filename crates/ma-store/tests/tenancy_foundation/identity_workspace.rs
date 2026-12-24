// SPDX-License-Identifier: Apache-2.0

//! Migration 0054 identity/workspace-membership schema, backfill, resolver,
//! member-list projection, privilege boundary, and bootstrap topology tests.

#[path = "identity_workspace/backfill.rs"]
mod backfill;
#[path = "identity_workspace/failures.rs"]
mod failures;
#[path = "identity_workspace/fixtures.rs"]
mod fixtures;
#[path = "identity_workspace/guards.rs"]
mod guards;
#[path = "identity_workspace/invitation_concurrency.rs"]
mod invitation_concurrency;
#[path = "identity_workspace/invitations.rs"]
mod invitations;
#[path = "identity_workspace/oidc_cutover.rs"]
mod oidc_cutover;
#[path = "identity_workspace/resolution.rs"]
mod resolution;
#[path = "identity_workspace/security.rs"]
mod security;
#[path = "identity_workspace/workspace.rs"]
mod workspace;

use ma_store::Store;
use ma_store::identity_global::derive_user_id;
use std::fmt::Debug;

use crate::support::db::{connect_migrated, unique, with_temp_database};

pub(super) const FIXTURE_ISSUER: &str = "https://issuer.example";
pub(super) const FIXTURE_SUBJECT: &str = "alice";
pub(super) const FIXTURE_USER_ID: &str = "usr_171b1260116d06f96598af10d2304e26";

pub(super) struct LegacyPrincipal<'a> {
    pub id: &'a str,
    pub workspace_id: &'a str,
    pub kind: &'a str,
    pub display_name: &'a str,
    pub identity_provider: Option<&'a str>,
    pub external_subject: Option<&'a str>,
    pub created_at: Option<&'a str>,
    pub disabled_at: Option<&'a str>,
}

pub(super) async fn insert_workspace(store: &Store, workspace_id: &str) -> Result<(), String> {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("insert workspace {workspace_id}: {error}"))?;
    Ok(())
}

pub(super) async fn canonical_principal_id(
    store: &Store,
    workspace_id: &str,
) -> Result<String, String> {
    ma_store::identity::canonical_workspace_principal_id(store.pool(), workspace_id)
        .await
        .map_err(|error| format!("derive canonical principal id: {error}"))
}

pub(super) async fn try_insert_principal(
    store: &Store,
    principal: &LegacyPrincipal<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO principals \
         (id, organization_id, workspace_id, kind, display_name, \
          identity_provider, external_subject, created_at, disabled_at) \
         VALUES ($1, 'org_default', $2, $3, $4, $5, $6, \
                 COALESCE($7::timestamptz, now()), $8::timestamptz)",
    )
    .bind(principal.id)
    .bind(principal.workspace_id)
    .bind(principal.kind)
    .bind(principal.display_name)
    .bind(principal.identity_provider)
    .bind(principal.external_subject)
    .bind(principal.created_at)
    .bind(principal.disabled_at)
    .execute(store.pool())
    .await?;
    Ok(())
}

pub(super) async fn insert_principal(
    store: &Store,
    principal: LegacyPrincipal<'_>,
) -> Result<(), String> {
    let id = principal.id;
    try_insert_principal(store, &principal)
        .await
        .map_err(|error| format!("insert principal {id}: {error}"))
}

pub(super) async fn insert_role(
    store: &Store,
    workspace_id: &str,
    principal_id: &str,
    role: &str,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO principal_roles (principal_id, workspace_id, role) \
         VALUES ($1, $2, $3) ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
    )
    .bind(principal_id)
    .bind(workspace_id)
    .bind(role)
    .execute(store.pool())
    .await
    .map_err(|error| format!("insert role {role} for {principal_id}: {error}"))?;
    Ok(())
}

pub(super) async fn insert_legacy_workspace(
    store: &Store,
    workspace_id: &str,
    canonical_roles: &[&str],
) -> Result<String, String> {
    insert_workspace(store, workspace_id).await?;
    let principal_id = canonical_principal_id(store, workspace_id).await?;
    insert_principal(
        store,
        LegacyPrincipal {
            id: &principal_id,
            workspace_id,
            kind: "service_account",
            display_name: "Workspace service principal",
            identity_provider: None,
            external_subject: None,
            created_at: None,
            disabled_at: None,
        },
    )
    .await?;
    for role in canonical_roles {
        insert_role(store, workspace_id, &principal_id, role).await?;
    }
    Ok(principal_id)
}

pub(super) async fn try_insert_membership(
    store: &Store,
    workspace_id: &str,
    user_id: &str,
    principal_id: &str,
    created_at: Option<&str>,
    joined_at: Option<&str>,
    removed_at: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO workspace_memberships \
         (workspace_id, user_id, principal_id, created_at, joined_at, removed_at) \
         VALUES ($1, $2, $3, COALESCE($4::timestamptz, now()), \
                 COALESCE($5::timestamptz, now()), $6::timestamptz)",
    )
    .bind(workspace_id)
    .bind(user_id)
    .bind(principal_id)
    .bind(created_at)
    .bind(joined_at)
    .bind(removed_at)
    .execute(store.pool())
    .await?;
    Ok(())
}

pub(super) async fn insert_membership(
    store: &Store,
    workspace_id: &str,
    user_id: &str,
    principal_id: &str,
    created_at: Option<&str>,
    joined_at: Option<&str>,
    removed_at: Option<&str>,
) -> Result<(), String> {
    try_insert_membership(
        store,
        workspace_id,
        user_id,
        principal_id,
        created_at,
        joined_at,
        removed_at,
    )
    .await
    .map_err(|error| format!("insert membership {workspace_id}/{user_id}: {error}"))
}

pub(super) async fn try_insert_invitation(
    store: &Store,
    invitation_id: &str,
    workspace_id: &str,
    role: &str,
    inviter_principal_id: &str,
    token_hash: &[u8],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO workspace_invitations \
         (id, workspace_id, role, token_hash, created_by_principal_id, \
          created_by_display_name, expires_at) \
         VALUES ($1, $2, $3, $4, $5, 'Inviter', now() + interval '7 days')",
    )
    .bind(invitation_id)
    .bind(workspace_id)
    .bind(role)
    .bind(token_hash)
    .bind(inviter_principal_id)
    .execute(store.pool())
    .await?;
    Ok(())
}

pub(super) async fn insert_invitation(
    store: &Store,
    invitation_id: &str,
    workspace_id: &str,
    role: &str,
    inviter_principal_id: &str,
    token_hash: &[u8],
) -> Result<(), String> {
    try_insert_invitation(
        store,
        invitation_id,
        workspace_id,
        role,
        inviter_principal_id,
        token_hash,
    )
    .await
    .map_err(|error| format!("insert invitation {invitation_id}: {error}"))
}

pub(super) fn assert_pg_code<T: Debug>(
    result: Result<T, sqlx::Error>,
    expected_code: &str,
    label: &str,
) {
    match result {
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(expected_code) => {}
        other => panic!("{label}: expected SQLSTATE {expected_code}, got {other:?}"),
    }
}

pub(super) fn assert_pg_message<T: Debug>(
    result: Result<T, sqlx::Error>,
    expected_fragment: &str,
    label: &str,
) {
    match result {
        Err(sqlx::Error::Database(error)) if error.message().contains(expected_fragment) => {}
        other => {
            panic!("{label}: expected message containing {expected_fragment:?}, got {other:?}")
        }
    }
}

pub(super) fn assert_failure_contains(
    outcome: Result<(), String>,
    expected_fragment: &str,
    label: &str,
) -> Result<(), String> {
    match outcome {
        Err(message) if message.contains(expected_fragment) => Ok(()),
        Err(message) => Err(format!(
            "{label}: expected error containing {expected_fragment:?}, got {message}"
        )),
        Ok(()) => Err(format!("{label}: expected migration failure")),
    }
}

#[tokio::test]
async fn fresh_migration_installs_identity_membership_schema_and_security() {
    with_temp_database("runtide_identity_fresh", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        if !store
            .schema_up_to_date()
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("fresh schema not up to date".to_owned());
        }
        assert_identity_schema(&store).await?;
        assert_identity_sql_helpers(&store).await?;
        assert_identity_constraints(&store).await?;
        Ok(())
    })
    .await;
}

async fn assert_identity_schema(store: &Store) -> Result<(), String> {
    let archived: Option<(String, String)> = sqlx::query_as(
        "SELECT data_type, is_nullable FROM information_schema.columns \
         WHERE table_schema = current_schema() \
           AND table_name = 'workspaces' AND column_name = 'archived_at'",
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if archived != Some(("timestamp with time zone".to_owned(), "YES".to_owned())) {
        return Err(format!(
            "workspaces.archived_at missing/invalid: {archived:?}"
        ));
    }
    for table in [
        "users",
        "user_identities",
        "workspace_memberships",
        "workspace_invitations",
    ] {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if !exists {
            return Err(format!("missing table {table}"));
        }
    }
    for constraint in [
        "principals_workspace_id_id_key",
        "principals_identity_pair_check",
        "principals_user_identity_mapping_check",
        "workspace_memberships_workspace_principal_fk",
        "workspace_memberships_principal_id_key",
        "workspace_invitations_workspace_principal_fk",
        "workspace_invitations_role_check",
    ] {
        let present: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = $1)")
                .bind(constraint)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if !present {
            return Err(format!("missing constraint {constraint}"));
        }
    }
    let old_index: bool = sqlx::query_scalar(
        "SELECT to_regclass('principals_workspace_idp_subject_uidx') IS NOT NULL",
    )
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if old_index {
        return Err("old all-rows principals mapping index must be dropped".to_owned());
    }
    let active_index: Option<String> = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes \
         WHERE schemaname = current_schema() \
           AND tablename = 'principals' \
           AND indexname = 'principals_workspace_idp_subject_active_uidx'",
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    let Some(indexdef) = active_index else {
        return Err("active human principal unique index missing".to_owned());
    };
    if !indexdef.contains("WHERE") || !indexdef.contains("disabled_at IS NULL") {
        return Err(format!("active principal index is not partial: {indexdef}"));
    }
    for index in [
        "user_identities_user_idx",
        "workspace_memberships_user_idx",
        "workspace_invitations_pending_idx",
    ] {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(index)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if !exists {
            return Err(format!("missing index {index}"));
        }
    }
    let pending_index: Option<String> = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes \
         WHERE schemaname = current_schema() \
           AND indexname = 'workspace_invitations_pending_idx'",
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if !pending_index.is_some_and(|definition| {
        definition.contains("WHERE")
            && definition.contains("accepted_at IS NULL")
            && definition.contains("revoked_at IS NULL")
    }) {
        return Err("invitation pending index must be partial".to_owned());
    }

    let (ws_rls, ws_force): (bool, bool) = sqlx::query_as(
        "SELECT relrowsecurity, relforcerowsecurity FROM pg_class \
         WHERE oid = 'workspaces'::regclass",
    )
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    if ws_rls || ws_force {
        return Err("workspaces root table must not gain RLS in this migration".to_owned());
    }
    for table in ["workspace_memberships", "workspace_invitations"] {
        let flags: (bool, bool) = sqlx::query_as(
            "SELECT relrowsecurity, relforcerowsecurity FROM pg_class \
             WHERE oid = $1::regclass",
        )
        .bind(table)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if flags != (true, true) {
            return Err(format!("{table} must enable and force RLS: {flags:?}"));
        }
        let policy: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_policies \
             WHERE schemaname = current_schema() AND tablename = $1 \
               AND policyname = $2",
        )
        .bind(table)
        .bind(format!("{table}_workspace_isolation"))
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if policy != 1 {
            return Err(format!("{table} workspace isolation policy missing"));
        }
    }

    for (signature, security_definer) in [
        ("runtide_normalize_oidc_issuer(text)", false),
        ("runtide_normalize_oidc_subject(text)", false),
        ("runtide_derive_user_id(text,text)", false),
        ("runtide_identity_resolve(text,text,text)", true),
        ("runtide_workspace_member_list()", true),
        ("runtide_user_profile_enrollment_lookup(bytea)", true),
        ("runtide_user_profile_enrollment_complete(bytea,text)", true),
    ] {
        let metadata: Option<(bool, Vec<String>)> = sqlx::query_as(
            "SELECT prosecdef, COALESCE(proconfig, ARRAY[]::text[]) \
             FROM pg_proc WHERE oid = to_regprocedure($1)",
        )
        .bind(signature)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let Some((is_definer, config)) = metadata else {
            return Err(format!("missing function {signature}"));
        };
        if is_definer != security_definer {
            return Err(format!(
                "{signature} security-definer flag {is_definer}, expected {security_definer}"
            ));
        }
        if !config
            .iter()
            .any(|entry| entry.starts_with("search_path=") && entry.contains("public"))
            || !config
                .iter()
                .any(|entry| entry.starts_with("search_path=") && entry.contains("pg_temp"))
        {
            return Err(format!("{signature} lacks fixed search_path: {config:?}"));
        }
        let public_execute: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_proc p \
                 CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a \
                 WHERE p.oid = to_regprocedure($1) \
                   AND a.grantee = 0 AND a.privilege_type = 'EXECUTE')",
        )
        .bind(signature)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if public_execute {
            return Err(format!("PUBLIC must not execute {signature}"));
        }
        let owner_execute: bool =
            sqlx::query_scalar("SELECT has_function_privilege(current_user, $1, 'EXECUTE')")
                .bind(signature)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if !owner_execute {
            return Err(format!("migration owner cannot execute {signature}"));
        }
    }

    for table in ["users", "user_identities"] {
        let public_dml: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_class c \
                 CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl, acldefault('r', c.relowner))) a \
                 WHERE c.oid = $1::regclass AND a.grantee = 0 \
                   AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE'))",
        )
        .bind(table)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if public_dml {
            return Err(format!("{table} must not grant PUBLIC DML"));
        }
    }
    Ok(())
}

async fn assert_identity_sql_helpers(store: &Store) -> Result<(), String> {
    let derived: String = sqlx::query_scalar("SELECT runtide_derive_user_id($1, $2)")
        .bind(FIXTURE_ISSUER)
        .bind(FIXTURE_SUBJECT)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    if derived != FIXTURE_USER_ID || derived != derive_user_id(FIXTURE_ISSUER, FIXTURE_SUBJECT) {
        return Err(format!("SQL/Rust derive_user_id fixture drift: {derived}"));
    }
    let issued: String = sqlx::query_scalar("SELECT runtide_normalize_oidc_issuer($1)")
        .bind("  https://issuer.example///  ")
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    if issued != FIXTURE_ISSUER {
        return Err(format!("unexpected normalized issuer: {issued}"));
    }
    let unicode_space = "\u{00a0}https://issuer.example\u{2003}";
    let preserved: String = sqlx::query_scalar("SELECT runtide_normalize_oidc_issuer($1)")
        .bind(unicode_space)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    if preserved != unicode_space {
        return Err(format!(
            "Unicode whitespace must not be trimmed: {preserved:?}"
        ));
    }
    let subject: String = sqlx::query_scalar("SELECT runtide_normalize_oidc_subject($1)")
        .bind("  alice  ")
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    if subject != FIXTURE_SUBJECT {
        return Err(format!("unexpected normalized subject: {subject}"));
    }
    assert_pg_message(
        sqlx::query_scalar::<_, String>("SELECT runtide_normalize_oidc_issuer($1)")
            .bind("   /// ")
            .fetch_one(store.pool())
            .await,
        "must not be empty",
        "empty issuer",
    );
    assert_pg_message(
        sqlx::query_scalar::<_, String>("SELECT runtide_normalize_oidc_issuer($1)")
            .bind(format!("https://issuer.example{}", '\u{1f}'))
            .fetch_one(store.pool())
            .await,
        "ASCII control",
        "control issuer",
    );
    assert_pg_message(
        sqlx::query_scalar::<_, String>("SELECT runtide_normalize_oidc_subject($1)")
            .bind("   ")
            .fetch_one(store.pool())
            .await,
        "must not be empty",
        "empty subject",
    );
    assert_pg_message(
        sqlx::query_scalar::<_, String>("SELECT runtide_normalize_oidc_subject($1)")
            .bind("alice\u{7f}")
            .fetch_one(store.pool())
            .await,
        "ASCII control",
        "control subject",
    );
    Ok(())
}

async fn assert_identity_constraints(store: &Store) -> Result<(), String> {
    let workspace = unique("ws_identity_constraints");
    let canonical_id = insert_legacy_workspace(store, &workspace, &["owner"]).await?;
    let mapped_id = unique("prin_mapped");
    insert_principal(
        store,
        LegacyPrincipal {
            id: &mapped_id,
            workspace_id: &workspace,
            kind: "user",
            display_name: "Mapped",
            identity_provider: Some(FIXTURE_ISSUER),
            external_subject: Some(FIXTURE_SUBJECT),
            created_at: None,
            disabled_at: None,
        },
    )
    .await?;
    let duplicate = LegacyPrincipal {
        id: &unique("prin_active_dup"),
        workspace_id: &workspace,
        kind: "user",
        display_name: "Active Duplicate",
        identity_provider: Some(FIXTURE_ISSUER),
        external_subject: Some(FIXTURE_SUBJECT),
        created_at: None,
        disabled_at: None,
    };
    assert_pg_code(
        try_insert_principal(store, &duplicate).await,
        "23505",
        "active duplicate human identity",
    );
    insert_principal(
        store,
        LegacyPrincipal {
            id: &unique("prin_disabled_dup"),
            workspace_id: &workspace,
            kind: "user",
            display_name: "Disabled Duplicate",
            identity_provider: Some(FIXTURE_ISSUER),
            external_subject: Some(FIXTURE_SUBJECT),
            created_at: None,
            disabled_at: Some("2026-01-01T00:00:00Z"),
        },
    )
    .await?;
    for (label, principal) in [
        (
            "unmapped kind=user",
            LegacyPrincipal {
                id: &unique("prin_unmapped_user"),
                workspace_id: &workspace,
                kind: "user",
                display_name: "Unmapped User",
                identity_provider: None,
                external_subject: None,
                created_at: None,
                disabled_at: None,
            },
        ),
        (
            "partial kind=user mapping",
            LegacyPrincipal {
                id: &unique("prin_partial_user"),
                workspace_id: &workspace,
                kind: "user",
                display_name: "Partial User",
                identity_provider: Some(FIXTURE_ISSUER),
                external_subject: None,
                created_at: None,
                disabled_at: None,
            },
        ),
        (
            "mapped service principal",
            LegacyPrincipal {
                id: &unique("prin_mapped_service"),
                workspace_id: &workspace,
                kind: "service_account",
                display_name: "Mapped Service",
                identity_provider: Some(FIXTURE_ISSUER),
                external_subject: Some("service-subject"),
                created_at: None,
                disabled_at: None,
            },
        ),
    ] {
        assert_pg_code(
            try_insert_principal(store, &principal).await,
            "23514",
            label,
        );
    }

    let token_hash = unique("token_hash").into_bytes();
    insert_invitation(
        store,
        &unique("invt"),
        &workspace,
        "developer",
        &canonical_id,
        &token_hash,
    )
    .await?;
    assert_pg_code(
        try_insert_invitation(
            store,
            &unique("invt_bad_role"),
            &workspace,
            "viewer",
            &canonical_id,
            &unique("token_hash").into_bytes(),
        )
        .await,
        "23514",
        "viewer invitation role",
    );
    assert_pg_code(
        try_insert_invitation(
            store,
            &unique("invt_dup_hash"),
            &workspace,
            "admin",
            &canonical_id,
            &token_hash,
        )
        .await,
        "23505",
        "duplicate invitation token hash",
    );

    let other_workspace = unique("ws_identity_constraints_other");
    let other_canonical = insert_legacy_workspace(store, &other_workspace, &["owner"]).await?;
    assert_pg_code(
        try_insert_invitation(
            store,
            &unique("invt_cross_ws"),
            &workspace,
            "developer",
            &other_canonical,
            &unique("token_hash").into_bytes(),
        )
        .await,
        "23503",
        "cross-workspace invitation inviter principal",
    );

    let user_id = derive_user_id(FIXTURE_ISSUER, "membership-fk");
    sqlx::query("INSERT INTO users (id, display_name) VALUES ($1, 'FK User')")
        .bind(&user_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    assert_pg_code(
        try_insert_membership(
            store,
            &workspace,
            &user_id,
            &other_canonical,
            None,
            None,
            None,
        )
        .await,
        "23503",
        "cross-workspace membership principal",
    );
    Ok(())
}

#[tokio::test]
async fn bootstrap_workspace_grants_owner_role_for_admin_and_non_admin_keys() {
    with_temp_database("runtide_identity_bootstrap", |url| async move {
        let store = connect_migrated(&url).await.map_err(|error| error.to_string())?;
        let ws_read = unique("ws_bootstrap_read");
        let (_, read_key) = store
            .bootstrap_workspace(&ws_read, &unique("key_bootstrap_read"), &ws_read, false)
            .await
            .map_err(|error| error.to_string())?;
        let ws_admin = unique("ws_bootstrap_admin");
        let (_, admin_key) = store
            .bootstrap_workspace(&ws_admin, &unique("key_bootstrap_admin"), &ws_admin, true)
            .await
            .map_err(|error| error.to_string())?;
        if read_key.scopes.contains(&ma_domain::Scope::WorkspaceAdmin) {
            return Err("non-admin bootstrap key must not carry WorkspaceAdmin".to_owned());
        }
        if !admin_key.scopes.contains(&ma_domain::Scope::WorkspaceAdmin) {
            return Err("admin bootstrap key must carry WorkspaceAdmin".to_owned());
        }
        for (workspace, issued) in [(&ws_read, &read_key), (&ws_admin, &admin_key)] {
            let principal_id = issued
                .principal_id
                .as_deref()
                .ok_or_else(|| "bootstrap key missing principal".to_owned())?;
            let roles: Vec<String> = sqlx::query_scalar(
                "SELECT role FROM principal_roles \
                 WHERE workspace_id = $1 AND principal_id = $2 ORDER BY role",
            )
            .bind(workspace)
            .bind(principal_id)
            .fetch_all(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if roles != vec!["owner".to_owned()] {
                return Err(format!(
                    "canonical bootstrap principal {principal_id} must hold only owner, got {roles:?}"
                ));
            }
        }
        Ok(())
    })
    .await;
}
