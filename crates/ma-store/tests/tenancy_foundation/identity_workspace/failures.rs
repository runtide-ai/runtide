// SPDX-License-Identifier: Apache-2.0

use ma_store::Store;

use super::{
    FIXTURE_ISSUER, FIXTURE_SUBJECT, LegacyPrincipal, assert_failure_contains,
    canonical_principal_id, insert_legacy_workspace, insert_principal, insert_role,
    insert_workspace,
};
use crate::support::db::{apply_migration, apply_migrations_through, unique, with_temp_database};

#[derive(Clone, Copy)]
enum InvalidCase {
    MappedNonUser,
    PartialMapping,
    ControlIssuer,
    EmptySubject,
    DuplicateNormalizedIdentity,
    CanonicalMissing,
    CanonicalDisabled,
    CanonicalAbnormalRole,
}

impl InvalidCase {
    fn name(self) -> &'static str {
        match self {
            Self::MappedNonUser => "mapped non-user",
            Self::PartialMapping => "partial mapping",
            Self::ControlIssuer => "control issuer",
            Self::EmptySubject => "empty subject",
            Self::DuplicateNormalizedIdentity => "duplicate normalized identity",
            Self::CanonicalMissing => "missing canonical principal",
            Self::CanonicalDisabled => "disabled canonical principal",
            Self::CanonicalAbnormalRole => "abnormal canonical role set",
        }
    }

    fn expected_fragment(self) -> &'static str {
        match self {
            Self::MappedNonUser => "non-user principals must not carry OIDC identity mappings",
            Self::PartialMapping => "partially mapped kind=user principals are invalid",
            Self::ControlIssuer | Self::EmptySubject => "invalid OIDC identity mapping",
            Self::DuplicateNormalizedIdentity => {
                "normalized OIDC identity duplicates within a workspace"
            }
            Self::CanonicalMissing => "is missing canonical service principal",
            Self::CanonicalDisabled => "is disabled",
            Self::CanonicalAbnormalRole => "abnormal role set",
        }
    }
}

async fn seed_case(store: &Store, case: InvalidCase) -> Result<(), String> {
    let workspace = unique("ws_0054_invalid");
    match case {
        InvalidCase::MappedNonUser => {
            insert_legacy_workspace(store, &workspace, &["owner"]).await?;
            insert_principal(
                store,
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
            )
            .await?;
        }
        InvalidCase::PartialMapping => {
            insert_legacy_workspace(store, &workspace, &["owner"]).await?;
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &unique("prin_partial"),
                    workspace_id: &workspace,
                    kind: "user",
                    display_name: "Partial",
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: None,
                    created_at: None,
                    disabled_at: None,
                },
            )
            .await?;
        }
        InvalidCase::ControlIssuer => {
            insert_legacy_workspace(store, &workspace, &["owner"]).await?;
            let provider = format!("https://issuer.example{}", '\u{1}');
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &unique("prin_control"),
                    workspace_id: &workspace,
                    kind: "user",
                    display_name: "Control Issuer",
                    identity_provider: Some(&provider),
                    external_subject: Some(FIXTURE_SUBJECT),
                    created_at: None,
                    disabled_at: None,
                },
            )
            .await?;
        }
        InvalidCase::EmptySubject => {
            insert_legacy_workspace(store, &workspace, &["owner"]).await?;
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &unique("prin_empty_subject"),
                    workspace_id: &workspace,
                    kind: "user",
                    display_name: "Empty Subject",
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: Some("   "),
                    created_at: None,
                    disabled_at: None,
                },
            )
            .await?;
        }
        InvalidCase::DuplicateNormalizedIdentity => {
            insert_legacy_workspace(store, &workspace, &["owner"]).await?;
            let issuer_with_slash = format!("{FIXTURE_ISSUER}/");
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &unique("prin_dup_one"),
                    workspace_id: &workspace,
                    kind: "user",
                    display_name: "Duplicate One",
                    identity_provider: Some(FIXTURE_ISSUER),
                    external_subject: Some(FIXTURE_SUBJECT),
                    created_at: None,
                    disabled_at: None,
                },
            )
            .await?;
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &unique("prin_dup_two"),
                    workspace_id: &workspace,
                    kind: "user",
                    display_name: "Duplicate Two",
                    identity_provider: Some(&issuer_with_slash),
                    external_subject: Some(" alice "),
                    created_at: None,
                    disabled_at: None,
                },
            )
            .await?;
        }
        InvalidCase::CanonicalMissing => {
            insert_workspace(store, &workspace).await?;
        }
        InvalidCase::CanonicalDisabled => {
            insert_workspace(store, &workspace).await?;
            let canonical_id = canonical_principal_id(store, &workspace).await?;
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &canonical_id,
                    workspace_id: &workspace,
                    kind: "service_account",
                    display_name: "Workspace service principal",
                    identity_provider: None,
                    external_subject: None,
                    created_at: None,
                    disabled_at: Some("2026-01-01T00:00:00Z"),
                },
            )
            .await?;
            insert_role(store, &workspace, &canonical_id, "owner").await?;
        }
        InvalidCase::CanonicalAbnormalRole => {
            insert_workspace(store, &workspace).await?;
            let canonical_id = canonical_principal_id(store, &workspace).await?;
            insert_principal(
                store,
                LegacyPrincipal {
                    id: &canonical_id,
                    workspace_id: &workspace,
                    kind: "service_account",
                    display_name: "Workspace service principal",
                    identity_provider: None,
                    external_subject: None,
                    created_at: None,
                    disabled_at: None,
                },
            )
            .await?;
            insert_role(store, &workspace, &canonical_id, "admin").await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn migration_0056_rejects_duplicate_active_identities_and_rolls_back() {
    with_temp_database("runtide_0056_invalid", |url| async move {
        let store = Store::connect(&url)
            .await
            .map_err(|error| error.to_string())?;
        apply_migrations_through(&store, 55).await?;
        let workspace = unique("ws_0056_invalid");
        insert_legacy_workspace(&store, &workspace, &["owner"]).await?;
        let first = unique("prin_0056_dup_a");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &first,
                workspace_id: &workspace,
                kind: "user",
                display_name: "Duplicate A",
                identity_provider: Some("  https://issuer.example/ "),
                external_subject: Some(" alice "),
                created_at: Some("2026-01-01T00:00:00Z"),
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &workspace, &first, "viewer").await?;
        let second = unique("prin_0056_dup_b");
        insert_principal(
            &store,
            LegacyPrincipal {
                id: &second,
                workspace_id: &workspace,
                kind: "user",
                display_name: "Duplicate B",
                identity_provider: Some(FIXTURE_ISSUER),
                external_subject: Some(FIXTURE_SUBJECT),
                created_at: Some("2026-01-02T00:00:00Z"),
                disabled_at: None,
            },
        )
        .await?;
        insert_role(&store, &workspace, &second, "developer").await?;

        let failure = apply_migration(&store, 56).await;
        if !failure
            .as_ref()
            .is_err_and(|message| message.contains("duplicates within a workspace"))
        {
            return Err(format!(
                "duplicate active identities must fail migration 0056, got {failure:?}"
            ));
        }
        let legacy_exists: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NOT NULL",
        )
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !legacy_exists {
            return Err("failed migration 0056 must roll back the JIT drop".to_owned());
        }
        let users: i64 = sqlx::query_scalar("SELECT count(*) FROM users")
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if users != 0 {
            return Err(format!(
                "failed migration 0056 must roll back global identity writes, found {users} users"
            ));
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn migration_0054_rejects_invalid_legacy_data_and_rolls_back() {
    for case in [
        InvalidCase::MappedNonUser,
        InvalidCase::PartialMapping,
        InvalidCase::ControlIssuer,
        InvalidCase::EmptySubject,
        InvalidCase::DuplicateNormalizedIdentity,
        InvalidCase::CanonicalMissing,
        InvalidCase::CanonicalDisabled,
        InvalidCase::CanonicalAbnormalRole,
    ] {
        with_temp_database("runtide_0054_invalid", |url| async move {
            let store = Store::connect(&url)
                .await
                .map_err(|error| error.to_string())?;
            apply_migrations_through(&store, 53).await?;
            seed_case(&store, case).await?;
            let outcome = apply_migration(&store, 54).await;
            assert_failure_contains(outcome, case.expected_fragment(), case.name())?;
            let new_table_exists: bool =
                sqlx::query_scalar("SELECT to_regclass('users') IS NOT NULL")
                    .fetch_one(store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
            if new_table_exists {
                return Err(format!(
                    "{}: failed migration must roll back new tables",
                    case.name()
                ));
            }
            let archived_at_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM information_schema.columns \
                     WHERE table_schema = current_schema() \
                       AND table_name = 'workspaces' AND column_name = 'archived_at')",
            )
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if archived_at_exists {
                return Err(format!(
                    "{}: failed migration must roll back workspaces.archived_at",
                    case.name()
                ));
            }
            Ok(())
        })
        .await;
    }
}
