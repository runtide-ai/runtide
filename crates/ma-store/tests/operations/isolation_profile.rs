// SPDX-License-Identifier: Apache-2.0

//! Isolation profile marker startup, monotonic tightening, relaxation metadata,
//! concurrency, restored-marker, and runtime-role coverage.

use std::sync::Arc;

use ma_domain::authorization::IsolationProfile;
use ma_store::Store;
use ma_store::isolation::IsolationStartupAction;
use tokio::sync::Barrier;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};
use super::support::rls;

async fn marker_row(store: &Store) -> Result<(String, Option<String>, bool, bool), String> {
    let row: (String, Option<String>, bool, bool) = sqlx::query_as(
        "SELECT profile, previous_profile, relaxed_at IS NOT NULL, recorded_at IS NOT NULL \
         FROM deployment_isolation_profile WHERE id = 1",
    )
    .fetch_one(store.pool())
    .await
    .map_err(|error| format!("read marker metadata: {error}"))?;
    Ok(row)
}

#[tokio::test]
async fn isolation_marker_initializes_tightens_refuses_and_relaxes() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_isolation_init").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        match store.read_isolation_profile_marker().await {
            Err(ma_store::StoreError::IsolationProfileMarkerMissing) => {}
            other => return Err(format!("missing marker must be reported: {other:?}")),
        }
        let initialized = store
            .initialize_isolation_profile(IsolationProfile::WorkspaceShared, false)
            .await
            .map_err(|error| format!("initialize: {error}"))?;
        if initialized.action != IsolationStartupAction::Initialized
            || initialized.profile != IsolationProfile::WorkspaceShared
            || initialized.previous_profile.is_some()
            || initialized.relaxed
        {
            return Err(format!("unexpected initialize result: {initialized:?}"));
        }
        if marker_row(&store).await? != ("workspace_shared".to_owned(), None, false, true) {
            return Err("initialized marker metadata mismatch".to_owned());
        }

        let unchanged = store
            .initialize_isolation_profile(IsolationProfile::WorkspaceShared, false)
            .await
            .map_err(|error| format!("equal: {error}"))?;
        if unchanged.action != IsolationStartupAction::Unchanged
            || unchanged.previous_profile.is_some()
            || unchanged.relaxed
        {
            return Err(format!("unexpected equal result: {unchanged:?}"));
        }

        let tightened = store
            .initialize_isolation_profile(IsolationProfile::OwnerScoped, false)
            .await
            .map_err(|error| format!("tighten: {error}"))?;
        if tightened.action != IsolationStartupAction::Tightened
            || tightened.previous_profile != Some(IsolationProfile::WorkspaceShared)
            || tightened.relaxed
        {
            return Err(format!("unexpected tighten result: {tightened:?}"));
        }
        if store
            .read_isolation_profile_marker()
            .await
            .map_err(|error| error.to_string())?
            != IsolationProfile::OwnerScoped
        {
            return Err("marker did not advance to owner_scoped".to_owned());
        }
        if marker_row(&store).await?
            != (
                "owner_scoped".to_owned(),
                Some("workspace_shared".to_owned()),
                false,
                true,
            )
        {
            return Err("tightened marker metadata mismatch".to_owned());
        }

        match store
            .initialize_isolation_profile(IsolationProfile::WorkspaceShared, false)
            .await
        {
            Err(ma_store::StoreError::IsolationProfileRegression { local, marker })
                if local == IsolationProfile::WorkspaceShared
                    && marker == IsolationProfile::OwnerScoped => {}
            other => return Err(format!("weakening without flag must be refused: {other:?}")),
        }
        if marker_row(&store).await?
            != (
                "owner_scoped".to_owned(),
                Some("workspace_shared".to_owned()),
                false,
                true,
            )
        {
            return Err("refused relaxation mutated the marker".to_owned());
        }

        let relaxed = store
            .initialize_isolation_profile(IsolationProfile::WorkspaceShared, true)
            .await
            .map_err(|error| format!("relax: {error}"))?;
        if relaxed.action != IsolationStartupAction::Relaxed
            || relaxed.profile != IsolationProfile::WorkspaceShared
            || relaxed.previous_profile != Some(IsolationProfile::OwnerScoped)
            || !relaxed.relaxed
        {
            return Err(format!("unexpected relax result: {relaxed:?}"));
        }
        if marker_row(&store).await?
            != (
                "workspace_shared".to_owned(),
                Some("owner_scoped".to_owned()),
                true,
                true,
            )
        {
            return Err("relaxed marker metadata mismatch".to_owned());
        }

        let tightened_again = store
            .initialize_isolation_profile(IsolationProfile::OwnerScopedStrict, false)
            .await
            .map_err(|error| format!("tighten strict: {error}"))?;
        if tightened_again.previous_profile != Some(IsolationProfile::WorkspaceShared) {
            return Err(format!(
                "unexpected strict tighten result: {tightened_again:?}"
            ));
        }
        let equal_after_relax = store
            .initialize_isolation_profile(IsolationProfile::OwnerScoped, true)
            .await
            .map_err(|error| format!("relax from strict: {error}"))?;
        if equal_after_relax.previous_profile != Some(IsolationProfile::OwnerScopedStrict)
            || !equal_after_relax.relaxed
        {
            return Err(format!(
                "unexpected second relax result: {equal_after_relax:?}"
            ));
        }
        let unchanged_with_history = store
            .initialize_isolation_profile(IsolationProfile::OwnerScoped, false)
            .await
            .map_err(|error| format!("unchanged with history: {error}"))?;
        if unchanged_with_history.action != IsolationStartupAction::Unchanged
            || unchanged_with_history.previous_profile != Some(IsolationProfile::OwnerScopedStrict)
        {
            return Err(format!(
                "unchanged row must retain stored previous_profile: {unchanged_with_history:?}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("isolation marker init/tighten/relax lifecycle");
}

#[tokio::test]
async fn isolation_marker_concurrent_startups_never_regress() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_isolation_race").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let barrier = Arc::new(Barrier::new(9));
        let mut tasks = Vec::new();
        for profile in [
            IsolationProfile::WorkspaceShared,
            IsolationProfile::OwnerScoped,
            IsolationProfile::OwnerScopedStrict,
            IsolationProfile::WorkspaceShared,
            IsolationProfile::OwnerScopedStrict,
            IsolationProfile::OwnerScoped,
            IsolationProfile::OwnerScopedStrict,
            IsolationProfile::WorkspaceShared,
            IsolationProfile::OwnerScoped,
        ] {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                (profile, store.initialize_isolation_profile(profile, false).await)
            }));
        }
        for task in tasks {
            let (profile, result) = task.await.map_err(|error| error.to_string())?;
            match result {
                Ok(_) => {}
                Err(ma_store::StoreError::IsolationProfileRegression { local, marker }) => {
                    if local != profile || local.rank() >= marker.rank() {
                        return Err(format!(
                            "unexpected regression detail for {profile}: local={local} marker={marker}"
                        ));
                    }
                }
                Err(other) => {
                    return Err(format!("concurrent startup failed unexpectedly: {other:?}"));
                }
            }
        }
        if store
            .read_isolation_profile_marker()
            .await
            .map_err(|error| error.to_string())?
            != IsolationProfile::OwnerScopedStrict
        {
            return Err("concurrent startups regressed the marker".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("concurrent isolation marker startups");
}

#[tokio::test]
async fn restored_marker_is_compared_on_startup() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_isolation_restore").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        // A restored snapshot already contains a strict marker row.
        sqlx::query(
            "INSERT INTO deployment_isolation_profile (id, profile, previous_profile) \
             VALUES (1, 'owner_scoped_strict', 'owner_scoped')",
        )
        .execute(store.pool())
        .await
        .map_err(|error| format!("seed restored marker: {error}"))?;
        match store
            .initialize_isolation_profile(IsolationProfile::OwnerScoped, false)
            .await
        {
            Err(ma_store::StoreError::IsolationProfileRegression { local, marker })
                if local == IsolationProfile::OwnerScoped
                    && marker == IsolationProfile::OwnerScopedStrict => {}
            other => return Err(format!("restored stricter marker must refuse: {other:?}")),
        }
        if store
            .read_isolation_profile_marker()
            .await
            .map_err(|error| error.to_string())?
            != IsolationProfile::OwnerScopedStrict
        {
            return Err("refused startup changed the restored marker".to_owned());
        }
        let relaxed = store
            .initialize_isolation_profile(IsolationProfile::OwnerScoped, true)
            .await
            .map_err(|error| format!("relax restored marker: {error}"))?;
        if relaxed.action != IsolationStartupAction::Relaxed
            || relaxed.previous_profile != Some(IsolationProfile::OwnerScopedStrict)
            || !relaxed.relaxed
        {
            return Err(format!("unexpected restored relaxation: {relaxed:?}"));
        }
        let metadata = marker_row(&store).await?;
        if metadata.0 != "owner_scoped"
            || metadata.1.as_deref() != Some("owner_scoped_strict")
            || !metadata.2
            || !metadata.3
        {
            return Err(format!(
                "restored relaxation metadata mismatch: {metadata:?}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("restored marker startup comparison");
}

#[tokio::test]
async fn isolation_marker_works_for_runtime_role_across_workspace_contexts() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) =
        create_temp_database(&base_admin, "runtide_isolation_runtime_role").await;
    let (role, password) = rls::role_identity("runtide_isolation_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role,
            &password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let ws_a = unique("ws_isolation_a");
        let ws_b = unique("ws_isolation_b");
        for workspace in [&ws_a, &ws_b] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
                .bind(workspace)
                .execute(temp_admin.pool())
                .await
                .map_err(|error| format!("seed workspace: {error}"))?;
        }
        temp_admin.pool().close().await;
        let app_store = rls::connect_role(&rls::role_url(&fresh_url, &role, &password)?).await?;
        let initialized = app_store
            .initialize_isolation_profile(IsolationProfile::OwnerScoped, false)
            .await
            .map_err(|error| format!("runtime role initialize: {error}"))?;
        if initialized.action != IsolationStartupAction::Initialized {
            return Err(format!("runtime role init result: {initialized:?}"));
        }
        app_store
            .with_workspace_context(&ws_a, async {
                app_store
                    .read_isolation_profile_marker()
                    .await
                    .map_err(|error| format!("read in workspace A: {error}"))
            })
            .await?;
        app_store
            .with_workspace_context(&ws_b, async {
                let tightened = app_store
                    .initialize_isolation_profile(IsolationProfile::OwnerScopedStrict, false)
                    .await
                    .map_err(|error| format!("tighten in workspace B: {error}"))?;
                if tightened.action != IsolationStartupAction::Tightened {
                    return Err(format!("runtime role tighten result: {tightened:?}"));
                }
                let marker = app_store
                    .read_isolation_profile_marker()
                    .await
                    .map_err(|error| format!("read marker after tighten: {error}"))?;
                if marker != IsolationProfile::OwnerScopedStrict {
                    return Err(format!("runtime role saw marker {marker}"));
                }
                Ok::<_, String>(())
            })
            .await?;
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role).await;
    outcome.expect("isolation marker runtime role access");
}
