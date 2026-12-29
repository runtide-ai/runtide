// SPDX-License-Identifier: Apache-2.0

//! Skill version alias resolution and workspace isolation for prompt exposure.

use ma_store::{Store, StoreError};

use super::support::db::{create_temp_database, database_url, drop_temp_database};
use super::{default_agent_config, seed_workspace, setup, unique};

#[tokio::test]
async fn skill_version_resolution_handles_aliases_and_workspace_scope() {
    let store = setup().await;
    let workspace_a = unique("ws_skills_a");
    let workspace_b = unique("ws_skills_b");
    for workspace in [&workspace_a, &workspace_b] {
        let agent = unique("agt_skills");
        let env = unique("env_skills");
        seed_workspace(&store, workspace, &agent, &env, &default_agent_config()).await;
    }
    let skill_id = unique("skill");
    let version_one_id = unique("skillver");
    store
        .create_skill(
            &skill_id,
            &version_one_id,
            &workspace_a,
            Some("Skill"),
            "Skill",
            "v1 description",
            "dir-v1",
            "bundle-v1",
            1,
            &"1".repeat(64),
            "test",
        )
        .await
        .expect("create skill");
    let version_two_id = unique("skillver");
    store
        .create_skill_version(
            &version_two_id,
            &workspace_a,
            &skill_id,
            "Skill",
            "v2 description",
            "dir-v2",
            "bundle-v2",
            1,
            &"2".repeat(64),
            "test",
        )
        .await
        .expect("create version 2");

    let resolved = store
        .resolve_skill_versions(
            &workspace_a,
            &[
                (skill_id.clone(), "latest".to_owned()),
                (skill_id.clone(), "1".to_owned()),
                (skill_id.clone(), version_two_id.clone()),
                ("skill_missing".to_owned(), "latest".to_owned()),
            ],
        )
        .await
        .expect("resolve versions");
    let shape: Vec<(&str, &str, &str)> = resolved
        .iter()
        .map(|row| {
            (
                row.version.as_str(),
                row.description.as_str(),
                row.directory.as_str(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            ("2", "v2 description", "dir-v2"),
            ("1", "v1 description", "dir-v1"),
            ("2", "v2 description", "dir-v2")
        ]
    );

    let other_workspace = store
        .resolve_skill_versions(&workspace_b, &[(skill_id.clone(), "latest".to_owned())])
        .await
        .expect("cross-workspace resolution");
    assert!(
        other_workspace.is_empty(),
        "skills must not resolve outside their owning workspace"
    );
}

#[tokio::test]
async fn skill_directories_collide_case_insensitively_within_workspace() {
    let admin = Store::connect(&database_url())
        .await
        .expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_skill_directories").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = super::support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        skill_directory_collision_scenario(&store).await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("skill directory collision");
}

async fn skill_directory_collision_scenario(store: &Store) -> Result<(), String> {
    let workspace_a = unique("ws_skill_dir_a");
    let workspace_b = unique("ws_skill_dir_b");
    seed_workspace(
        store,
        &workspace_a,
        &unique("agt_skill_dir_a"),
        &unique("env_skill_dir_a"),
        &default_agent_config(),
    )
    .await;
    seed_workspace(
        store,
        &workspace_b,
        &unique("agt_skill_dir_b"),
        &unique("env_skill_dir_b"),
        &default_agent_config(),
    )
    .await;

    let first_skill = unique("skill_dir");
    store
        .create_skill(
            &first_skill,
            &unique("skillver_dir"),
            &workspace_a,
            None,
            "First",
            "",
            "Shared-Dir",
            "bundle-a",
            1,
            &"1".repeat(64),
            "test",
        )
        .await
        .map_err(|error| error.to_string())?;

    let collision = store
        .create_skill(
            &unique("skill_dir"),
            &unique("skillver_dir"),
            &workspace_a,
            None,
            "Second",
            "",
            "shared-dir",
            "bundle-b",
            1,
            &"2".repeat(64),
            "test",
        )
        .await;
    match collision {
        Err(StoreError::Conflict(message)) if message.contains("already used by another skill") => {
        }
        other => {
            return Err(format!(
                "case-insensitive directory collision must conflict: {other:?}"
            ));
        }
    }

    // Another workspace may use the same sanitized directory.
    store
        .create_skill(
            &unique("skill_dir"),
            &unique("skillver_dir"),
            &workspace_b,
            None,
            "Other workspace",
            "",
            "shared-dir",
            "bundle-c",
            1,
            &"3".repeat(64),
            "test",
        )
        .await
        .map_err(|error| error.to_string())?;

    // Versions of the same skill may reuse or change their directory, but the
    // new directory becomes reserved against other skills.
    store
        .create_skill_version(
            &unique("skillver_dir"),
            &workspace_a,
            &first_skill,
            "First",
            "",
            "Shared-Dir",
            "bundle-d",
            1,
            &"4".repeat(64),
            "test",
        )
        .await
        .map_err(|error| error.to_string())?;
    store
        .create_skill_version(
            &unique("skillver_dir"),
            &workspace_a,
            &first_skill,
            "First",
            "",
            "changed-dir",
            "bundle-e",
            1,
            &"5".repeat(64),
            "test",
        )
        .await
        .map_err(|error| error.to_string())?;
    let changed_collision = store
        .create_skill(
            &unique("skill_dir"),
            &unique("skillver_dir"),
            &workspace_a,
            None,
            "Third",
            "",
            "Changed-Dir",
            "bundle-f",
            1,
            &"6".repeat(64),
            "test",
        )
        .await;
    if !matches!(changed_collision, Err(StoreError::Conflict(_))) {
        return Err(format!(
            "changed version directory must stay reserved: {changed_collision:?}"
        ));
    }
    Ok(())
}
