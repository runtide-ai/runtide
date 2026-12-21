// SPDX-License-Identifier: Apache-2.0

//! Skill version alias resolution and workspace isolation for prompt exposure.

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
