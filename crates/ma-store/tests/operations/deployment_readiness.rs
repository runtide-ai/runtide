// SPDX-License-Identifier: Apache-2.0

//! Store-level deployment readiness checks against real Postgres.

use ma_store::Store;
use ma_store::deployments::{DeploymentErrorType, DeploymentResourceSecretInput};
use ma_store::kms::LocalKms;
use serde_json::json;

use super::connect_migrated;
use super::deployment_lifecycle::{
    create_for_readiness, new_deployment, seed_agent, seed_environment, seed_file,
    seed_memory_store, seed_principal, seed_skill, seed_vault, seed_workspace, update_agent_config,
};
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[tokio::test]
async fn deployment_readiness_reports_dependency_and_resource_failures() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_depl_ready").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_depl_ready");
        seed_workspace(&store, &workspace).await?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        let kms = LocalKms::new("depl-ready-test");

        let agent = unique("agt_ready");
        seed_agent(
            &store,
            &workspace,
            &agent,
            json!({"name": "ready", "model": "mock-model", "tools": [], "mcp_servers": []}),
        )
        .await?;
        let env = unique("env_ready");
        seed_environment(&store, &workspace, &env, false).await?;
        let vault = unique("vlt_ready");
        seed_vault(&store, &workspace, &vault, false).await?;
        let file = unique("file_ready");
        seed_file(&store, &workspace, &file).await?;
        let store_id = unique("memstore_ready");
        seed_memory_store(&store, &workspace, &store_id).await?;
        let skill_id = unique("skl_ready");
        seed_skill(&store, &workspace, &skill_id, "1").await?;

        let baseline = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(&agent, &env, Vec::new(), json!([]), Vec::new()),
        )
        .await?;
        let mut missing_agent = baseline.clone();
        missing_agent.agent_id = "agt_missing".to_owned();
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &missing_agent)
                .await
                .map_err(|error| format!("missing agent readiness: {error}"))?,
            Some(DeploymentErrorType::AgentArchived)
        );

        let missing_skill_id = unique("agt_no_skill_id");
        seed_agent(
            &store,
            &workspace,
            &missing_skill_id,
            json!({"skills": [{"type": "custom"}]}),
        )
        .await?;
        let skill_id_deployment = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &missing_skill_id,
                &env,
                Vec::new(),
                json!([]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &skill_id_deployment)
                .await
                .map_err(|error| format!("skill id readiness: {error}"))?,
            Some(DeploymentErrorType::SkillNotFound)
        );

        let unknown_skill_agent = unique("agt_unknown_skill");
        seed_agent(
            &store,
            &workspace,
            &unknown_skill_agent,
            json!({"skills": [
                {"type": "builtin", "name": "web"},
                {"type": "custom", "skill_id": "skl_missing", "version": "1"}
            ]}),
        )
        .await?;
        let unknown_skill_deployment = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &unknown_skill_agent,
                &env,
                Vec::new(),
                json!([]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &unknown_skill_deployment)
                .await
                .map_err(|error| format!("unknown skill readiness: {error}"))?,
            Some(DeploymentErrorType::SkillNotFound)
        );

        update_agent_config(
            &store,
            &workspace,
            &agent,
            json!({"skills": [{"type": "custom", "skill_id": skill_id, "version": "1"}]}),
        )
        .await?;

        let mut missing_env = baseline.clone();
        missing_env.environment_id = "env_missing".to_owned();
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &missing_env)
                .await
                .map_err(|error| format!("missing env readiness: {error}"))?,
            Some(DeploymentErrorType::EnvironmentNotFound)
        );

        let archived_env = unique("env_archived");
        seed_environment(&store, &workspace, &archived_env, true).await?;
        let archived_env_deployment = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(&agent, &archived_env, Vec::new(), json!([]), Vec::new()),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &archived_env_deployment)
                .await
                .map_err(|error| format!("archived env readiness: {error}"))?,
            Some(DeploymentErrorType::EnvironmentArchived)
        );

        let file_without_id = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "file"}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &file_without_id)
                .await
                .map_err(|error| format!("file id readiness: {error}"))?,
            Some(DeploymentErrorType::FileNotFound)
        );

        let missing_file = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "file", "file_id": "file_missing"}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &missing_file)
                .await
                .map_err(|error| format!("missing file readiness: {error}"))?,
            Some(DeploymentErrorType::FileNotFound)
        );

        let ready_file = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "file", "file_id": file}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &ready_file)
                .await
                .map_err(|error| format!("ready file readiness: {error}"))?,
            None
        );

        let memory_without_id = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "memory_store"}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &memory_without_id)
                .await
                .map_err(|error| format!("memory id readiness: {error}"))?,
            Some(DeploymentErrorType::MemoryStoreArchived)
        );

        let missing_memory = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "memory_store", "memory_store_id": "mem_missing"}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &missing_memory)
                .await
                .map_err(|error| format!("missing memory readiness: {error}"))?,
            Some(DeploymentErrorType::MemoryStoreArchived)
        );

        let ready_memory = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "memory_store", "memory_store_id": store_id}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &ready_memory)
                .await
                .map_err(|error| format!("ready memory readiness: {error}"))?,
            None
        );

        let unknown_resource = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "mcp_server"}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &unknown_resource)
                .await
                .map_err(|error| format!("unknown resource readiness: {error}"))?,
            Some(DeploymentErrorType::SessionResourceNotFound)
        );

        let github_without_secret = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "github_repository", "url": "https://github.com/example/repo.git"}]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &github_without_secret)
                .await
                .map_err(|error| format!("github secret readiness: {error}"))?,
            Some(DeploymentErrorType::SessionResourceNotFound)
        );

        let github_with_secret = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([{"type": "github_repository", "url": "https://github.com/example/repo.git"}]),
                vec![DeploymentResourceSecretInput {
                    resource_index: 0,
                    token: "ghp_ready".to_owned(),
                }],
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &github_with_secret)
                .await
                .map_err(|error| format!("github ready readiness: {error}"))?,
            None
        );

        let missing_vault = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                vec!["vault_missing".to_owned()],
                json!([]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &missing_vault)
                .await
                .map_err(|error| format!("missing vault readiness: {error}"))?,
            Some(DeploymentErrorType::VaultNotFound)
        );

        let archived_vault = unique("vlt_archived");
        seed_vault(&store, &workspace, &archived_vault, true).await?;
        let archived_vault_deployment = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(&agent, &env, vec![archived_vault], json!([]), Vec::new()),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &archived_vault_deployment)
                .await
                .map_err(|error| format!("archived vault readiness: {error}"))?,
            Some(DeploymentErrorType::VaultArchived)
        );

        let ready = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(&agent, &env, vec![vault], json!([]), Vec::new()),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &ready)
                .await
                .map_err(|error| format!("ready deployment: {error}"))?,
            None
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("deployment readiness scenarios");
}

#[tokio::test]
async fn deployment_readiness_preserves_dependency_and_resource_order() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_depl_order").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_depl_order");
        seed_workspace(&store, &workspace).await?;
        seed_principal(&store, &workspace, "prin_alice").await?;
        let kms = LocalKms::new("depl-order-test");
        let skill_id = unique("skl_order");
        seed_skill(&store, &workspace, &skill_id, "1").await?;
        let agent = unique("agt_order");
        seed_agent(
            &store,
            &workspace,
            &agent,
            json!({"skills": [
                {"type": "custom", "skill_id": skill_id, "version": "1"}
            ]}),
        )
        .await?;
        let env = unique("env_order");
        seed_environment(&store, &workspace, &env, false).await?;
        let file = unique("file_order");
        seed_file(&store, &workspace, &file).await?;
        let memory_store = unique("mem_order");
        seed_memory_store(&store, &workspace, &memory_store).await?;
        let vault = unique("vlt_order");
        seed_vault(&store, &workspace, &vault, false).await?;
        let archived_vault = unique("vlt_order_archived");
        seed_vault(&store, &workspace, &archived_vault, true).await?;

        let first_resource_failure = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([
                    {"type": "memory_store", "memory_store_id": "mem_missing"},
                    {"type": "unknown_resource"},
                    {"type": "file", "file_id": "file_missing"}
                ]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &first_resource_failure)
                .await
                .map_err(|error| format!("first resource readiness: {error}"))?,
            Some(DeploymentErrorType::MemoryStoreArchived)
        );

        let schema_first_failure = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                Vec::new(),
                json!([
                    {"type": "github_repository", "url": "https://github.com/example/repo.git"},
                    {"type": "file"}
                ]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &schema_first_failure)
                .await
                .map_err(|error| format!("schema-first readiness: {error}"))?,
            Some(DeploymentErrorType::SessionResourceNotFound)
        );

        let mixed_ready = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                vec![vault],
                json!([
                    {"type": "file", "file_id": file},
                    {"type": "memory_store", "memory_store_id": memory_store}
                ]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &mixed_ready)
                .await
                .map_err(|error| format!("mixed ready readiness: {error}"))?,
            None
        );

        let missing_vault_first = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                vec!["vault_missing".to_owned(), archived_vault.clone()],
                json!([]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &missing_vault_first)
                .await
                .map_err(|error| format!("missing-vault-first readiness: {error}"))?,
            Some(DeploymentErrorType::VaultNotFound)
        );

        let archived_vault_first = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &agent,
                &env,
                vec![archived_vault, "vault_missing".to_owned()],
                json!([]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &archived_vault_first)
                .await
                .map_err(|error| format!("archived-vault-first readiness: {error}"))?,
            Some(DeploymentErrorType::VaultArchived)
        );

        let version_mismatch_agent = unique("agt_order_version");
        seed_agent(
            &store,
            &workspace,
            &version_mismatch_agent,
            json!({"skills": [
                {"type": "custom", "skill_id": skill_id, "version": "1"},
                {"type": "custom", "skill_id": skill_id, "version": "2"}
            ]}),
        )
        .await?;
        let version_mismatch = create_for_readiness(
            &store,
            &workspace,
            &kms,
            new_deployment(
                &version_mismatch_agent,
                &env,
                Vec::new(),
                json!([]),
                Vec::new(),
            ),
        )
        .await?;
        assert_eq!(
            store
                .deployment_readiness_error(&workspace, &version_mismatch)
                .await
                .map_err(|error| format!("skill version readiness: {error}"))?,
            Some(DeploymentErrorType::SkillNotFound)
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("deployment readiness ordering");
}
