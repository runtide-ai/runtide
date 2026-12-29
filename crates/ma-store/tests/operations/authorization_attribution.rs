// SPDX-License-Identifier: Apache-2.0

use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
use ma_store::Store;
use ma_store::attribution::ResourceAttribution;
use ma_store::authority::ActorAuthority;
use ma_store::deployments::NewDeployment;
use ma_store::dreams::NewDream;
use ma_store::kms::LocalKms;
use ma_store::sessions::{AgentSelection, NewSession, NewSessionEvent};
use ma_store::user_profiles::NewUserProfile;
use serde_json::json;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn attribution(principal_id: &str) -> ResourceAttribution {
    ResourceAttribution {
        audit_actor: format!("test:{principal_id}"),
        principal_id: Some(principal_id.to_owned()),
        owned_by_principal: None,
        inherited: None,
    }
}

async fn privacy_columns(
    store: &Store,
    table: &str,
    id: &str,
) -> Result<(Option<String>, Option<String>, Option<String>), String> {
    sqlx::query_as(&format!(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM {table} WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| format!("{table} attribution: {error}"))
}

async fn config_creator(store: &Store, table: &str, id: &str) -> Result<Option<String>, String> {
    sqlx::query_scalar(&format!(
        "SELECT created_by_principal_id FROM {table} WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| format!("{table} creator: {error}"))
}

fn new_session(workspace_id: &str, agent_id: &str, env_id: &str) -> NewSession {
    let event_id = unique("sevt");
    NewSession {
        id: unique("sesn"),
        primary_thread_id: unique("thrd"),
        workspace_id: workspace_id.to_owned(),
        agent: AgentSelection {
            id: agent_id.to_owned(),
            version: None,
            overrides: None,
        },
        environment_id: env_id.to_owned(),
        deployment_id: None,
        title: None,
        metadata: json!({}),
        vault_ids: Vec::new(),
        resources: Vec::new(),
        initial_events: vec![NewSessionEvent {
            payload: json!({
                "type": "user.message",
                "id": event_id,
                "content": [{"type": "text", "text": "hello"}]
            }),
            id: event_id,
            event_type: "user.message".to_owned(),
            thread_id: None,
            outcome: None,
        }],
    }
}

#[test]
fn request_contexts_resolve_audit_actor_and_principal() {
    let context = AuthContext {
        workspace_id: WorkspaceId::new("ws_authz"),
        principal: Principal::Oidc {
            id: "prin_human".to_owned(),
            identity_provider: "https://issuer.example".to_owned(),
            external_subject: "alice".to_owned(),
            role: ma_domain::identity::Role::Developer,
        },
        scopes: vec![Scope::WorkspaceRead, Scope::WorkspaceWrite],
        binding: Binding::Workspace,
    };
    let from_context = ResourceAttribution::from_context(&context);
    assert_eq!(from_context.principal_id.as_deref(), Some("prin_human"));
    assert_eq!(
        from_context.audit_actor,
        "oidc:prin_human:https://issuer.example"
    );
    let authority = ActorAuthority::from_context(&context);
    let from_authority = ResourceAttribution::from_authority(&authority);
    assert_eq!(from_authority.principal_id.as_deref(), Some("prin_human"));
    assert_eq!(from_authority.audit_actor, from_context.audit_actor);
    let legacy = ResourceAttribution::from("legacy-actor");
    assert_eq!(legacy.principal_id, None);
    assert_eq!(legacy.audit_actor, "legacy-actor");
}

#[tokio::test]
async fn creates_record_privacy_ownership_and_creator_attribution() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_attr").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_authz_attr");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("workspace: {error}"))?;
        for (principal, kind) in [
            ("prin_human", "user"),
            ("prin_service", "service_account"),
            ("prin_system", "system"),
        ] {
            let identity = (kind == "user").then_some(("https://issuer.example", "alice"));
            sqlx::query(
                "INSERT INTO principals \
                 (id, organization_id, workspace_id, kind, display_name, \
                  identity_provider, external_subject) \
                 VALUES ($1, 'org_default', $2, $3, $1, $4, $5)",
            )
            .bind(principal)
            .bind(&workspace)
            .bind(kind)
            .bind(identity.map(|(issuer, _)| issuer))
            .bind(identity.map(|(_, subject)| subject))
            .execute(store.pool())
            .await
            .map_err(|error| format!("principal {principal}: {error}"))?;
        }
        let kms = LocalKms::new("authz-attribution-test");
        let agent_id = unique("agent_attr");
        store
            .create_agent(
                &agent_id,
                &workspace,
                &json!({
                    "name": "attr-agent",
                    "model": "mock-model",
                    "tools": [],
                    "mcp_servers": [],
                }),
                "setup",
            )
            .await
            .map_err(|error| format!("setup agent: {error}"))?;
        let env_id = unique("env_attr");
        store
            .create_environment(
                &env_id,
                &workspace,
                "attr-env",
                "",
                &json!({"type": "self_hosted"}),
                &json!({}),
                "organization",
                "setup",
            )
            .await
            .map_err(|error| format!("setup environment: {error}"))?;

        for (principal, expected_owner) in [
            ("prin_human", Some(("principal", "prin_human"))),
            ("prin_service", None),
            ("prin_system", None),
        ] {
            let attr = attribution(principal);
            let expected = (
                expected_owner.map(|(subject_type, _)| subject_type.to_owned()),
                expected_owner.map(|(_, subject_id)| subject_id.to_owned()),
                Some(principal.to_owned()),
            );

            let file_id = unique("file_attr");
            store
                .create_file(
                    &file_id,
                    &workspace,
                    "a.txt",
                    "text/plain",
                    1,
                    &"a".repeat(64),
                    &format!("blob/{file_id}"),
                    attr.clone(),
                )
                .await
                .map_err(|error| format!("{principal} file: {error}"))?;
            assert_eq!(privacy_columns(&store, "files", &file_id).await?, expected);

            let store_id = unique("memstore_attr");
            store
                .create_memory_store(&store_id, &workspace, "attr", "", &json!({}), attr.clone())
                .await
                .map_err(|error| format!("{principal} memory store: {error}"))?;
            assert_eq!(
                privacy_columns(&store, "memory_stores", &store_id).await?,
                expected
            );

            let dream_id = unique("drm_attr");
            store
                .create_dream(
                    &dream_id,
                    &workspace,
                    &NewDream {
                        inputs: json!([]),
                        model: json!({}),
                        instructions: None,
                    },
                    attr.clone(),
                )
                .await
                .map_err(|error| format!("{principal} dream: {error}"))?;
            assert_eq!(
                privacy_columns(&store, "dreams", &dream_id).await?,
                expected
            );

            let deployment_id = unique("depl_attr");
            store
                .create_deployment(
                    &deployment_id,
                    &workspace,
                    &NewDeployment {
                        name: "attr".to_owned(),
                        description: None,
                        agent_id: agent_id.clone(),
                        agent_version: 1,
                        environment_id: env_id.clone(),
                        vault_ids: Vec::new(),
                        initial_events: json!([]),
                        resources: json!([]),
                        metadata: json!({}),
                        schedule: None,
                        resource_secrets: Vec::new(),
                    },
                    &kms,
                    attr.clone(),
                )
                .await
                .map_err(|error| format!("{principal} deployment: {error}"))?;
            assert_eq!(
                privacy_columns(&store, "deployments", &deployment_id).await?,
                expected
            );

            let session = new_session(&workspace, &agent_id, &env_id);
            let session_id = session.id.clone();
            store
                .create_session(&session, &kms, attr)
                .await
                .map_err(|error| format!("{principal} session: {error}"))?;
            assert_eq!(
                privacy_columns(&store, "sessions", &session_id).await?,
                expected
            );
        }

        // Legacy/internal string callers keep NULL owner and creator.
        let legacy_file = unique("file_legacy_attr");
        store
            .create_file(
                &legacy_file,
                &workspace,
                "legacy.txt",
                "text/plain",
                1,
                &"b".repeat(64),
                &format!("blob/{legacy_file}"),
                "legacy-actor",
            )
            .await
            .map_err(|error| format!("legacy file: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "files", &legacy_file).await?,
            (None, None, None)
        );

        // Configuration resources record only created_by_principal_id.
        let human = attribution("prin_human");
        let service = attribution("prin_service");
        let agent = unique("agent_attr_cfg");
        store
            .create_agent(
                &agent,
                &workspace,
                &json!({"name":"cfg","model":"mock-model","tools":[],"mcp_servers":[]}),
                human.clone(),
            )
            .await
            .map_err(|error| format!("agent cfg: {error}"))?;
        assert_eq!(
            config_creator(&store, "agents", &agent).await?,
            Some("prin_human".to_owned())
        );

        let env = unique("env_attr_cfg");
        store
            .create_environment(
                &env,
                &workspace,
                "cfg",
                "",
                &json!({"type": "self_hosted"}),
                &json!({}),
                "organization",
                service.clone(),
            )
            .await
            .map_err(|error| format!("environment cfg: {error}"))?;
        assert_eq!(
            config_creator(&store, "environments", &env).await?,
            Some("prin_service".to_owned())
        );

        let skill = unique("skill_attr_cfg");
        store
            .create_skill(
                &skill,
                &unique("skillver_attr_cfg"),
                &workspace,
                None,
                "cfg",
                "",
                "cfg",
                &format!("blob/{skill}"),
                1,
                &"c".repeat(64),
                human.clone(),
            )
            .await
            .map_err(|error| format!("skill cfg: {error}"))?;
        assert_eq!(
            config_creator(&store, "skills", &skill).await?,
            Some("prin_human".to_owned())
        );

        let vault = unique("vlt_attr_cfg");
        store
            .create_vault(&vault, &workspace, "cfg", &json!({}), service.clone())
            .await
            .map_err(|error| format!("vault cfg: {error}"))?;
        assert_eq!(
            config_creator(&store, "vaults", &vault).await?,
            Some("prin_service".to_owned())
        );

        let tunnel = unique("tnl_attr_cfg");
        let domain = format!("{tunnel}.tunnels.runtide.internal");
        store
            .create_tunnel(
                &tunnel,
                &workspace,
                &domain,
                None,
                &unique("ttok"),
                "token-plaintext",
                &kms,
                human.clone(),
            )
            .await
            .map_err(|error| format!("tunnel cfg: {error}"))?;
        assert_eq!(
            config_creator(&store, "tunnels", &tunnel).await?,
            Some("prin_human".to_owned())
        );

        let profile = unique("uprof_attr_cfg");
        store
            .create_user_profile(
                &profile,
                &workspace,
                &NewUserProfile {
                    external_id: None,
                    name: Some("cfg".to_owned()),
                    relationship: "external".to_owned(),
                    metadata: json!({}),
                },
                service,
            )
            .await
            .map_err(|error| format!("user profile cfg: {error}"))?;
        assert_eq!(
            config_creator(&store, "user_profiles", &profile).await?,
            Some("prin_service".to_owned())
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("privacy and config attribution");
}
