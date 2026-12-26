// SPDX-License-Identifier: Apache-2.0

//! Session artifact ownership inheritance and shared memory-store write
//! ownership at the store layer.

use ma_domain::authorization::{
    AuthorizationContext, CredentialKind, IsolationProfile, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::attribution::ResourceAttribution;
use ma_store::kms::LocalKms;
use ma_store::resource_access::ResourceAccess;
use ma_store::sessions::{AgentSelection, NewSession};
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

fn subject_context(workspace_id: &str, principal_id: &str) -> SubjectContext {
    let primary = Subject::principal(principal_id);
    SubjectContext {
        workspace_id: workspace_id.to_owned(),
        primary: primary.clone(),
        effective_subjects: vec![primary, Subject::workspace_members(workspace_id)],
        workspace_role: Role::Developer,
        scopes: Role::Developer.scopes().into(),
        break_glass: None,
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

fn new_session(workspace_id: &str, agent_id: &str, env_id: &str) -> NewSession {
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
        initial_events: Vec::new(),
    }
}

#[tokio::test]
async fn session_artifacts_inherit_session_owner_and_never_worker_identity() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_session_artifacts").await;
    let outcome: Result<(), String> = async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_session_artifacts");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace)
            .execute(store.pool())
            .await
            .map_err(|error| format!("workspace: {error}"))?;
        for (principal, kind) in [
            ("prin_owner", "user"),
            ("prin_peer", "user"),
            ("prin_service", "service_account"),
        ] {
            let identity = (kind == "user").then_some(("https://issuer.example", principal));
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
        let kms = LocalKms::new("authz-session-artifact-test");
        let agent_id = unique("agent_art");
        store
            .create_agent(
                &agent_id,
                &workspace,
                &json!({
                    "name": "artifact-agent",
                    "model": "mock-model",
                    "tools": [],
                    "mcp_servers": [],
                }),
                "setup",
            )
            .await
            .map_err(|error| format!("agent: {error}"))?;
        let env_id = unique("env_art");
        store
            .create_environment(
                &env_id,
                &workspace,
                "artifact-env",
                "",
                &json!({"type": "self_hosted"}),
                &json!({}),
                "organization",
                "setup",
            )
            .await
            .map_err(|error| format!("environment: {error}"))?;

        // Human-owned session: artifacts inherit its owner pair and creator.
        let session = new_session(&workspace, &agent_id, &env_id);
        let session_id = session.id.clone();
        store
            .create_session(&session, &kms, attribution("prin_owner"))
            .await
            .map_err(|error| format!("owner session: {error}"))?;
        let worker_attribution = store
            .session_artifact_attribution(&workspace, &session_id, "worker")
            .await
            .map_err(|error| format!("session artifact attribution: {error}"))?;
        assert_eq!(worker_attribution.principal_id, None);
        assert_eq!(
            worker_attribution.inherited.as_ref().map(|inherited| {
                (
                    inherited.owner_subject_type.clone(),
                    inherited.owner_subject_id.clone(),
                    inherited.created_by_principal_id.clone(),
                )
            }),
            Some((
                Some("principal".to_owned()),
                Some("prin_owner".to_owned()),
                Some("prin_owner".to_owned())
            ))
        );

        let file_id = unique("file_art");
        store
            .create_file(
                &file_id,
                &workspace,
                "artifact.txt",
                "text/plain",
                1,
                &"a".repeat(64),
                &format!("blob/{file_id}"),
                worker_attribution.clone(),
            )
            .await
            .map_err(|error| format!("artifact file: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "files", &file_id).await?,
            (
                Some("principal".to_owned()),
                Some("prin_owner".to_owned()),
                Some("prin_owner".to_owned())
            )
        );
        let actor: String = sqlx::query_scalar(
            "SELECT actor FROM audit_log WHERE action = 'file.create' AND resource_id = $1",
        )
        .bind(&file_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| format!("file create audit: {error}"))?;
        assert_eq!(actor, "worker");

        let memory_store_id = unique("memstore_art");
        store
            .create_memory_store(
                &memory_store_id,
                &workspace,
                "artifact",
                "",
                &json!({}),
                worker_attribution,
            )
            .await
            .map_err(|error| format!("artifact memory store: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "memory_stores", &memory_store_id).await?,
            (
                Some("principal".to_owned()),
                Some("prin_owner".to_owned()),
                Some("prin_owner".to_owned())
            )
        );

        let owner_subject = subject_context(&workspace, "prin_owner");
        let peer_subject = subject_context(&workspace, "prin_peer");
        let context = AuthorizationContext {
            credential: CredentialKind::HumanBoundKey,
            request_id: Some("req_session_artifact_test".to_owned()),
        };
        let owner_access = ResourceAccess {
            subject: &owner_subject,
            context: &context,
            profile: IsolationProfile::OwnerScoped,
            actor: "api_key:owner",
            user_id: Some("usr_owner"),
        };
        let peer_access = ResourceAccess {
            subject: &peer_subject,
            context: &context,
            profile: IsolationProfile::OwnerScoped,
            actor: "api_key:peer",
            user_id: Some("usr_peer"),
        };
        store
            .authorized_get_file(&owner_access, &file_id)
            .await
            .map_err(|error| format!("owner artifact file read: {error}"))?;
        store
            .authorized_get_memory_store(&owner_access, &memory_store_id)
            .await
            .map_err(|error| format!("owner artifact store read: {error}"))?;
        assert!(matches!(
            store.authorized_get_file(&peer_access, &file_id).await,
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            store
                .authorized_get_memory_store(&peer_access, &memory_store_id)
                .await,
            Err(StoreError::NotFound)
        ));

        // Owner-null service session: artifacts stay owner-null but keep the
        // session's recorded creator rather than the worker actor.
        let service_session = new_session(&workspace, &agent_id, &env_id);
        let service_session_id = service_session.id.clone();
        store
            .create_session(&service_session, &kms, attribution("prin_service"))
            .await
            .map_err(|error| format!("service session: {error}"))?;
        let service_attribution = store
            .session_artifact_attribution(&workspace, &service_session_id, "worker")
            .await
            .map_err(|error| format!("service artifact attribution: {error}"))?;
        let service_file = unique("file_art_service");
        store
            .create_file(
                &service_file,
                &workspace,
                "service.txt",
                "text/plain",
                1,
                &"b".repeat(64),
                &format!("blob/{service_file}"),
                service_attribution.clone(),
            )
            .await
            .map_err(|error| format!("service artifact file: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "files", &service_file).await?,
            (None, None, Some("prin_service".to_owned()))
        );
        let service_store = unique("memstore_art_service");
        store
            .create_memory_store(
                &service_store,
                &workspace,
                "service-artifact",
                "",
                &json!({}),
                service_attribution,
            )
            .await
            .map_err(|error| format!("service artifact store: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "memory_stores", &service_store).await?,
            (None, None, Some("prin_service".to_owned()))
        );
        // Owner-null artifacts remain workspace-visible.
        store
            .authorized_get_file(&peer_access, &service_file)
            .await
            .map_err(|error| format!("owner-null artifact file read: {error}"))?;
        store
            .authorized_get_memory_store(&peer_access, &service_store)
            .await
            .map_err(|error| format!("owner-null artifact store read: {error}"))?;

        assert!(matches!(
            store
                .session_artifact_attribution(&workspace, "sesn_missing", "worker")
                .await,
            Err(StoreError::NotFound)
        ));

        // Writing into an existing shared memory store keeps its owner.
        sqlx::query(
            "INSERT INTO resource_grants \
             (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
              created_by_principal_id) \
             VALUES ($1, $2, 'memory_store', $3, 'principal', 'prin_peer', 'builtin:operator', \
                     'prin_owner')",
        )
        .bind(unique("grnt"))
        .bind(&workspace)
        .bind(&memory_store_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("memory store grant: {error}"))?;
        let memory_id = unique("mem_art");
        store
            .authorized_create_memory(
                &peer_access,
                &memory_id,
                &unique("mver"),
                &memory_store_id,
                "/shared/note.md",
                "collaborator",
                None,
            )
            .await
            .map_err(|error| format!("shared memory write: {error}"))?;
        assert_eq!(
            privacy_columns(&store, "memory_stores", &memory_store_id).await?,
            (
                Some("principal".to_owned()),
                Some("prin_owner".to_owned()),
                Some("prin_owner".to_owned())
            ),
            "shared store writes must not re-own the store"
        );
        Ok(())
    }
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("session artifact ownership");
}
