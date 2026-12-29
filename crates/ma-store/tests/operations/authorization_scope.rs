// SPDX-License-Identifier: Apache-2.0

use ma_domain::authorization::{
    AccessScope, BUILTIN_MANAGER_ROLE, BUILTIN_OPERATOR_ROLE, BUILTIN_VIEWER_ROLE, ResourceType,
    ScopePredicate, Subject,
};
use ma_store::Store;
use ma_store::StoreError;
use ma_store::authorization::{
    ResourceTarget, ScopeCompileError, push_access_scope, push_resource_id_filter,
};
use sqlx::{Postgres, QueryBuilder};

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn target(alias: &str, resource_type: ResourceType) -> ResourceTarget<'_> {
    ResourceTarget::for_table(alias, resource_type).expect("valid target")
}

#[test]
fn compiler_emits_parameterized_sql_and_rejects_post_filter() {
    let target = target("s", ResourceType::Session);
    let mut builder = QueryBuilder::<Postgres>::new("SELECT s.id FROM sessions s WHERE ");
    push_access_scope(&mut builder, &AccessScope::All, &target).expect("all");
    assert_eq!(builder.sql(), "SELECT s.id FROM sessions s WHERE TRUE");

    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &AccessScope::None, &target).expect("none");
    assert_eq!(builder.sql(), "WHERE FALSE");

    let owner_scope = AccessScope::Match(ScopePredicate::OwnerIs(Subject::principal("prin_x")));
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &owner_scope, &target).expect("owner");
    let sql = builder.sql();
    assert!(sql.contains("s.owner_subject_type = $1"));
    assert!(sql.contains("s.owner_subject_id = $2"));
    assert!(!sql.contains("prin_x"));

    let null_scope = AccessScope::Match(ScopePredicate::OwnerIsNull);
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &null_scope, &target).expect("owner null");
    assert!(builder.sql().contains("s.owner_subject_type IS NULL"));

    let grant_scope = AccessScope::Match(ScopePredicate::HasGrant {
        subjects: vec![
            Subject::principal("prin_x"),
            Subject::workspace_members("ws_authz"),
        ],
        allowed_roles: vec![
            BUILTIN_VIEWER_ROLE.to_owned(),
            BUILTIN_MANAGER_ROLE.to_owned(),
        ],
    });
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &grant_scope, &target).expect("grant");
    let sql = builder.sql();
    assert!(sql.contains("EXISTS (SELECT 1 FROM resource_grants g"));
    assert!(sql.contains("g.workspace_id = s.workspace_id"));
    assert!(sql.contains("g.resource_type = $1"));
    assert!(sql.contains("g.resource_id = s.id"));
    assert!(sql.contains("g.revoked_at IS NULL"));
    assert!(sql.contains("g.expires_at IS NULL OR g.expires_at > now()"));
    assert!(sql.contains("unnest($2::text[], $3::text[])"));
    assert!(sql.contains("g.role_ref = ANY($4::text[])"));
    assert!(!sql.contains("prin_x"));
    assert!(!sql.contains("ws_authz"));
    assert!(!sql.contains(BUILTIN_VIEWER_ROLE));

    let empty_subjects = AccessScope::Match(ScopePredicate::HasGrant {
        subjects: Vec::new(),
        allowed_roles: vec![BUILTIN_VIEWER_ROLE.to_owned()],
    });
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &empty_subjects, &target).expect("empty subjects");
    assert!(builder.sql().ends_with("FALSE"));

    let empty_roles = AccessScope::Match(ScopePredicate::HasGrant {
        subjects: vec![Subject::principal("prin_x")],
        allowed_roles: Vec::new(),
    });
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &empty_roles, &target).expect("empty roles");
    assert!(builder.sql().ends_with("FALSE"));

    let combined = AccessScope::Match(ScopePredicate::Or(vec![
        ScopePredicate::OwnerIsNull,
        ScopePredicate::And(vec![
            ScopePredicate::OwnerIs(Subject::principal("prin_x")),
            ScopePredicate::OwnerIs(Subject::principal("prin_y")),
        ]),
    ]));
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &combined, &target).expect("combined");
    let sql = builder.sql();
    assert!(sql.contains(" OR "));
    assert!(sql.contains(" AND "));
    assert!(sql.contains("$1"));
    assert!(sql.contains("$4"));

    let empty_or = AccessScope::Match(ScopePredicate::Or(Vec::new()));
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &empty_or, &target).expect("empty or");
    assert!(builder.sql().ends_with("FALSE"));
    let empty_and = AccessScope::Match(ScopePredicate::And(Vec::new()));
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_access_scope(&mut builder, &empty_and, &target).expect("empty and");
    assert!(builder.sql().ends_with("TRUE"));

    let post_filter = AccessScope::PostFilter {
        candidate_scope: Box::new(AccessScope::All),
    };
    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    let error =
        push_access_scope(&mut builder, &post_filter, &target).expect_err("post-filter must error");
    assert_eq!(error, ScopeCompileError::PostFilterUnsupported);
    assert!(builder.sql().ends_with("FALSE"));
    assert!(matches!(StoreError::from(error), StoreError::Invalid(_)));

    assert_eq!(
        ResourceTarget::for_table("s; DROP TABLE sessions", ResourceType::Session)
            .expect_err("invalid alias"),
        ScopeCompileError::InvalidIdentifier("s; DROP TABLE sessions".to_owned())
    );
    assert!(ResourceTarget::new("s", "id desc", ResourceType::Session).is_err());
    assert_eq!(
        ResourceTarget::for_table("g", ResourceType::Session).expect_err("reserved grant alias"),
        ScopeCompileError::InvalidIdentifier("g".to_owned())
    );
    assert_eq!(
        ResourceTarget::for_table("G", ResourceType::Session)
            .expect_err("reserved grant alias folds to g"),
        ScopeCompileError::InvalidIdentifier("G".to_owned())
    );

    let mut builder = QueryBuilder::<Postgres>::new("WHERE ");
    push_resource_id_filter(&mut builder, &target, "sesn_1");
    assert_eq!(builder.sql(), "WHERE s.id = $1");
}

async fn run_scope(
    store: &Store,
    workspace_id: &str,
    scope: &AccessScope,
    point_id: Option<&str>,
) -> Result<Vec<String>, String> {
    let target = target("s", ResourceType::Session);
    let mut builder =
        QueryBuilder::<Postgres>::new("SELECT s.id FROM sessions s WHERE s.workspace_id = ");
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target).map_err(|error| error.to_string())?;
    if let Some(point_id) = point_id {
        builder.push(" AND ");
        push_resource_id_filter(&mut builder, &target, point_id);
    }
    builder.push(" ORDER BY s.id");
    let query = builder.build_query_scalar::<String>();
    query
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn compiled_scopes_execute_against_postgres() {
    let base_admin = Store::connect(&database_url()).await.expect("base admin");
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_authz_scope").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace = unique("ws_authz_scope");
        let other_workspace = unique("ws_authz_scope_other");
        for workspace_id in [&workspace, &other_workspace] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
                .bind(workspace_id)
                .execute(store.pool())
                .await
                .map_err(|error| format!("workspace: {error}"))?;
        }
        let agent_id = unique("agent_scope");
        let env_id = unique("env_scope");
        let other_agent_id = unique("agent_scope_other");
        let other_env_id = unique("env_scope_other");
        for (workspace_id, agent, environment) in [
            (&workspace, &agent_id, &env_id),
            (&other_workspace, &other_agent_id, &other_env_id),
        ] {
            sqlx::query(
                "INSERT INTO agents (id, workspace_id, name, latest_version) \
                 VALUES ($1, $2, 'scope agent', 1)",
            )
            .bind(agent)
            .bind(workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| format!("agent: {error}"))?;
            sqlx::query(
                "INSERT INTO environments (id, workspace_id, name, config) \
                 VALUES ($1, $2, 'scope env', '{\"type\":\"self_hosted\"}'::jsonb)",
            )
            .bind(environment)
            .bind(workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| format!("environment: {error}"))?;
        }
        let sessions = [
            ("s1", None),
            ("s2", Some("prin_alice")),
            ("s3", Some("prin_alice")),
            ("s4", Some("prin_alice")),
            ("s5", Some("prin_bob")),
            ("s6", Some("prin_alice")),
            ("s7", Some("prin_alice")),
            ("s8", Some("prin_alice")),
            ("s9", Some("prin_alice")),
        ];
        for (id, owner) in sessions {
            sqlx::query(
                "INSERT INTO sessions \
                 (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot, \
                  owner_subject_type, owner_subject_id) \
                 VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, $5, $6)",
            )
            .bind(id)
            .bind(&workspace)
            .bind(&env_id)
            .bind(&agent_id)
            .bind(owner.map(|_| "principal"))
            .bind(owner)
            .execute(store.pool())
            .await
            .map_err(|error| format!("session {id}: {error}"))?;
        }
        // Cross-workspace row must never match.
        sqlx::query(
            "INSERT INTO sessions \
             (id, workspace_id, environment_id, agent_id, agent_version, agent_snapshot) \
             VALUES ('s_other', $1, $2, $3, 1, '{}'::jsonb)",
        )
        .bind(&other_workspace)
        .bind(&other_env_id)
        .bind(&other_agent_id)
        .execute(store.pool())
        .await
        .map_err(|error| format!("other session: {error}"))?;

        let grants = [
            (
                "g1",
                "session",
                "s2",
                "principal",
                "prin_bob",
                "builtin:viewer",
                None,
                None,
            ),
            (
                "g2",
                "session",
                "s3",
                "principal",
                "prin_bob",
                "builtin:manager",
                Some("now() - interval '1 hour'"),
                None,
            ),
            (
                "g3",
                "session",
                "s4",
                "principal",
                "prin_bob",
                "builtin:manager",
                None,
                Some("now()"),
            ),
            (
                "g4",
                "session",
                "s6",
                "workspace_members",
                &workspace,
                "builtin:viewer",
                None,
                None,
            ),
            (
                "g5",
                "session",
                "s7",
                "principal",
                "prin_other",
                "builtin:manager",
                None,
                None,
            ),
            (
                "g6",
                "session",
                "s8",
                "principal",
                "prin_bob",
                "builtin:operator",
                None,
                None,
            ),
            (
                "g7",
                "file",
                "s9",
                "principal",
                "prin_bob",
                "builtin:viewer",
                None,
                None,
            ),
        ];
        for (
            id,
            resource_type,
            resource_id,
            grantee_type,
            grantee_id,
            role_ref,
            expires,
            revoked,
        ) in grants
        {
            let expires_sql = expires.unwrap_or("NULL");
            let revoked_sql = revoked.unwrap_or("NULL");
            let sql = format!(
                "INSERT INTO resource_grants \
                 (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, \
                  role_ref, created_by_principal_id, expires_at, revoked_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 'prin_alice', {expires_sql}, {revoked_sql})"
            );
            sqlx::query(&sql)
                .bind(id)
                .bind(&workspace)
                .bind(resource_type)
                .bind(resource_id)
                .bind(grantee_type)
                .bind(grantee_id)
                .bind(role_ref)
                .execute(store.pool())
                .await
                .map_err(|error| format!("grant {id}: {error}"))?;
        }

        let grants_scope = |subjects: Vec<Subject>, roles: &[&str]| {
            AccessScope::Match(ScopePredicate::Or(vec![
                ScopePredicate::OwnerIsNull,
                ScopePredicate::OwnerIs(Subject::principal("prin_bob")),
                ScopePredicate::HasGrant {
                    subjects,
                    allowed_roles: roles.iter().map(|role| (*role).to_owned()).collect(),
                },
            ]))
        };
        let human_subjects = vec![
            Subject::principal("prin_bob"),
            Subject::workspace_members(workspace.clone()),
        ];
        let service_subjects = vec![Subject::principal("prin_bob")];
        let viewer_roles = [BUILTIN_VIEWER_ROLE];
        let operator_roles = [BUILTIN_VIEWER_ROLE, BUILTIN_OPERATOR_ROLE];

        assert_eq!(
            run_scope(&store, &workspace, &AccessScope::All, None).await?,
            vec![
                "s1".to_owned(),
                "s2".to_owned(),
                "s3".to_owned(),
                "s4".to_owned(),
                "s5".to_owned(),
                "s6".to_owned(),
                "s7".to_owned(),
                "s8".to_owned(),
                "s9".to_owned(),
            ]
        );
        assert!(
            run_scope(&store, &workspace, &AccessScope::None, None)
                .await?
                .is_empty()
        );
        assert_eq!(
            run_scope(
                &store,
                &workspace,
                &grants_scope(human_subjects.clone(), &operator_roles),
                None
            )
            .await?,
            vec![
                "s1".to_owned(),
                "s2".to_owned(),
                "s5".to_owned(),
                "s6".to_owned(),
                "s8".to_owned(),
            ]
        );
        // Viewers only: operator grant s8 and manager grants do not apply.
        assert_eq!(
            run_scope(
                &store,
                &workspace,
                &grants_scope(human_subjects.clone(), &viewer_roles),
                None
            )
            .await?,
            vec![
                "s1".to_owned(),
                "s2".to_owned(),
                "s5".to_owned(),
                "s6".to_owned()
            ]
        );
        // Strict mode omits workspace_members from HasGrant subjects; owner-null
        // remains visible.
        assert_eq!(
            run_scope(
                &store,
                &workspace,
                &grants_scope(service_subjects.clone(), &viewer_roles),
                None
            )
            .await?,
            vec!["s1".to_owned(), "s2".to_owned(), "s5".to_owned()]
        );
        assert_eq!(
            run_scope(
                &store,
                &workspace,
                &AccessScope::Match(ScopePredicate::OwnerIsNull),
                None
            )
            .await?,
            vec!["s1".to_owned()]
        );
        assert_eq!(
            run_scope(
                &store,
                &workspace,
                &AccessScope::Match(ScopePredicate::OwnerIs(Subject::principal("prin_bob"))),
                None
            )
            .await?,
            vec!["s5".to_owned()]
        );
        assert_eq!(
            run_scope(
                &store,
                &workspace,
                &grants_scope(service_subjects, &operator_roles),
                Some("s2")
            )
            .await?,
            vec!["s2".to_owned()]
        );
        assert!(
            run_scope(
                &store,
                &workspace,
                &grants_scope(
                    vec![Subject::principal("prin_bob")],
                    &[BUILTIN_MANAGER_ROLE]
                ),
                Some("s3"),
            )
            .await?
            .is_empty(),
            "expired grant must not match on point read"
        );
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    outcome.expect("compiled scope execution");
}
