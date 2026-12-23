// SPDX-License-Identifier: Apache-2.0

//! Unit and wire-contract tests for workspace identity.

use serde_json::json;

use super::*;

#[test]
fn scope_round_trips() {
    for scope in [
        Scope::WorkspaceRead,
        Scope::WorkspaceWrite,
        Scope::WorkspaceAdmin,
        Scope::EnvironmentWork,
        Scope::SessionClaimed,
    ] {
        assert_eq!(Scope::parse(scope.as_str()), Some(scope));
    }
    assert_eq!(Scope::parse("unknown"), None);
}

#[test]
fn role_round_trips_and_orders() {
    for role in [Role::Owner, Role::Admin, Role::Developer, Role::Viewer] {
        assert_eq!(Role::parse(role.as_str()), Some(role));
    }
    assert_eq!(Role::parse("ADMIN"), Some(Role::Admin));
    assert_eq!(Role::parse("unknown"), None);
    assert!(Role::Owner > Role::Admin);
    assert!(Role::Admin > Role::Developer);
    assert!(Role::Developer > Role::Viewer);
    assert_eq!(
        Role::highest(["viewer", "admin", "developer"]),
        Some(Role::Admin)
    );
}

#[test]
fn role_permissions_are_monotonic() {
    for permission in [
        Permission::ResourceRead,
        Permission::ResourceWrite,
        Permission::SessionControl,
        Permission::EnvironmentWork,
        Permission::WorkspaceAdmin,
        Permission::AuditRead,
        Permission::PrincipalManage,
        Permission::RoleManage,
        Permission::CredentialRead,
        Permission::CredentialRotate,
    ] {
        assert!(Role::Owner.allows(permission));
    }
    assert!(Role::Viewer.allows(Permission::ResourceRead));
    assert!(Role::Viewer.allows(Permission::CredentialRead));
    assert!(!Role::Viewer.allows(Permission::ResourceWrite));
    assert!(Role::Developer.allows(Permission::ResourceWrite));
    assert!(Role::Developer.allows(Permission::SessionControl));
    assert!(!Role::Developer.allows(Permission::WorkspaceAdmin));
    assert!(Role::Admin.allows(Permission::WorkspaceAdmin));
    assert!(Role::Admin.allows(Permission::AuditRead));
    assert!(Role::Admin.allows(Permission::PrincipalManage));
    assert!(Role::Admin.allows(Permission::RoleManage));
    assert!(Role::Admin.allows(Permission::CredentialRotate));
    assert!(!Role::Admin.allows(Permission::AssignOwner));
    assert!(Role::Owner.allows(Permission::AssignOwner));
}

#[test]
fn role_scopes_never_exceed_role() {
    assert_eq!(Role::Viewer.scopes(), vec![Scope::WorkspaceRead]);
    assert_eq!(
        Role::Developer.scopes(),
        vec![Scope::WorkspaceRead, Scope::WorkspaceWrite]
    );
    assert_eq!(
        Role::Admin.scopes(),
        vec![
            Scope::WorkspaceRead,
            Scope::WorkspaceWrite,
            Scope::WorkspaceAdmin
        ]
    );
    assert_eq!(Role::for_scopes(&[Scope::WorkspaceRead]), Role::Viewer);
    assert_eq!(
        Role::for_scopes(&[Scope::WorkspaceRead, Scope::WorkspaceWrite]),
        Role::Developer
    );
    assert_eq!(Role::for_scopes(&[Scope::WorkspaceAdmin]), Role::Admin);
}

#[test]
fn auth_context_checks_scopes_and_roles() {
    let context = AuthContext {
        workspace_id: WorkspaceId::new("ws_0123456789abcdef0123456789abcdef"),
        principal: Principal::ApiKey {
            id: "key_0123456789abcdef0123456789abcdef".to_owned(),
            principal_id: Some("prin_service".to_owned()),
            role: Role::Developer,
        },
        scopes: vec![Scope::WorkspaceRead, Scope::WorkspaceWrite],
        binding: Binding::Workspace,
    };
    assert!(context.has_scope(Scope::WorkspaceRead));
    assert!(!context.has_scope(Scope::WorkspaceAdmin));
    assert_eq!(context.role(), Role::Developer);
    assert!(context.allows(Permission::ResourceWrite));
    assert!(!context.allows(Permission::WorkspaceAdmin));
    assert_eq!(
        context.workspace_id.to_string(),
        context.workspace_id.as_str()
    );
}

#[test]
fn role_and_scope_stored_strings_are_pinned() {
    for (role, stored) in [
        (Role::Viewer, "viewer"),
        (Role::Developer, "developer"),
        (Role::Admin, "admin"),
        (Role::Owner, "owner"),
    ] {
        assert_eq!(serde_json::to_value(role).expect("serialize role"), stored);
        assert_eq!(
            serde_json::from_value::<Role>(json!(stored)).expect("deserialize role"),
            role
        );
    }
    for (scope, stored) in [
        (Scope::WorkspaceRead, "workspace_read"),
        (Scope::WorkspaceWrite, "workspace_write"),
        (Scope::WorkspaceAdmin, "workspace_admin"),
        (Scope::EnvironmentWork, "environment_work"),
        (Scope::SessionClaimed, "session_claimed"),
    ] {
        assert_eq!(
            serde_json::to_value(scope).expect("serialize scope"),
            stored
        );
        assert_eq!(
            serde_json::from_value::<Scope>(json!(stored)).expect("deserialize scope"),
            scope
        );
    }
    // Stored rows and API-key scope arrays never carry role or scope names the
    // domain cannot name: unknown strings are rejected instead of downgraded.
    assert!(serde_json::from_value::<Role>(json!("superuser")).is_err());
    assert!(serde_json::from_value::<Role>(json!("Owner")).is_err());
    assert!(serde_json::from_value::<Scope>(json!("workspace_owner")).is_err());
}

#[test]
fn workspace_id_serializes_as_a_bare_identifier() {
    let id = WorkspaceId::new("ws_0123456789abcdef0123456789abcdef");
    let stored = serde_json::to_value(&id).expect("serialize workspace id");
    assert_eq!(stored, json!("ws_0123456789abcdef0123456789abcdef"));
    assert_eq!(
        serde_json::from_value::<WorkspaceId>(stored).expect("deserialize workspace id"),
        id
    );
}

#[test]
fn principal_uses_tagged_wire_shapes_per_credential_family() {
    let cases = [
        (
            Principal::ApiKey {
                id: "key_0123456789abcdef0123456789abcdef".to_owned(),
                principal_id: Some("prin_0123456789abcdef0123456789abcdef".to_owned()),
                role: Role::Developer,
            },
            json!({
                "type": "api_key",
                "id": "key_0123456789abcdef0123456789abcdef",
                "principal_id": "prin_0123456789abcdef0123456789abcdef",
                "role": "developer"
            }),
        ),
        (
            Principal::Oidc {
                id: "prin_0123456789abcdef0123456789abcdef".to_owned(),
                identity_provider: "https://idp.example".to_owned(),
                external_subject: "user-42".to_owned(),
                role: Role::Admin,
            },
            json!({
                "type": "oidc",
                "id": "prin_0123456789abcdef0123456789abcdef",
                "identity_provider": "https://idp.example",
                "external_subject": "user-42",
                "role": "admin"
            }),
        ),
        (
            Principal::EnvironmentKey {
                id: "envkey_0123456789abcdef0123456789abcdef".to_owned(),
            },
            json!({
                "type": "environment_key",
                "id": "envkey_0123456789abcdef0123456789abcdef"
            }),
        ),
        (
            Principal::SessionClaim {
                work_id: "work_0123456789abcdef0123456789abcdef".to_owned(),
            },
            json!({
                "type": "session_claim",
                "work_id": "work_0123456789abcdef0123456789abcdef"
            }),
        ),
    ];
    for (principal, expected) in cases {
        let stored = serde_json::to_value(&principal).expect("serialize principal");
        assert_eq!(stored, expected);
        assert_eq!(
            serde_json::from_value::<Principal>(expected).expect("deserialize principal"),
            principal
        );
    }
}

#[test]
fn principal_rejects_unknown_families_and_allows_unattached_api_keys() {
    // Records written before an API key was linked to a principal omit the
    // field entirely rather than storing a null.
    let detached = json!({
        "type": "api_key",
        "id": "key_0123456789abcdef0123456789abcdef",
        "role": "viewer"
    });
    assert_eq!(
        serde_json::from_value::<Principal>(detached).expect("deserialize detached key"),
        Principal::ApiKey {
            id: "key_0123456789abcdef0123456789abcdef".to_owned(),
            principal_id: None,
            role: Role::Viewer,
        }
    );
    for malformed in [
        json!({"type": "service_token", "id": "tok_1"}),
        json!({"type": "api_key", "id": "key_1"}),
        json!({"type": "api_key", "id": "key_1", "role": "root"}),
        json!({"id": "key_1", "role": "viewer"}),
        json!({"type": "session_claim", "work_id": 7}),
    ] {
        assert!(
            serde_json::from_value::<Principal>(malformed.clone()).is_err(),
            "{malformed} must not decode to a principal"
        );
    }
}

#[test]
fn binding_uses_tagged_wire_shapes_per_resource_scope() {
    let cases = [
        (Binding::Workspace, json!({"type": "workspace"})),
        (
            Binding::Environment {
                environment_id: "env_0123456789abcdef0123456789abcdef".to_owned(),
            },
            json!({
                "type": "environment",
                "environment_id": "env_0123456789abcdef0123456789abcdef"
            }),
        ),
        (
            Binding::Session {
                session_id: "sesn_0123456789abcdef0123456789abcdef".to_owned(),
                work_id: "work_0123456789abcdef0123456789abcdef".to_owned(),
                token_id: "stok_0123456789abcdef0123456789abcdef".to_owned(),
                claim_generation: 3,
            },
            json!({
                "type": "session",
                "session_id": "sesn_0123456789abcdef0123456789abcdef",
                "work_id": "work_0123456789abcdef0123456789abcdef",
                "token_id": "stok_0123456789abcdef0123456789abcdef",
                "claim_generation": 3
            }),
        ),
    ];
    for (binding, expected) in cases {
        let stored = serde_json::to_value(&binding).expect("serialize binding");
        assert_eq!(stored, expected);
        assert_eq!(
            serde_json::from_value::<Binding>(expected).expect("deserialize binding"),
            binding
        );
    }
    for malformed in [
        json!({"type": "file", "file_id": "file_1"}),
        json!({"type": "session", "session_id": "sesn_1", "work_id": "work_1"}),
        json!({"type": "environment"}),
    ] {
        assert!(
            serde_json::from_value::<Binding>(malformed.clone()).is_err(),
            "{malformed} must not decode to a binding"
        );
    }
}

#[test]
fn capability_credentials_resolve_to_developer_and_never_gain_admin() {
    // An environment key or session token that somehow carries an elevated
    // scope list still checks as a developer: administrative permissions come
    // from the principal kind, not from the scope array.
    for (label, principal) in [
        (
            "environment key",
            Principal::EnvironmentKey {
                id: "envkey_0123456789abcdef0123456789abcdef".to_owned(),
            },
        ),
        (
            "session token",
            Principal::SessionClaim {
                work_id: "work_0123456789abcdef0123456789abcdef".to_owned(),
            },
        ),
    ] {
        for scopes in [
            vec![Scope::EnvironmentWork],
            vec![Scope::SessionClaimed],
            vec![
                Scope::WorkspaceRead,
                Scope::WorkspaceWrite,
                Scope::WorkspaceAdmin,
            ],
        ] {
            let context = AuthContext {
                workspace_id: WorkspaceId::new("ws_0123456789abcdef0123456789abcdef"),
                principal: principal.clone(),
                scopes,
                binding: Binding::Workspace,
            };
            assert_eq!(context.role(), Role::Developer, "{label} role");
            assert!(context.allows(Permission::ResourceWrite), "{label} write");
            assert!(
                context.allows(Permission::EnvironmentWork),
                "{label} work polling"
            );
            for permission in [
                Permission::WorkspaceAdmin,
                Permission::AuditRead,
                Permission::PrincipalManage,
                Permission::RoleManage,
                Permission::CredentialRotate,
                Permission::AssignOwner,
            ] {
                assert!(
                    !context.allows(permission),
                    "{label} must not allow {permission:?}",
                );
            }
        }
    }
    // An API key with the same elevated scope list does resolve to admin, so
    // the gate above is the principal kind and not a blanket refusal.
    let api_key = AuthContext {
        workspace_id: WorkspaceId::new("ws_0123456789abcdef0123456789abcdef"),
        principal: Principal::ApiKey {
            id: "key_0123456789abcdef0123456789abcdef".to_owned(),
            principal_id: None,
            role: Role::Admin,
        },
        scopes: vec![Scope::WorkspaceAdmin],
        binding: Binding::Workspace,
    };
    assert_eq!(api_key.role(), Role::Admin);
    assert!(api_key.allows(Permission::WorkspaceAdmin));
    assert!(!api_key.allows(Permission::AssignOwner));
}

#[test]
fn oidc_and_api_key_roles_are_taken_from_the_principal_record() {
    let oidc = AuthContext {
        workspace_id: WorkspaceId::new("ws_0123456789abcdef0123456789abcdef"),
        principal: Principal::Oidc {
            id: "prin_0123456789abcdef0123456789abcdef".to_owned(),
            identity_provider: "https://idp.example".to_owned(),
            external_subject: "user-42".to_owned(),
            role: Role::Viewer,
        },
        // A stale cache cannot widen an OIDC session by claiming scopes the
        // internal role assignment does not grant.
        scopes: vec![Scope::WorkspaceAdmin],
        binding: Binding::Workspace,
    };
    assert_eq!(oidc.role(), Role::Viewer);
    assert!(!oidc.allows(Permission::ResourceWrite));
    assert!(oidc.has_scope(Scope::WorkspaceAdmin));
    assert_eq!(
        Role::for_scopes(&oidc.role().scopes()),
        Role::Viewer,
        "the role's own scope set must map back to the same role",
    );
}

#[test]
fn auth_source_and_error_code_expose_wire_strings() {
    assert_eq!(AuthSource::WorkspaceApiKey.as_str(), "workspace_api_key");
    assert_eq!(
        ErrorCode::WorkspaceArchived.to_string(),
        "workspace_archived"
    );
}
