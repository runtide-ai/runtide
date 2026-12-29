// SPDX-License-Identifier: Apache-2.0

use ma_domain::AuthContext;
use ma_domain::identity::Role;

use crate::middleware::api_path::ApiPath;
use crate::middleware::auth::authorize_rbac;

#[test]
fn authorize_rbac_maps_canonical_admin_routes() {
    use ma_domain::{Binding, Principal, Scope, WorkspaceId};

    let admin = AuthContext {
        workspace_id: WorkspaceId::new("ws_0123456789abcdef0123456789abcdef"),
        principal: Principal::ApiKey {
            id: "key_admin".to_owned(),
            principal_id: Some("prin_admin".to_owned()),
            role: Role::Admin,
        },
        scopes: vec![
            Scope::WorkspaceRead,
            Scope::WorkspaceWrite,
            Scope::WorkspaceAdmin,
        ],
        binding: Binding::Workspace,
    };
    let audit_log = ApiPath::new("/v1/runtide/admin/audit_log");
    let principals = ApiPath::new("/v1/runtide/admin/principals");
    let workspaces = ApiPath::new("/v1/runtide/admin/workspaces");
    let work_stats = ApiPath::new("/v1/runtide/admin/environments/env_1/work/stats");
    assert!(authorize_rbac(&admin, "GET", &audit_log).is_ok());
    assert!(authorize_rbac(&admin, "POST", &principals).is_ok());
    assert!(authorize_rbac(&admin, "GET", &workspaces).is_ok());
    assert!(authorize_rbac(&admin, "GET", &work_stats).is_ok());
    let dev_with_admin_scope = AuthContext {
        principal: Principal::ApiKey {
            id: "key_dev".to_owned(),
            principal_id: Some("prin_dev".to_owned()),
            role: Role::Developer,
        },
        ..admin.clone()
    };
    assert!(authorize_rbac(&dev_with_admin_scope, "GET", &audit_log).is_err());
    assert!(authorize_rbac(&dev_with_admin_scope, "POST", &principals).is_err());
    for path in [
        "/v1/runtide/admin/environments/env_1/work",
        "/v1/runtide/admin/environments/env_1/work/stats",
    ] {
        let api = ApiPath::new(path);
        assert!(authorize_rbac(&admin, "GET", &api).is_ok());
        assert!(authorize_rbac(&dev_with_admin_scope, "GET", &api).is_err());
    }
    assert!(authorize_rbac(&dev_with_admin_scope, "GET", &workspaces).is_err());
}
