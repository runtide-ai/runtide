// SPDX-License-Identifier: Apache-2.0

//! Workspace runtime-setting override persistence, replacement, audit, and
//! cross-workspace isolation.

use ma_store::Store;
use ma_store::audit::AuditQuery;
use serde_json::json;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[tokio::test]
async fn workspace_runtime_settings_override_replace_audits_and_isolates() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_runtime_settings").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let ws_a = unique("ws_runtime_a");
        let ws_b = unique("ws_runtime_b");
        store
            .bootstrap_workspace(&ws_a, &unique("key_runtime_a"), &ws_a, true)
            .await
            .map_err(|error| format!("bootstrap workspace A: {error}"))?;
        store
            .bootstrap_workspace(&ws_b, &unique("key_runtime_b"), &ws_b, true)
            .await
            .map_err(|error| format!("bootstrap workspace B: {error}"))?;

        if store
            .get_workspace_runtime_settings(&ws_a)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("workspace A must start without overrides".to_owned());
        }

        let first = json!({
            "thinking_content_enabled": true,
            "web_timeout_seconds": 7,
        });
        store
            .set_workspace_runtime_settings(&ws_a, &first, "actor:test")
            .await
            .map_err(|error| error.to_string())?;
        if store
            .get_workspace_runtime_settings(&ws_a)
            .await
            .map_err(|error| error.to_string())?
            != Some(first.clone())
        {
            return Err("workspace A overrides must persist".to_owned());
        }
        if store
            .get_workspace_runtime_settings(&ws_b)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("workspace B must not see workspace A's overrides".to_owned());
        }

        // Upsert replaces the existing overrides and is audited each time.
        let second = json!({"thinking_content_enabled": false});
        store
            .set_workspace_runtime_settings(&ws_a, &second, "actor:test")
            .await
            .map_err(|error| error.to_string())?;
        if store
            .get_workspace_runtime_settings(&ws_a)
            .await
            .map_err(|error| error.to_string())?
            != Some(second)
        {
            return Err("workspace A overrides must replace to the new object".to_owned());
        }
        store
            .set_workspace_runtime_settings(
                &ws_b,
                &json!({"web_timeout_seconds": 9}),
                "actor:other",
            )
            .await
            .map_err(|error| error.to_string())?;
        if store
            .get_workspace_runtime_settings(&ws_a)
            .await
            .map_err(|error| error.to_string())?
            != Some(json!({"thinking_content_enabled": false}))
            || store
                .get_workspace_runtime_settings(&ws_b)
                .await
                .map_err(|error| error.to_string())?
                != Some(json!({"web_timeout_seconds": 9}))
        {
            return Err("workspace overrides must stay isolated after updates".to_owned());
        }

        if store
            .set_workspace_runtime_settings(&ws_a, &json!([]), "actor:test")
            .await
            .is_ok()
        {
            return Err("non-object overrides must be rejected".to_owned());
        }

        let audit = store
            .list_audit_log(&AuditQuery {
                workspace_id: ws_a.clone(),
                action: Some("workspace.runtime_settings.update".to_owned()),
                resource_type: None,
                resource_id: None,
                actor: None,
                outcome: None,
                from: None,
                to: None,
                before_id: None,
                limit: 10,
            })
            .await
            .map_err(|error| error.to_string())?;
        if audit.len() != 2 {
            return Err(format!(
                "expected 2 audit records for workspace A, got {audit:?}"
            ));
        }
        if audit.iter().any(|record| {
            record.actor != "actor:test"
                || record.resource_type.as_deref() != Some("workspace")
                || record.resource_id.as_deref() != Some(ws_a.as_str())
                || record.outcome != "success"
        }) {
            return Err(format!("unexpected audit records: {audit:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("workspace runtime settings overrides");
}
