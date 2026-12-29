// SPDX-License-Identifier: Apache-2.0

//! Workspace-limits TTL cache behavior: cross-replica staleness boundaries and
//! local-write invalidation across every cached read path.

use std::time::Duration;

use ma_store::Store;
use ma_store::StoreConfig;
use ma_store::usage::WorkspaceLimitsUpdate;

use super::connect_migrated;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[tokio::test]
async fn workspace_limits_ttl_cache_hides_remote_writes_and_local_writes_invalidate() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_limits_cache").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store_a = connect_migrated(&fresh_url).await?;
        let store_b = Store::connect_with_config(StoreConfig {
            workspace_limits_cache_ttl: Duration::ZERO,
            ..StoreConfig::new(&fresh_url)
        })
        .await
        .map_err(|error| error.to_string())?;

        // (a) Cross-replica TTL boundary: store_a caches the miss before
        // store_b (cache disabled) creates the row.
        let ws_ttl = unique("ws_limits_cache");
        store_a
            .bootstrap_workspace(&ws_ttl, &unique("key_limits_a"), &ws_ttl, true)
            .await
            .map_err(|error| error.to_string())?;
        if store_a
            .get_workspace_limits(&ws_ttl)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("expected no limits before configuration".to_owned());
        }
        store_b
            .set_workspace_limits(
                &ws_ttl,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(7),
                    monthly_token_budget: Some(700),
                    max_active_sessions: Some(7),
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        if store_a
            .get_workspace_limits(&ws_ttl)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("store_a must serve the cached miss within the TTL window".to_owned());
        }
        let fresh_store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        for replica in [store_b.clone(), fresh_store] {
            let limits = replica
                .get_workspace_limits(&ws_ttl)
                .await
                .map_err(|error| error.to_string())?
                .ok_or("replica with cold cache must see the new row")?;
            if limits.requests_per_minute != Some(7)
                || limits.monthly_token_budget != Some(700)
                || limits.max_active_sessions != Some(7)
            {
                return Err(format!("unexpected replica limits: {limits:?}"));
            }
        }

        // (b) `set_workspace_limits` invalidates the local cache entry so
        // every cached read path immediately observes the new values.
        let ws_local = unique("ws_limits_local");
        store_a
            .bootstrap_workspace(&ws_local, &unique("key_limits_b"), &ws_local, true)
            .await
            .map_err(|error| error.to_string())?;
        store_a
            .set_workspace_limits(
                &ws_local,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(1),
                    monthly_token_budget: Some(0),
                    max_active_sessions: Some(0),
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        let old_limits = store_a
            .get_workspace_limits(&ws_local)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("limits row should exist")?;
        if old_limits.requests_per_minute != Some(1)
            || old_limits.monthly_token_budget != Some(0)
            || old_limits.max_active_sessions != Some(0)
        {
            return Err(format!("unexpected initial limits: {old_limits:?}"));
        }
        let old_rate = store_a
            .check_rate_limit(&ws_local)
            .await
            .map_err(|error| error.to_string())?;
        if !old_rate.allowed || old_rate.limit != Some(1) {
            return Err(format!("unexpected initial rate decision: {old_rate:?}"));
        }
        if !store_a
            .token_budget_status(&ws_local)
            .await
            .map_err(|error| error.to_string())?
            .exceeded()
        {
            return Err("zero token budget should already be exceeded".to_owned());
        }
        if !store_a
            .session_quota_exceeded(&ws_local)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("zero session quota should be exceeded".to_owned());
        }

        store_a
            .set_workspace_limits(
                &ws_local,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(1_000),
                    monthly_token_budget: Some(1_000_000),
                    max_active_sessions: Some(7),
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .map_err(|error| error.to_string())?;
        let new_limits = store_a
            .get_workspace_limits(&ws_local)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("limits row should exist")?;
        if new_limits.requests_per_minute != Some(1_000)
            || new_limits.monthly_token_budget != Some(1_000_000)
            || new_limits.max_active_sessions != Some(7)
        {
            return Err(format!(
                "local write must invalidate cached limits: {new_limits:?}"
            ));
        }
        let new_rate = store_a
            .check_rate_limit(&ws_local)
            .await
            .map_err(|error| error.to_string())?;
        if !new_rate.allowed || new_rate.limit != Some(1_000) {
            return Err(format!("rate check must observe new limit: {new_rate:?}"));
        }
        let new_budget = store_a
            .token_budget_status(&ws_local)
            .await
            .map_err(|error| error.to_string())?;
        if new_budget.monthly_token_budget != Some(1_000_000) || new_budget.exceeded() {
            return Err(format!(
                "budget check must observe new limit: {new_budget:?}"
            ));
        }
        if store_a
            .session_quota_exceeded(&ws_local)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("session quota check must observe the raised limit".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("workspace limits cache");
}
