// SPDX-License-Identifier: Apache-2.0

//! Initial admission and full rehydration resources/skills pass.

use std::collections::HashSet;

use secrecy::ExposeSecret;
use serde_json::Value;
use tokio::sync::watch;

use crate::client::WorkerError;
use crate::resources::hydrate_resources;
use crate::sandbox::HYDRATION_MARKER_PATH;

use super::super::skills::{collect_session_skills, extract_skill_zip, reserve_skill_directory};
use super::*;

pub(super) enum Hydration {
    Complete(HydratedResources),
    Cancelled(HydratedResources),
    Failed(WorkerError),
}

pub(super) async fn hydrate_full(
    ctx: &UnitContext,
    sandbox: &dyn Sandbox,
    cancel_rx: &mut watch::Receiver<bool>,
    rehydrate: bool,
) -> Hydration {
    let token = ctx.work.session_token.expose_secret();
    let session = match await_or_cancel(
        cancel_rx,
        ctx.client.get_session(&ctx.work.session_id, token),
    )
    .await
    {
        None => return Hydration::Cancelled(HydratedResources::default()),
        Some(Err(error)) => return Hydration::Failed(error),
        Some(Ok(session)) => session,
    };
    if *cancel_rx.borrow() {
        return Hydration::Cancelled(HydratedResources::default());
    }
    let hydrated = match hydrate_resources(
        &ctx.client,
        &session,
        token,
        sandbox,
        ctx.config.deployment_profile,
        cancel_rx,
        rehydrate,
    )
    .await
    {
        Ok(hydrated) => hydrated,
        Err(error) => {
            ctx.metrics.admission_failed();
            return Hydration::Failed(error);
        }
    };
    if *cancel_rx.borrow() {
        return Hydration::Cancelled(hydrated);
    }
    let completed = match hydrate_skills(ctx, &session, token, sandbox, cancel_rx).await {
        Ok(Some(())) => true,
        Ok(None) => return Hydration::Cancelled(hydrated),
        Err(error) => {
            ctx.metrics.admission_failed();
            return Hydration::Failed(error);
        }
    };
    if !completed || *cancel_rx.borrow() {
        return Hydration::Cancelled(hydrated);
    }
    if let Err(error) = sandbox
        .write_file(HYDRATION_MARKER_PATH, b"runtide-hydrated\n")
        .await
    {
        ctx.metrics.admission_failed();
        return Hydration::Failed(WorkerError::Sandbox(error));
    }
    ctx.metrics.admission_succeeded();
    Hydration::Complete(hydrated)
}

pub(super) async fn hydrate_skills(
    ctx: &UnitContext,
    session: &Value,
    token: &str,
    sandbox: &dyn Sandbox,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Result<Option<()>, WorkerError> {
    let skills = collect_session_skills(session)?;
    let mut skill_directories: HashSet<String> = HashSet::new();
    for (skill_id, version) in skills {
        if *cancel_rx.borrow() {
            return Ok(None);
        }
        let metadata = match await_or_cancel(
            cancel_rx,
            ctx.client.get_skill_version(&skill_id, &version, token),
        )
        .await
        {
            Some(result) => result?,
            None => return Ok(None),
        };
        let raw_directory = metadata
            .get("directory")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or("skill")
            .to_owned();
        let directory = ma_api::resources::sanitize_skill_directory(&raw_directory);
        reserve_skill_directory(&mut skill_directories, &directory)?;
        let bytes = match await_or_cancel(
            cancel_rx,
            ctx.client
                .download_skill_content(&skill_id, &version, token),
        )
        .await
        {
            Some(result) => result?,
            None => return Ok(None),
        };
        extract_skill_zip(bytes, &raw_directory, &directory, sandbox).await?;
    }
    Ok(Some(()))
}
