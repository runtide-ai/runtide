// SPDX-License-Identifier: Apache-2.0

//! One execution unit: admission/hydration, readmission with full rehydration, tool batches,
//! result posting, and memory sync for the snapped calls.

use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot, watch};

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::WorkerConfig;
use crate::resources::HydratedResources;
use crate::sandbox::{Sandbox, SandboxBindingState, SandboxFactory, SessionClaim};

use super::attachment::{
    AttachmentId, AttachmentManager, ControlMessage, ExecutionReport, SessionEnd, SnapshotResponse,
};
use super::metrics::WorkerRuntimeMetrics;
use super::results::{ToolDrive, post_result_with_retry};
use super::scheduler::ExecutionScheduler;
use super::tools::{ToolUseCall, execute_tool_cancellable, preserve_execution_after_stop};
use super::wait_for_true;

mod hydration;
use hydration::{Hydration, hydrate_full};

pub(crate) struct UnitContext {
    pub id: AttachmentId,
    pub manager: AttachmentManager,
    pub scheduler: Arc<ExecutionScheduler>,
    pub client: WorkerClient,
    pub config: WorkerConfig,
    pub factory: Arc<dyn SandboxFactory>,
    pub work: WorkItem,
    pub claim: SessionClaim,
    pub root: PathBuf,
    pub sandbox: Option<Arc<dyn Sandbox>>,
    pub hydrated: Option<HydratedResources>,
    pub initial: bool,
    pub control_tx: mpsc::Sender<ControlMessage>,
    pub cancel_rx: watch::Receiver<bool>,
    pub metrics: Arc<WorkerRuntimeMetrics>,
}

pub(crate) async fn run_execution_unit(mut ctx: UnitContext) -> ExecutionReport {
    let permit = match ctx.scheduler.acquire(&mut ctx.cancel_rx).await {
        Some(permit) => permit,
        None => {
            let (sandbox, hydrated) = (ctx.sandbox.clone(), ctx.hydrated.take());
            return canceled_report(&ctx, sandbox, hydrated, false);
        }
    };
    if *ctx.cancel_rx.borrow() {
        drop(permit);
        let (sandbox, hydrated) = (ctx.sandbox.clone(), ctx.hydrated.take());
        return canceled_report(&ctx, sandbox, hydrated, false);
    }
    if !ctx.manager.try_mark_executing(ctx.id, ctx.initial) {
        drop(permit);
        let (sandbox, hydrated) = (ctx.sandbox.clone(), ctx.hydrated.take());
        return canceled_report(&ctx, sandbox, hydrated, false);
    }
    ctx.metrics.execution_unit_started();
    let report = if ctx.initial {
        run_initial(&ctx).await
    } else {
        run_resume(&mut ctx).await
    };
    drop(permit);
    ctx.manager.unit_released(ctx.id);
    report
}

async fn run_initial(ctx: &UnitContext) -> ExecutionReport {
    let sandbox = match ctx
        .factory
        .create_for_claim(ctx.root.clone(), &ctx.claim)
        .await
    {
        Ok(sandbox) => sandbox,
        Err(error) => {
            ctx.metrics.admission_failed();
            return error_report(ctx, true, None, None, WorkerError::Sandbox(error), false);
        }
    };
    if *ctx.cancel_rx.borrow() {
        return canceled_report(ctx, Some(sandbox), None, false);
    }
    let mut cancel_rx = ctx.cancel_rx.clone();
    match hydrate_full(ctx, sandbox.as_ref(), &mut cancel_rx, false).await {
        Hydration::Complete(hydrated) => {
            let identity = sandbox.instance_identity();
            ctx.manager.set_instance_identity(ctx.id, identity.clone());
            ExecutionReport {
                initial: true,
                canceled: false,
                end: None,
                error: None,
                settled: Vec::new(),
                hydrated: Some(hydrated),
                sandbox: Some(sandbox),
                sandbox_replaced: false,
                rehydrated: false,
                instance_identity: identity,
            }
        }
        Hydration::Cancelled(hydrated) => {
            canceled_report(ctx, Some(sandbox), Some(hydrated), false)
        }
        Hydration::Failed(error) => error_report(ctx, true, Some(sandbox), None, error, false),
    }
}

async fn run_resume(ctx: &mut UnitContext) -> ExecutionReport {
    let Some(mut sandbox) = ctx.sandbox.clone() else {
        return error_report(
            ctx,
            false,
            None,
            None,
            WorkerError::Sandbox(crate::sandbox::SandboxError::Rejected(
                "attachment has no sandbox handle".to_owned(),
            )),
            false,
        );
    };
    let Some(mut hydrated) = ctx.hydrated.take() else {
        return error_report(
            ctx,
            false,
            Some(sandbox),
            None,
            WorkerError::Sandbox(crate::sandbox::SandboxError::Rejected(
                "attachment has no hydrated state".to_owned(),
            )),
            false,
        );
    };
    let mut cancel_rx = ctx.cancel_rx.clone();
    let Some(snapshot) = request_snapshot(ctx, &mut cancel_rx).await else {
        return canceled_report(ctx, Some(sandbox), Some(hydrated), false);
    };
    let calls = snapshot.calls;
    let binding_missing = snapshot.binding_missing || ctx.manager.binding_missing_snapshot(ctx.id);
    let mut rehydrated = false;
    let mut sandbox_replaced = false;
    let needs_rehydrate = if binding_missing {
        true
    } else {
        match sandbox.verify_binding().await {
            Ok(SandboxBindingState::Ready { .. }) => false,
            Ok(_) => true,
            Err(error) => {
                return error_report(
                    ctx,
                    false,
                    Some(sandbox),
                    Some(hydrated),
                    WorkerError::Sandbox(error),
                    false,
                );
            }
        }
    };
    if needs_rehydrate {
        let old = sandbox;
        if let Err(error) = cleanup_for_readmit(&old).await {
            return error_report(
                ctx,
                false,
                Some(old),
                Some(hydrated),
                WorkerError::Sandbox(error),
                false,
            );
        }
        drop(hydrated);
        if *cancel_rx.borrow() {
            return canceled_report(ctx, Some(old), None, false);
        }
        let new_sandbox = match ctx
            .factory
            .create_for_claim(ctx.root.clone(), &ctx.claim)
            .await
        {
            Ok(sandbox) => sandbox,
            Err(error) => {
                ctx.metrics.admission_failed();
                return error_report(
                    ctx,
                    false,
                    Some(old),
                    None,
                    WorkerError::Sandbox(error),
                    true,
                );
            }
        };
        sandbox = new_sandbox;
        sandbox_replaced = true;
        if *cancel_rx.borrow() {
            return canceled_report(ctx, Some(sandbox), None, true);
        }
        match hydrate_full(ctx, sandbox.as_ref(), &mut cancel_rx, true).await {
            Hydration::Complete(restored) => {
                hydrated = restored;
                rehydrated = true;
            }
            Hydration::Cancelled(restored) => {
                return canceled_report(ctx, Some(sandbox), Some(restored), true);
            }
            Hydration::Failed(error) => {
                return error_report(ctx, false, Some(sandbox), None, error, true);
            }
        }
        if binding_missing {
            ctx.manager.set_binding_missing(ctx.id, false);
        }
    }
    let execute_outcome =
        execute_calls(ctx, sandbox.as_ref(), &mut hydrated, &calls, &mut cancel_rx).await;
    let identity = sandbox.instance_identity();
    ctx.manager.set_instance_identity(ctx.id, identity.clone());
    let canceled =
        *cancel_rx.borrow() && execute_outcome.error.is_none() && execute_outcome.end.is_none();
    ExecutionReport {
        initial: false,
        canceled,
        end: execute_outcome.end,
        error: execute_outcome.error,
        settled: execute_outcome.settled,
        hydrated: Some(hydrated),
        sandbox: Some(sandbox),
        sandbox_replaced,
        rehydrated,
        instance_identity: identity,
    }
}

struct ExecuteOutcome {
    settled: Vec<String>,
    end: Option<SessionEnd>,
    error: Option<WorkerError>,
}

async fn execute_calls(
    ctx: &UnitContext,
    sandbox: &dyn Sandbox,
    hydrated: &mut HydratedResources,
    calls: &[ToolUseCall],
    cancel_rx: &mut watch::Receiver<bool>,
) -> ExecuteOutcome {
    let mut settled = Vec::new();
    for call in calls {
        if *cancel_rx.borrow() {
            break;
        }
        let execution = match hydrated.check_tool(&call.name, &call.input) {
            Err(message) => crate::sandbox::ToolExecution::error(message),
            Ok(()) => {
                let Some(execution) =
                    execute_tool_cancellable(sandbox, &call.name, &call.input, cancel_rx).await
                else {
                    break;
                };
                let sync = hydrated
                    .sync_memory(&ctx.client, &ctx.work, sandbox, Some(&*cancel_rx), false)
                    .await;
                preserve_execution_after_stop(execution, sync, *cancel_rx.borrow())
            }
        };
        match post_result_with_retry(
            ctx.config.max_output_bytes,
            &ctx.client,
            &ctx.work,
            call,
            &execution,
            cancel_rx,
        )
        .await
        {
            ToolDrive::Continue => settled.push(call.id.clone()),
            ToolDrive::Fatal => {
                return ExecuteOutcome {
                    settled,
                    end: Some(SessionEnd::Fatal),
                    error: None,
                };
            }
        }
    }
    ExecuteOutcome {
        settled,
        end: None,
        error: None,
    }
}

async fn request_snapshot(
    ctx: &UnitContext,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Option<SnapshotResponse> {
    let (tx, rx) = oneshot::channel();
    let sent = {
        let mut wait = cancel_rx.clone();
        tokio::select! {
            biased;
            () = wait_for_true(&mut wait) => false,
            result = ctx
                .control_tx
                .send(ControlMessage::SnapshotRequest { respond: tx }) => result.is_ok(),
        }
    };
    if !sent {
        return None;
    }
    let mut wait = cancel_rx.clone();
    tokio::select! {
        biased;
        () = wait_for_true(&mut wait) => None,
        result = rx => result.ok(),
    }
}

async fn cleanup_for_readmit(
    sandbox: &Arc<dyn Sandbox>,
) -> Result<(), crate::sandbox::SandboxError> {
    let mut first_error = None;
    if let Err(error) = sandbox.cleanup_containers().await {
        first_error = Some(error);
    }
    if let Err(error) = sandbox.cleanup().await
        && first_error.is_none()
    {
        first_error = Some(error);
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn canceled_report(
    ctx: &UnitContext,
    sandbox: Option<Arc<dyn Sandbox>>,
    hydrated: Option<HydratedResources>,
    sandbox_replaced: bool,
) -> ExecutionReport {
    let identity = sandbox.as_ref().and_then(|s| s.instance_identity());
    if sandbox_replaced {
        ctx.manager.set_instance_identity(ctx.id, identity.clone());
    }
    ExecutionReport {
        initial: ctx.initial,
        canceled: true,
        end: None,
        error: None,
        settled: Vec::new(),
        hydrated,
        sandbox,
        sandbox_replaced,
        rehydrated: false,
        instance_identity: identity,
    }
}

fn error_report(
    ctx: &UnitContext,
    initial: bool,
    sandbox: Option<Arc<dyn Sandbox>>,
    hydrated: Option<HydratedResources>,
    error: WorkerError,
    sandbox_replaced: bool,
) -> ExecutionReport {
    let identity = sandbox.as_ref().and_then(|s| s.instance_identity());
    if sandbox_replaced {
        ctx.manager.set_instance_identity(ctx.id, identity.clone());
    }
    ExecutionReport {
        initial,
        canceled: false,
        end: None,
        error: Some(error),
        settled: Vec::new(),
        hydrated,
        sandbox,
        sandbox_replaced,
        rehydrated: false,
        instance_identity: identity,
    }
}

async fn await_or_cancel<T, F>(cancel_rx: &mut watch::Receiver<bool>, future: F) -> Option<T>
where
    F: Future<Output = T>,
{
    if *cancel_rx.borrow() {
        return None;
    }
    let mut wait = cancel_rx.clone();
    tokio::select! {
        biased;
        () = wait_for_true(&mut wait) => None,
        output = future => Some(output),
    }
}
