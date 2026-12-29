// SPDX-License-Identifier: Apache-2.0

//! Step preparation, request budgeting, and context-overflow recovery helpers.

use std::collections::HashMap;
use std::sync::Arc;

use crate::compaction::{
    CompactionRun, checkpoint_for, compaction_pressure_for_prompt, run_compaction,
};
use crate::context::{
    CompactionCheckpoint, ModelContext, derive_model_context_with_mcp_exposure_digest,
};
use crate::driver::{
    CompactionTrigger, DriverAttemptRef, DriverAttemptRetry, DriverCompaction, DriverError,
    DriverStepFailure, DriverStepInput, DriverStepOutcome, HarnessHost,
};
use crate::loop_guard::{LoopGuardConfig, LoopGuardDecision};
use crate::media::ResolvedMediaFile;
use crate::model::{Message, ModelUsage};
use crate::policy::McpExposurePlan;
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};
use crate::retry::{ProviderErrorKind, official_error_type};

pub(super) struct StepSetup {
    pub(super) prepared: PreparedRequest,
    pub(super) compaction_used: bool,
}

pub(super) async fn prepare_step(
    host: &dyn HarnessHost,
    input: &DriverStepInput,
    route: &dyn ModelProviderRoute,
    context_window: Option<u64>,
    loop_guard: LoopGuardConfig,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Result<Result<StepSetup, DriverStepOutcome>, DriverError> {
    let (mut context, mut tools_sha256) =
        match derive_context(input, route, None, resolved_files, &input.mcp_exposure) {
            Ok(derived) => derived,
            Err(outcome) => return Ok(Err(outcome)),
        };
    let mut prompt_tokens = prompt_token_estimate(context_window, &context);
    let mut compaction_used = false;
    if let Some(tokens_before) =
        compaction_pressure_for_prompt(context_window, prompt_tokens.unwrap_or(0))
    {
        // Any threshold trigger consumes the step's single compaction allowance so a failed
        // summarizer cannot be followed by a second overflow-triggered compaction in this step.
        compaction_used = true;
        match compact_step(
            host,
            input,
            route,
            CompactionTrigger::Threshold,
            tokens_before,
        )
        .await?
        {
            StepCompaction::Applied { checkpoint } => {
                let exposure = input.mcp_exposure.with_active_tools_cleared();
                match derive_context(input, route, Some(&checkpoint), resolved_files, &exposure) {
                    Ok((next_context, digest)) => {
                        context = next_context;
                        tools_sha256 = digest;
                    }
                    Err(outcome) => return Ok(Err(outcome)),
                }
                prompt_tokens = prompt_token_estimate(context_window, &context);
            }
            StepCompaction::Interrupted => {
                return Ok(Err(DriverStepOutcome::InterruptedBeforeAttempt));
            }
            // Threshold-triggered compaction is an optimization: when the summarizer fails while
            // the uncompacted request still fits, proceed with it instead of terminating the
            // session. Overflow-triggered pre-step budget checks still fail closed below.
            StepCompaction::Failed(_) | StepCompaction::NotApplicable => {}
        }
    }
    match prepare_request(
        host,
        loop_guard,
        input,
        route,
        context,
        prompt_tokens,
        tools_sha256,
    ) {
        Ok(prepared) => Ok(Ok(StepSetup {
            prepared,
            compaction_used,
        })),
        Err(outcome) => Ok(Err(outcome)),
    }
}

pub(super) enum OverflowRecovery {
    Applied(PreparedRequest),
    Interrupted,
    Failed(ProviderFailure),
    NotApplicable,
    Outcome(DriverStepOutcome),
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn recover_context_overflow(
    host: &dyn HarnessHost,
    input: &DriverStepInput,
    route: &dyn ModelProviderRoute,
    loop_guard: LoopGuardConfig,
    attempt: &DriverAttemptRef,
    failure: &ProviderFailure,
    usage: Option<&ModelUsage>,
    tokens_before: u64,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Result<OverflowRecovery, DriverError> {
    match compact_step(
        host,
        input,
        route,
        CompactionTrigger::ContextOverflow,
        tokens_before,
    )
    .await?
    {
        StepCompaction::Applied { checkpoint } => {
            host.record_attempt_retry(DriverAttemptRetry {
                attempt: attempt.clone(),
                failure: failure.clone(),
                usage: usage.cloned(),
            })
            .await?;
            let exposure = input.mcp_exposure.with_active_tools_cleared();
            let (context, tools_sha256) =
                match derive_context(input, route, Some(&checkpoint), resolved_files, &exposure) {
                    Ok(derived) => derived,
                    Err(outcome) => return Ok(OverflowRecovery::Outcome(outcome)),
                };
            match prepare_request(host, loop_guard, input, route, context, None, tools_sha256) {
                Ok(prepared) => Ok(OverflowRecovery::Applied(prepared)),
                Err(outcome) => Ok(OverflowRecovery::Outcome(outcome)),
            }
        }
        StepCompaction::Interrupted => Ok(OverflowRecovery::Interrupted),
        StepCompaction::Failed(compaction_failure) => {
            Ok(OverflowRecovery::Failed(compaction_failure))
        }
        StepCompaction::NotApplicable => Ok(OverflowRecovery::NotApplicable),
    }
}

pub(super) enum StepCompaction {
    Applied { checkpoint: CompactionCheckpoint },
    NotApplicable,
    Interrupted,
    Failed(ProviderFailure),
}

pub(super) fn failed_before_attempt(failure: ProviderFailure) -> DriverStepOutcome {
    DriverStepOutcome::Failed(Box::new(DriverStepFailure {
        attempt: None,
        failure,
        exhausted: false,
        usage: None,
    }))
}

pub(super) fn derive_context(
    input: &DriverStepInput,
    route: &dyn ModelProviderRoute,
    checkpoint: Option<&CompactionCheckpoint>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
    mcp_exposure: &McpExposurePlan,
) -> Result<(ModelContext, Option<String>), DriverStepOutcome> {
    derive_model_context_with_mcp_exposure_digest(
        &input.events,
        &input.agent_snapshot,
        &input.thread_id,
        &input.attempts,
        route.provider_id(),
        route.wire_model(),
        &input.discovered_mcp,
        &input.memory_stores,
        &input.skills,
        checkpoint,
        resolved_files,
        mcp_exposure,
    )
    .map_err(|error| {
        failed_before_attempt(ProviderFailure {
            message: error.to_string(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })
    })
}

pub(super) async fn compact_step(
    host: &dyn HarnessHost,
    input: &DriverStepInput,
    route: &dyn ModelProviderRoute,
    trigger: CompactionTrigger,
    tokens_before: u64,
) -> Result<StepCompaction, DriverError> {
    let outcome = run_compaction(
        host,
        route,
        &input.events,
        &input.thread_id,
        &input.session_id,
        trigger,
        tokens_before,
        input.step_timeout,
    )
    .await?;
    match outcome {
        CompactionRun::Summarized {
            summary,
            usage,
            plan,
        } => {
            let checkpoint = checkpoint_for(&plan, &summary);
            host.commit_compaction(DriverCompaction {
                summary,
                boundary_seq: plan.boundary_seq,
                boundary_event_id: plan.boundary_event_id,
                tokens_before: plan.tokens_before,
                trigger,
                provider_id: route.provider_id().to_owned(),
                wire_model: route.wire_model().to_owned(),
                usage,
            })
            .await?;
            Ok(StepCompaction::Applied { checkpoint })
        }
        CompactionRun::NotApplicable => Ok(StepCompaction::NotApplicable),
        CompactionRun::Interrupted => Ok(StepCompaction::Interrupted),
        CompactionRun::Failed(failure) => Ok(StepCompaction::Failed(failure)),
    }
}

pub(super) struct PreparedRequest {
    pub(super) request: Arc<ModelRequest>,
    pub(super) system_prompt: Arc<str>,
    pub(super) message_count: usize,
    pub(super) tool_count: usize,
    pub(super) tools_sha256: String,
    pub(super) prompt_tokens: u64,
}

fn prompt_token_estimate(context_window: Option<u64>, context: &ModelContext) -> Option<u64> {
    context_window.filter(|window| *window > 0).map(|_| {
        crate::budget::estimate_prompt_tokens(
            &context.system,
            &context.tools.tools,
            &context.messages,
            context.usage_anchor,
        )
    })
}

pub(super) fn prepare_request(
    host: &dyn HarnessHost,
    loop_guard: LoopGuardConfig,
    input: &DriverStepInput,
    route: &dyn ModelProviderRoute,
    mut context: ModelContext,
    mut prompt_tokens: Option<u64>,
    tools_sha256: Option<String>,
) -> Result<PreparedRequest, DriverStepOutcome> {
    let loop_decision =
        crate::loop_guard::evaluate_for_thread(&input.events, &input.thread_id, &loop_guard);
    if let LoopGuardDecision::Stop { reason } = &loop_decision {
        return Err(DriverStepOutcome::Failed(Box::new(DriverStepFailure {
            attempt: None,
            failure: ProviderFailure {
                message: format!("runaway tool loop detected: {reason}"),
                retryable: false,
                retry_after: None,
                error_type: official_error_type(ProviderErrorKind::InvalidRequest).to_owned(),
                context_overflow: false,
            },
            exhausted: false,
            usage: None,
        })));
    }
    let cache = crate::cache::request_cache_breakpoints_with_stable_base(
        &context.system,
        &context.tools.tools,
        &context.messages,
        context.tools.stable_base_tool_count(),
    );
    if let Some(hint) = loop_decision.hint() {
        context.messages.push(Message::user(hint));
        // The appended hint changes the prompt estimate.
        prompt_tokens = None;
    }
    let context_window = host
        .context_window_override(route.provider_id(), route.wire_model())
        .or_else(|| route.context_window())
        .or_else(|| crate::budget::known_context_window(route.wire_model()));
    let budget = match context_window.filter(|window| *window > 0) {
        Some(window) => {
            let prompt_tokens = prompt_tokens.unwrap_or_else(|| {
                crate::budget::estimate_prompt_tokens(
                    &context.system,
                    &context.tools.tools,
                    &context.messages,
                    context.usage_anchor,
                )
            });
            crate::budget::fit_output_tokens_for_prompt(Some(window), prompt_tokens, None)
        }
        None => crate::budget::fit_output_tokens_for_prompt(None, 0, None),
    };
    let (max_tokens, prompt_tokens) = match budget {
        crate::budget::OutputBudget::Fit {
            max_tokens,
            prompt_tokens,
            ..
        } => (max_tokens, prompt_tokens),
        crate::budget::OutputBudget::ContextOverflow {
            prompt_tokens,
            context_window,
        } => {
            return Err(DriverStepOutcome::Failed(Box::new(DriverStepFailure {
                attempt: None,
                failure: ProviderFailure {
                    message: format!(
                        "context window exhausted: estimated prompt {prompt_tokens} tokens leaves no room for the minimum {} output tokens in a {context_window} token window",
                        crate::budget::MIN_FITTED_OUTPUT_TOKENS
                    ),
                    retryable: false,
                    retry_after: None,
                    error_type: official_error_type(ProviderErrorKind::ContextOverflow).to_owned(),
                    context_overflow: true,
                },
                exhausted: false,
                usage: None,
            })));
        }
    };
    let message_count = context.messages.len();
    let tool_count = context.tools.tools.len();
    let tools_sha256 =
        tools_sha256.unwrap_or_else(|| crate::manifest::tools_sha256(&context.tools.tools));
    let system_prompt: Arc<str> = Arc::from(context.system.as_str());
    let request = Arc::new(ModelRequest {
        system: context.system,
        messages: context.messages,
        tools: context.tools.tools,
        max_tokens,
        session_id: Some(input.session_id.clone()),
        cache,
    });
    Ok(PreparedRequest {
        request,
        system_prompt,
        message_count,
        tool_count,
        tools_sha256,
        prompt_tokens,
    })
}
