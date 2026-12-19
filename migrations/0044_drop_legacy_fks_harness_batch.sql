-- SPDX-License-Identifier: Apache-2.0

-- Batch 2 of 4: legacy single-column harness foreign keys strictly covered by
-- composite workspace foreign keys (identical ON DELETE CASCADE semantics).
ALTER TABLE harness_model_attempts
    DROP CONSTRAINT IF EXISTS harness_model_attempts_session_id_fkey;
ALTER TABLE harness_model_attempts
    DROP CONSTRAINT IF EXISTS harness_model_attempts_run_id_fkey;
ALTER TABLE harness_runs
    DROP CONSTRAINT IF EXISTS harness_runs_session_id_fkey;
ALTER TABLE harness_tool_calls
    DROP CONSTRAINT IF EXISTS harness_tool_calls_session_id_fkey;
ALTER TABLE harness_tool_calls
    DROP CONSTRAINT IF EXISTS harness_tool_calls_run_id_fkey;
