-- SPDX-License-Identifier: Apache-2.0

-- Add workflow_run_id to session_threads for multiagent_20261001 wire parity
-- and forward readiness for dynamic workflows (ADR 0072).

ALTER TABLE session_threads
    ADD COLUMN workflow_run_id text;
