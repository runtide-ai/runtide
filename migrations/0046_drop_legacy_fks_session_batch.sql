-- SPDX-License-Identifier: Apache-2.0

-- Batch 4 of 4: legacy single-column session foreign keys strictly covered by
-- composite workspace foreign keys (identical ON DELETE CASCADE semantics).
-- Apply in a low-traffic window because DROP CONSTRAINT holds ACCESS EXCLUSIVE
-- locks for the brief metadata transaction.
ALTER TABLE session_events
    DROP CONSTRAINT IF EXISTS session_events_session_id_fkey;
ALTER TABLE session_resources
    DROP CONSTRAINT IF EXISTS session_resources_session_id_fkey;
ALTER TABLE session_threads
    DROP CONSTRAINT IF EXISTS session_threads_session_id_fkey;
ALTER TABLE session_threads
    DROP CONSTRAINT IF EXISTS session_threads_parent_thread_id_fkey;
ALTER TABLE session_tokens
    DROP CONSTRAINT IF EXISTS session_tokens_session_id_fkey;
ALTER TABLE session_tokens
    DROP CONSTRAINT IF EXISTS session_tokens_work_id_fkey;
