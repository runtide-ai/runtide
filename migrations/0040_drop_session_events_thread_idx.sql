-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on session_events: covered by session_events_workspace_session_thread_seq_idx.
DROP INDEX CONCURRENTLY IF EXISTS session_events_thread_idx;
