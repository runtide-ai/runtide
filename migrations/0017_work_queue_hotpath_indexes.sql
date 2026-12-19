-- SPDX-License-Identifier: Apache-2.0

-- Poll claiming filters workspace/environment and claimable states, then
-- orders by COALESCE(claimed_at, created_at), created_at, id. The expression
-- index matches that scan order for queued and reclaimable work without
-- sorting the whole environment backlog.
CREATE INDEX IF NOT EXISTS environment_work_claimable_order_idx
    ON environment_work (
        workspace_id,
        environment_id,
        (COALESCE(claimed_at, created_at)),
        created_at,
        id
    )
    WHERE state IN ('queued', 'starting', 'active');

-- Expired stopping cleanup runs on every work read/poll/heartbeat and filters
-- by workspace, environment, stopping state, and the grace deadline.
CREATE INDEX IF NOT EXISTS environment_work_stopping_grace_idx
    ON environment_work (workspace_id, environment_id, stop_requested_at)
    WHERE state = 'stopping' AND stop_requested_at IS NOT NULL;

-- Session work lookups include `stopping` (the existing unique partial index
-- only covers queued/starting/active), so the open-work guard and harness
-- ensure paths need a matching open-state index.
CREATE INDEX IF NOT EXISTS environment_work_session_open_idx
    ON environment_work (workspace_id, data_id)
    WHERE data_type = 'session'
      AND state IN ('queued', 'starting', 'active', 'stopping');
