-- SPDX-License-Identifier: Apache-2.0

-- Harness run claim indexes for the two disjoint eligibility branches
-- (ADR 0070). The pre-existing harness_runs_runnable_idx leads with runnable
-- and lease_expires_at, which does not match the claim predicate's OR over
-- lease fields or its oldest-first ordering, so claiming scanned and sorted
-- open runs instead of using an index.
--
-- Both indexes are partial on the non-terminal states and lead with
-- workspace_id so each round-robin lateral branch can lock a workspace's
-- oldest eligible runs in index order without scanning other workspaces.
-- Index-only, expand-only migration: no table, column, RLS, grant, or 0010
-- index changes. The statements are intentionally transactional (not
-- CONCURRENTLY): a single migration cannot run two concurrent index builds,
-- and both build quickly against the bounded open-run population.
CREATE INDEX IF NOT EXISTS harness_runs_claim_runnable_idx
    ON harness_runs (workspace_id, created_at, id)
    WHERE runnable = true
      AND state NOT IN ('completed', 'cancelled', 'failed');

CREATE INDEX IF NOT EXISTS harness_runs_claim_expired_lease_idx
    ON harness_runs (workspace_id, lease_expires_at, created_at, id)
    WHERE runnable = false
      AND lease_expires_at IS NOT NULL
      AND state NOT IN ('completed', 'cancelled', 'failed');
