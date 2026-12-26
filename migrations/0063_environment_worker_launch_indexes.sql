-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Launch-bound active credential uniqueness, built CONCURRENTLY because
-- environment_keys is read on every authenticated worker poll. The index is
-- partial on active launch-bound rows. A failed build leaves an INVALID index;
-- the repair is DROP INDEX IF EXISTS <name> and replaying this file. The
-- statement omits IF NOT EXISTS so an invalid or already-valid index makes the
-- replay fail loudly until the operator drops it first.
--
-- PostgreSQL cannot run two CREATE INDEX CONCURRENTLY statements in one
-- simple-query migration (multiple statements form an implicit transaction),
-- so the companion history index lives in migration 0064 and each file holds
-- exactly one concurrent statement, matching migrations 0024 through 0033.
CREATE UNIQUE INDEX CONCURRENTLY environment_keys_active_launch_uniq
    ON environment_keys (launch_request_id)
    WHERE launch_request_id IS NOT NULL AND revoked_at IS NULL;
