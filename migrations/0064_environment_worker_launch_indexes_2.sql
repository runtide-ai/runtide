-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Launch-bound environment key history/lookup index, built CONCURRENTLY for
-- the same worker-poll hot-path reason as migration 0063. Partial on
-- launch-bound rows so the build cost is bounded by the launch-credential
-- population. A failed build leaves an INVALID index; repair by running
-- DROP INDEX IF EXISTS environment_keys_launch_idx and replaying this file.
-- The statement omits IF NOT EXISTS so an invalid or already-valid index makes
-- the replay fail loudly until the operator drops it first.
CREATE INDEX CONCURRENTLY environment_keys_launch_idx
    ON environment_keys (launch_request_id, revoked_at)
    WHERE launch_request_id IS NOT NULL;
