-- SPDX-License-Identifier: Apache-2.0

-- Dream executor leases, claim fencing, and attempt accounting.
--
-- Execution columns are internal server state; the pinned dream response
-- shape is unchanged. Existing rows remain valid with zero generation and
-- attempt counts and no lease. RLS and existing status/archive constraints
-- continue to apply.

ALTER TABLE dreams
    ADD COLUMN started_at timestamptz,
    ADD COLUMN lease_owner text,
    ADD COLUMN lease_expires_at timestamptz,
    ADD COLUMN claim_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN attempt_count integer NOT NULL DEFAULT 0;

ALTER TABLE dreams
    ADD CONSTRAINT dreams_claim_generation_check CHECK (claim_generation >= 0),
    ADD CONSTRAINT dreams_attempt_count_check CHECK (attempt_count >= 0);

CREATE INDEX dreams_claimable_idx
    ON dreams (workspace_id, status, lease_expires_at, created_at, id)
    WHERE archived_at IS NULL;
