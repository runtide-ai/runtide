-- SPDX-License-Identifier: Apache-2.0

-- Session-level cumulative active time while `status = 'running'` (ADR 0049).

ALTER TABLE sessions
    ADD COLUMN active_since timestamptz,
    ADD COLUMN active_seconds double precision NOT NULL DEFAULT 0;
