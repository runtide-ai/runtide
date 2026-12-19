-- SPDX-License-Identifier: Apache-2.0

-- Workspace default harness pinned for newly created agents (ADR 0036).
ALTER TABLE workspaces
    ADD COLUMN default_harness_id text NOT NULL DEFAULT 'native',
    ADD COLUMN default_harness_version integer NOT NULL DEFAULT 1,
    ADD CONSTRAINT workspaces_default_harness_check
        CHECK (length(trim(default_harness_id)) > 0 AND default_harness_version > 0);
