-- SPDX-License-Identifier: Apache-2.0

-- Scope idempotency records to a workspace so two workspaces using the same
-- key, method, and path never collide or replay each other's responses.
ALTER TABLE idempotency_keys
    ADD COLUMN workspace_id text NOT NULL DEFAULT '';

ALTER TABLE idempotency_keys
    ALTER COLUMN workspace_id DROP DEFAULT;

ALTER TABLE idempotency_keys
    DROP CONSTRAINT idempotency_keys_pkey;

ALTER TABLE idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (workspace_id, key, method, path);

COMMENT ON TABLE idempotency_keys IS
    'Workspace-scoped idempotency records; expired rows are pruned by a scheduled job (planned).';
